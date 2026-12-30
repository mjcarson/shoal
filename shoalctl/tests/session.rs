//! Tests for `SET`: what a session's level, page, deadline and node make of the queries after it, and what is said of them
//!
//! The stub nodes keep the options of each query and every page they are asked. One answers a page of a scan with no rows,
//! having read half of its tablets, after as long as a test says, and can hold the page of its last tablet for good.

use crossterm::event::{Event, KeyCode, KeyEvent, KeyModifiers};
use deepsize2::DeepSizeOf;
use ratatui::Terminal;
use ratatui::backend::TestBackend;
use rkyv::{Archive, Deserialize, Serialize};
use serde_json::json;
use shoal::ShoalUnsortedTable;
use shoal::client::Shoal;
use shoal::shared::identity::NodeId;
use shoal::shared::placement::tablet_range;
use shoal::shared::protocol::admin::{self, TopologyFrame};
use shoal::shared::protocol::cancel::{CLIENT_CAP_CANCEL, decode_cancel};
use shoal::shared::protocol::handshake::{self, HelloAck, RefusalReason};
use shoal::shared::protocol::read::{CLIENT_CAP_READ_OPTIONS, READ_OPTIONS_HEAD_LEN, ReadLevel, ReadOptions};
use shoal::shared::protocol::scan::{CLIENT_CAP_SCAN_AGGREGATES, CLIENT_CAP_SCANS, ScanAnswer, ScanEnded, ScanPage};
use shoal::shared::protocol::stream::CLIENT_CAP_STREAMS;
use shoal::shared::protocol::{self, Flags, Header, MessageType};
use shoal::shared::queries::{ArchivedQueries, ArchivedUnsortedQuery};
use shoal::shared::responses::{GetRows, Response, ResponseAction};
use shoal::traits::{QuerySupport, RkyvSupport};
use shoalctl::app::App;
use shoalctl::script::{self, Output, Script, Shown};
use shoalctl::session::{Reads, Session};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::watch;
use uuid::Uuid;

/// A row of the only table of the schema these tests query
#[derive(Debug, Archive, Serialize, Deserialize, Clone, ShoalUnsortedTable, PartialEq, DeepSizeOf)]
#[rkyv(derive(Debug))]
#[shoal_table(db = "SetDb")]
pub struct Movie {
    /// The partition key for this movie
    #[shoal(partition)]
    pub id: u64,
    /// The title of this movie
    #[shoal(filter)]
    pub title: String,
}

/// The schema these tests query
#[shoal::db(client)]
pub struct SetDb {
    /// The only table in this schema
    pub movie: PersistentUnsortedTable<Movie, FileSystem>,
}

/// How long anything that should happen is waited for
const PATIENCE: Duration = Duration::from_secs(10);

/// The last tablet, which the first half of no page but its own reads
const LAST_TABLET: u16 = 4_095;

/// A stub node: how it answers, and what it was asked
#[derive(Default)]
struct Node {
    /// The topology it pushes, a standalone node's if none
    topology: Option<TopologyFrame>,
    /// Whether it answers no query
    silent: bool,
    /// How long it takes over each page
    page_takes: Duration,
    /// Whether it never answers a page of the last tablet, but for the scan's first
    holds_last: bool,
    /// Whether each query was a get, and the options it came with
    asked: Vec<(bool, Option<ReadOptions>)>,
    /// The pages it was asked, and when each came
    pages: Vec<(ScanPage, Instant)>,
    /// The page or query each cancel names, and when it came
    cancels: Vec<(Uuid, Instant)>,
}

/// A topology of some nodes, each at its address
///
/// # Arguments
///
/// * `nodes` - The addresses, none for a standalone node's
fn topology(nodes: &[String]) -> TopologyFrame {
    let members: Vec<_> = nodes
        .iter()
        .enumerate()
        .map(|(at, client)| {
            json!({
                "node": id(at), "client": client, "data": client, "control": client, "shards": 1, "role": "voter",
                "health": "up", "phase": "member", "state": "up", "incarnation": 1, "shards_failed": []
            })
        })
        .collect();
    let cluster = if nodes.is_empty() { Uuid::nil() } else { Uuid::from_u128(9) };
    let leader = (!nodes.is_empty()).then(|| id(0));
    let frame = json!({
        "cluster": cluster, "version": 1, "leader": leader, "members": members, "placement": [], "desired_rf": 1,
        "active_rf": 1, "write_consistency": "one", "read_consistency": "one", "tables": []
    });
    serde_json::from_value(frame).expect("a topology")
}

/// The id of a stub node
///
/// # Arguments
///
/// * `at` - Which
fn id(at: usize) -> NodeId {
    NodeId(Uuid::from_u128(at as u128 + 1))
}

/// The frame of a body
///
/// # Arguments
///
/// * `kind` - What it is
/// * `body` - The body
fn framed(kind: MessageType, body: &[u8]) -> Vec<u8> {
    let header = Header::new(kind, Flags::NONE, body.len(), protocol::DEFAULT_MAX_FRAME_BYTES).expect("a header");
    [header.encode().as_slice(), body].concat()
}

/// The answer to a page: no rows, and the first half of its tablets read
///
/// # Arguments
///
/// * `page` - The page
fn half_read(page: &ScanPage) -> ScanAnswer {
    let tablets: Vec<u16> = page.tablets.iter().collect();
    let last = tablets[(tablets.len() - 1) / 2];
    let ended = if tablets.len() == 1 { ScanEnded::Tablets } else { ScanEnded::Work };
    ScanAnswer {
        reached: Some(tablet_range(last).1),
        rows_read: 10,
        partitions_read: 10,
        layout: page.layout,
        ..ScanAnswer::empty(page.page, page.body, ended)
    }
}

/// Keep what a bundle of one query was, and hand back its answer
///
/// # Arguments
///
/// * `header` - The bundle's header
/// * `body` - Its body
/// * `node` - The node
fn answer(header: &Header, mut body: Vec<u8>, node: &Mutex<Node>) -> Option<Vec<u8>> {
    // take the options off the front of the body, where it has any
    let options = header.flags.contains(Flags::READ_OPTIONS).then(|| {
        let fixed = body[..READ_OPTIONS_HEAD_LEN].try_into().expect("the head of the options");
        let (_, tokens) = ReadOptions::decode_head(fixed).expect("the options' head");
        let rest = body.split_off(READ_OPTIONS_HEAD_LEN + tokens);
        ReadOptions::decode(&std::mem::replace(&mut body, rest)).expect("the options")
    });
    let mut aligned: rkyv::util::AlignedVec = rkyv::util::AlignedVec::new();
    aligned.extend_from_slice(&body);
    // safe because a client of this same schema wrote it
    let bundle = unsafe { rkyv::access_unchecked::<ArchivedQueries<SetDbClient>>(&aligned) };
    let ArchivedSetDbQueryKinds::Movie(query) = &bundle.queries[0];
    let get = matches!(**query, ArchivedUnsortedQuery::Get(_));
    let mut node = node.lock().unwrap();
    node.asked.push((get, options));
    if node.silent {
        return None;
    }
    let row = Movie { id: 1, title: "Alien".to_owned() };
    let data = if get { ResponseAction::Get(Some(GetRows::single(7, vec![row]))) } else { ResponseAction::Insert(true) };
    let answer = SetDbResponseKinds::Movie(Response { id: bundle.id, index: 0, data, end: true });
    let payload = RkyvSupport::serialize(&answer).expect("an answer archives");
    Some(framed(MessageType::Response, &[bundle.id.as_bytes(), &payload[..]].concat()))
}

/// Accept one connection's handshake, then answer what it is asked
///
/// # Arguments
///
/// * `sock` - The connection a client opened
/// * `node` - The node
async fn serve(mut sock: TcpStream, node: Arc<Mutex<Node>>) -> std::io::Result<()> {
    let max = protocol::DEFAULT_MAX_FRAME_BYTES;
    // read the client's hello and grant it what a scan and a read at a level take
    let mut hello = [0u8; handshake::HANDSHAKE_FRAME_LEN];
    sock.read_exact(&mut hello).await?;
    let ack = HelloAck {
        schema_fingerprint: SetDbClient::SCHEMA_FINGERPRINT,
        max_frame_bytes: max,
        reason: RefusalReason::Accepted,
        mechanism: None,
        caps: CLIENT_CAP_STREAMS
            | CLIENT_CAP_CANCEL
            | CLIENT_CAP_SCANS
            | CLIENT_CAP_SCAN_AGGREGATES
            | CLIENT_CAP_READ_OPTIONS,
        max_body_log2: 26,
    };
    sock.write_all(&ack.frame(max).expect("an ack frame")).await?;
    // a page that is slow or held keeps no other waiting, so each is answered by a task of its own
    let (mut sock, writing) = sock.into_split();
    let writing = Arc::new(tokio::sync::Mutex::new(writing));
    let mut head = [0u8; protocol::HEADER_LEN];
    loop {
        sock.read_exact(&mut head).await?;
        let header = Header::decode(&head, max).expect("a frame's header");
        let mut body = vec![0u8; header.body_len()];
        sock.read_exact(&mut body).await?;
        match header.kind {
            MessageType::Topology => {
                let pushed = node.lock().unwrap().topology.clone().unwrap_or_else(|| topology(&[]));
                let body = admin::encode_body(&Uuid::nil(), &pushed).expect("a topology's body");
                writing.lock().await.write_all(&framed(MessageType::Topology, &body)).await?;
            }
            MessageType::Queries => {
                if let Some(answer) = answer(&header, body, &node) {
                    writing.lock().await.write_all(&answer).await?;
                }
            }
            MessageType::Cancel => {
                let named = decode_cancel(body.as_slice().try_into().expect("a cancel's body"));
                node.lock().unwrap().cancels.push((named, Instant::now()));
            }
            MessageType::ScanPage => {
                let page = ScanPage::decode(&header, &body).expect("a page");
                let (held, takes) = {
                    let mut node = node.lock().unwrap();
                    let held = node.holds_last && !node.pages.is_empty() && page.tablets.contains(LAST_TABLET);
                    node.pages.push((page.clone(), Instant::now()));
                    (held, node.page_takes)
                };
                if held {
                    continue;
                }
                let writing = writing.clone();
                tokio::spawn(async move {
                    tokio::time::sleep(takes).await;
                    let answer = half_read(&page).encode(max).expect("an answer's frame");
                    // a client that is gone has nobody to tell
                    let _ = writing.lock().await.write_all(&answer).await;
                });
            }
            // nothing else is asked of it
            _ => {}
        }
    }
}

/// Start a stub node, returning it and where it listens
///
/// # Arguments
///
/// * `node` - The node
async fn start(node: Node) -> (Arc<Mutex<Node>>, String) {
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

/// A UI on a stub node
struct Ui {
    /// The UI
    app: App<SetDbClient>,
    /// What it is drawn on
    terminal: Terminal<TestBackend>,
}

impl Ui {
    /// Open a UI on a node
    ///
    /// # Arguments
    ///
    /// * `addr` - The node's address
    async fn open(addr: &str) -> Self {
        let shoal = Shoal::<SetDbClient>::new(addr).await.expect("failed to connect");
        let terminal = Terminal::new(TestBackend::new(140, 20)).expect("a terminal in memory");
        Ui { app: App::new(Arc::new(shoal)), terminal }
    }

    /// Run a statement from the first tab's query box, waiting for nothing
    ///
    /// # Arguments
    ///
    /// * `statement` - The statement
    fn enter(&mut self, statement: &str) {
        let tab = &mut self.app.tabs.tabs[0];
        tab.query = statement.to_owned();
        tab.query_cursor = tab.query.len();
        tab.completion.close();
        self.app.query_focused = true;
        self.app.handle_event(Event::Key(KeyEvent::new(KeyCode::Enter, KeyModifiers::NONE)));
    }

    /// Run a statement and wait until nothing of it is waited for
    ///
    /// # Arguments
    ///
    /// * `statement` - The statement
    async fn run(&mut self, statement: &str) {
        self.enter(statement);
        let ended = async {
            while self.app.tabs.tabs[0].elapsed().is_some() {
                self.app.step(&mut self.terminal).await.expect("failed to draw");
            }
        };
        tokio::time::timeout(PATIENCE, ended).await.unwrap_or_else(|_| panic!("`{statement}` never ended"));
    }

    /// Draw until the screen says something
    ///
    /// # Arguments
    ///
    /// * `said` - What
    async fn until(&mut self, said: &str) {
        let since = Instant::now();
        while !self.drawn().contains(said) {
            assert!(since.elapsed() < PATIENCE, "it never said `{said}`:\n{}", self.drawn());
            // whatever was posted is handled, and nothing need be
            let _ = tokio::time::timeout(Duration::from_millis(20), self.app.step(&mut self.terminal)).await;
        }
    }

    /// Draw the UI, and hand back its screen, a line a row
    fn drawn(&mut self) -> String {
        self.terminal.draw(|frame| self.app.render(frame)).expect("failed to draw");
        let buffer = self.terminal.backend().buffer();
        (0..buffer.area.height)
            .map(|y| (0..buffer.area.width).map(|x| buffer[(x, y)].symbol()).collect::<String>() + "\n")
            .collect()
    }

    /// The status bar, but for the connection at its right end
    fn bar(&mut self) -> String {
        let bar = self.drawn().lines().last().expect("a last line").to_owned();
        let (said, connection) = bar.trim().rsplit_once("  127.0.0.1:").expect("the connection is said");
        assert!(connection.contains(" as nobody  no TLS"), "{bar}");
        said.trim().to_owned()
    }

    /// What the first tab says went wrong, if anything did
    fn error(&self) -> String {
        self.app.tabs.tabs[0].error.as_ref().map(|error| format!("{error:?}")).unwrap_or_default()
    }
}

/// The options of the last query a node was asked
///
/// # Arguments
///
/// * `node` - The node
fn last(node: &Mutex<Node>) -> Option<ReadOptions> {
    node.lock().unwrap().asked.last().expect("it was asked").1.clone()
}

/// The get these tests send
const GET: &str = "SELECT * FROM Movie WHERE id = 1";

/// `SET LEVEL QUORUM` sends the next get and the next scan at `Quorum` and the bar says so, and `DEFAULT` sends no option
#[tokio::test(flavor = "multi_thread")]
async fn a_level_set_is_what_the_next_reads_are_sent_at() {
    let (node, addr) = start(Node::default()).await;
    let mut ui = Ui::open(&addr).await;
    // with nothing set, a get says nothing of how it is read, and nor does the bar
    ui.run(GET).await;
    assert_eq!(last(&node), None);
    assert!(ui.drawn().contains("Alien"));
    let bare = ui.bar();
    // a SET leaves the rows where they are and sends nothing
    ui.enter("set level quorum;");
    assert_eq!((ui.error(), node.lock().unwrap().asked.len()), (String::new(), 1));
    assert!(ui.drawn().contains("Alien"));
    assert_eq!(ui.bar(), format!("{bare}   QUORUM"));
    ui.run(GET).await;
    let sent = last(&node).expect("it carried options");
    assert_eq!((sent.level, sent.deadline_ms), (Some(ReadLevel::Quorum), 0));
    ui.enter("SET PAGE 250");
    ui.run("SCAN Movie").await;
    {
        let node = node.lock().unwrap();
        assert!(node.pages.len() > 5);
        for (page, _) in &node.pages {
            assert_eq!((page.level, page.rows, page.deadline_ms), (Some(ReadLevel::Quorum), 250, 0));
        }
    }
    // a bare SET says what is set and what is not
    ui.enter("SET");
    let drawn = ui.drawn();
    for line in ["LEVEL    QUORUM", "PAGE     250", "COPIES   DEFAULT", "DEADLINE DEFAULT", "NODE     DEFAULT"] {
        assert!(drawn.contains(line), "{line}:\n{drawn}");
    }
    // a write is at no level, so it is sent as it always was
    ui.enter("INSERT INTO Movie (id, title) VALUES (2, 'Aliens')");
    ui.run("INSERT INTO Movie (id, title) VALUES (2, 'Aliens')").await;
    assert_eq!(node.lock().unwrap().asked.last(), Some(&(false, None)));
    ui.enter("SET LEVEL DEFAULT");
    ui.enter("SET PAGE DEFAULT");
    assert_eq!(ui.bar(), bare);
    ui.run(GET).await;
    assert_eq!(last(&node), None);
}

/// A `SET` typed a key at a time is what an Enter runs, never a completion offered for its letters
#[tokio::test(flavor = "multi_thread")]
async fn a_set_typed_is_not_completed_to_a_select() {
    let (_node, addr) = start(Node::default()).await;
    let mut ui = Ui::open(&addr).await;
    for (typed, said) in [("SET LEVEL one", "ONE"), ("set", "DEADLINE DEFAULT")] {
        ui.app.tabs.tabs[0].query.clear();
        ui.app.tabs.tabs[0].query_cursor = 0;
        for key in typed.chars() {
            ui.app.handle_event(Event::Key(KeyEvent::new(KeyCode::Char(key), KeyModifiers::NONE)));
        }
        ui.app.handle_event(Event::Key(KeyEvent::new(KeyCode::Enter, KeyModifiers::NONE)));
        assert_eq!(ui.app.tabs.tabs[0].query, typed);
        assert!(ui.drawn().contains(said), "{}", ui.drawn());
    }
}

/// A `SET` of what cannot be is refused where it is typed, and leaves the rows and the session as they were
#[tokio::test(flavor = "multi_thread")]
async fn a_wrong_set_changes_nothing() {
    let (_node, addr) = start(Node::default()).await;
    let mut ui = Ui::open(&addr).await;
    ui.run(GET).await;
    let bare = ui.bar();
    ui.enter("SET LEVEL ALL");
    assert!(ui.error().contains("is no read level"), "{}", ui.error());
    assert!(ui.drawn().contains("Alien"));
    assert_eq!(ui.bar(), bare);
}

/// A deadline goes with the next query, reads and writes, and one held past it is refused by it and cancelled
#[tokio::test(flavor = "multi_thread")]
async fn a_query_held_past_its_deadline_is_refused_by_it() {
    let (node, addr) = start(Node::default()).await;
    let mut ui = Ui::open(&addr).await;
    ui.enter("SET DEADLINE 400ms");
    assert!(ui.bar().ends_with("deadline 400ms"), "{}", ui.bar());
    ui.run(GET).await;
    assert_eq!(last(&node).expect("options").deadline_ms, 400);
    // a write is told its deadline, which is its node's to hold
    ui.enter("INSERT INTO Movie (id, title) VALUES (2, 'Aliens')");
    ui.run("INSERT INTO Movie (id, title) VALUES (2, 'Aliens')").await;
    let (get, options) = node.lock().unwrap().asked.last().cloned().expect("it was asked");
    assert_eq!((get, options.expect("options").deadline_ms), (false, 400));
    // a node that says nothing at all is given up on as well
    node.lock().unwrap().silent = true;
    let since = Instant::now();
    ui.run(GET).await;
    let waited = since.elapsed();
    assert!(waited >= Duration::from_millis(400) && waited < Duration::from_secs(3), "{waited:?}");
    assert!(ui.error().contains("Timeout") && ui.error().contains("deadline of 400ms"), "{}", ui.error());
    let since = Instant::now();
    while node.lock().unwrap().cancels.is_empty() {
        assert!(since.elapsed() < PATIENCE, "the get was never cancelled");
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
}

/// A deadline is each page's own: a scan that takes many times longer runs to its end while its pages come
#[tokio::test(flavor = "multi_thread")]
async fn a_scan_outlives_its_deadline_while_its_pages_come() {
    let (node, addr) = start(Node { page_takes: Duration::from_millis(120), ..Node::default() }).await;
    let mut ui = Ui::open(&addr).await;
    ui.enter("SET DEADLINE 600ms");
    let since = Instant::now();
    ui.run("SCAN Movie").await;
    assert_eq!(ui.error(), "");
    assert!(ui.app.tabs.tabs[0].scan.done);
    assert!(since.elapsed() > Duration::from_millis(1_200), "it took {:?}, which tells nothing", since.elapsed());
    // a page asks its node for half of it, so a slow one comes back with what it read
    let node = node.lock().unwrap();
    assert!(node.pages.iter().all(|(page, _)| page.deadline_ms == 300));
    assert!(node.cancels.is_empty());
}

/// A page still out at the deadline is cancelled then and ends the scan, though the scan's other pages keep coming
#[tokio::test(flavor = "multi_thread")]
async fn a_page_past_its_deadline_is_cancelled_while_others_come() {
    let takes = Duration::from_millis(150);
    let (node, addr) = start(Node { page_takes: takes, holds_last: true, ..Node::default() }).await;
    let shoal = Shoal::<SetDbClient>::new(&addr).await.expect("failed to connect");
    let session =
        Session::new(Arc::new(shoal), Reads { deadline: Some(Duration::from_millis(500)), ..Reads::default() });
    // two pages are out at once, so one goes on being answered while the other is held
    let scan = SetDbClient::parse_scan("SCAN Movie").expect("a scan");
    let scan = session.scan(|shoal| shoal.scan_shql(scan)).expect("it is pinned to nothing");
    let mut running = scan.streams_per_shard(2).pages_in_flight(2).start().await.expect("the scan started");
    let refused = loop {
        match tokio::time::timeout(PATIENCE, running.next_page()).await.expect("the held page was waited for") {
            Some(Ok(_)) => {}
            Some(Err(error)) => break format!("{error:?}"),
            None => panic!("the scan ended without the page that was held"),
        }
    };
    let ended = Instant::now();
    assert!(refused.contains("Timeout") && refused.contains("deadline of 500ms"), "{refused}");
    let (held, asked, answered_since) = {
        let node = node.lock().unwrap();
        let mut held = node.pages.iter().skip(1).filter(|(page, _)| page.tablets.contains(LAST_TABLET));
        let (page, asked) = held.next().expect("a page was held");
        // it is given up on, and never asked again
        assert_eq!(held.count(), 0);
        let since = node.pages.iter().filter(|(_, at)| at > asked).count();
        (page.page, *asked, since)
    };
    assert!(answered_since >= 2, "no other page came while it was held, which tells nothing");
    let waited = ended - asked;
    assert!(waited >= Duration::from_millis(400) && waited < Duration::from_millis(1_500), "{waited:?}");
    // and its node is told
    let since = Instant::now();
    while !node.lock().unwrap().cancels.iter().any(|(page, _)| *page == held) {
        assert!(since.elapsed() < PATIENCE, "the held page was never cancelled");
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
}

/// A reader that pauses past the deadline loses nothing: a page that came while it did was in time
#[tokio::test(flavor = "multi_thread")]
async fn a_readers_pause_is_no_part_of_a_pages_deadline() {
    let (node, addr) = start(Node { page_takes: Duration::from_millis(20), ..Node::default() }).await;
    let shoal = Shoal::<SetDbClient>::new(&addr).await.expect("failed to connect");
    let session =
        Session::new(Arc::new(shoal), Reads { deadline: Some(Duration::from_millis(300)), ..Reads::default() });
    let scan = SetDbClient::parse_scan("SCAN Movie").expect("a scan");
    let scan = session.scan(|shoal| shoal.scan_shql(scan)).expect("it is pinned to nothing");
    // several pages are out at once, so each pause has some in flight
    let mut running = scan.streams_per_shard(4).pages_in_flight(4).start().await.expect("the scan started");
    let mut pages = 0;
    while let Some(page) = running.next_page().await {
        page.unwrap_or_else(|error| panic!("page {pages} was refused: {error:?}"));
        pages += 1;
        if pages < 6 {
            tokio::time::sleep(Duration::from_millis(450)).await;
        }
    }
    assert!(pages > 6);
    assert!(node.lock().unwrap().cancels.is_empty());
}

/// Pinned to one member of three, gets and writes go to it alone, a scan is refused by name, and `ANY` lifts it
#[tokio::test(flavor = "multi_thread")]
async fn a_session_pinned_to_a_node_asks_no_other() {
    let mut nodes = Vec::new();
    for _ in 0..3 {
        nodes.push(start(Node::default()).await);
    }
    let addrs: Vec<String> = nodes.iter().map(|(_, addr)| addr.clone()).collect();
    nodes.iter().for_each(|(node, _)| node.lock().unwrap().topology = Some(topology(&addrs)));
    let counts = || -> Vec<usize> { nodes.iter().map(|(node, _)| node.lock().unwrap().asked.len()).collect() };
    let mut ui = Ui::open(&addrs[0]).await;
    ui.run(GET).await;
    assert_eq!(counts(), [1, 0, 0]);
    // one that is no member is refused with those that are, and changes nothing
    ui.enter("SET NODE nowhere:12000");
    ui.until("no member").await;
    assert!(addrs.iter().all(|addr| ui.error().contains(addr)), "{}", ui.error());
    assert!(!ui.bar().contains("node "), "{}", ui.bar());
    // by its address, then by its id
    for (at, name) in [(2, addrs[2].clone()), (1, id(1).to_string())] {
        ui.enter(&format!("SET NODE {name}"));
        assert!(ui.bar().contains(&format!("connecting to {name}")), "{}", ui.bar());
        ui.until(&format!("  node {}", addrs[at])).await;
        let mut wanted = counts();
        wanted[at] += 4;
        for _ in 0..3 {
            ui.run(GET).await;
        }
        ui.enter("INSERT INTO Movie (id, title) VALUES (2, 'Aliens')");
        ui.run("INSERT INTO Movie (id, title) VALUES (2, 'Aliens')").await;
        assert_eq!((ui.error(), counts()), (String::new(), wanted));
    }
    // a scan reads every member's copies, so it is refused with nothing asked
    ui.run("SCAN Movie").await;
    assert!(ui.error().contains(&addrs[1]) && ui.error().contains("SET NODE ANY"), "{}", ui.error());
    assert!(nodes.iter().all(|(node, _)| node.lock().unwrap().pages.is_empty()));
    ui.enter("SET NODE ANY");
    assert!(!ui.bar().contains("node "), "{}", ui.bar());
    let mut wanted = counts();
    wanted[0] += 1;
    ui.run(GET).await;
    assert_eq!(counts(), wanted);
}

/// A node of no cluster has no member to be pinned to
#[tokio::test(flavor = "multi_thread")]
async fn a_standalone_node_has_no_member_to_pin_to() {
    let (_node, addr) = start(Node::default()).await;
    let mut ui = Ui::open(&addr).await;
    ui.enter(&format!("SET NODE {addr}"));
    ui.until("in no cluster").await;
    assert!(!ui.bar().contains(&addr), "{}", ui.bar());
}

/// What a script wrote
#[derive(Default)]
struct Kept(String);

impl Output for Kept {
    /// Keep rows
    ///
    /// # Arguments
    ///
    /// * `bytes` - The rows as they were written
    async fn write(&mut self, bytes: &[u8]) -> std::io::Result<()> {
        self.0.push_str(std::str::from_utf8(bytes).expect("text"));
        Ok(())
    }

    /// Keep what a statement did
    ///
    /// # Arguments
    ///
    /// * `said` - What it did
    fn note(&mut self, said: &str) {
        self.0.push_str(said);
    }
}

/// A script's `SET` holds for what is after it in the script, over what the session began with, and leaves the session be
#[tokio::test(flavor = "multi_thread")]
async fn a_scripts_set_ends_with_it() {
    let (node, addr) = start(Node::default()).await;
    let shoal = Shoal::<SetDbClient>::new(&addr).await.expect("failed to connect");
    let session = Session::new(Arc::new(shoal), Reads { level: Some(ReadLevel::One), ..Reads::default() });
    let texts = [("-e".to_owned(), format!("{GET}; SET LEVEL QUORUM; SET DEADLINE 5s; {GET}; SET"))];
    let script = Script::parse::<SetDbClient>(&texts, false).expect("it parses");
    // none of it writes, so a UI runs it with no preview
    assert_eq!(script.writes(), 0);
    let (_asks, stop) = watch::channel(false);
    let mut kept = Kept::default();
    assert_eq!(script::run(&session, &script, Shown::Csv, &mut kept, stop).await, Ok(()));
    let sent: Vec<_> = node.lock().unwrap().asked.iter().map(|(_, options)| options.clone().expect("options")).collect();
    let sent: Vec<_> = sent.iter().map(|options| (options.level, options.deadline_ms)).collect();
    assert_eq!(sent, [(Some(ReadLevel::One), 0), (Some(ReadLevel::Quorum), 5_000)]);
    assert!(kept.0.contains("LEVEL    QUORUM"), "{}", kept.0);
    assert_eq!(session.reads, Reads { level: Some(ReadLevel::One), ..Reads::default() });
    // one that cannot be is refused before anything of the script is sent
    let texts = [("-e".to_owned(), format!("{GET}; SET PAGE none"))];
    assert!(Script::parse::<SetDbClient>(&texts, false).is_err());
}
