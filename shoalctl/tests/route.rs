//! Tests for what a query cost and where it went: the line under an answer, the route pane and `EXPLAIN`
//!
//! Three stub nodes push a topology that places them at a factor of two, so each tablet has two of the three. They count
//! the queries they are asked, and answer a page of a scan having read half of its tablets.

use crossterm::event::{Event, KeyCode, KeyEvent, KeyModifiers};
use deepsize2::DeepSizeOf;
use ratatui::Terminal;
use ratatui::backend::TestBackend;
use rkyv::{Archive, Deserialize, Serialize};
use serde_json::json;
use shoal::ShoalUnsortedTable;
use shoal::client::Shoal;
use shoal::client::scans::PageFacts;
use shoal::shared::identity::{NodeId, TableId};
use shoal::shared::placement::{TABLET_COUNT, tablet_of, tablet_range};
use shoal::shared::protocol::admin::{self, TopologyFrame};
use shoal::shared::protocol::cancel::CLIENT_CAP_CANCEL;
use shoal::shared::protocol::handshake::{self, HelloAck, RefusalReason};
use shoal::shared::protocol::read::{CLIENT_CAP_READ_OPTIONS, READ_OPTIONS_HEAD_LEN, ReadLevel, ReadOptions};
use shoal::shared::protocol::scan::{CLIENT_CAP_SCANS, ScanAnswer, ScanEnded, ScanFloor, ScanPage};
use shoal::shared::protocol::stream::CLIENT_CAP_STREAMS;
use shoal::shared::protocol::{self, Flags, Header, MessageType};
use shoal::shared::queries::{ArchivedQueries, ArchivedUnsortedQuery};
use shoal::shared::responses::{GetRows, Response, ResponseAction};
use shoal::shared::routes::RouteTable;
use shoal::traits::{QuerySupport, RkyvSupport, ShoalQuerySupport};
use shoalctl::app::App;
use shoalctl::keymap::Action;
use shoalctl::script::{self, Output, Script, Shown};
use shoalctl::session::{Reads, Session};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::watch;
use uuid::Uuid;

/// A row of the only table of the schema these tests query
#[derive(Debug, Archive, Serialize, Deserialize, Clone, ShoalUnsortedTable, PartialEq, DeepSizeOf)]
#[rkyv(derive(Debug))]
#[shoal_table(db = "RouteDb")]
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
pub struct RouteDb {
    /// The only table in this schema
    pub movie: PersistentUnsortedTable<Movie, FileSystem>,
}

/// How long anything that should happen is waited for
const PATIENCE: Duration = Duration::from_secs(10);

/// The get these tests send, which each stub answers with all three rows
const GET: &str = "SELECT * FROM Movie WHERE id IN (1, 2, 3)";

/// The boundary the last page of any stub was read at, each page's one past the one before it, as copies that go on applying
static BOUNDARY: AtomicU64 = AtomicU64::new(0);

/// A stub node, and what it was asked
#[derive(Default)]
struct Node {
    /// The topology it pushes
    topology: Option<TopologyFrame>,
    /// How many queries it was asked
    asked: usize,
    /// How many pages of a scan it was asked
    pages: u64,
}

/// A topology of some nodes, each at its address, placed at a factor of two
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
    let placement: Vec<NodeId> = (0..nodes.len()).map(id).collect();
    let frame = json!({
        "cluster": cluster, "version": 7, "leader": placement.first(), "members": members, "placement": placement,
        "desired_rf": 2, "active_rf": 2, "write_consistency": "one", "read_consistency": "one", "tables": []
    });
    let mut frame: TopologyFrame = serde_json::from_value(frame).expect("a topology");
    frame.tables = vec![("Movie".to_owned(), TableId::of("Movie"))];
    frame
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
/// * `topology` - The topology, whose groups the page's tablets are in
fn half_read(page: &ScanPage, topology: Option<&TopologyFrame>) -> ScanAnswer {
    let tablets: Vec<u16> = page.tablets.iter().collect();
    let last = tablets[(tablets.len() - 1) / 2];
    let ended = if tablets.len() == 1 { ScanEnded::Tablets } else { ScanEnded::Work };
    // on a cluster each tablet is read in its group, which the answer names
    let routes = topology.and_then(RouteTable::from_frame);
    let group = |tablet: u16| routes.as_ref()?.group(TableId::of("Movie"), usize::from(tablet)).map(|group| group.0);
    let mut named: Vec<u64> = tablets.iter().filter_map(|tablet| group(*tablet)).collect();
    named.sort_unstable();
    named.dedup();
    let map = |tablet: &u16| named.iter().position(|named| Some(*named) == group(*tablet)).expect("its group") as u8;
    // past every page answered before it, so never below a floor
    let boundary = BOUNDARY.fetch_add(1, Ordering::SeqCst) + 1;
    ScanAnswer {
        reached: Some(tablet_range(last).1),
        rows_read: 10,
        partitions_read: 10,
        layout: page.layout,
        map: page.groups.then(|| tablets.iter().map(map).collect()),
        groups: named.iter().map(|group| ScanFloor { group: *group, boundary }).collect(),
        ..ScanAnswer::empty(page.page, page.body, ended)
    }
}

/// The answer to a bundle of one query, which is counted
///
/// # Arguments
///
/// * `header` - The bundle's header
/// * `body` - Its body
/// * `node` - The node
fn answer(header: &Header, mut body: Vec<u8>, node: &Mutex<Node>) -> Vec<u8> {
    // the options before the bundle are nothing to this node
    if header.flags.contains(Flags::READ_OPTIONS) {
        let fixed = body[..READ_OPTIONS_HEAD_LEN].try_into().expect("the head of the options");
        let (_, tokens) = ReadOptions::decode_head(fixed).expect("the options' head");
        body.drain(..READ_OPTIONS_HEAD_LEN + tokens);
    }
    let mut aligned: rkyv::util::AlignedVec = rkyv::util::AlignedVec::new();
    aligned.extend_from_slice(&body);
    // safe because a client of this same schema wrote it
    let bundle = unsafe { rkyv::access_unchecked::<ArchivedQueries<RouteDbClient>>(&aligned) };
    let ArchivedRouteDbQueryKinds::Movie(query) = &bundle.queries[0];
    node.lock().unwrap().asked += 1;
    let rows = (1..=3).map(|id| Movie { id, title: format!("Alien {id}") }).collect();
    let data = match **query {
        ArchivedUnsortedQuery::Get(_) => ResponseAction::Get(Some(GetRows::single(7, rows))),
        _ => ResponseAction::Insert(true),
    };
    let answer = RouteDbResponseKinds::Movie(Response { id: bundle.id, index: 0, data, end: true });
    let payload = RkyvSupport::serialize(&answer).expect("an answer archives");
    framed(MessageType::Response, &[bundle.id.as_bytes(), &payload[..]].concat())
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
        schema_fingerprint: RouteDbClient::SCHEMA_FINGERPRINT,
        max_frame_bytes: max,
        reason: RefusalReason::Accepted,
        mechanism: None,
        caps: CLIENT_CAP_STREAMS | CLIENT_CAP_CANCEL | CLIENT_CAP_SCANS | CLIENT_CAP_READ_OPTIONS,
        max_body_log2: 26,
    };
    sock.write_all(&ack.frame(max).expect("an ack frame")).await?;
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
                sock.write_all(&framed(MessageType::Topology, &body)).await?;
            }
            MessageType::Queries => sock.write_all(&answer(&header, body, &node)).await?,
            MessageType::ScanPage => {
                let page = ScanPage::decode(&header, &body).expect("a page");
                let answer = {
                    let mut node = node.lock().unwrap();
                    node.pages += 1;
                    half_read(&page, node.topology.as_ref())
                };
                sock.write_all(&answer.encode(max).expect("an answer's frame")).await?;
            }
            // nothing else is asked of it
            _ => {}
        }
    }
}

/// Start a stub node, returning it and where it listens
async fn start() -> (Arc<Mutex<Node>>, String) {
    let listener = TcpListener::bind("127.0.0.1:0").await.expect("failed to bind a listener");
    let addr = listener.local_addr().expect("a bound listener has an address").to_string();
    let node = Arc::new(Mutex::new(Node::default()));
    let serving = node.clone();
    tokio::spawn(async move {
        while let Ok((sock, _)) = listener.accept().await {
            tokio::spawn(serve(sock, serving.clone()));
        }
    });
    (node, addr)
}

/// A cluster of three stub nodes, and a UI on the first of them
struct Ui {
    /// The nodes
    nodes: Vec<Arc<Mutex<Node>>>,
    /// Their addresses
    addrs: Vec<String>,
    /// The UI
    app: App<RouteDbClient>,
    /// What it is drawn on
    terminal: Terminal<TestBackend>,
}

impl Ui {
    /// Start the nodes and open a UI on the first
    ///
    /// # Arguments
    ///
    /// * `count` - How many nodes, one being a node of no cluster
    async fn open(count: usize) -> Self {
        let (mut nodes, mut addrs) = (Vec::new(), Vec::new());
        for _ in 0..count {
            let (node, addr) = start().await;
            nodes.push(node);
            addrs.push(addr);
        }
        if count > 1 {
            nodes.iter().for_each(|node| node.lock().unwrap().topology = Some(topology(&addrs)));
        }
        let shoal = Shoal::<RouteDbClient>::new(&addrs[0]).await.expect("failed to connect");
        // a route is by the topology pushed, so it is waited for
        tokio::time::timeout(PATIENCE, shoal.topology_changed(0)).await.expect("no topology came").expect("a topology");
        // tall enough for every page of a scan
        let terminal = Terminal::new(TestBackend::new(200, 200)).expect("a terminal in memory");
        Ui { nodes, addrs, app: App::new(Arc::new(shoal)), terminal }
    }

    /// Run a statement from the first tab's query box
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

    /// Draw the UI, and hand back its screen, a line a row
    fn drawn(&mut self) -> String {
        self.terminal.draw(|frame| self.app.render(frame)).expect("failed to draw");
        let buffer = self.terminal.backend().buffer();
        (0..buffer.area.height)
            .map(|y| (0..buffer.area.width).map(|x| buffer[(x, y)].symbol()).collect::<String>() + "\n")
            .collect()
    }

    /// How many queries each node was asked
    fn asked(&self) -> Vec<usize> {
        self.nodes.iter().map(|node| node.lock().unwrap().asked).collect()
    }

    /// What the topology says serves a movie: its tablet, and its copies' addresses with the leader first told
    ///
    /// It is read from the frame the nodes push, and not from the client.
    ///
    /// # Arguments
    ///
    /// * `movie` - The movie's id
    fn held(&self, movie: u64) -> (usize, Vec<String>, String) {
        let routes = RouteTable::from_frame(&topology(&self.addrs)).expect("a placed frame");
        let query = RouteDbClient::parse(&format!("SELECT * FROM Movie WHERE id = {movie}")).expect("it parses");
        let tablet = tablet_of(query.route_keys()[0]);
        let address = |node: NodeId| self.addrs[(0..3).find(|at| id(*at) == node).expect("a stub")].clone();
        let copies = routes.replicas(tablet).iter().map(|copy| address(copy.node)).collect();
        let leader = routes.leader(TableId::of("Movie"), tablet).expect("a leader");
        (tablet, copies, address(leader.node))
    }
}

/// Whether a text ends in a size and a time, as what an answer cost is drawn
///
/// # Arguments
///
/// * `text` - The text
/// * `after` - What is before them
fn costs(text: &str, after: &str) -> bool {
    let Some((_, rest)) = text.split_once(after) else { return false };
    let mut said = rest.split(" · ").skip(1);
    let bytes = said.next().is_some_and(|size| size.ends_with(" B") && size != "0 B");
    let took = said.next().and_then(|time| time.split_whitespace().next());
    bytes && took.is_some_and(|time| time.contains(|c: char| c.is_ascii_digit()) && time.contains("ms"))
}

/// The line under a get's rows says how many there are, how large their answer was and how long it took, and a write's
/// says the last two
#[tokio::test(flavor = "multi_thread")]
async fn an_answer_says_what_it_cost() {
    let mut ui = Ui::open(3).await;
    ui.run(GET).await;
    let shown = ui.drawn();
    assert!(costs(&shown, "3 rows"), "{shown}");
    let grid = ui.app.tabs.tabs[0].grid.as_ref().expect("rows");
    let cost = grid.cost.expect("a cost");
    assert!(cost.bytes > 0 && cost.took > Duration::ZERO && cost.took < PATIENCE, "{cost:?}");
    ui.enter("INSERT INTO Movie (id, title) VALUES (4, 'Aliens')");
    ui.run("INSERT INTO Movie (id, title) VALUES (4, 'Aliens')").await;
    let shown = ui.drawn();
    assert!(costs(&shown, "inserted one row into Movie"), "{shown}");
}

/// The pane beside the rows names the tablet of the row under the cursor and the members the topology gives it, and
/// follows the cursor, sending nothing
#[tokio::test(flavor = "multi_thread")]
async fn the_route_pane_follows_the_cursor() {
    let mut ui = Ui::open(3).await;
    ui.run(GET).await;
    let asked = ui.asked();
    assert!(ui.app.tabs.act(Action::ToggleRoute));
    // on another column than the key's, since a route is the row's
    ui.app.tabs.act(Action::MoveRight);
    for movie in 1..=3 {
        let (tablet, copies, leader) = ui.held(movie);
        let shown = ui.drawn();
        assert!(shown.contains(&format!("SELECT * FROM Movie WHERE id = {movie}")), "{shown}");
        assert!(shown.contains(&format!("tablet {tablet} of 4,096")), "{shown}");
        for addr in &ui.addrs {
            // the copies are named each with its slot, and the member that has none is not
            assert_eq!(shown.contains(&format!("{addr} · slot 0")), copies.contains(addr), "{addr}: {shown}");
        }
        assert!(shown.contains(&format!("{leader} · slot 0 · leader")), "{shown}");
        ui.app.tabs.act(Action::MoveDown);
    }
    assert_eq!(ui.asked(), asked);
    // and the same key puts it away
    assert!(ui.app.tabs.act(Action::ToggleRoute));
    assert!(!ui.drawn().contains("tablet "));
}

/// A scan of a cluster of three lists its pages by member under the route, each member's as many as it was asked
#[tokio::test(flavor = "multi_thread")]
async fn a_scan_lists_its_pages_by_member() {
    let mut ui = Ui::open(3).await;
    ui.run("SCAN Movie").await;
    let tab = &ui.app.tabs.tabs[0];
    assert!(tab.error.is_none(), "{:?}", tab.error);
    let progress = &tab.scan.progress;
    assert_eq!((progress.percent(), progress.nodes().len()), (Some(100), 3));
    let tablets: u64 = progress.nodes().iter().map(|read| read.tablets).sum();
    assert_eq!(tablets, TABLET_COUNT as u64);
    let nodes = progress.nodes().to_vec();
    ui.app.tabs.act(Action::ToggleRoute);
    let shown = ui.drawn();
    assert!(shown.contains("pages by member") && shown.contains("every page, the newest first"), "{shown}");
    for (node, addr) in ui.nodes.iter().zip(&ui.addrs) {
        let read = nodes.iter().find(|read| read.node == *addr).unwrap_or_else(|| panic!("no page of {addr}: {nodes:?}"));
        assert_eq!(read.pages, node.lock().unwrap().pages, "{addr}");
        assert!(shown.contains(&format!("{} pages · 0 rows · ", read.pages)), "{shown}");
    }
}

/// A page carries the floors its scan had taken in when it asked, and not that of a page that had come and was yet to be taken in
/// ([item 563](../../docs/src/appendix/resolved/a-page-below-a-floor-not-yet-held.md))
///
/// The reader pauses after each page with others in flight, so some come while nobody polls the scan, and the next page is asked
/// before they are taken in.
#[tokio::test(flavor = "multi_thread")]
async fn a_page_carries_the_floors_its_scan_had_taken_in() {
    let ui = Ui::open(3).await;
    let shoal = Shoal::<RouteDbClient>::new(&ui.addrs[0]).await.expect("failed to connect");
    let scan = RouteDbClient::parse_scan("SCAN Movie").expect("a scan");
    let several = shoal.scan_shql(scan).streams_per_shard(4).pages_in_flight(6);
    let mut running = several.start().await.expect("the scan started");
    // read it to its end, a pause after each page
    let mut pages = Vec::new();
    while let Some(page) = running.next_page_with_facts().await {
        pages.push(page.expect("no refusal").1);
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    // each group's floor is the highest boundary of its pages taken in before the page was asked
    let mut overtaken = 0;
    for page in &pages {
        for group in page.groups.iter().map(|floor| floor.group) {
            let boundary = |facts: &PageFacts| facts.groups.iter().find(|floor| floor.group == group).map(|floor| floor.boundary);
            let held = pages.iter().filter(|other| other.settled < page.asked).filter_map(boundary).max();
            let carried = page.floors.iter().find(|floor| floor.group == group).map(|floor| floor.boundary);
            assert_eq!(carried, held, "a page of group {group:x} was asked at another floor than its scan had taken in");
            // what had come by then, taken in or not
            let came = pages.iter().filter(|other| other.answered < page.asked).filter_map(boundary).max();
            overtaken += usize::from(came > held);
        }
    }
    assert!(overtaken > 0, "no page of {} was asked with another come and not taken in", pages.len());
}

/// `EXPLAIN` says where a read and a write would be sent and why, by the session's level and pin, and sends nothing
#[tokio::test(flavor = "multi_thread")]
async fn explain_sends_nothing() {
    let mut ui = Ui::open(3).await;
    let (tablet, copies, leader) = ui.held(1);
    ui.run("explain SELECT * FROM Movie WHERE id = 1").await;
    let shown = ui.drawn();
    assert!(shown.contains(&format!("tablet {tablet} of 4,096")), "{shown}");
    assert!(copies.iter().all(|addr| shown.contains(&format!("{addr} · slot 0"))), "{shown}");
    assert!(shown.contains("which holds a copy, as a read at ONE needs"), "{shown}");
    assert!(shown.contains("by the client's topology 7, nothing was sent"), "{shown}");
    // a write goes to the leader, and so does a read once the session's level needs it
    let to = format!("would be sent to {leader}, which leads its group, as ");
    ui.run("EXPLAIN DELETE FROM Movie WHERE id = 1").await;
    let shown = ui.drawn();
    assert!(shown.contains(&format!("{to}a write needs")), "{shown}");
    ui.enter("SET LEVEL QUORUM");
    ui.run("EXPLAIN SELECT * FROM Movie WHERE id = 1;").await;
    let shown = ui.drawn();
    assert!(shown.contains(&format!("{to}a read at QUORUM needs")), "{shown}");
    // a pin is over both, and is no copy's where the member holds none
    let other = ui.addrs.iter().find(|addr| !copies.contains(addr)).expect("one holds no copy").clone();
    ui.enter(&format!("SET NODE {other}"));
    let since = Instant::now();
    while !ui.drawn().contains(&format!("node {other}")) {
        assert!(since.elapsed() < PATIENCE, "it was never pinned: {}", ui.drawn());
        let _ = tokio::time::timeout(Duration::from_millis(20), ui.app.step(&mut ui.terminal)).await;
    }
    ui.run("EXPLAIN SELECT * FROM Movie WHERE id = 1").await;
    let shown = ui.drawn();
    assert!(shown.contains(&format!("would be sent to {other}, the member SET NODE names")), "{shown}");
    assert_eq!(ui.asked(), [0, 0, 0]);
}

/// `EXPLAIN` of what is sent to no one member is refused by name, and what is wrong is pointed at in the whole statement
#[tokio::test(flavor = "multi_thread")]
async fn explain_refuses_by_name() {
    use shoalctl::components::Statement;
    let refused = |statement: &str| {
        let error = Statement::<RouteDbClient>::parse(statement).err().unwrap_or_else(|| panic!("{statement} parsed"));
        (error.message.clone(), statement[error.start..error.end.min(statement.len())].to_owned())
    };
    for (statement, why, at) in [
        ("EXPLAIN", "takes a SELECT or a write", "EXPLAIN"),
        ("EXPLAIN ;", "takes a SELECT or a write", "EXPLAIN"),
        ("EXPLAIN SCAN Movie", "a scan reads tablets of every member", "SCAN Movie"),
        ("EXPLAIN SET LEVEL ONE", "sent to no node", "SET LEVEL ONE"),
        ("EXPLAIN SOURCE ./a.shql;", "sent to no node", "SOURCE ./a.shql"),
        ("EXPLAIN EXPLAIN SELECT * FROM Movie WHERE id = 1", "sent to no node", "EXPLAIN SELECT * FROM Movie WHERE id = 1"),
    ] {
        let (message, named) = refused(statement);
        assert!(message.contains(why), "{statement}: {message}");
        assert_eq!(named, at, "{statement}");
    }
    // the statement's own mistake is where it is
    let (_, named) = refused("EXPLAIN SELECT * FROM Movies WHERE id = 1");
    assert!(named.contains("Movies"), "{named}");
}

/// A node of no cluster has a tablet for each key and no member to name
#[tokio::test(flavor = "multi_thread")]
async fn a_standalone_nodes_route_is_itself() {
    let mut ui = Ui::open(1).await;
    ui.run("EXPLAIN SELECT * FROM Movie WHERE id = 1").await;
    let (query, shown) = (RouteDbClient::parse("SELECT * FROM Movie WHERE id = 1").expect("it parses"), ui.drawn());
    assert!(shown.contains("would be sent to this node, which is in no cluster"), "{shown}");
    assert!(shown.contains(&format!("tablet {} of 4,096", tablet_of(query.route_keys()[0]))), "{shown}");
    assert!(!shown.contains("slot") && ui.asked() == [0], "{shown}");
}

/// What a script said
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

/// A script's `EXPLAIN` of a write is no write, so a script of it needs no preview, and is by the script's own `SET`
#[tokio::test(flavor = "multi_thread")]
async fn a_script_explains_too() {
    let ui = Ui::open(3).await;
    let shoal = Shoal::<RouteDbClient>::new(&ui.addrs[0]).await.expect("failed to connect");
    tokio::time::timeout(PATIENCE, shoal.topology_changed(0)).await.expect("no topology came").expect("a topology");
    let session = Session::new(Arc::new(shoal), Reads { level: Some(ReadLevel::One), ..Reads::default() });
    let text = "EXPLAIN DELETE FROM Movie WHERE id = 1; SET LEVEL QUORUM; EXPLAIN SELECT * FROM Movie WHERE id = 1";
    let script = Script::parse::<RouteDbClient>(&[("-e".to_owned(), text.to_owned())], false).expect("it parses");
    assert_eq!(script.writes(), 0);
    let (_asks, stop) = watch::channel(false);
    let mut kept = Kept::default();
    assert_eq!(script::run(&session, &script, Shown::Csv, &mut kept, stop).await, Ok(()));
    assert!(kept.0.contains("as a write needs") && kept.0.contains("as a read at QUORUM needs"), "{}", kept.0);
    assert_eq!(ui.asked(), [0, 0, 0]);
}
