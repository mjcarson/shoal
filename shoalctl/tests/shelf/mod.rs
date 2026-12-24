//! A UI on a stub node whose table has as many rows as a test asks for, shared by the tests that export them
//!
//! A row's id says which tablet it is in, so a scan that reads every tablet reads every id once. The node makes each page as it is
//! asked, and holds none of the rows itself. A get answers with one row that says how many gets came before it, so an answer
//! read again is told from the one before.

// each binary uses its own part of this
#![allow(dead_code)]

use crossterm::event::{Event, KeyCode, KeyEvent, KeyModifiers};
use deepsize2::DeepSizeOf;
use ratatui::Terminal;
use ratatui::backend::TestBackend;
use rkyv::{Archive, Deserialize, Serialize};
use shoal::ShoalUnsortedTable;
use shoal::client::Shoal;
use shoal::shared::identity::ClusterId;
use shoal::shared::placement::{TABLET_COUNT, tablet_range};
use shoal::shared::protocol::admin::{self, TopologyFrame};
use shoal::shared::protocol::cancel::CLIENT_CAP_CANCEL;
use shoal::shared::protocol::error::{ErrorCode, error_preamble};
use shoal::shared::protocol::handshake::{self, HelloAck, RefusalReason};
use shoal::shared::protocol::scan::{
    CHUNK_ALIGN, CLIENT_CAP_SCAN_AGGREGATES, CLIENT_CAP_SCANS, ChunkHead, ScanAnswer, ScanBody, ScanEnded, ScanPage,
};
use shoal::shared::protocol::stream::{self, CLIENT_CAP_STREAMS};
use shoal::shared::protocol::{self, Flags, Header, MessageType};
use shoal::shared::queries::ArchivedQueries;
use shoal::shared::responses::{GetRows, Response, ResponseAction, RowGroup};
use shoal::traits::{QuerySupport, RkyvSupport};
use shoalctl::app::App;
use shoalctl::components::Tab;
use std::path::Path;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::Semaphore;
use uuid::Uuid;

/// A row of the only table of the schema these tests export
#[derive(Debug, Archive, Serialize, Deserialize, Clone, ShoalUnsortedTable, PartialEq, DeepSizeOf)]
#[rkyv(derive(Debug))]
#[shoal_table(db = "ShelfDb")]
pub struct Book {
    /// The partition key for this book
    #[shoal(partition)]
    pub id: u64,
    /// The title of this book
    #[shoal(filter)]
    pub title: String,
    /// What was said of it, if anything was
    #[shoal(filter)]
    pub note: Option<String>,
}

/// The schema these tests export
#[shoal::db(client)]
pub struct ShelfDb {
    /// The only table in this schema
    pub book: PersistentUnsortedTable<Book, FileSystem>,
}

/// How long anything that should happen is waited for
pub const PATIENCE: Duration = Duration::from_secs(60);

/// The rows a page is answered with at least, unless its tablets have fewer
const ROWS_A_PAGE: usize = 400;

/// The title of a book, which no other has: a comma, a quote and a line's end in it, and long enough to be seen in memory
///
/// # Arguments
///
/// * `id` - The book's id
pub fn title(id: u64) -> String {
    format!("book {id}, \"quoted\"\n{}", "x".repeat(200))
}

/// What a stub node has, and what it was sent
#[derive(Clone)]
pub struct Node {
    /// How many books its table has
    pub books: u64,
    /// The pages it may answer, one a permit
    pub answers: Arc<Semaphore>,
    /// How many pages it was asked
    pub pages: Arc<AtomicU64>,
    /// How many gets it was sent
    pub gets: Arc<AtomicU64>,
    /// The get after which its row is gone, zero for none
    pub gone_after: Arc<AtomicU64>,
    /// The page it refuses, counted from one, zero for none
    pub refuses: Arc<AtomicU64>,
}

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
    let max = protocol::DEFAULT_MAX_FRAME_BYTES;
    let header = Header::new(MessageType::Topology, Flags::NONE, body.len(), max).expect("a topology's header");
    [header.encode().as_slice(), &body].concat()
}

impl Node {
    /// The frames that answer a page: the rows of as many of its tablets as make a page
    ///
    /// # Arguments
    ///
    /// * `page` - The page
    fn answer(&self, page: &ScanPage) -> Vec<u8> {
        let tablets: Vec<u16> = page.tablets.iter().collect();
        let (mut rows, mut groups, mut read) = (Vec::new(), Vec::new(), 0);
        while read < tablets.len() && rows.len() < ROWS_A_PAGE {
            let first = u64::from(tablets[read]);
            for (at, id) in (first..self.books).step_by(TABLET_COUNT).enumerate() {
                // each its own partition, in the order of their keys
                groups.push(RowGroup { partition: tablet_range(tablets[read]).0 + at as u64, len: 1 });
                rows.push(Book { id, title: title(id), note: (id % 2 == 0).then(String::new) });
            }
            read += 1;
        }
        let count = u32::try_from(rows.len()).expect("a page of few rows");
        let answer = ScanAnswer {
            reached: Some(tablet_range(tablets[read - 1]).1),
            rows_read: count,
            partitions_read: count,
            rows_out: count,
            partitions_out: count,
            ..ScanAnswer::empty(page.page, page.body, if read == tablets.len() { ScanEnded::Tablets } else { ScanEnded::Work })
        };
        let max = protocol::DEFAULT_MAX_FRAME_BYTES;
        // a count carries its rows in its head
        if page.body == ScanBody::Aggregate || rows.is_empty() {
            return answer.encode(max).expect("an answer's frame");
        }
        // one chunk of them behind its head, padded as every chunk is
        let through = groups.last().map(|group| group.partition);
        let root = rkyv::to_bytes::<rkyv::rancor::Error>(&GetRows { rows, groups }).expect("rows archive");
        let length = u32::try_from(root.len()).expect("a chunk of few bytes");
        let mut body = ChunkHead::rows(length, count, through).encode().to_vec();
        body.extend_from_slice(&root);
        body.resize(body.len().next_multiple_of(CHUNK_ALIGN), 0);
        let answer = ScanAnswer { chunks: 1, body_len: body.len() as u64, ..answer };
        // the answer opens the stream its body follows on, whole in one frame
        let mut frames = answer.encode(max).expect("an answer's frame");
        frames.extend_from_slice(&stream::data_preamble(&page.page, 0, body.len(), true, max).expect("a data frame's head"));
        frames.extend_from_slice(&body);
        frames
    }

    /// Accept one connection's handshake, then answer its subscription, its gets and each page it asks once it may
    ///
    /// # Arguments
    ///
    /// * `sock` - The connection a client opened
    async fn serve(self, mut sock: TcpStream) -> std::io::Result<()> {
        // read the client's hello and grant it what a scan takes
        let mut hello = [0u8; handshake::HANDSHAKE_FRAME_LEN];
        sock.read_exact(&mut hello).await?;
        let max = protocol::DEFAULT_MAX_FRAME_BYTES;
        let ack = HelloAck {
            schema_fingerprint: ShelfDbClient::SCHEMA_FINGERPRINT,
            max_frame_bytes: max,
            reason: RefusalReason::Accepted,
            mechanism: None,
            caps: CLIENT_CAP_STREAMS | CLIENT_CAP_CANCEL | CLIENT_CAP_SCANS | CLIENT_CAP_SCAN_AGGREGATES,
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
                MessageType::Topology => sock.write_all(&standalone()).await?,
                MessageType::ScanPage => {
                    let page = ScanPage::decode(&header, &body).expect("a page");
                    let at = self.pages.fetch_add(1, Ordering::SeqCst) + 1;
                    // each page is let once, by a permit that is never given back
                    self.answers.acquire().await.expect("the permits are never closed").forget();
                    let refused = self.refuses.load(Ordering::SeqCst) == at;
                    let answer = match refused {
                        true => error_preamble(&page.page, ErrorCode::Unauthorized, 0, max).expect("a refusal").to_vec(),
                        false => self.answer(&page),
                    };
                    sock.write_all(&answer).await?;
                }
                MessageType::Queries => {
                    let mut aligned: rkyv::util::AlignedVec = rkyv::util::AlignedVec::new();
                    aligned.extend_from_slice(&body);
                    // safe because a client of this same schema wrote it
                    let id = unsafe { rkyv::access_unchecked::<ArchivedQueries<ShelfDbClient>>(&aligned) }.id;
                    let nth = self.gets.fetch_add(1, Ordering::SeqCst) + 1;
                    let row = Book { id: 7, title: format!("read {nth}"), note: None };
                    let gone_after = self.gone_after.load(Ordering::SeqCst);
                    let there = gone_after == 0 || nth <= gone_after;
                    let data = ResponseAction::Get(there.then(|| GetRows::single(7, vec![row])));
                    let answer = ShelfDbResponseKinds::Book(Response { id, index: 0, data, end: true });
                    let payload = RkyvSupport::serialize(&answer).expect("an answer archives");
                    let header = Header::new(MessageType::Response, Flags::NONE, 16 + payload.len(), max);
                    let header = header.expect("an answer's header").encode();
                    sock.write_all(&[&header[..], id.as_bytes(), &payload].concat()).await?;
                }
                // nothing else is asked of it
                _ => {}
            }
        }
    }
}

/// A UI on a stub node
pub struct Screen {
    /// The UI
    pub app: App<ShelfDbClient>,
    /// What it is drawn on
    pub terminal: Terminal<TestBackend>,
    /// The node
    pub node: Node,
    /// The node's address, for a client of another kind
    pub addr: String,
}

impl Screen {
    /// Open a UI on a node of so many books, which answers every page
    ///
    /// # Arguments
    ///
    /// * `books` - How many
    pub async fn over(books: u64) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").await.expect("failed to bind a listener");
        let addr = listener.local_addr().expect("a bound listener has an address").to_string();
        let answers = Arc::new(Semaphore::new(Semaphore::MAX_PERMITS));
        let (pages, gets, gone_after, refuses) = Default::default();
        let node = Node { books, answers, pages, gets, gone_after, refuses };
        let serving = node.clone();
        tokio::spawn(async move {
            while let Ok((sock, _)) = listener.accept().await {
                tokio::spawn(serving.clone().serve(sock));
            }
        });
        let shoal = Shoal::<ShelfDbClient>::new(&addr).await.expect("failed to connect");
        let app = App::new(Arc::new(shoal));
        let terminal = Terminal::new(TestBackend::new(160, 40)).expect("a terminal in memory");
        Screen { app, terminal, node, addr }
    }

    /// The first tab
    pub fn tab(&mut self) -> &mut Tab<ShelfDbClient> {
        &mut self.app.tabs.tabs[0]
    }

    /// Press a key
    ///
    /// # Arguments
    ///
    /// * `code` - The key
    pub fn press(&mut self, code: KeyCode) {
        self.app.handle_event(Event::Key(KeyEvent::new(code, KeyModifiers::NONE)));
    }

    /// Press a key with control held
    ///
    /// # Arguments
    ///
    /// * `key` - The key
    pub fn control(&mut self, key: char) {
        self.app.handle_event(Event::Key(KeyEvent::new(KeyCode::Char(key), KeyModifiers::CONTROL)));
    }

    /// Run a statement, wait for its first answer, and go to its rows
    ///
    /// # Arguments
    ///
    /// * `statement` - The statement
    pub async fn run(&mut self, statement: &str) {
        self.app.query_focused = true;
        self.tab().query = statement.to_owned();
        self.tab().query_cursor = statement.len();
        self.tab().completion.close();
        self.press(KeyCode::Enter);
        let answered = async {
            while self.app.tabs.tabs[0].elapsed().is_some() {
                self.app.step(&mut self.terminal).await.expect("failed to draw");
            }
        };
        tokio::time::timeout(PATIENCE, answered).await.expect("the node never answered");
        self.app.query_focused = false;
    }

    /// Ask to export what is shown, and type where to in place of what is offered
    ///
    /// # Arguments
    ///
    /// * `target` - The path
    pub fn type_target(&mut self, target: &str) {
        self.press(KeyCode::Char('E'));
        assert!(self.tab().export_prompt.is_some(), "no path is asked for");
        (0..200).for_each(|_| self.press(KeyCode::Backspace));
        target.chars().for_each(|key| self.press(KeyCode::Char(key)));
    }

    /// Start an export of what is shown
    ///
    /// # Arguments
    ///
    /// * `target` - Where to
    pub fn export(&mut self, target: &Path) {
        self.type_target(target.to_str().expect("a path of text"));
        self.press(KeyCode::Enter);
        let shown = self.drawn();
        assert_eq!(self.app.transfers.running(), 1, "it did not start:\n{shown}");
    }

    /// Handle what is posted until no export is running, and hand back the screen
    pub async fn ended(&mut self) -> String {
        let ended = async {
            while self.app.transfers.running() > 0 {
                self.app.step(&mut self.terminal).await.expect("failed to draw");
            }
        };
        tokio::time::timeout(PATIENCE, ended).await.expect("the export never ended");
        self.drawn()
    }

    /// Draw the UI, and hand back its lines
    pub fn drawn(&mut self) -> String {
        self.terminal.draw(|frame| self.app.render(frame)).expect("failed to draw");
        let buffer = self.terminal.backend().buffer();
        (0..buffer.area.height)
            .map(|y| (0..buffer.area.width).map(|x| buffer[(x, y)].symbol()).collect::<String>() + "\n")
            .collect()
    }
}
