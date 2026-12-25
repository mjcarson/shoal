//! A UI over rows of films, and the stub node it is of, shared by the tests that write a row from the grid
//!
//! The node answers an insert, an update, a delete and a get as a node would, and keeps what each asked.

// each binary uses its own part of this
#![allow(dead_code)]

use crossterm::event::{Event, KeyCode, KeyEvent, KeyModifiers};
use deepsize2::DeepSizeOf;
use ratatui::Terminal;
use ratatui::backend::TestBackend;
use rkyv::{Archive, Deserialize, Serialize};
use shoal::ShoalUnsortedTable;
use shoal::client::Shoal;
use shoal::shared::identity::{ClusterId, GroupId, TableId};
use shoal::shared::protocol::error::ErrorCode;
use shoal::shared::protocol::handshake::{self, HelloAck, RefusalReason};
use shoal::shared::protocol::read::{
    CLIENT_CAP_READ_OPTIONS, READ_OPTIONS_HEAD_LEN, ReadOptions, SessionToken,
};
use shoal::shared::protocol::{self, Flags, Header, MessageType};
use shoal::shared::queries::{ArchivedQueries, ArchivedUnsortedQuery, ArchivedUnsortedWrite, ConditionRefusal};
use shoal::shared::responses::{GetRows, Response, ResponseAction, ResponseError};
use shoal::traits::{PartitionKeySupport, QuerySupport, RkyvSupport};
use shoalctl::app::App;
use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::tcp::OwnedWriteHalf;
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::Semaphore;
use uuid::Uuid;

/// A row of the only table of the schema these tests open the UI for, with a field of each role
#[derive(Debug, Archive, Serialize, Deserialize, Clone, ShoalUnsortedTable, PartialEq, DeepSizeOf)]
#[rkyv(derive(Debug))]
#[shoal_table(db = "EditDb")]
pub struct Film {
    /// The partition key
    #[shoal(partition)]
    pub id: u64,
    /// A field an update is held to
    #[shoal(filter)]
    pub title: String,
    /// A field that takes any text
    #[shoal(update)]
    pub overview: String,
    /// A field that takes a whole number
    #[shoal(update)]
    pub score: u32,
    /// A field that may hold nothing
    #[shoal(update)]
    pub tagline: Option<String>,
    /// A field with no role
    pub runtime: u16,
}

/// The schema these tests open the UI for
#[shoal::db(client)]
pub struct EditDb {
    /// The only table in this schema
    pub film: PersistentUnsortedTable<Film, FileSystem>,
}

/// How long anything that should happen is waited for
pub const PATIENCE: Duration = Duration::from_secs(5);

/// How long nothing has to happen for it not to be going to
pub const QUIET: Duration = Duration::from_millis(300);

/// The columns of a film, by their place
pub const ID: usize = 0;
/// Its title's
pub const TITLE: usize = 1;
/// Its overview's
pub const OVERVIEW: usize = 2;
/// Its score's
pub const SCORE: usize = 3;
/// Its tagline's
pub const TAGLINE: usize = 4;
/// Its runtime's
pub const RUNTIME: usize = 5;

/// A film whose id is told from any other bytes of a frame
///
/// # Arguments
///
/// * `number` - Which film
/// * `title` - Its title
pub fn film(number: u64, title: &str) -> Film {
    Film {
        id: 0x5EED_F00D_0000_0000 + number,
        title: title.to_owned(),
        overview: format!("overview {number}"),
        score: 7,
        tagline: Some("It's \"on\"".to_owned()),
        runtime: 100,
    }
}

/// The token the stub answers every update with
pub fn token() -> SessionToken {
    SessionToken { cluster: ClusterId(Uuid::from_u128(9)), table: TableId(3), tablet: 5, group: GroupId(7), index: 41 }
}

/// What a stub node was asked
#[derive(Default)]
pub struct Asked {
    /// The body of each update
    pub updates: Vec<Vec<u8>>,
    /// Whether each insert was held to no row having its key, and the row it was of
    pub inserts: Vec<(bool, Film)>,
    /// The films of each bundle of inserts
    pub bundles: Vec<Vec<u64>>,
    /// Whether each delete was held to its row, and the hash of its key
    pub deletes: Vec<(bool, u64)>,
    /// The options each read carried
    pub reads: Vec<ReadOptions>,
    /// The hash of the key of each get that carried none
    pub gets: Vec<u64>,
    /// How many gets came while they were held back
    pub waiting: usize,
}

/// What a stub node took a bundle with no read options as
enum Write {
    /// An insert, whether it was held to no row having its key, and its row
    Insert(bool, Film),
    /// A delete, whether it was held to its row, and the hash of its key
    Delete(bool, u64),
    /// A get with no options, as one of the query box is sent, and the hashes of its keys
    Read(Vec<u64>),
    /// Anything else, which these tests send as an update
    Update,
}

/// Read what a query asks for
///
/// # Arguments
///
/// * `query` - The query as it came off the wire
fn asked_for(query: &ArchivedEditDbQueryKinds) -> Write {
    // a row of this same schema's reads back whole
    let row = |row: &ArchivedFilm| rkyv::deserialize::<Film, rkyv::rancor::Error>(row).expect("a row reads back");
    let ArchivedEditDbQueryKinds::Film(query) = query;
    match &**query {
        ArchivedUnsortedQuery::Insert { row: inserted, .. } => Write::Insert(false, row(inserted)),
        ArchivedUnsortedQuery::Delete { key, .. } => Write::Delete(false, key.to_native()),
        ArchivedUnsortedQuery::Conditional(held) => match &held.write {
            ArchivedUnsortedWrite::Insert { row: inserted, .. } => Write::Insert(true, row(inserted)),
            ArchivedUnsortedWrite::Delete { partition_key, .. } => Write::Delete(true, partition_key.to_native()),
            ArchivedUnsortedWrite::Update(_) => Write::Update,
        },
        ArchivedUnsortedQuery::Get(get) => Write::Read(get.partition_keys.iter().map(|key| key.to_native()).collect()),
        _ => Write::Update,
    }
}

/// The frame of an answer to one query of a bundle
///
/// # Arguments
///
/// * `id` - The bundle's id
/// * `index` - The query's place in it
/// * `data` - What came of it
/// * `end` - Whether it is the bundle's last
fn answered(id: Uuid, index: usize, data: ResponseAction<Film>, end: bool) -> Vec<u8> {
    let max = protocol::DEFAULT_MAX_FRAME_BYTES;
    // a write that lands is answered with a token
    let landed = matches!(data, ResponseAction::Insert(_) | ResponseAction::Update(_) | ResponseAction::Delete(_));
    let minted = if landed { token().encode().to_vec() } else { Vec::new() };
    // the header, the id, the token if one was minted, then the answer
    let answer = EditDbResponseKinds::Film(Response { id, index, data, end });
    let payload = RkyvSupport::serialize(&answer).expect("an answer archives");
    let flags = if minted.is_empty() { Flags::NONE } else { Flags::SESSION_TOKEN };
    let header = Header::new(MessageType::Response, flags, 16 + minted.len() + payload.len(), max).expect("an answer's header");
    [&header.encode()[..], id.as_bytes(), &minted, &payload].concat()
}

/// How much a stub node takes at once, and what it was given
pub struct Load {
    /// How long it takes to answer a bundle of inserts
    pub takes: Mutex<Duration>,
    /// How many rows it has room for, those of a bundle past it each failing
    pub room: AtomicUsize,
    /// What they are answered
    pub fails: Mutex<ErrorCode>,
    /// How many rows it was sent and has not answered
    pub waiting: AtomicUsize,
    /// How many of those there were as each bundle came, that bundle's among them, and whether it was put
    pub came: Mutex<Vec<(usize, bool)>>,
}

impl Default for Load {
    /// The load of a node that answers at once and has room for anything
    fn default() -> Self {
        Load {
            takes: Mutex::default(),
            room: AtomicUsize::new(usize::MAX),
            fails: Mutex::new(ErrorCode::Shedding),
            waiting: AtomicUsize::default(),
            came: Mutex::default(),
        }
    }
}

/// A stub node: the rows a read of each finds, and what it was asked
#[derive(Clone)]
pub struct Node {
    /// The rows as a read finds them, which an insert adds to and a delete takes from
    pub rows: Arc<Mutex<Vec<Film>>>,
    /// Whether it answers what it is asked
    pub answers: bool,
    /// What it was asked
    pub asked: Arc<Mutex<Asked>>,
    /// The films whose next insert fails, each with the error it is answered, and it is not put
    pub fails: Arc<Mutex<HashMap<u64, ErrorCode>>>,
    /// What each bundle of inserts takes one of before any of it is put, as many as there can be unless a test holds them back
    pub gate: Arc<Semaphore>,
    /// What each get of the query box takes one of before it is answered, as many as there can be unless a test holds them back
    pub reads_gate: Arc<Semaphore>,
    /// Whether it refuses each get of the query box
    pub refuses_gets: Arc<AtomicBool>,
    /// How much it takes at once
    pub load: Arc<Load>,
}

impl Node {
    /// Put a film as a node would, handing back its answer
    ///
    /// # Arguments
    ///
    /// * `held` - Whether it is held to no row having its key
    /// * `row` - The film
    fn insert(&self, held: bool, row: Film) -> ResponseAction<Film> {
        self.asked.lock().unwrap().inserts.push((held, row.clone()));
        if let Some(code) = self.fails.lock().unwrap().remove(&row.id) {
            return ResponseAction::Error(ResponseError::new(code, "as the test said"));
        }
        let mut rows = self.rows.lock().unwrap();
        if held && rows.iter().any(|other| other.id == row.id) {
            return ResponseAction::Refused(ConditionRefusal::RowExists);
        }
        rows.retain(|other| other.id != row.id);
        rows.push(row);
        ResponseAction::Insert(true)
    }

    /// Answer a bundle of inserts, beside whatever else came on its connection
    ///
    /// # Arguments
    ///
    /// * `id` - The bundle's id
    /// * `inserts` - Whether each is held to no row having its key, and its row
    /// * `writing` - The connection it came on
    async fn put(self, id: Uuid, inserts: Vec<(bool, Film)>, writing: Arc<tokio::sync::Mutex<OwnedWriteHalf>>) {
        let count = inserts.len();
        let waiting = self.load.waiting.fetch_add(count, Ordering::SeqCst) + count;
        let taken = waiting <= self.load.room.load(Ordering::SeqCst);
        self.load.came.lock().unwrap().push((waiting, taken));
        let (takes, fails) = (*self.load.takes.lock().unwrap(), *self.load.fails.lock().unwrap());
        tokio::time::sleep(takes).await;
        self.gate.acquire().await.expect("the gate is never closed").forget();
        let mut frames = Vec::new();
        for (index, (held, row)) in inserts.into_iter().enumerate() {
            let data = match taken {
                true => self.insert(held, row),
                false => ResponseAction::Error(ResponseError::new(fails, "it has no room")),
            };
            frames.extend(answered(id, index, data, index + 1 == count));
        }
        self.load.waiting.fetch_sub(count, Ordering::SeqCst);
        if self.answers {
            // a client that is gone has nobody to tell
            let _ = writing.lock().await.write_all(&frames).await;
        }
    }

    /// Accept one connection's handshake, then answer each query it sends
    ///
    /// An update or a delete of a row titled `Stale` is refused, and so is an insert held to no row having a key that
    /// one has. Any other write lands. A read is told by its options.
    ///
    /// # Arguments
    ///
    /// * `sock` - The connection a client opened
    pub async fn serve(self, mut sock: TcpStream) -> std::io::Result<()> {
        let max = protocol::DEFAULT_MAX_FRAME_BYTES;
        // read the client's hello and grant it reads at a level
        let mut hello = [0u8; handshake::HANDSHAKE_FRAME_LEN];
        sock.read_exact(&mut hello).await?;
        let ack = HelloAck {
            schema_fingerprint: EditDbClient::SCHEMA_FINGERPRINT,
            max_frame_bytes: max,
            reason: RefusalReason::Accepted,
            mechanism: None,
            caps: CLIENT_CAP_READ_OPTIONS,
            max_body_log2: 0,
        };
        sock.write_all(&ack.frame(max).expect("an ack frame")).await?;
        // a bundle of inserts that is held back holds up no other, so each is answered by a task of its own
        let (mut sock, writing) = sock.into_split();
        let writing = Arc::new(tokio::sync::Mutex::new(writing));
        let mut head = [0u8; protocol::HEADER_LEN];
        loop {
            sock.read_exact(&mut head).await?;
            let header = Header::decode(&head, max).expect("a frame's header");
            let mut body = vec![0u8; header.body_len()];
            sock.read_exact(&mut body).await?;
            if header.kind != MessageType::Queries {
                continue;
            }
            // take the options off the front of the body, where it has any
            let options = header.flags.contains(Flags::READ_OPTIONS).then(|| {
                let fixed = body[..READ_OPTIONS_HEAD_LEN].try_into().expect("the head of the options");
                let (_, tokens) = ReadOptions::decode_head(fixed).expect("the options' head");
                let rest = body.split_off(READ_OPTIONS_HEAD_LEN + tokens);
                ReadOptions::decode(&std::mem::replace(&mut body, rest)).expect("the options")
            });
            // the bundle's id is what its answer goes under
            let mut aligned: rkyv::util::AlignedVec = rkyv::util::AlignedVec::new();
            aligned.extend_from_slice(&body);
            // safe because a client of this same schema wrote it
            let bundle = unsafe { rkyv::access_unchecked::<ArchivedQueries<EditDbClient>>(&aligned) };
            let id = bundle.id;
            let holds = |bytes: &[u8]| body.windows(bytes.len()).any(|window| window == bytes);
            // a bundle of inserts is of any length, and each is answered by its place in it
            let inserts: Option<Vec<_>> = bundle
                .queries
                .iter()
                .map(|query| match asked_for(query) {
                    Write::Insert(held, row) if options.is_none() => Some((held, row)),
                    _ => None,
                })
                .collect();
            let first = options.is_some().then_some(Write::Update).unwrap_or_else(|| asked_for(&bundle.queries[0]));
            if let Some(inserts) = inserts {
                self.asked.lock().unwrap().bundles.push(inserts.iter().map(|(_, row)| row.id).collect());
                tokio::spawn(self.clone().put(id, inserts, writing.clone()));
                continue;
            }
            // a get counts as asked while it is held back
            if matches!(first, Write::Read(_)) {
                // whether it is held is asked by taking one, since a test may hold them back between a look and a take
                let taken = self.reads_gate.try_acquire().map(tokio::sync::SemaphorePermit::forget);
                if taken.is_err() {
                    self.asked.lock().unwrap().waiting += 1;
                    self.reads_gate.acquire().await.expect("the gate is never closed").forget();
                }
            }
            // what it was asked is kept, and neither lock is held over what is waited for below
            let data = {
                let mut asked = self.asked.lock().unwrap();
                let mut rows = self.rows.lock().unwrap();
                match options {
                    Some(options) => {
                        // a read names its row by its key's hash
                        let row = rows.iter().find(|row| holds(&row.get_partition_key().to_le_bytes())).cloned();
                        asked.reads.push(options);
                        ResponseAction::Get(row.map(|row| GetRows::single(7, vec![row])))
                    }
                    None => match first {
                        Write::Insert(..) => unreachable!("a bundle of inserts was answered above"),
                        Write::Delete(held, key) => {
                            asked.deletes.push((held, key));
                            if holds(b"Stale") {
                                ResponseAction::Refused(ConditionRefusal::RowMismatch)
                            } else {
                                rows.retain(|row| row.get_partition_key() != key);
                                ResponseAction::Delete(true)
                            }
                        }
                        Write::Read(_) if self.refuses_gets.load(Ordering::SeqCst) => {
                            asked.gets.push(0);
                            ResponseAction::Error(ResponseError::new(ErrorCode::Shedding, "as the test said"))
                        }
                        Write::Read(keys) => {
                            // a bundle counts once, by its first key
                            asked.gets.push(keys[0]);
                            let found: Vec<Film> =
                                keys.iter().filter_map(|key| rows.iter().find(|row| row.get_partition_key() == *key)).cloned().collect();
                            ResponseAction::Get((!found.is_empty()).then(|| GetRows::single(7, found)))
                        }
                        Write::Update => {
                            let stale = holds(b"Stale");
                            asked.updates.push(body);
                            if stale {
                                ResponseAction::Refused(ConditionRefusal::RowMismatch)
                            } else {
                                ResponseAction::Update(true)
                            }
                        }
                    },
                }
            };
            if self.answers {
                writing.lock().await.write_all(&answered(id, 0, data, true)).await?;
            }
        }
    }
}

/// A UI over rows of films, and the stub node it is of
pub struct Session {
    /// The UI
    pub app: App<EditDbClient>,
    /// What it is drawn on
    pub terminal: Terminal<TestBackend>,
    /// The client, for a UI opened another way
    pub shoal: Arc<Shoal<EditDbClient>>,
    /// The node
    pub node: Node,
    /// The node's address, for a client in another process
    pub addr: String,
}

impl Session {
    /// Open a UI on some films, the keys on its rows
    ///
    /// # Arguments
    ///
    /// * `films` - The films it shows
    /// * `reads` - The films a read finds
    /// * `answers` - Whether the node answers
    pub async fn over(films: &[Film], reads: Vec<Film>, answers: bool) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").await.expect("failed to bind a listener");
        let addr = listener.local_addr().expect("a bound listener has an address").to_string();
        let node = Node { rows: Arc::new(Mutex::new(reads)), answers, asked: Arc::default(), fails: Arc::default(), gate: Arc::new(Semaphore::new(Semaphore::MAX_PERMITS)), reads_gate: Arc::new(Semaphore::new(Semaphore::MAX_PERMITS)), refuses_gets: Arc::default(), load: Arc::default() };
        // take every connection the client's pool opens
        let serving = node.clone();
        tokio::spawn(async move {
            while let Ok((sock, _)) = listener.accept().await {
                tokio::spawn(serving.clone().serve(sock));
            }
        });
        let shoal = Arc::new(Shoal::<EditDbClient>::new(&addr).await.expect("failed to connect"));
        let mut app = App::new(shoal.clone());
        // the rows as an answer to a get gives them
        let got = EditDbResponseKinds::Film(Response {
            id: Uuid::nil(),
            index: 0,
            data: ResponseAction::Get(Some(GetRows::single(7, films.to_vec()))),
            end: true,
        });
        let bytes = RkyvSupport::serialize(&got).expect("an answer archives");
        let archived = <EditDbResponseKinds as RkyvSupport>::access(&bytes).expect("an answer reads back");
        let (headers, rows) = EditDbClient::format_response(archived).expect("a get has rows");
        app.tabs.tabs[0].show_rows("Film", &headers, rows);
        app.tabs.tabs[0].completion.close();
        app.query_focused = false;
        let terminal = Terminal::new(TestBackend::new(170, 40)).expect("a terminal in memory");
        Session { app, terminal, shoal, node, addr }
    }

    /// Press a key
    ///
    /// # Arguments
    ///
    /// * `code` - The key
    pub fn press(&mut self, code: KeyCode) {
        self.app.handle_event(Event::Key(KeyEvent::new(code, KeyModifiers::NONE)));
    }

    /// Press a character with control held
    ///
    /// # Arguments
    ///
    /// * `c` - The character
    pub fn control(&mut self, c: char) {
        self.app.handle_event(Event::Key(KeyEvent::new(KeyCode::Char(c), KeyModifiers::CONTROL)));
    }

    /// Open the UI again with other settings or keys, over the same rows
    ///
    /// # Arguments
    ///
    /// * `app` - The UI as it is opened
    pub fn reopen(&mut self, app: App<EditDbClient>) {
        // the new one takes the rows and the place of the old
        let mut old = std::mem::replace(&mut self.app, app);
        self.app.tabs.tabs[0].grid = old.tabs.tabs[0].grid.take();
        self.app.tabs.tabs[0].completion.close();
        self.app.query_focused = false;
    }

    /// Put the cursor on a cell
    ///
    /// # Arguments
    ///
    /// * `row` - The row's number, from one
    /// * `column` - The column's place
    pub fn go(&mut self, row: u64, column: usize) {
        // to the first cell, then to the one meant
        for _ in 0..10 {
            self.press(KeyCode::Up);
            self.press(KeyCode::Left);
        }
        (1..row).for_each(|_| self.press(KeyCode::Down));
        (0..column).for_each(|_| self.press(KeyCode::Right));
        assert_eq!(self.grid().cursor(), (row, column));
    }

    /// The first tab's rows
    pub fn grid(&self) -> &shoalctl::components::Grid {
        self.app.tabs.tabs[0].grid.as_ref().expect("the tab shows rows")
    }

    /// Type in place of what the cell already open holds
    ///
    /// # Arguments
    ///
    /// * `text` - What to type
    pub fn type_in_place(&mut self, text: &str) {
        self.press(KeyCode::End);
        (0..40).for_each(|_| self.press(KeyCode::Backspace));
        text.chars().for_each(|c| self.press(KeyCode::Char(c)));
    }

    /// Open a cell and type in place of what it holds, staging nothing yet
    ///
    /// # Arguments
    ///
    /// * `row` - The row's number, from one
    /// * `column` - The column's place
    /// * `text` - What to type
    pub fn type_in(&mut self, row: u64, column: usize, text: &str) {
        self.go(row, column);
        self.press(KeyCode::Char('i'));
        assert!(self.app.tabs.tabs[0].editing(), "{}", self.drawn());
        self.type_in_place(text);
    }

    /// Edit a cell, staging what is typed
    ///
    /// # Arguments
    ///
    /// * `row` - The row's number, from one
    /// * `column` - The column's place
    /// * `text` - What to type
    pub fn edit(&mut self, row: u64, column: usize, text: &str) {
        self.type_in(row, column, text);
        self.press(KeyCode::Enter);
        assert!(!self.app.tabs.tabs[0].editing(), "'{text}' was not staged: {}", self.drawn());
    }

    /// The statements the staged edits make
    pub fn updates(&self) -> Vec<String> {
        self.grid().edits.updates().iter().map(|(_, update)| update.to_string()).collect()
    }

    /// Draw the UI, and hand back its screen, a line a row
    pub fn drawn(&mut self) -> String {
        self.terminal.draw(|frame| self.app.render(frame)).expect("failed to draw");
        let buffer = self.terminal.backend().buffer();
        (0..buffer.area.height)
            .map(|y| (0..buffer.area.width).map(|x| buffer[(x, y)].symbol()).collect::<String>() + "\n")
            .collect()
    }

    /// Run the UI until its edits have all been answered, and hand back what it then shows
    pub async fn settled(&mut self) -> String {
        tokio::time::timeout(PATIENCE, async {
            while self.grid().edits.sending().is_some() {
                self.app.step(&mut self.terminal).await.expect("failed to draw");
            }
        })
        .await
        .expect("the edits were never answered");
        self.drawn()
    }

    /// How many updates the node was sent
    pub fn sent(&self) -> usize {
        self.node.asked.lock().unwrap().updates.len()
    }
}
