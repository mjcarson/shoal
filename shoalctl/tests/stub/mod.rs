//! A UI browsing a bucket on a stub node that answers object operations and keeps each it was sent
//!
//! What a preview, a download or an upload asks for is read off the wire, and a read or a write can be held back for as long as
//! a test likes. What is written is kept, so a test reads back what an upload left.

// each of the tests that share this uses a part of it
#![allow(dead_code)]

use crossterm::event::{Event, KeyCode, KeyEvent, KeyModifiers};
use deepsize2::DeepSizeOf;
use ratatui::Terminal;
use ratatui::backend::TestBackend;
use rkyv::{Archive, Deserialize, Serialize};
use shoal::ShoalUnsortedTable;
use shoal::client::{ListedObject, Shoal};
use shoal::shared::checksum::{self, crc64};
use shoal::shared::identity::ClusterId;
use shoal::shared::objects::{Attributes, object_id};
use shoal::shared::protocol::admin::{self, TopologyFrame};
use shoal::shared::protocol::handshake::{self, HelloAck, RefusalReason};
use shoal::shared::protocol::object::{CLIENT_CAP_OBJECTS, ObjectAnswer, ObjectOp, ObjectOpKind, ObjectOutcome};
use shoal::shared::protocol::stream::{self, CLIENT_CAP_STREAMS};
use shoal::shared::protocol::{self, Flags, Header, MessageType};
use shoal::traits::QuerySupport;
use shoalctl::app::App;
use shoalctl::components::{ListingState, ScanRead};
use shoalctl::guard::Access;
use shoalctl::keymap::{Keymap, KeysConfig, Preset};
use shoalctl::settings::Settings;
use std::collections::HashMap;
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use uuid::Uuid;

/// A table, which a schema needs one of
#[derive(Debug, Archive, Serialize, Deserialize, Clone, ShoalUnsortedTable, PartialEq, DeepSizeOf)]
#[rkyv(derive(Debug))]
#[shoal_table(db = "PreviewDb")]
pub struct Film {
    /// The partition key for this film
    #[shoal(partition)]
    pub id: u64,
    /// The title of this film
    #[shoal(filter)]
    pub title: String,
}

/// Names the bucket the films' posters are in
pub struct Posters;

/// The schema these tests open the UI for
#[shoal::db(client)]
pub struct PreviewDb {
    /// The films
    pub film: PersistentUnsortedTable<Film, FileSystem>,
    /// Their posters
    pub posters: Bucket<Posters>,
}

/// How long anything that should happen is waited for
pub const PATIENCE: Duration = Duration::from_secs(10);

/// The most bytes a data frame of the stub node carries
pub const FRAME: usize = 16 << 10;

/// The most bytes of an object that a node keeps in its row, unless its pool says otherwise
const IN_A_ROW: u64 = 16 << 10;

/// An object the stub node holds
#[derive(Debug, Clone, Default)]
pub struct Held {
    /// Its first bytes, every one after them being zero
    pub bytes: Vec<u8>,
    /// How long it is
    pub size: u64,
    /// Moved by every change to it
    pub version: u64,
    /// What it says about itself
    pub attributes: Attributes,
    /// What its `stat` says its checksum is, if that is not its bytes'
    pub checksum: Option<u64>,
    /// Its id, or 0 for one no put here made
    pub object: u128,
}

impl Held {
    /// An object of these bytes alone
    ///
    /// # Arguments
    ///
    /// * `content_type` - What it says they are
    /// * `bytes` - The bytes
    pub fn of(content_type: &str, bytes: &[u8]) -> Self {
        let attributes = Attributes { content_type: content_type.to_owned(), ..Attributes::default() };
        Held { bytes: bytes.to_vec(), size: bytes.len() as u64, version: 1, attributes, checksum: None, object: 0 }
    }

    /// The checksum a `stat` of it answers
    pub fn checksum(&self) -> u64 {
        self.checksum.unwrap_or_else(|| {
            // the zeros after its first bytes need no pass over any of them
            let zeros = self.size.saturating_sub(self.bytes.len() as u64);
            checksum::combine(crc64(&self.bytes), checksum::zeros(zeros), zeros)
        })
    }
}

/// What a stub node holds, and what it was sent
#[derive(Debug, Default)]
pub struct Node {
    /// Its objects, by their paths
    pub objects: HashMap<String, Held>,
    /// What each read is refused with, if it is
    pub refuses: Option<ObjectOutcome>,
    /// Whether it answers nothing
    pub silent: bool,
    /// Whether each `stat` is of a version later than the read beside it
    pub changing: bool,
    /// The first byte no read may go past until this is moved, if there is one
    pub holds_from: Option<u64>,
    /// How many writes are done before the rest are held back until this is moved, if any are
    pub holds_writes: Option<usize>,
    /// How many writes it has done
    pub written: usize,
    /// What each write is refused with, if it is
    pub refuses_writes: Option<ObjectOutcome>,
    /// The paths each write of is refused, and what with
    pub refuses_paths: HashMap<String, ObjectOutcome>,
    /// How many writes it was sent and has not answered
    pub writing: usize,
    /// The most of those there were at once
    pub most_writing: usize,
    /// Every operation it was sent: what it was, and where a read started and how much it asked for
    pub asked: Vec<(ObjectOpKind, String, u64, u64)>,
}

impl Node {
    /// Do a write, and hand back the frame it is answered with
    ///
    /// # Arguments
    ///
    /// * `op` - The operation
    /// * `body` - The bytes that came with it
    fn write(&mut self, op: &ObjectOp, body: &[u8]) -> Vec<u8> {
        let max = protocol::DEFAULT_MAX_FRAME_BYTES;
        self.written += 1;
        let refuse = |outcome, why: &str| {
            ObjectAnswer::refused(op.id, op.kind, outcome, why.to_owned()).encode(max).expect("a refusal's frame")
        };
        if let Some(outcome) = self.refuses_writes.or_else(|| self.refuses_paths.get(&op.path).copied()) {
            return refuse(outcome, "it takes no write");
        }
        assert_eq!(crc64(body), op.checksum, "the bytes are not those the head named");
        let (mut offset, mut removed) = (0, None);
        match op.kind {
            ObjectOpKind::Put => {
                let attributes = op.attributes.clone().unwrap_or_default();
                let held = Held { attributes, object: object_id(&op.id, &op.path), ..Held::of("", body) };
                self.objects.insert(op.path.clone(), held);
            }
            ObjectOpKind::Append => {
                let Some(held) = self.objects.get_mut(&op.path) else {
                    return refuse(ObjectOutcome::NotFound, "no object is there");
                };
                offset = held.size;
                held.bytes.extend_from_slice(body);
                held.size += body.len() as u64;
                held.version += 1;
            }
            // a delete of nothing is done too, and says that nothing was there
            kind => {
                assert_eq!(kind, ObjectOpKind::Delete, "no other write is sent");
                removed = self.objects.remove(&op.path);
            }
        }
        // a delete is answered with what it removed
        let held = match removed {
            Some(held) => Held { object: if held.object == 0 { 7 } else { held.object }, ..held },
            None => self.objects.get(&op.path).cloned().unwrap_or_default(),
        };
        let answer = ObjectAnswer {
            id: op.id,
            outcome: ObjectOutcome::Done,
            kind: op.kind,
            object: held.object,
            content_version: held.version,
            size: held.size,
            offset,
            length: body.len() as u64,
            checksum: op.checksum,
            created_ms: 1_000,
            modified_ms: 61_000,
            message: String::new(),
            attributes: None,
        };
        answer.encode(max).expect("an answer's frame")
    }

    /// The frames an operation is answered with, if it is
    ///
    /// # Arguments
    ///
    /// * `op` - The operation
    /// * `body` - The bytes that came with it
    pub fn answer(&mut self, op: &ObjectOp, body: &[u8]) -> Vec<u8> {
        if self.silent {
            return Vec::new();
        }
        if op.kind.writes() {
            return self.write(op, body);
        }
        let max = protocol::DEFAULT_MAX_FRAME_BYTES;
        let Some(held) = self.objects.get(&op.path).filter(|_| self.refuses.is_none()) else {
            let outcome = self.refuses.unwrap_or(ObjectOutcome::NotFound);
            let refused = ObjectAnswer::refused(op.id, op.kind, outcome, format!("no object is at {}", op.path));
            return refused.encode(max).expect("a refusal's frame");
        };
        // a read's range, cut to the object's end
        let bytes: Vec<u8> = match op.kind {
            ObjectOpKind::Read => (op.offset.min(held.size)..op.offset.saturating_add(op.length).min(held.size))
                .map(|at| held.bytes.get(at as usize).copied().unwrap_or(0))
                .collect(),
            _ => Vec::new(),
        };
        let stat = op.kind == ObjectOpKind::Stat;
        let answer = ObjectAnswer {
            id: op.id,
            outcome: ObjectOutcome::Done,
            kind: op.kind,
            object: if held.object == 0 { 7 } else { held.object },
            content_version: held.version + u64::from(self.changing && stat),
            size: held.size,
            offset: op.offset,
            length: bytes.len() as u64,
            // a node knows the checksum of what it keeps in a row, and says 0 of what is on its devices
            checksum: match stat {
                true if held.checksum.is_none() && held.size > IN_A_ROW => 0,
                true => held.checksum(),
                false => crc64(&bytes),
            },
            created_ms: 1_000,
            modified_ms: 61_000,
            message: String::new(),
            attributes: stat.then(|| held.attributes.clone()),
        };
        // the head, then the bytes in data frames
        let mut frames = answer.encode(max).expect("an answer's frame");
        for (at, piece) in bytes.chunks(FRAME).enumerate() {
            let offset = at * FRAME;
            let last = offset + piece.len() == bytes.len();
            let preamble = stream::data_preamble(&op.id, offset as u64, piece.len(), last, max);
            frames.extend_from_slice(&preamble.expect("a data frame's head"));
            frames.extend_from_slice(piece);
        }
        frames
    }
}

/// The frame a standalone node answers a topology's subscription with
pub fn standalone() -> Vec<u8> {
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

/// Answer an operation once it may be
///
/// # Arguments
///
/// * `op` - The operation
/// * `body` - The bytes that came with it
/// * `node` - What the node holds
/// * `writing` - The connection it came on
async fn settle(
    op: ObjectOp,
    body: Vec<u8>,
    node: Arc<Mutex<Node>>,
    writing: Arc<tokio::sync::Mutex<tokio::net::tcp::OwnedWriteHalf>>,
) {
    let held = |node: &Node| match op.kind {
        ObjectOpKind::Read => node.holds_from.is_some_and(|from| op.offset >= from),
        kind => kind.writes() && node.holds_writes.is_some_and(|after| node.written >= after),
    };
    let answer = loop {
        // it is done under the lock it was let through under, so no two go on one's leave
        {
            let mut node = node.lock().unwrap();
            if !held(&node) {
                node.writing -= usize::from(op.kind.writes());
                break node.answer(&op, &body);
            }
        }
        tokio::time::sleep(Duration::from_millis(5)).await;
    };
    // a client that is gone has nobody to tell
    let _ = writing.lock().await.write_all(&answer).await;
}

/// Accept one connection's handshake, then answer each object operation sent on it
///
/// # Arguments
///
/// * `sock` - The connection a client opened
/// * `node` - What the node holds
pub async fn serve(mut sock: TcpStream, node: Arc<Mutex<Node>>) -> std::io::Result<()> {
    // read the client's hello and grant it what an object operation takes
    let mut hello = [0u8; handshake::HANDSHAKE_FRAME_LEN];
    sock.read_exact(&mut hello).await?;
    let max = protocol::DEFAULT_MAX_FRAME_BYTES;
    let ack = HelloAck {
        schema_fingerprint: PreviewDbClient::SCHEMA_FINGERPRINT,
        max_frame_bytes: max,
        reason: RefusalReason::Accepted,
        mechanism: None,
        caps: CLIENT_CAP_STREAMS | CLIENT_CAP_OBJECTS,
        max_body_log2: 26,
    };
    sock.write_all(&ack.frame(max).expect("an ack frame")).await?;
    // an answer held back holds up no other, so each is written by a task of its own
    let (mut sock, writing) = sock.into_split();
    let writing = Arc::new(tokio::sync::Mutex::new(writing));
    let mut head = [0u8; protocol::HEADER_LEN];
    // the writes whose bytes have yet to all come
    let mut coming: HashMap<Uuid, (ObjectOp, Vec<u8>)> = HashMap::new();
    loop {
        sock.read_exact(&mut head).await?;
        let header = Header::decode(&head, max).expect("a frame's header");
        let mut body = vec![0u8; header.body_len()];
        sock.read_exact(&mut body).await?;
        match header.kind {
            MessageType::Topology => writing.lock().await.write_all(&standalone()).await?,
            MessageType::ObjectOp => {
                let op = ObjectOp::decode(&header, &body).expect("an operation");
                node.lock().unwrap().asked.push((op.kind, op.path.clone(), op.offset, op.length));
                if op.kind.writes() {
                    let mut node = node.lock().unwrap();
                    node.writing += 1;
                    node.most_writing = node.most_writing.max(node.writing);
                }
                match op.streams() {
                    true => drop(coming.insert(op.id, (op, Vec::new()))),
                    false => drop(tokio::spawn(settle(op, Vec::new(), node.clone(), writing.clone()))),
                }
            }
            MessageType::Data => {
                let (head, bytes) = body.split_at(stream::DATA_HEAD_LEN);
                let (id, offset) = stream::decode_data_head(head.try_into().expect("a data frame's head"));
                let (_, held) = coming.get_mut(&id).expect("a write it is of");
                assert_eq!(offset, held.len() as u64, "its bytes come in order");
                held.extend_from_slice(bytes);
                if header.flags.contains(Flags::LAST) {
                    let (op, held) = coming.remove(&id).expect("the write");
                    tokio::spawn(settle(op, held, node.clone(), writing.clone()));
                }
            }
            // a listing is posted by the tests, and its scan answered by nobody
            _ => {}
        }
    }
}

/// A UI browsing a bucket on a stub node
pub struct Screen {
    /// The UI
    pub app: App<PreviewDbClient>,
    /// What it is drawn on
    pub terminal: Terminal<TestBackend>,
    /// The node
    pub node: Arc<Mutex<Node>>,
}

impl Screen {
    /// Browse a bucket of these objects, its listing ended
    ///
    /// # Arguments
    ///
    /// * `preset` - The keys it is driven by
    /// * `size` - The columns and lines of the screen
    /// * `objects` - The objects, by their paths
    pub async fn browsing(preset: Preset, size: (u16, u16), objects: Vec<(&str, Held)>) -> Self {
        Self::browsing_as(Access::default(), preset, size, objects).await
    }

    /// The same, in a session that may write or not
    ///
    /// # Arguments
    ///
    /// * `access` - Whether it may
    /// * `preset` - The keys it is driven by
    /// * `size` - The columns and lines of the screen
    /// * `objects` - The objects, by their paths
    pub async fn browsing_as(
        access: Access,
        preset: Preset,
        size: (u16, u16),
        objects: Vec<(&str, Held)>,
    ) -> Self {
        // listen on whatever port the kernel hands out
        let listener = TcpListener::bind("127.0.0.1:0").await.expect("failed to bind a listener");
        let addr = listener.local_addr().expect("a bound listener has an address").to_string();
        let listed = objects
            .iter()
            .map(|(path, held)| ListedObject {
                path: (*path).to_owned(),
                object: 7,
                content_version: held.version,
                size: held.size,
                created_ms: 1_000,
                modified_ms: 61_000,
                content_type: held.attributes.content_type.clone(),
            })
            .collect();
        let objects = objects.into_iter().map(|(path, held)| (path.to_owned(), held)).collect();
        let node = Arc::new(Mutex::new(Node { objects, ..Node::default() }));
        let serving = node.clone();
        tokio::spawn(async move {
            while let Ok((sock, _)) = listener.accept().await {
                tokio::spawn(serve(sock, serving.clone()));
            }
        });
        let shoal = Shoal::<PreviewDbClient>::new(&addr).await.expect("failed to connect");
        let keymap = Keymap::new(&KeysConfig { preset: Some(preset), ..KeysConfig::default() }).expect("a preset");
        let app = App::with_settings(Arc::new(shoal), Settings { keymap, access, ..Settings::default() });
        let terminal = Terminal::new(TestBackend::new(size.0, size.1)).expect("a terminal in memory");
        let mut screen = Screen { app, terminal, node };
        // the listing is posted as its task posts it
        screen.app.query_focused = true;
        screen.keys("LIST Posters");
        screen.app.tabs.tabs[0].completion.close();
        screen.press(KeyCode::Enter);
        screen.app.query_focused = false;
        let (id, alive) = (screen.app.tabs.tabs[0].id, screen.app.tabs.tabs[0].scan.alive.clone());
        screen.app.handle_bucket_page(id, &alive, Ok(listed), ScanRead::default(), ListingState::Done);
        // and that task ended before it runs, since this node grants no listing
        let listing = screen.app.tabs.tabs[0].scan.task.take().expect("the listing's task");
        listing.abort();
        screen
    }

    /// Press a key
    ///
    /// # Arguments
    ///
    /// * `code` - The key
    pub fn press(&mut self, code: KeyCode) {
        self.app.handle_event(Event::Key(KeyEvent::new(code, KeyModifiers::NONE)));
    }

    /// Press the key of each character in turn
    ///
    /// # Arguments
    ///
    /// * `keys` - The characters
    pub fn keys(&mut self, keys: &str) {
        keys.chars().for_each(|key| self.press(KeyCode::Char(key)));
    }

    /// Handle what is posted until the object is waited for no more
    pub async fn answered(&mut self) {
        let answered = async {
            while self.app.tabs.tabs[0].elapsed().is_some() {
                self.app.step(&mut self.terminal).await.expect("failed to draw");
            }
        };
        tokio::time::timeout(PATIENCE, answered).await.expect("the node never answered");
    }

    /// Wait until the node was sent this many operations in all
    ///
    /// # Arguments
    ///
    /// * `count` - How many
    pub async fn asked(&self, count: usize) {
        let sent = async {
            while self.node.lock().unwrap().asked.len() < count {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        };
        tokio::time::timeout(PATIENCE, sent).await.expect("the node was never asked");
    }

    /// Handle what is posted until the node was sent this many operations in all
    ///
    /// # Arguments
    ///
    /// * `count` - How many
    pub async fn asked_while_stepping(&mut self, count: usize) {
        let sent = async {
            while self.node.lock().unwrap().asked.len() < count {
                self.app.step(&mut self.terminal).await.expect("failed to draw");
                // the task that asks runs on this thread too
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        };
        tokio::time::timeout(PATIENCE, sent).await.expect("the node was never asked");
    }

    /// Open what the cursor is on, and wait for it
    pub async fn open(&mut self) {
        self.press(KeyCode::Enter);
        self.answered().await;
    }

    /// Draw the UI, and hand back its lines
    pub fn drawn(&mut self) -> Vec<String> {
        self.terminal.draw(|frame| self.app.render(frame)).expect("failed to draw");
        let buffer = self.terminal.backend().buffer();
        (0..buffer.area.height)
            .map(|y| (0..buffer.area.width).map(|x| buffer[(x, y)].symbol()).collect())
            .collect()
    }

    /// Draw the UI, and hand back the lines of the object beside the tree, without its border
    pub fn object(&mut self) -> Vec<String> {
        let lines = self.drawn();
        let half = usize::from(self.terminal.backend().buffer().area.width) / 2;
        let inner = |line: &String| line.chars().skip(half + 1).collect::<String>();
        let lines: Vec<String> = lines.iter().map(inner).collect();
        // from its border's top, the title in it, to its foot
        let top = lines.iter().position(|line| line.ends_with('┐') && !line.starts_with('─')).expect("no object is open");
        let foot = lines.iter().rposition(|line| line.ends_with('┘')).expect("its border has no foot");
        lines[top..foot].iter().map(|line| line.trim_end_matches(['│', '┐', '─']).trim_end().to_owned()).collect()
    }

    /// What was asked of the node: each operation, where a read started and how much it asked for
    pub fn requests(&self) -> Vec<(ObjectOpKind, u64, u64)> {
        // the two of an opening go out at once, so they are put in one order
        let mut asked: Vec<_> =
            self.node.lock().unwrap().asked.iter().map(|(kind, _, from, length)| (*kind, *from, *length)).collect();
        asked.sort_by_key(|(kind, from, _)| (*kind != ObjectOpKind::Stat, *from));
        asked
    }
}
