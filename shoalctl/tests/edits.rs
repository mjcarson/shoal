//! Tests for a value edited in its cell: what may be edited, what is refused as it is typed, what the edits send,
//! and what each row's answer leaves behind
//!
//! These run a whole [`App`] over a listener that answers an update and a get as a node would, and keeps what each
//! asked, so what an edit reaches a node as is read off the wire. `examples/tmdb_dataset/tests/shoalctl_edits.rs`
//! runs the same edits against a real one.

use crossterm::event::{Event, KeyCode, KeyEvent, KeyModifiers};
use deepsize2::DeepSizeOf;
use ratatui::Terminal;
use ratatui::backend::TestBackend;
use rkyv::{Archive, Deserialize, Serialize};
use shoal::ShoalUnsortedTable;
use shoal::client::Shoal;
use shoal::shared::identity::{ClusterId, GroupId, TableId};
use shoal::shared::protocol::handshake::{self, HelloAck, RefusalReason};
use shoal::shared::protocol::read::{
    CLIENT_CAP_READ_OPTIONS, READ_OPTIONS_HEAD_LEN, ReadLevel, ReadOptions, SessionToken,
};
use shoal::shared::protocol::{self, Flags, Header, MessageType};
use shoal::shared::queries::{ArchivedQueries, ConditionRefusal};
use shoal::shared::responses::{GetRows, Response, ResponseAction};
use shoal::traits::{PartitionKeySupport, QuerySupport, RkyvSupport};
use shoalctl::app::{App, Mode};
use shoalctl::keymap::{Keymap, KeysConfig, Preset};
use shoalctl::settings::Settings;
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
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
const PATIENCE: Duration = Duration::from_secs(5);

/// How long nothing has to happen for it not to be going to
const QUIET: Duration = Duration::from_millis(300);

/// The columns of a film, by their place
const ID: usize = 0;
/// Its title's
const TITLE: usize = 1;
/// Its overview's
const OVERVIEW: usize = 2;
/// Its score's
const SCORE: usize = 3;
/// Its tagline's
const TAGLINE: usize = 4;
/// Its runtime's
const RUNTIME: usize = 5;

/// A film whose id is told from any other bytes of a frame
///
/// # Arguments
///
/// * `number` - Which film
/// * `title` - Its title
fn film(number: u64, title: &str) -> Film {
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
fn token() -> SessionToken {
    SessionToken { cluster: ClusterId(Uuid::from_u128(9)), table: TableId(3), tablet: 5, group: GroupId(7), index: 41 }
}

/// What a stub node was asked
#[derive(Default)]
struct Asked {
    /// The body of each update
    updates: Vec<Vec<u8>>,
    /// The options each read carried
    reads: Vec<ReadOptions>,
}

/// A stub node: the rows a read of each finds, and what it was asked
#[derive(Clone)]
struct Node {
    /// The rows as a read finds them
    rows: Arc<Vec<Film>>,
    /// Whether it answers what it is asked
    answers: bool,
    /// What it was asked
    asked: Arc<Mutex<Asked>>,
}

impl Node {
    /// Accept one connection's handshake, then answer each query it sends
    ///
    /// An update of a row titled `Stale` is refused, and any other lands. A read is told by its options.
    ///
    /// # Arguments
    ///
    /// * `sock` - The connection a client opened
    async fn serve(self, mut sock: TcpStream) -> std::io::Result<()> {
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
            let id = unsafe { rkyv::access_unchecked::<ArchivedQueries<EditDbClient>>(&aligned) }.id;
            let holds = |bytes: &[u8]| body.windows(bytes.len()).any(|window| window == bytes);
            let (data, minted) = match &options {
                Some(_) => {
                    // a read names its row by its key's hash
                    let row = self.rows.iter().find(|row| holds(&row.get_partition_key().to_le_bytes())).cloned();
                    (ResponseAction::Get(row.map(|row| GetRows::single(7, vec![row]))), None)
                }
                None if holds(b"Stale") => (ResponseAction::Refused(ConditionRefusal::RowMismatch), None),
                None => (ResponseAction::Update(true), Some(token().encode())),
            };
            {
                let mut asked = self.asked.lock().unwrap();
                match options {
                    Some(options) => asked.reads.push(options),
                    None => asked.updates.push(body),
                }
            }
            if !self.answers {
                continue;
            }
            // the header, the id, the token if one was minted, then the answer
            let answer = EditDbResponseKinds::Film(Response { id, index: 0, data, end: true });
            let payload = RkyvSupport::serialize(&answer).expect("an answer archives");
            let minted = minted.map_or(Vec::new(), |token| token.to_vec());
            let flags = if minted.is_empty() { Flags::NONE } else { Flags::SESSION_TOKEN };
            let header = Header::new(MessageType::Response, flags, 16 + minted.len() + payload.len(), max)
                .expect("an answer's header");
            sock.write_all(&[&header.encode()[..], id.as_bytes(), &minted, &payload].concat()).await?;
        }
    }
}

/// A UI over rows of films, and the stub node it is of
struct Session {
    /// The UI
    app: App<EditDbClient>,
    /// What it is drawn on
    terminal: Terminal<TestBackend>,
    /// The client, for a UI opened another way
    shoal: Arc<Shoal<EditDbClient>>,
    /// The node
    node: Node,
}

impl Session {
    /// Open a UI on some films, the keys on its rows
    ///
    /// # Arguments
    ///
    /// * `films` - The films it shows
    /// * `reads` - The films a read finds
    /// * `answers` - Whether the node answers
    async fn over(films: &[Film], reads: Vec<Film>, answers: bool) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").await.expect("failed to bind a listener");
        let addr = listener.local_addr().expect("a bound listener has an address").to_string();
        let node = Node { rows: Arc::new(reads), answers, asked: Arc::default() };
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
        Session { app, terminal, shoal, node }
    }

    /// Press a key
    ///
    /// # Arguments
    ///
    /// * `code` - The key
    fn press(&mut self, code: KeyCode) {
        self.app.handle_event(Event::Key(KeyEvent::new(code, KeyModifiers::NONE)));
    }

    /// Press a character with control held
    ///
    /// # Arguments
    ///
    /// * `c` - The character
    fn control(&mut self, c: char) {
        self.app.handle_event(Event::Key(KeyEvent::new(KeyCode::Char(c), KeyModifiers::CONTROL)));
    }

    /// Open the UI again with other settings or keys, over the same rows
    ///
    /// # Arguments
    ///
    /// * `app` - The UI as it is opened
    fn reopen(&mut self, app: App<EditDbClient>) {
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
    fn go(&mut self, row: u64, column: usize) {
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
    fn grid(&self) -> &shoalctl::components::Grid {
        self.app.tabs.tabs[0].grid.as_ref().expect("the tab shows rows")
    }

    /// Type in place of what the cell already open holds
    ///
    /// # Arguments
    ///
    /// * `text` - What to type
    fn type_in_place(&mut self, text: &str) {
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
    fn type_in(&mut self, row: u64, column: usize, text: &str) {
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
    fn edit(&mut self, row: u64, column: usize, text: &str) {
        self.type_in(row, column, text);
        self.press(KeyCode::Enter);
        assert!(!self.app.tabs.tabs[0].editing(), "'{text}' was not staged: {}", self.drawn());
    }

    /// The statements the staged edits make
    fn updates(&self) -> Vec<String> {
        self.grid().edits.updates().iter().map(|(_, update)| update.to_string()).collect()
    }

    /// Draw the UI, and hand back its screen, a line a row
    fn drawn(&mut self) -> String {
        self.terminal.draw(|frame| self.app.render(frame)).expect("failed to draw");
        let buffer = self.terminal.backend().buffer();
        (0..buffer.area.height)
            .map(|y| (0..buffer.area.width).map(|x| buffer[(x, y)].symbol()).collect::<String>() + "\n")
            .collect()
    }

    /// Run the UI until its edits have all been answered, and hand back what it then shows
    async fn settled(&mut self) -> String {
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
    fn sent(&self) -> usize {
        self.node.asked.lock().unwrap().updates.len()
    }
}

/// A key, a filter and a field with no role are locked, each saying what it is, and the cell is never opened
#[tokio::test]
async fn a_key_cell_is_locked_and_says_its_role() {
    let films = [film(1, "Heat")];
    let mut ui = Session::over(&films, vec![], true).await;
    for (column, says) in [
        (ID, "'id' is locked: it is a partition field of Film"),
        (TITLE, "'title' is locked: role filter in Film"),
        (RUNTIME, "'runtime' is locked: a field with no role in Film"),
    ] {
        ui.go(1, column);
        ui.press(KeyCode::Char('i'));
        let shown = ui.drawn();
        assert!(shown.contains(says), "{shown}");
        assert!(!ui.app.tabs.tabs[0].editing());
    }
    assert!(ui.updates().is_empty());
    // an update field opens, and moving on takes the refusal away
    ui.go(1, SCORE);
    ui.press(KeyCode::Enter);
    let shown = ui.drawn();
    assert!(ui.app.tabs.tabs[0].editing() && shown.contains("editing score, which takes u32"), "{shown}");
    assert!(shown.contains("INSERT"), "{shown}");
    assert_eq!(ui.app.mode, Mode::Normal);
}

/// Rows without their whole key, and rows of no table, cannot be edited and say why
#[tokio::test]
async fn a_row_that_cannot_be_named_is_not_edited() {
    let mut ui = Session::over(&[film(1, "Heat")], vec![], true).await;
    // a projection that left the key out, then a total
    for (table, header, says) in [
        ("Film", "score", "does not show the whole key"),
        ("COUNT(*)", "score", "these are no table's rows"),
    ] {
        ui.app.tabs.tabs[0].show_rows(table, &[header], vec![vec!["7".to_owned()]]);
        ui.press(KeyCode::Char('i'));
        let shown = ui.drawn();
        assert!(shown.contains(says) && !ui.app.tabs.tabs[0].editing(), "{shown}");
    }
    // a filter whose text cannot be read back is never guessed at, since it would hold the row to another value
    ui.app.tabs.tabs[0].show_rows("Film", &["id", "title", "score"], vec![vec![
        "1".to_owned(),
        "Title { text: 1 }".to_owned(),
        "7".to_owned(),
    ]]);
    ui.go(1, 2);
    ui.press(KeyCode::Char('i'));
    let shown = ui.drawn();
    assert!(shown.contains("'title' holds a value that cannot be written as SHQL"), "{shown}");
}

/// Text that is no value of its field says the type it takes as it is typed, and is not staged
#[tokio::test]
async fn a_value_of_the_wrong_type_is_refused_as_it_is_typed() {
    let mut ui = Session::over(&[film(1, "Heat")], vec![], true).await;
    ui.type_in(1, SCORE, "8");
    assert!(ui.drawn().contains("editing score, which takes u32"));
    // the next key makes it no number, and says so before anything is entered
    ui.press(KeyCode::Char('x'));
    let shown = ui.drawn();
    assert!(shown.contains("score takes u32, which '8x' is not"), "{shown}");
    ui.press(KeyCode::Enter);
    assert!(ui.app.tabs.tabs[0].editing() && ui.updates().is_empty());
    // a number its type cannot hold, and no value, are refused by it too
    ui.type_in_place("-1");
    assert!(ui.drawn().contains("score takes u32, which '-1' is not"));
    ui.control('n');
    let shown = ui.drawn();
    assert!(shown.contains("score takes u32, and never null"), "{shown}");
    // and put right it is staged
    ui.type_in_place("8");
    ui.press(KeyCode::Enter);
    assert!(!ui.app.tabs.tabs[0].editing());
    assert_eq!(ui.updates().len(), 1);
}

/// What is typed for a string is that string, and no value is chosen by a key of its own
#[tokio::test]
async fn typed_text_is_the_value() {
    let mut ui = Session::over(&[film(1, "Heat")], vec![], true).await;
    let key = film(1, "").id;
    for (typed, literal) in [("550", "'550'"), ("null", "'null'"), ("it's 'on'", "'it''s ''on'''"), ("", "''")] {
        ui.edit(1, TAGLINE, typed);
        let update = format!("UPDATE Film SET tagline = {literal} WHERE id = {key} IF title = 'Heat'");
        assert_eq!(ui.updates(), [update]);
    }
    // no value, which the field may hold
    ui.go(1, TAGLINE);
    ui.press(KeyCode::Char('i'));
    ui.control('n');
    assert_eq!(ui.updates(), [format!("UPDATE Film SET tagline = null WHERE id = {key} IF title = 'Heat'")]);
    assert!(ui.drawn().contains("NULL"));
    // what it showed to begin with is no edit at all, quotes and all
    ui.edit(1, TAGLINE, "It's \"on\"");
    assert!(ui.updates().is_empty() && ui.grid().edits.is_empty());
    // nor is a cell opened and left, or one whose text is dropped
    ui.go(1, TAGLINE);
    ui.press(KeyCode::Char('i'));
    ui.press(KeyCode::Enter);
    ui.type_in(1, TAGLINE, "dropped");
    ui.press(KeyCode::Esc);
    assert!(ui.grid().edits.is_empty() && !ui.app.tabs.tabs[0].editing());
}

/// Three edits of two rows are two updates in one preview, an undone one is in neither, and what is sent is what
/// was previewed
#[tokio::test(flavor = "multi_thread")]
async fn three_edits_of_two_rows_are_two_updates() {
    let films = [film(1, "Heat"), film(2, "Ronin")];
    let mut ui = Session::over(&films, films.to_vec(), true).await;
    ui.edit(2, OVERVIEW, "a car chase");
    ui.edit(1, SCORE, "8");
    ui.edit(2, SCORE, "9");
    // the last is undone, then made again
    let shown = ui.drawn();
    assert!(shown.contains("a car chase") && shown.contains("3 edits staged"), "{shown}");
    ui.press(KeyCode::Char('u'));
    assert!(ui.drawn().contains("2 edits staged"));
    ui.press(KeyCode::Char('w'));
    let shown = ui.drawn();
    assert!(shown.contains("SET overview = 'a car chase' WHERE") && !shown.contains("score = 9"), "{shown}");
    ui.press(KeyCode::Esc);
    ui.edit(2, SCORE, "9");
    let (heat, ronin) = (films[0].id, films[1].id);
    let updates = [
        format!("UPDATE Film SET overview = 'a car chase', score = 9 WHERE id = {ronin} IF title = 'Ronin'"),
        format!("UPDATE Film SET score = 8 WHERE id = {heat} IF title = 'Heat'"),
    ];
    assert_eq!(ui.updates(), updates);
    // one preview holds both, and sends nothing
    ui.press(KeyCode::Char('w'));
    let shown = ui.drawn();
    assert!(shown.contains("2 rows are updated, each on its own"), "{shown}");
    assert!(updates.iter().all(|update| shown.contains(update)), "{shown}");
    tokio::time::sleep(QUIET).await;
    assert_eq!(ui.sent(), 0);
    // a stray key neither sends it nor reaches the query box
    ui.press(KeyCode::Char('z'));
    assert!(ui.app.tabs.tabs[0].query.is_empty() && ui.app.tabs.tabs[0].edits_preview.is_some());
    ui.press(KeyCode::Enter);
    let shown = ui.settled().await;
    assert_eq!(ui.sent(), 2);
    assert!(shown.contains("updated 2 rows"), "{shown}");
    assert!(ui.grid().edits.is_empty());
}

/// A row is read back at `One` held to the token its update was answered with, and shown as it was read
#[tokio::test(flavor = "multi_thread")]
async fn a_row_is_read_back_at_one_with_its_updates_token() {
    // the node's row differs from what is set, so what is shown is told from what was typed
    let read = Film { overview: "as the node has it".to_owned(), score: 12, ..film(1, "Heat") };
    let mut ui = Session::over(&[film(1, "Heat"), film(2, "Ronin")], vec![read], true).await;
    ui.edit(1, SCORE, "8");
    ui.press(KeyCode::Char('w'));
    ui.press(KeyCode::Enter);
    let shown = ui.settled().await;
    assert!(shown.contains("as the node has it") && shown.contains("updated 1 row"), "{shown}");
    assert_eq!(ui.grid().shown(1, "score"), Some("12"));
    assert_eq!(ui.grid().shown(2, "score"), Some("7"));
    let asked = ui.node.asked.lock().unwrap();
    assert_eq!(asked.updates.len(), 1);
    assert_eq!(asked.reads.len(), 1);
    assert_eq!(asked.reads[0].level, Some(ReadLevel::One));
    assert_eq!(asked.reads[0].tokens, [token()]);
}

/// A refused row keeps its edits and says why, beside one that landed, and a row gone since is told from both
#[tokio::test(flavor = "multi_thread")]
async fn a_refused_row_is_kept_beside_one_that_landed() {
    let films = [film(1, "Stale"), film(2, "Ronin")];
    let mut ui = Session::over(&films, vec![films[1].clone()], true).await;
    ui.edit(1, SCORE, "8");
    ui.edit(2, SCORE, "9");
    ui.press(KeyCode::Char('w'));
    ui.press(KeyCode::Enter);
    let shown = ui.settled().await;
    assert!(shown.contains("updated 1 of 2 rows; row 1:") && shown.contains("RowMismatch"), "{shown}");
    assert_eq!(ui.updates().len(), 1);
    assert_eq!(ui.grid().edits.count(), (1, 1));
    // the reason is said again whenever the cursor is on the cell, and only counted anywhere else
    ui.go(1, SCORE);
    assert!(ui.drawn().contains("RowMismatch"));
    ui.go(2, SCORE);
    let shown = ui.drawn();
    assert!(shown.contains("1 edit staged, 1 not applied") && !shown.contains("RowMismatch"), "{shown}");
    // a row that landed and is not found after has no edit left to send
    let mut ui = Session::over(&[film(3, "Gone")], vec![], true).await;
    ui.edit(1, SCORE, "8");
    ui.press(KeyCode::Char('w'));
    ui.press(KeyCode::Enter);
    let shown = ui.settled().await;
    assert!(shown.contains("was gone when it was read back") && ui.grid().edits.is_empty(), "{shown}");
}

/// Cancelling edits that are being sent only stops the wait: they are kept, saying they may still land
#[tokio::test(flavor = "multi_thread")]
async fn a_cancel_while_sending_keeps_the_edits() {
    let mut ui = Session::over(&[film(1, "Heat")], vec![], false).await;
    ui.edit(1, SCORE, "8");
    ui.press(KeyCode::Char('w'));
    ui.press(KeyCode::Enter);
    assert!(ui.drawn().contains("sending 1 update..."));
    // nothing is edited, undone or sent again under it
    for key in ['i', 'u', 'w'] {
        ui.press(KeyCode::Char(key));
        assert!(ui.drawn().contains("the edits are being sent"), "{key}");
    }
    tokio::time::sleep(QUIET).await;
    ui.control('c');
    assert!(ui.grid().edits.sending().is_none());
    assert_eq!((ui.sent(), ui.updates().len()), (1, 1));
    ui.go(1, SCORE);
    assert!(ui.drawn().contains("may still be applied"));
}

/// A session that may not write opens no cell
#[tokio::test]
async fn a_read_only_session_opens_no_cell() {
    let mut ui = Session::over(&[film(1, "Heat")], vec![], true).await;
    ui.reopen(App::with_settings(ui.shoal.clone(), Settings::default().read_only()));
    ui.go(1, SCORE);
    ui.press(KeyCode::Char('i'));
    let shown = ui.drawn();
    assert!(shown.contains("`--read-only` was given") && !ui.app.tabs.tabs[0].editing(), "{shown}");
}

/// Nothing is run from the query box while edits are staged, since its answer would take their rows
#[tokio::test]
async fn a_query_is_refused_while_edits_are_staged() {
    let mut ui = Session::over(&[film(1, "Heat")], vec![], true).await;
    ui.edit(1, SCORE, "8");
    ui.press(KeyCode::Char(' '));
    ui.press(KeyCode::Char('q'));
    assert!(ui.app.query_focused);
    ui.app.tabs.tabs[0].query = "SELECT * FROM Film WHERE id = 1".to_owned();
    ui.app.tabs.tabs[0].completion.close();
    ui.press(KeyCode::Enter);
    let shown = ui.drawn();
    assert!(shown.contains("there are edits staged on the rows below"), "{shown}");
    assert!(ui.app.tabs.tabs[0].waiting().is_none() && ui.updates().len() == 1);
    // previewing the edits takes the refusal away, since the rows they are of were never replaced
    ui.app.query_focused = false;
    ui.press(KeyCode::Char('w'));
    assert_eq!(ui.app.tabs.tabs[0].error, None);
    ui.press(KeyCode::Esc);
    assert!(!ui.drawn().contains("stale"));
    // once it is undone the query runs
    ui.press(KeyCode::Char('u'));
    ui.app.query_focused = true;
    ui.press(KeyCode::Enter);
    assert!(ui.app.tabs.tabs[0].waiting().is_some(), "{}", ui.drawn());
}

/// The plain preset's keys do the same
#[tokio::test]
async fn the_plain_presets_keys_edit_a_cell() {
    let mut ui = Session::over(&[film(1, "Heat")], vec![], true).await;
    let plain = Keymap::new(&KeysConfig { preset: Some(Preset::Plain), ..KeysConfig::default() }).expect("a preset");
    ui.reopen(App::with_keymap(ui.shoal.clone(), plain));
    ui.go(1, SCORE);
    for open in [KeyCode::F(2), KeyCode::Enter] {
        ui.press(open);
        assert!(ui.app.tabs.tabs[0].editing());
        ui.type_in_place("8");
        ui.press(KeyCode::Enter);
        assert_eq!(ui.updates().len(), 1);
        ui.control('z');
        assert!(ui.updates().is_empty());
    }
    ui.press(KeyCode::Enter);
    ui.type_in_place("8");
    ui.press(KeyCode::Enter);
    ui.control('s');
    assert!(ui.app.tabs.tabs[0].edits_preview.is_some());
}
