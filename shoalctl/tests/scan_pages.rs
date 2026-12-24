//! Tests for a scan read from a stub node a page at a time, as a tab reads it: when each page came, and what is said
//! of pages that hand out no row
//!
//! The node answers every page of a scan with no rows, having read half of the tablets it was asked, so a scan is as many
//! pages as its tablets halve into and reads the same on any machine. A page of a count it answers with a thousand rows
//! counted over a tenth of the tablets, once the test lets it, and one by title with some of the same titles on every
//! page and some of its own.

use crossterm::event::{Event, KeyCode, KeyEvent, KeyModifiers};
use deepsize2::DeepSizeOf;
use ratatui::Terminal;
use ratatui::backend::TestBackend;
use ratatui::style::Color;
use rkyv::{Archive, Deserialize, Serialize};
use shoal::ShoalUnsortedTable;
use shoal::client::Shoal;
use shoal::shared::groups::{GroupEntry, GroupKey};
use shoal::shared::identity::ClusterId;
use shoal::shared::placement::{TABLET_COUNT, tablet_range};
use shoal::shared::protocol::admin::{self, TopologyFrame};
use shoal::shared::protocol::cancel::CLIENT_CAP_CANCEL;
use shoal::shared::protocol::error::{ErrorCode, error_preamble};
use shoal::shared::protocol::handshake::{self, HelloAck, RefusalReason};
use shoal::shared::protocol::scan::{
    CHUNK_ALIGN, CLIENT_CAP_SCAN_AGGREGATES, CLIENT_CAP_SCANS, ScanAnswer, ScanBody, ScanEnded, ScanPage, encode_groups,
};
use shoal::shared::protocol::stream::{self, CLIENT_CAP_STREAMS};
use shoal::shared::protocol::{self, Flags, Header, MessageType};
use shoal::traits::QuerySupport;
use shoalctl::app::App;
use shoalctl::components::{End, Paging};
use std::sync::Arc;
use std::sync::atomic::{AtomicU32, AtomicU64, Ordering};
use std::time::Duration;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::Semaphore;
use uuid::Uuid;

/// A row in the only table of the schema these tests scan
#[derive(Debug, Archive, Serialize, Deserialize, Clone, ShoalUnsortedTable, PartialEq, DeepSizeOf)]
#[rkyv(derive(Debug))]
#[shoal_table(db = "PagesDb")]
pub struct Movie {
    /// The partition key for this movie
    #[shoal(partition)]
    pub id: u64,
    /// The title of this movie
    #[shoal(filter)]
    pub title: String,
}

/// The schema these tests scan
#[shoal::db(client)]
pub struct PagesDb {
    /// The only table in this schema
    pub movie: PersistentUnsortedTable<Movie, FileSystem>,
}

/// The rows each page of the stub node says it read
const ROWS_READ: u32 = 10;

/// The rows each page of a count comes to
const ROWS_COUNTED: u32 = 1_000;

/// The pages a count takes
const COUNT_PAGES: u64 = 10;

/// How long anything that should happen is waited for
const PATIENCE: Duration = Duration::from_secs(10);

/// What a stub node does with the pages of a count
#[derive(Clone)]
struct Counting {
    /// The pages it may answer, one a permit
    answers: Arc<Semaphore>,
    /// The pages it was asked
    asked: Arc<AtomicU64>,
    /// The page it refuses, from one, if it refuses any
    refuses: Option<u64>,
    /// The rows each page of a count comes to
    a_page: Arc<AtomicU32>,
}

impl Counting {
    /// A node that answers as many pages as it is let
    ///
    /// # Arguments
    ///
    /// * `answers` - The pages it may answer from the start
    fn of(answers: usize) -> Self {
        Counting { answers: Arc::new(Semaphore::new(answers)), asked: Arc::default(), refuses: None, a_page: Arc::new(AtomicU32::new(ROWS_COUNTED)) }
    }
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

/// The answer to a page: no rows, and the first half of its tablets read
///
/// # Arguments
///
/// * `page` - The page
fn half_read(page: &ScanPage) -> ScanAnswer {
    let tablets: Vec<u16> = page.tablets.iter().collect();
    // a page of one tablet reads it
    let last = tablets[(tablets.len() - 1) / 2];
    let ended = if tablets.len() == 1 { ScanEnded::Tablets } else { ScanEnded::Work };
    ScanAnswer {
        reached: Some(tablet_range(last).1),
        rows_read: ROWS_READ,
        partitions_read: ROWS_READ,
        layout: page.layout,
        ..ScanAnswer::empty(page.page, page.body, ended)
    }
}

/// The answer to a page of a count: a tenth of the tablets read, and some rows counted in them
///
/// # Arguments
///
/// * `page` - The page
/// * `rows` - How many rows
fn tenth_counted(page: &ScanPage, rows: u32) -> ScanAnswer {
    let tablets: Vec<u16> = page.tablets.iter().collect();
    // rounded up, so the last page is the one with fewer
    let read = TABLET_COUNT.div_ceil(COUNT_PAGES as usize).min(tablets.len());
    let ended = if read == tablets.len() { ScanEnded::Tablets } else { ScanEnded::Work };
    ScanAnswer {
        reached: Some(tablet_range(tablets[read - 1]).1),
        rows_read: rows,
        partitions_read: rows,
        rows_out: rows,
        partitions_out: rows,
        ..ScanAnswer::empty(page.page, page.body, ended)
    }
}

/// The titles of its own each page of a count by title has a row of
const TITLES_A_PAGE: u32 = 300;

/// The frames that answer a page of a count by title: a tenth of the tablets read, and in them five hundred rows of a
/// title every page has, two hundred of one that reads as a null, and a row each of titles no other page has
///
/// # Arguments
///
/// * `page` - The page
/// * `at` - Which page of the count it is, from one
fn tenth_grouped(page: &ScanPage, at: u64) -> Vec<u8> {
    let of = |title: String, rows: u64| GroupEntry {
        key: GroupKey::Text(title),
        rows,
        values: Vec::new(),
        columns: Vec::new(),
    };
    let mut entries = vec![of("everywhere".to_owned(), 500), of("NULL".to_owned(), 200)];
    entries.extend((0..TITLES_A_PAGE).map(|title| of(format!("page {at:02} title {title:03}"), 1)));
    // one chunk of them behind its head, padded as every chunk is
    let (head, root) = encode_groups(&entries).expect("the groups archive");
    let mut body = head.encode().to_vec();
    body.extend_from_slice(&root);
    body.resize(body.len().next_multiple_of(CHUNK_ALIGN), 0);
    let answer = ScanAnswer {
        chunks: 1,
        body_len: body.len() as u64,
        partitions_out: 0,
        ..tenth_counted(page, ROWS_COUNTED)
    };
    // the answer opens the stream its body follows on, whole in one frame
    let max = protocol::DEFAULT_MAX_FRAME_BYTES;
    let mut frames = answer.encode(max).expect("an answer's frame");
    frames.extend_from_slice(&stream::data_preamble(&page.page, 0, body.len(), true, max).expect("a data frame's head"));
    frames.extend_from_slice(&body);
    frames
}

/// Accept one connection's handshake, then answer its subscription and each page it asks: a count's once it may, and
/// any other's at once
///
/// # Arguments
///
/// * `sock` - The connection a client opened
/// * `counting` - What is done with the pages of a count
async fn serve(mut sock: TcpStream, counting: Counting) -> std::io::Result<()> {
    // read the client's hello and grant it what a scan takes
    let mut hello = [0u8; handshake::HANDSHAKE_FRAME_LEN];
    sock.read_exact(&mut hello).await?;
    let max = protocol::DEFAULT_MAX_FRAME_BYTES;
    let ack = HelloAck {
        schema_fingerprint: PagesDbClient::SCHEMA_FINGERPRINT,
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
                if page.body != ScanBody::Aggregate {
                    sock.write_all(&half_read(&page).encode(max).expect("an answer's frame")).await?;
                    continue;
                }
                let at = counting.asked.fetch_add(1, Ordering::SeqCst) + 1;
                // each page is let once, by a permit that is never given back
                counting.answers.acquire().await.expect("the permits are never closed").forget();
                if page.is_grouped() && counting.refuses != Some(at) {
                    sock.write_all(&tenth_grouped(&page, at)).await?;
                    continue;
                }
                let answer = if counting.refuses == Some(at) {
                    error_preamble(&page.page, ErrorCode::Unauthorized, 0, max).expect("a refusal's frame").to_vec()
                } else {
                    tenth_counted(&page, counting.a_page.load(Ordering::SeqCst)).encode(max).expect("an answer's frame").to_vec()
                };
                sock.write_all(&answer).await?;
            }
            // nothing else is asked of it
            _ => {}
        }
    }
}

/// A client of a stub node
///
/// # Arguments
///
/// * `counting` - What the node does with the pages of a count
async fn client(counting: Counting) -> Shoal<PagesDbClient> {
    // listen on whatever port the kernel hands out
    let listener = TcpListener::bind("127.0.0.1:0").await.expect("failed to bind a listener");
    let addr = listener.local_addr().expect("a bound listener has an address").to_string();
    tokio::spawn(async move {
        while let Ok((sock, _)) = listener.accept().await {
            tokio::spawn(serve(sock, counting.clone()));
        }
    });
    Shoal::<PagesDbClient>::new(&addr).await.expect("failed to connect")
}

/// A page that came while its reader sat still says when it came, and not when the reader came back for it
/// ([item 502](../../docs/src/appendix/resolved/a-pages-answer-timed-when-read.md))
#[tokio::test(flavor = "multi_thread")]
async fn a_page_answered_during_a_pause_says_when_it_came() {
    const PAUSE: Duration = Duration::from_millis(400);
    let shoal = client(Counting::of(0)).await;
    let scan = PagesDbClient::parse_scan("SCAN Movie").expect("a scan");
    // a node of several shards is read by a stream each, which this one of one is asked for by hand
    let several = shoal.scan_shql(scan).streams_per_shard(4).pages_in_flight(4);
    let mut running = several.start().await.expect("the scan started");
    // the reader pauses after each page, with others in flight, as one looking at its rows does
    let mut longest = Duration::ZERO;
    for at in 0..6 {
        let (rows, facts) = running.next_page_with_facts().await.expect("a page").expect("no refusal");
        assert_eq!(rows, Vec::<Vec<String>>::new());
        assert!(facts.answered >= facts.asked, "page {at} was answered before it was asked");
        longest = longest.max(facts.answered - facts.asked);
        tokio::time::sleep(PAUSE).await;
    }
    assert!(longest < PAUSE / 2, "a page says it took {longest:?}, its reader's pause of {PAUSE:?} in it");
}

/// A scan a tab runs counts every page its node read, none of which has a row, and ends having read every tablet
#[tokio::test(flavor = "multi_thread")]
async fn a_tab_counts_the_pages_its_node_read() {
    let mut app = App::new(Arc::new(client(Counting::of(0)).await));
    let mut terminal = Terminal::new(TestBackend::new(100, 20)).expect("a terminal in memory");
    let tab = &mut app.tabs.tabs[0];
    tab.query = "SCAN Movie".to_owned();
    tab.query_cursor = tab.query.len();
    tab.completion.close();
    app.handle_event(Event::Key(KeyEvent::new(KeyCode::Enter, KeyModifiers::NONE)));
    let ended = async {
        while !app.tabs.tabs[0].scan.done {
            app.step(&mut terminal).await.expect("failed to draw");
        }
    };
    tokio::time::timeout(Duration::from_secs(10), ended).await.expect("the scan never ended");
    let tab = &app.tabs.tabs[0];
    assert_eq!((tab.paging(), tab.error.as_ref()), (Paging::Ended(End::Done), None));
    // one stream's 4,096 tablets halve into thirteen pages
    let progress = &tab.scan.progress;
    assert_eq!((progress.rows, progress.pages, progress.percent()), (0, 13, Some(100)));
    let line = progress.line(100).expect("pages were read");
    assert!(line.starts_with("100% · 0 rows · 13 pages · 0 rows/s · "), "{line}");
    assert!(line.ends_with(" · this node ×13"), "{line}");
}

/// A UI whose first tab was just asked for a count of every movie
///
/// # Arguments
///
/// * `counting` - What its node does with the count's pages
async fn counted(counting: &Counting) -> (App<PagesDbClient>, Terminal<TestBackend>) {
    asked(counting, "SCAN COUNT(*) FROM Movie").await
}

/// A UI whose first tab was just asked a statement
///
/// # Arguments
///
/// * `counting` - What its node does with the pages of a count
/// * `statement` - The statement
async fn asked(counting: &Counting, statement: &str) -> (App<PagesDbClient>, Terminal<TestBackend>) {
    let mut app = App::new(Arc::new(client(counting.clone()).await));
    let terminal = Terminal::new(TestBackend::new(100, 20)).expect("a terminal in memory");
    let tab = &mut app.tabs.tabs[0];
    tab.query = statement.to_owned();
    tab.query_cursor = tab.query.len();
    tab.completion.close();
    app.handle_event(Event::Key(KeyEvent::new(KeyCode::Enter, KeyModifiers::NONE)));
    (app, terminal)
}

/// The total on a terminal's screen and what the line under it says of it, if one is drawn
///
/// # Arguments
///
/// * `terminal` - The terminal
fn total(terminal: &Terminal<TestBackend>) -> Option<(u64, String)> {
    let buffer = terminal.backend().buffer();
    let lines: Vec<String> = (0..buffer.area.height)
        .map(|y| (1..buffer.area.width - 1).map(|x| buffer[(x, y)].symbol()).collect::<String>().trim().to_owned())
        .collect();
    let at = lines.iter().position(|line| line.starts_with("1 │"))?;
    let drawn = lines[at].trim_start_matches("1 │").trim().parse().expect("a total is a number");
    let said = lines[at..].iter().find(|line| line.contains("total"));
    Some((drawn, said.cloned().unwrap_or_default()))
}

/// Draw a UI until its total is another than the last, and hand that back
///
/// # Arguments
///
/// * `app` - The UI
/// * `terminal` - The terminal it draws on
/// * `last` - The total last drawn, none before the first
async fn next_total(
    app: &mut App<PagesDbClient>,
    terminal: &mut Terminal<TestBackend>,
    last: Option<u64>,
) -> (u64, String) {
    let drawn = async {
        loop {
            app.step(terminal).await.expect("failed to draw");
            if let Some(drawn) = total(terminal).filter(|(drawn, _)| Some(*drawn) != last) {
                return drawn;
            }
        }
    };
    tokio::time::timeout(PATIENCE, drawn).await.expect("no other total was drawn")
}

/// A count of 10,000 rows in ten pages draws ten totals, one a page, and only the last says it is final
#[tokio::test(flavor = "multi_thread")]
async fn a_count_draws_a_total_a_page() {
    let counting = Counting::of(0);
    let (mut app, mut terminal) = counted(&counting).await;
    let mut last = None;
    for page in 1..=COUNT_PAGES {
        counting.answers.add_permits(1);
        let (drawn, said) = next_total(&mut app, &mut terminal, last).await;
        assert_eq!(drawn, page * u64::from(ROWS_COUNTED));
        assert_eq!(said, if page == COUNT_PAGES { "final total" } else { "running total" }, "page {page}");
        last = Some(drawn);
    }
    let tab = &app.tabs.tabs[0];
    assert!(tab.scan.done);
    // nothing is waited for once it is final
    assert_eq!((tab.elapsed(), tab.error.as_ref()), (None, None));
    let progress = &tab.scan.progress;
    assert_eq!((progress.rows, progress.pages, progress.percent()), (10_000, COUNT_PAGES, Some(100)));
}

/// A cancelled count keeps the total it had got to, says it is partial, and asks its node for nothing more
#[tokio::test(flavor = "multi_thread")]
async fn a_cancelled_count_keeps_its_last_total() {
    let counting = Counting::of(0);
    let (mut app, mut terminal) = counted(&counting).await;
    let mut last = None;
    for _ in 0..4 {
        counting.answers.add_permits(1);
        last = Some(next_total(&mut app, &mut terminal, last).await.0);
    }
    // it is still waited for between its pages
    assert!(app.tabs.tabs[0].elapsed().is_some());
    app.handle_event(Event::Key(KeyEvent::new(KeyCode::Char('c'), KeyModifiers::CONTROL)));
    terminal.draw(|frame| app.render(frame)).expect("failed to draw");
    assert_eq!(total(&terminal), Some((4_000, "partial total, cancelled".to_owned())));
    // the fifth page was asked for before the key, and answering it now changes nothing
    counting.answers.add_permits(COUNT_PAGES as usize);
    tokio::time::sleep(Duration::from_millis(300)).await;
    assert_eq!(counting.asked.load(Ordering::SeqCst), 5);
    terminal.draw(|frame| app.render(frame)).expect("failed to draw");
    assert_eq!(total(&terminal), Some((4_000, "partial total, cancelled".to_owned())));
}

/// A count refused part way keeps the total it had got to, and says what it was refused as
#[tokio::test(flavor = "multi_thread")]
async fn a_refused_count_keeps_its_last_total() {
    let counting = Counting { refuses: Some(4), ..Counting::of(0) };
    let (mut app, mut terminal) = counted(&counting).await;
    let mut last = None;
    for _ in 0..3 {
        counting.answers.add_permits(1);
        last = Some(next_total(&mut app, &mut terminal, last).await.0);
    }
    counting.answers.add_permits(1);
    let refused = async {
        while app.tabs.tabs[0].error.is_none() {
            app.step(&mut terminal).await.expect("failed to draw");
        }
    };
    tokio::time::timeout(PATIENCE, refused).await.expect("it was never refused");
    assert_eq!(total(&terminal), Some((3_000, "partial total, refused: Unauthorized".to_owned())));
}

/// A UI that draws slower than its count's pages come draws the newest total next, with every page counted, and never
/// each of those it missed
#[tokio::test(flavor = "multi_thread")]
async fn a_ui_that_is_behind_draws_the_newest_total() {
    let counting = Counting::of(COUNT_PAGES as usize);
    let (mut app, mut terminal) = counted(&counting).await;
    // the last page is asked for only once the nine before it are folded, and nothing is drawn meanwhile
    let asked = async {
        while counting.asked.load(Ordering::SeqCst) < COUNT_PAGES {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    };
    tokio::time::timeout(PATIENCE, asked).await.expect("the last page was never asked for");
    let (mut drawn, _) = next_total(&mut app, &mut terminal, None).await;
    assert!(drawn >= 9_000, "a total of {drawn} was drawn first");
    if drawn < 10_000 {
        drawn = next_total(&mut app, &mut terminal, Some(drawn)).await.0;
    }
    assert_eq!((drawn, app.tabs.tabs[0].scan.progress.pages), (10_000, COUNT_PAGES));
}

/// The lines on a terminal's screen, without the box around them
///
/// # Arguments
///
/// * `terminal` - The terminal
fn lines(terminal: &Terminal<TestBackend>) -> Vec<String> {
    let buffer = terminal.backend().buffer();
    (0..buffer.area.height)
        .map(|y| (1..buffer.area.width - 1).map(|x| buffer[(x, y)].symbol()).collect::<String>().trim().to_owned())
        .collect()
}

/// Draw a UI until some line on its screen says something
///
/// # Arguments
///
/// * `app` - The UI
/// * `terminal` - The terminal it draws on
/// * `says` - What the line says
async fn until_said(app: &mut App<PagesDbClient>, terminal: &mut Terminal<TestBackend>, says: &str) -> Vec<String> {
    let said = async {
        loop {
            app.step(terminal).await.expect("failed to draw");
            let drawn = lines(terminal);
            if drawn.iter().any(|line| line.contains(says)) {
                return drawn;
            }
        }
    };
    match tokio::time::timeout(PATIENCE, said).await {
        Ok(drawn) => drawn,
        Err(_) => panic!("{says:?} was never said: {:#?}", lines(terminal)),
    }
}

/// The statement that counts movies by their title
const BY_TITLE: &str = "SCAN COUNT(*) FROM Movie GROUP BY title";

/// A count by group draws a group a row as its pages come, a title on every page one row whose count grows, the
/// largest first and the largest alone until it is final, when every group is drawn
#[tokio::test(flavor = "multi_thread")]
async fn a_count_by_group_draws_its_largest_then_every_one() {
    let counting = Counting::of(0);
    let (mut app, mut terminal) = asked(&counting, BY_TITLE).await;
    counting.answers.add_permits(1);
    let drawn = until_said(&mut app, &mut terminal, "running total, 302 groups").await;
    assert!(drawn.iter().any(|line| line.contains("title") && line.contains("COUNT(*)")), "{drawn:#?}");
    let row = |drawn: &[String], number: u32| {
        let line = drawn.iter().find(|line| line.starts_with(&format!("{number} "))).expect("the row is drawn");
        line.split('│').map(|cell| cell.trim().to_owned()).collect::<Vec<_>>()
    };
    assert_eq!(row(&drawn, 1)[1..], ["everywhere", "500"]);
    assert_eq!(row(&drawn, 2)[1..], ["NULL", "200"]);
    // the cursor moved down stays where it is under the totals to come
    app.handle_event(Event::Key(KeyEvent::new(KeyCode::Esc, KeyModifiers::NONE)));
    app.handle_event(Event::Key(KeyEvent::new(KeyCode::Char('j'), KeyModifiers::NONE)));
    // four pages have 1,202 groups, a thousand of which are drawn
    counting.answers.add_permits(3);
    let drawn = until_said(&mut app, &mut terminal, "running total, the largest 1,000 of 1,202 groups").await;
    assert_eq!(row(&drawn, 1)[1..], ["everywhere", "2000"]);
    let grid = app.tabs.tabs[0].grid.as_ref().expect("a grid");
    assert_eq!((grid.cursor().0, grid.last()), (2, 1_000));
    // and every one once it is final
    counting.answers.add_permits(COUNT_PAGES as usize);
    let drawn = until_said(&mut app, &mut terminal, "final total, 3,002 groups").await;
    assert_eq!(row(&drawn, 1)[1..], ["everywhere", "5000"]);
    let tab = &app.tabs.tabs[0];
    let grid = tab.grid.as_ref().expect("a grid");
    assert_eq!((grid.cursor().0, grid.last(), tab.elapsed()), (2, 3_002, None));
    let progress = &tab.scan.progress;
    assert_eq!((progress.rows, progress.pages, progress.percent()), (10_000, COUNT_PAGES, Some(100)));
}

/// A count by group that is cancelled, or refused part way, keeps the groups it had got to and says it is partial
#[tokio::test(flavor = "multi_thread")]
async fn a_count_by_group_that_ends_early_keeps_its_groups() {
    let counting = Counting::of(2);
    let (mut app, mut terminal) = asked(&counting, BY_TITLE).await;
    until_said(&mut app, &mut terminal, "running total, 602 groups").await;
    app.handle_event(Event::Key(KeyEvent::new(KeyCode::Char('c'), KeyModifiers::CONTROL)));
    terminal.draw(|frame| app.render(frame)).expect("failed to draw");
    let drawn = lines(&terminal);
    assert!(drawn.iter().any(|line| line.contains("partial total, cancelled, 602 groups")), "{drawn:#?}");
    assert!(drawn.iter().any(|line| line.contains("everywhere") && line.contains("1000")), "{drawn:#?}");
    // refused at its third page, what the two before it came to is drawn under the refusal
    let counting = Counting { refuses: Some(3), ..Counting::of(3) };
    let (mut app, mut terminal) = asked(&counting, BY_TITLE).await;
    let drawn = until_said(&mut app, &mut terminal, "partial total, refused: Unauthorized, 602 groups").await;
    assert!(drawn.iter().any(|line| line.contains("everywhere") && line.contains("1000")), "{drawn:#?}");
}

/// Draw a UI until its first tab's watch has ended so many runs, and hand back its lines
///
/// # Arguments
///
/// * `app` - The UI
/// * `terminal` - The terminal it draws on
/// * `runs` - How many
async fn watched(app: &mut App<PagesDbClient>, terminal: &mut Terminal<TestBackend>, runs: u64) -> Vec<String> {
    let ended = async {
        while app.tabs.tabs[0].watch.as_ref().expect("it is still watched").runs() < runs {
            app.step(terminal).await.expect("failed to draw");
        }
    };
    tokio::time::timeout(PATIENCE, ended).await.expect("the run never ended");
    terminal.draw(|frame| app.render(frame)).expect("failed to draw");
    lines(terminal)
}

/// A watched count keeps what it came to at each run and draws it under the total, with a gap for a run that failed
#[tokio::test(flavor = "multi_thread")]
async fn a_watched_count_draws_its_past() {
    // the third run is refused at its first page
    let counting = Counting { refuses: Some(2 * COUNT_PAGES + 1), ..Counting::of(COUNT_PAGES as usize) };
    let (mut app, mut terminal) = asked(&counting, "WATCH 100ms SCAN COUNT(*) FROM Movie").await;
    let drawn = watched(&mut app, &mut terminal, 1).await;
    assert!(drawn.iter().any(|line| line.contains("▄ least 10000 · greatest 10000")), "{drawn:#?}");
    // each run is let only once what it counts is set
    let mut run = async |rows: u32, pages: u64, runs: u64| {
        counting.a_page.store(rows, Ordering::SeqCst);
        counting.answers.add_permits(pages as usize);
        watched(&mut app, &mut terminal, runs).await
    };
    let drawn = run(1_007, COUNT_PAGES, 2).await;
    assert!(drawn.iter().any(|line| line.contains("▁█ least 10000 · greatest 10070 · +70")), "{drawn:#?}");
    // a refusal leaves the total up, and says so under it
    let drawn = run(1_007, 1, 3).await;
    assert!(drawn.iter().any(|line| line.contains("10070")), "{drawn:#?}");
    assert!(drawn.iter().any(|line| line.contains("the last run failed")), "{drawn:#?}");
    let drawn = run(1_003, COUNT_PAGES, 4).await;
    assert!(drawn.iter().any(|line| line.contains("▁█ ▄ least 10000 · greatest 10070")), "{drawn:#?}");
    assert!(!drawn.iter().any(|line| line.contains("the last run failed")), "{drawn:#?}");
    // the bars are told from what is said beside them
    let (at, line) = drawn.iter().enumerate().find(|(_, line)| line.contains("▁█ ▄ least")).expect("it was found above");
    // past the pane's border, which a line is without
    let bar = line.chars().take_while(|c| *c != '█').count() + 1;
    let buffer = terminal.backend().buffer();
    let colour = |x: usize| buffer[(u16::try_from(x).unwrap(), u16::try_from(at).unwrap())].fg;
    assert_eq!((colour(bar), colour(bar + 4)), (Color::Green, Color::DarkGray));
}
