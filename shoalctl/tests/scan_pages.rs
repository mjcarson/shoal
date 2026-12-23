//! Tests for a scan read from a stub node a page at a time, as a tab reads it: when each page came, and what is said
//! of pages that hand out no row
//!
//! The node answers every page of a scan with no rows, having read half of the tablets it was asked, so a scan is as many
//! pages as its tablets halve into and reads the same on any machine.

use crossterm::event::{Event, KeyCode, KeyEvent, KeyModifiers};
use deepsize2::DeepSizeOf;
use ratatui::Terminal;
use ratatui::backend::TestBackend;
use rkyv::{Archive, Deserialize, Serialize};
use shoal::ShoalUnsortedTable;
use shoal::client::Shoal;
use shoal::shared::identity::ClusterId;
use shoal::shared::placement::tablet_range;
use shoal::shared::protocol::admin::{self, TopologyFrame};
use shoal::shared::protocol::cancel::CLIENT_CAP_CANCEL;
use shoal::shared::protocol::handshake::{self, HelloAck, RefusalReason};
use shoal::shared::protocol::scan::{CLIENT_CAP_SCANS, ScanAnswer, ScanEnded, ScanPage};
use shoal::shared::protocol::stream::CLIENT_CAP_STREAMS;
use shoal::shared::protocol::{self, Flags, Header, MessageType};
use shoal::traits::QuerySupport;
use shoalctl::app::App;
use shoalctl::components::{End, Paging};
use std::sync::Arc;
use std::time::Duration;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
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

/// Accept one connection's handshake, then answer its subscription and each page it asks at once
///
/// # Arguments
///
/// * `sock` - The connection a client opened
async fn serve(mut sock: TcpStream) -> std::io::Result<()> {
    // read the client's hello and grant it what a scan takes
    let mut hello = [0u8; handshake::HANDSHAKE_FRAME_LEN];
    sock.read_exact(&mut hello).await?;
    let max = protocol::DEFAULT_MAX_FRAME_BYTES;
    let ack = HelloAck {
        schema_fingerprint: PagesDbClient::SCHEMA_FINGERPRINT,
        max_frame_bytes: max,
        reason: RefusalReason::Accepted,
        mechanism: None,
        caps: CLIENT_CAP_STREAMS | CLIENT_CAP_CANCEL | CLIENT_CAP_SCANS,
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
                sock.write_all(&half_read(&page).encode(max).expect("an answer's frame")).await?;
            }
            // nothing else is asked of it
            _ => {}
        }
    }
}

/// A client of a stub node
async fn client() -> Shoal<PagesDbClient> {
    // listen on whatever port the kernel hands out
    let listener = TcpListener::bind("127.0.0.1:0").await.expect("failed to bind a listener");
    let addr = listener.local_addr().expect("a bound listener has an address").to_string();
    tokio::spawn(async move {
        while let Ok((sock, _)) = listener.accept().await {
            tokio::spawn(serve(sock));
        }
    });
    Shoal::<PagesDbClient>::new(&addr).await.expect("failed to connect")
}

/// A page that came while its reader sat still says when it came, and not when the reader came back for it
/// ([item 502](../../docs/src/appendix/resolved/a-pages-answer-timed-when-read.md))
#[tokio::test(flavor = "multi_thread")]
async fn a_page_answered_during_a_pause_says_when_it_came() {
    const PAUSE: Duration = Duration::from_millis(400);
    let shoal = client().await;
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
    let mut app = App::new(Arc::new(client().await));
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
    assert!(line.starts_with("100% · 0 rows · 13 pages · 0 rows/s · this node ×13"), "{line}");
}
