//! Integration tests for the client's scan driver (F145)
//!
//! `client.scan(FilmScan::new())` reads a table whole from a standalone node, a page at a time
//! ([F145](../../docs/src/features/scan-driver.md)). These drive the client itself: what a short
//! or empty page does, what a resume token resumes and refuses, what a page cut off or damaged on
//! its way does, how a node's executors are learned, a scan cut in parts, a scan beside writes
//! held to the scan oracle, its grant, and its frames under kernel TLS.
//!
//! Several of them count a node's executors' pages or ride a forwarder, so every test takes a turn.

use deepsize2::DeepSizeOf;
use rkyv::{Archive, Deserialize, Serialize};
use shoal::aggregates::{Aggregates, Number, Partial};
use shoal::client::{Errors, LatencyLevel, Shoal};
use shoal::server::conf::Auth;
use shoal::shared::auth::Credentials;
use shoal::shared::grants::Privileges;
use shoal::server::faults;
use shoal::shared::identity::TableId;
use shoal::shared::placement::{tablet_of, TABLET_COUNT};
use shoal::shared::protocol::error::ErrorCode;
use shoal::shared::protocol::scan::{ScanToken, TabletSet, TokenError, SCAN_DATA_FRAME_BYTES};
use shoal::shared::protocol::stats::{LevelsFigures, ScanFigures};
use shoal::shared::protocol::{self, handshake, MessageType};
use shoal::shared::traits::{PartitionKeySupport, QuerySupport};
use shoal::storage::FileSystem;
use shoal::tables::PersistentUnsortedTable;
use shoal::ShoalPool;
use shoal_derive::{db, ShoalProjection, ShoalUnsortedTable};
use shoal_model::scan::{check, ScanHistory, ScanPage as ModelPage, ScanWrite};
use std::collections::{BTreeMap, BTreeSet};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::time::{Duration, Instant};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::task::JoinHandle;

mod utils;

use utils::TestError;

/// A row with a field a scan can filter on
#[derive(
    Debug, Archive, Serialize, Deserialize, Clone, ShoalUnsortedTable, PartialEq, Eq, DeepSizeOf,
)]
#[rkyv(derive(Debug))]
#[shoal_table(db = "DriveDb")]
pub struct Film {
    /// The partition key
    #[shoal(partition)]
    pub id: u64,
    /// The year it came out, which a scan can filter on and an aggregate sum
    #[shoal(filter, aggregate)]
    pub year: u32,
    /// Its title
    pub title: String,
    /// Some bytes, so a row has a size
    pub body: String,
}

/// A film's title alone
#[derive(Debug, Archive, Serialize, Deserialize, Clone, ShoalProjection, PartialEq, Eq, DeepSizeOf)]
#[rkyv(derive(Debug))]
#[shoal_projection(table = "Film")]
pub struct FilmTitle {
    /// The film
    #[shoal(partition)]
    pub id: u64,
    /// Its title
    pub title: String,
}

/// A row of another table, which no token of a scan of films resumes
#[derive(
    Debug, Archive, Serialize, Deserialize, Clone, ShoalUnsortedTable, PartialEq, Eq, DeepSizeOf,
)]
#[rkyv(derive(Debug))]
#[shoal_table(db = "DriveDb")]
pub struct Actor {
    /// The partition key
    #[shoal(partition)]
    pub id: u64,
    /// Their name
    pub name: String,
}

/// A schema of two tables
#[db]
pub struct DriveDb {
    /// The table the scans read
    #[shoal(projections(FilmTitle))]
    pub films: PersistentUnsortedTable<Film, FileSystem>,
    /// Another table
    pub actors: PersistentUnsortedTable<Actor, FileSystem>,
}

/// The lock every test takes a turn by
static SERIAL: Mutex<()> = Mutex::new(());

/// Take a turn
fn turn() -> MutexGuard<'static, ()> {
    SERIAL.lock().unwrap_or_else(PoisonError::into_inner)
}

/// A film whose body is some bytes long
///
/// # Arguments
///
/// * `id` - The film
/// * `body` - How long its body is
fn film(id: u64, body: usize) -> Film {
    Film {
        id,
        year: 1980 + (id % 40) as u32,
        title: format!("film {id}"),
        body: "b".repeat(body),
    }
}

/// Write some films
///
/// # Arguments
///
/// * `client` - The client
/// * `rows` - The films
async fn load(client: &Shoal<DriveDbClient>, rows: &[Film]) -> Result<(), TestError> {
    for chunk in rows.chunks(200) {
        let mut bundle = client.query();
        for row in chunk {
            bundle = bundle.add(row.clone());
        }
        let mut answers = client.send(bundle).await?;
        while let Some(answer) = answers.next().await? {
            assert!(answer.error().is_none(), "a write failed");
        }
    }
    Ok(())
}

/// Start a node of two executors and write some films to it
///
/// # Arguments
///
/// * `temp_dir` - The node's storage directory
/// * `films` - How many films
/// * `body` - How long each one's body is
async fn start(
    temp_dir: &tempfile::TempDir,
    films: u64,
    body: usize,
) -> Result<(Shoal<DriveDbClient>, ShoalPool<DriveDb>, String, Vec<Film>), TestError> {
    let conf = utils::build_config(temp_dir);
    let (client, pool) = utils::start_with_conf::<DriveDb>(conf).await?;
    let rows: Vec<Film> = (0..films).map(|id| film(id, body)).collect();
    load(&client, &rows).await?;
    let addr = pool.bound_addr().to_string();
    Ok((client, pool, addr, rows))
}

/// The ids of some films, which must each be there once
///
/// # Arguments
///
/// * `rows` - The films a scan handed out
fn ids_once(rows: &[Film]) -> BTreeSet<u64> {
    let ids: BTreeSet<u64> = rows.iter().map(|row| row.id).collect();
    assert_eq!(ids.len(), rows.len(), "a scan handed a film out twice");
    ids
}

/// What a forwarder does to the first data frame a server sends through it
#[derive(Clone, Copy, PartialEq, Eq)]
enum Meddle {
    /// Write half of it and end the connection
    Cut,
    /// Change the length its first chunk's head declares
    Damage,
    /// Raise the body length the first streamed answer declares past its page's bound and under
    /// any page's, and pass on none of that page's data frames
    Inflate,
    /// Put an opener of a get's answer, declaring 900 MiB, in place of the first streamed answer,
    /// and pass on none of that page's data frames
    Disguise,
}

/// The body length an inflated answer declares: past the bound of a page that asked 64 KiB of
/// answer, which is twice that and a row's 64 MiB past it, and under `SCAN_BODY_BOUND`, the most
/// any page's body may be (item 388)
const INFLATED_BODY: u64 = 71 << 20;

/// A forwarder between a client and a node that meddles once with a page's body
struct Meddler {
    /// The address a client dials
    addr: String,
    /// Whether it has meddled
    done: Arc<AtomicBool>,
    /// The loop accepting connections
    acceptor: JoinHandle<()>,
}

impl Meddler {
    /// Start a forwarder to a node
    ///
    /// # Arguments
    ///
    /// * `server` - The node every connection is joined to
    /// * `meddle` - What it does to the first data frame the node sends
    async fn start(server: &str, meddle: Meddle) -> Result<Self, TestError> {
        let listener = TcpListener::bind("127.0.0.1:0").await?;
        let addr = listener.local_addr()?.to_string();
        let done = Arc::new(AtomicBool::new(false));
        let (server, done_by) = (server.to_owned(), done.clone());
        let acceptor = tokio::spawn(async move {
            while let Ok((inbound, _)) = listener.accept().await {
                let (server, done) = (server.clone(), done_by.clone());
                tokio::spawn(async move {
                    let Ok(outbound) = TcpStream::connect(&server).await else {
                        return;
                    };
                    let (mut from_client, mut to_client) = inbound.into_split();
                    let (mut from_server, mut to_server) = outbound.into_split();
                    // what the client sends goes on as it is
                    let up = tokio::spawn(async move {
                        let _ = tokio::io::copy(&mut from_client, &mut to_server).await;
                    });
                    // what the node sends is read a frame at a time
                    let _ = relay(&mut from_server, &mut to_client, meddle, &done).await;
                    // either end ending ends both
                    up.abort();
                });
            }
        });
        Ok(Meddler { addr, done, acceptor })
    }

    /// Whether it has meddled with a frame
    fn meddled(&self) -> bool {
        self.done.load(Ordering::SeqCst)
    }
}

impl Drop for Meddler {
    /// Stop accepting
    fn drop(&mut self) {
        self.acceptor.abort();
    }
}

/// Pass a node's frames to a client, meddling with the first data frame once
///
/// # Arguments
///
/// * `from` - The node's half
/// * `to` - The client's half
/// * `meddle` - What to do to the first data frame
/// * `done` - Whether a frame was meddled with already, on any connection
async fn relay(
    from: &mut tokio::net::tcp::OwnedReadHalf,
    to: &mut tokio::net::tcp::OwnedWriteHalf,
    meddle: Meddle,
    done: &AtomicBool,
) -> Result<(), TestError> {
    // the handshake's answer has no id
    let mut hello = [0u8; handshake::HANDSHAKE_FRAME_LEN];
    from.read_exact(&mut hello).await?;
    to.write_all(&hello).await?;
    // the page whose answer was inflated, none of whose data frames is passed on
    let mut withheld = None;
    loop {
        let mut preamble = [0u8; protocol::RESPONSE_PREAMBLE_LEN];
        from.read_exact(&mut preamble).await?;
        let frame = protocol::decode_server_frame(&preamble, protocol::DEFAULT_MAX_FRAME_BYTES)?;
        let mut rest = vec![0u8; frame.rest_len];
        from.read_exact(&mut rest).await?;
        // an inflated answer's body never follows it
        if frame.header.kind == MessageType::Data && withheld == Some(frame.query_id) {
            continue;
        }
        // the first answer any connection streams, once: its declared body length, which sits
        // 32 bytes past the page's id, raised past its page's bound
        if meddle == Meddle::Inflate
            && frame.header.kind == MessageType::ScanAnswer
            && frame.header.flags.contains(protocol::Flags::STREAMED)
            && !done.swap(true, Ordering::SeqCst)
        {
            rest[32..40].copy_from_slice(&INFLATED_BODY.to_le_bytes());
            withheld = Some(frame.query_id);
        }
        // or the first answer any connection streams replaced, once, by a get's opener under the
        // page's id: the header, the id and the length it declares
        if meddle == Meddle::Disguise
            && frame.header.kind == MessageType::ScanAnswer
            && frame.header.flags.contains(protocol::Flags::STREAMED)
            && !done.swap(true, Ordering::SeqCst)
        {
            let header = protocol::Header::at(
                frame.header.version,
                MessageType::Response,
                protocol::Flags::STREAMED,
                protocol::QUERY_ID_LEN + protocol::stream::DECLARED_LEN,
                protocol::DEFAULT_MAX_FRAME_BYTES,
            )?;
            to.write_all(&header.encode()).await?;
            to.write_all(frame.query_id.as_bytes()).await?;
            to.write_all(&(900u64 << 20).to_le_bytes()).await?;
            withheld = Some(frame.query_id);
            continue;
        }
        // the first data frame any connection carries, once
        if !matches!(meddle, Meddle::Inflate | Meddle::Disguise)
            && frame.header.kind == MessageType::Data
            && !done.swap(true, Ordering::SeqCst)
        {
            match meddle {
                Meddle::Cut => {
                    // half of the frame, then nothing: both sockets close as this returns
                    to.write_all(&preamble).await?;
                    to.write_all(&rest[..rest.len() / 2]).await?;
                    to.flush().await?;
                    return Ok(());
                }
                // past the frame's offset, its first chunk's head begins with its length
                Meddle::Damage => rest[8] ^= 0x10,
                // an answer's head is inflated or replaced above, never a data frame
                Meddle::Inflate | Meddle::Disguise => (),
            }
        }
        to.write_all(&preamble).await?;
        to.write_all(&rest).await?;
    }
}

/// A short or empty page never ends a scan
///
/// A filter that keeps ten films of four hundred, read in pages bounded to a few rows and little
/// work, so most pages hand out nothing. The scan ends only once every tablet is finished, and
/// hands out every film the filter keeps (ScyllaDB's bug 8203 is the cautionary tale).
#[tokio::test]
async fn a_short_or_empty_page_never_ends_a_scan() -> Result<(), TestError> {
    let _turn = turn();
    let temp_dir = utils::test_dir();
    let (client, pool, _, rows) = start(&temp_dir, 400, 2_000).await?;
    let filter = FilmFilter {
        year: Some(vec![1985]),
        ..Default::default()
    };
    let mut scan = client
        .scan(FilmScan::new().filters(filter))
        .page(3, 64 << 10, 64 << 10)
        .start()
        .await?;
    let (mut got, mut pages, mut empty, mut after_empty) = (Vec::new(), 0, 0, 0);
    while let Some(page) = scan.next_page().await {
        let page = page?;
        pages += 1;
        // a page that came after an empty one is the scan going on past it
        after_empty += usize::from(empty > 0 && !page.is_empty());
        empty += usize::from(page.is_empty());
        got.extend(page);
    }
    let expected: BTreeSet<u64> = rows.iter().filter(|row| row.year == 1985).map(|row| row.id).collect();
    assert_eq!(ids_once(&got), expected);
    assert!(empty > 0, "no page of {pages} was empty, so the test proved nothing");
    assert!(after_empty > 0, "no page with rows came after an empty one");
    assert!(scan.is_done());
    // a scan of a table that holds nothing ends too, having handed out nothing
    let mut none = client.scan(ActorScan::new()).start().await?;
    assert!(none.next().await.is_none());
    assert!(none.stats().pages >= 1);
    drop(pool);
    Ok(())
}

/// A resume token resumes its scan on another client, and is refused for another table, another
/// filter and when damaged, each by name before any page is sent
#[tokio::test]
async fn a_resume_token_resumes_and_is_refused_for_another_table() -> Result<(), TestError> {
    let _turn = turn();
    let temp_dir = utils::test_dir();
    let (client, pool, addr, rows) = start(&temp_dir, 600, 2_000).await?;
    // part of a scan, by whole pages
    let mut scan = client.scan(FilmScan::new()).page(50, 0, 0).start().await?;
    let mut got = Vec::new();
    for _ in 0..4 {
        got.extend(scan.next_page().await.expect("the scan has pages left")?);
    }
    // and some rows of the next page, which the checkpoint does not cover
    let covered = scan.checkpoint();
    let stray = scan.next().await.expect("the scan has rows left")?;
    assert_eq!(scan.rows_past_checkpoint(), 1);
    assert_eq!(scan.checkpoint(), covered, "a page handed out in part moved the checkpoint");
    drop(scan);
    assert!(!got.is_empty() && got.len() < rows.len());
    // another client goes on from the token, and hands out exactly what the first had not
    let other = Shoal::<DriveDbClient>::new(&addr).await?;
    let mut resumed = other.resume(&covered, FilmScan::new())?.start().await?;
    let mut rest = Vec::new();
    while let Some(row) = resumed.next().await {
        rest.push(row?);
    }
    assert!(rest.contains(&stray), "a row past the checkpoint was not handed out again");
    got.extend(rest);
    let expected: BTreeSet<u64> = rows.iter().map(|row| row.id).collect();
    assert_eq!(ids_once(&got), expected);
    // the token is another table's, another filter's, another body's, or not a token
    let refused = |outcome: Option<Errors>| match outcome {
        Some(Errors::ScanToken(error)) => error,
        other => panic!("a token was not refused by name: {other:?}"),
    };
    assert_eq!(
        refused(other.resume(&covered, ActorScan::new()).err()),
        TokenError::WrongFingerprint
    );
    let filter = FilmFilter {
        year: Some(vec![1985]),
        ..Default::default()
    };
    assert_eq!(
        refused(other.resume(&covered, FilmScan::new().filters(filter)).err()),
        TokenError::WrongSpec
    );
    assert_eq!(
        refused(other.resume(&covered, FilmScan::new().partitions()).err()),
        TokenError::WrongSpec
    );
    let mut damaged = covered.clone();
    let middle = damaged.len() / 2;
    damaged[middle] ^= 1;
    assert!(matches!(
        refused(other.resume(&damaged, FilmScan::new()).err()),
        TokenError::Damaged(_)
    ));
    drop(pool);
    Ok(())
}

/// A page cut off mid answer is asked again from where it began, and hands out nothing twice
///
/// The forwarder writes half of the first data frame of a page's body and ends the connection.
/// None of that page's rows were handed on, so the page asked again under a fresh id hands them
/// out once.
#[tokio::test]
async fn a_page_cut_off_mid_answer_is_asked_again_and_hands_out_nothing_twice() -> Result<(), TestError> {
    let _turn = turn();
    let temp_dir = utils::test_dir();
    let (_direct, pool, addr, rows) = start(&temp_dir, 300, 8_000).await?;
    let meddler = Meddler::start(&addr, Meddle::Cut).await?;
    let client = Shoal::<DriveDbClient>::new(&meddler.addr).await?;
    let mut scan = client.scan(FilmScan::new()).start().await?;
    let mut got = Vec::new();
    while let Some(row) = scan.next().await {
        got.push(row?);
    }
    assert!(meddler.meddled(), "no data frame went through the forwarder");
    assert!(scan.stats().asked_again >= 1, "the cut page was not asked again");
    let expected: BTreeSet<u64> = rows.iter().map(|row| row.id).collect();
    assert_eq!(ids_once(&got), expected);
    assert_eq!(got.len(), rows.len());
    drop(pool);
    Ok(())
}

/// A scan whose caller pauses holds no other scan of its client from finding places for its pages:
/// its pages' search for a place on a connection ends whether or not its caller polls it again
/// ([item 394](../../docs/src/appendix/resolved/scan-place-search-on-its-own.md))
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_paused_scan_holds_no_other_scan_from_its_places() -> Result<(), TestError> {
    let _turn = turn();
    let temp_dir = utils::test_dir();
    // four executors, so a scan's pages after its first are asked of many streams at once, and more
    // of them than one connection holds
    let mut conf = utils::build_config(&temp_dir);
    conf.resources.cores = Some(4);
    let (client, pool) = utils::start_with_conf::<DriveDb>(conf).await?;
    let rows: Vec<Film> = (0..3_000).map(|id| film(id, 2_000)).collect();
    load(&client, &rows).await?;
    let expected: BTreeSet<u64> = rows.iter().map(|row| row.id).collect();
    // a scan of many small pages at once, whose caller takes a few pages and then stops
    let mut paused = client
        .scan(FilmScan::new())
        .streams_per_shard(8)
        .page(0, 16 << 10, 0)
        .start()
        .await?;
    for _ in 0..3 {
        paused.next_page().await.expect("a page")?;
    }
    // another scan of the same client reads the table whole meanwhile
    let mut other = client.scan(FilmScan::new()).patience(Duration::from_secs(10)).start().await?;
    let read = tokio::time::timeout(Duration::from_secs(30), async {
        let mut got = Vec::new();
        while let Some(row) = other.next().await {
            got.push(row?);
        }
        Ok::<_, TestError>(got)
    })
    .await;
    let got = match read {
        Ok(got) => got?,
        Err(_) => panic!("a scan beside a paused one found no place for its pages in thirty seconds"),
    };
    assert_eq!(ids_once(&got), expected);
    drop(paused);
    drop(pool);
    Ok(())
}

/// A scan's patience counts the time it waits for a page, never the time its caller takes between
/// pages: a caller that paused past the patience and then met a page cut off part way has it asked
/// again, as a caller that never paused has
/// ([Resolved #384](../../docs/src/appendix/resolved/scan-patience-counts-its-own-wait.md))
#[tokio::test]
async fn a_callers_pause_is_not_counted_against_a_scans_patience() -> Result<(), TestError> {
    let _turn = turn();
    let temp_dir = utils::test_dir();
    let (_direct, pool, addr, rows) = start(&temp_dir, 300, 8_000).await?;
    let meddler = Meddler::start(&addr, Meddle::Cut).await?;
    let client = Shoal::<DriveDbClient>::new(&meddler.addr).await?;
    // a scan patient for half a second, whose caller takes a second before its first page
    let mut scan = client
        .scan(FilmScan::new())
        .patience(Duration::from_millis(500))
        .start()
        .await?;
    tokio::time::sleep(Duration::from_secs(1)).await;
    // its first page is cut off part way, and asked again: the pause was the caller's
    let mut got = Vec::new();
    while let Some(row) = scan.next().await {
        got.push(row?);
    }
    assert!(meddler.meddled(), "no data frame went through the forwarder");
    assert!(scan.stats().asked_again >= 1, "the cut page was not asked again");
    assert_eq!(ids_once(&got), rows.iter().map(|row| row.id).collect::<BTreeSet<u64>>());
    drop(pool);
    Ok(())
}

/// An answer that cannot be right ends its scan by name, having handed out none of its rows, and
/// the scan's token resumes it
#[tokio::test]
async fn an_answer_that_cannot_be_right_ends_its_scan_by_name() -> Result<(), TestError> {
    let _turn = turn();
    let temp_dir = utils::test_dir();
    let (direct, pool, addr, rows) = start(&temp_dir, 300, 8_000).await?;
    let meddler = Meddler::start(&addr, Meddle::Damage).await?;
    let client = Shoal::<DriveDbClient>::new(&meddler.addr).await?;
    let mut scan = client.scan(FilmScan::new()).start().await?;
    let (mut got, mut ended) = (Vec::new(), None);
    while let Some(row) = scan.next().await {
        match row {
            Ok(row) => got.push(row),
            Err(error) => {
                assert!(ended.is_none(), "a scan that ended went on");
                ended = Some(error);
            }
        }
    }
    assert!(meddler.meddled());
    // refused by name, and not as a server's refusal: the client found it
    let error = ended.expect("the scan ended by an error");
    assert!(!matches!(error, Errors::Server { .. }), "{error:?}");
    assert!(error.to_string().contains("chunk") || error.to_string().contains("scan"), "{error}");
    assert!(scan.is_done());
    // what it handed out and what its token resumes are the table, each film once
    let mut resumed = direct.resume(&scan.checkpoint(), FilmScan::new())?.start().await?;
    while let Some(row) = resumed.next().await {
        got.push(row?);
    }
    let expected: BTreeSet<u64> = rows.iter().map(|row| row.id).collect();
    assert_eq!(ids_once(&got), expected);
    drop(pool);
    Ok(())
}

/// An answer whose body is longer than its page could ask is refused at its head, before anything
/// is allocated for the body ([item 388](../../docs/src/appendix/resolved/scan-body-held-to-its-page.md))
///
/// A forwarder raises the body length the first streamed answer declares to 71 MiB, past the bound
/// of a page that asked 64 KiB of answer and under the most any page's body may be, and passes on
/// none of its data frames. The scan ends by name at once: it never reserves the body and waits
/// for bytes that do not come.
#[tokio::test]
async fn a_body_past_its_pages_bound_is_refused_before_it_is_allocated() -> Result<(), TestError> {
    let _turn = turn();
    let temp_dir = utils::test_dir();
    let (_direct, pool, addr, _rows) = start(&temp_dir, 300, 8_000).await?;
    let meddler = Meddler::start(&addr, Meddle::Inflate).await?;
    let client = Shoal::<DriveDbClient>::new(&meddler.addr).await?;
    // pages of at most 64 KiB of answer, whose body may be twice that and a row past it
    let mut scan = client
        .scan(FilmScan::new())
        .page(1_000, 64 << 10, 4 << 20)
        .start()
        .await?;
    // the scan ends well inside the 45 s an ask waits for its answer
    let ended = tokio::time::timeout(Duration::from_secs(10), async {
        while let Some(row) = scan.next().await {
            if let Err(error) = row {
                return Some(error);
            }
        }
        None
    })
    .await
    .expect("the scan waited for a body its page could never have asked");
    assert!(meddler.meddled(), "no answer went through the forwarder streamed");
    // refused by the client, by name, and not as a server's refusal
    let error = ended.expect("the scan ended by an error");
    assert!(!matches!(error, Errors::Server { .. }), "{error:?}");
    assert!(error.to_string().contains("longer than the page allows"), "{error}");
    assert!(scan.is_done());
    drop(pool);
    Ok(())
}

/// Stops a test's refusal of a tablet however the test ends
struct Unrefuse {
    /// The table, by its identity
    table: u64,
    /// The tablet
    tablet: u16,
}

impl Drop for Unrefuse {
    /// Stop refusing the tablet
    fn drop(&mut self) {
        faults::refuse_walk_tablet(self.table, self.tablet, None);
    }
}

/// A page that refuses a tablet where it stands answers how far it got without landing in that
/// tablet, and its scan ends by the refusal's own code
/// ([item 387](../../docs/src/appendix/resolved/reached-never-in-a-refused-tablet.md))
///
/// A node of one executor, so every tablet is one page's. A test refuses the walk of the last
/// tablet `Quarantined`, a film in it, as a cluster's copy may be refused where it stands. The page
/// reads every other tablet and refuses that one, and its scan ends by `Quarantined`, never by an
/// answer its own client cannot hold to its page.
#[tokio::test]
async fn a_page_that_refuses_a_tablet_ends_its_scan_by_that_refusal() -> Result<(), TestError> {
    let _turn = turn();
    let temp_dir = utils::test_dir();
    let mut conf = utils::build_config(&temp_dir);
    conf.resources.cores = Some(1);
    let (client, pool) = utils::start_with_conf::<DriveDb>(conf).await?;
    // films small enough for one page, and one in the last tablet, which is the one refused
    let last_tablet = (TABLET_COUNT - 1) as u16;
    let in_last = (1_000u64..)
        .find(|id| tablet_of(Film::get_partition_key_from_values(id)) as u16 == last_tablet)
        .expect("some film falls in the last tablet");
    let mut rows: Vec<Film> = (0..200).map(|id| film(id, 100)).collect();
    rows.push(film(in_last, 100));
    load(&client, &rows).await?;
    let table = TableId::of("Film").0;
    let _unrefuse = Unrefuse { table, tablet: last_tablet };
    faults::refuse_walk_tablet(table, last_tablet, Some(ErrorCode::Quarantined));
    // the scan ends by the tablet's refusal, by name
    let mut scan = client.scan(FilmScan::new()).start().await?;
    let mut ended = None;
    while let Some(row) = scan.next().await {
        if let Err(error) = row {
            ended = Some(error);
            break;
        }
    }
    let error = ended.expect("the scan ended by an error");
    assert!(
        matches!(error, Errors::Server { code: ErrorCode::Quarantined, .. }),
        "the scan ended by {error:?}, not by its tablet's refusal"
    );
    drop(pool);
    Ok(())
}

/// Stops a test's shed of a chunk of rows however the test ends
struct Unshed;

impl Drop for Unshed {
    /// Stop shedding
    fn drop(&mut self) {
        faults::shed_row_chunk(None);
    }
}

/// A page in rows whose chunk the scan budget sheds part way answers with what it covered, never
/// refused whole for it ([item 389](../../docs/src/appendix/resolved/rows-page-shed-answers-what-it-covered.md))
///
/// A node of one executor, so a page reads many tablets, and films large enough that a page is many
/// chunks. A test sheds the fourth chunk's draw from the scan budget, as a budget with no room within
/// its wait would. The page ends short at the last partition its body holds whole, by its budget, and
/// the scan goes on from there: no page is refused, none is asked again, and every film is handed out
/// once.
#[tokio::test]
async fn a_page_in_rows_shed_at_a_chunk_answers_what_it_covered() -> Result<(), TestError> {
    let _turn = turn();
    let temp_dir = utils::test_dir();
    let mut conf = utils::build_config(&temp_dir);
    conf.resources.cores = Some(1);
    let (client, pool) = utils::start_with_conf::<DriveDb>(conf).await?;
    let rows: Vec<Film> = (0..400).map(|id| film(id, 8_000)).collect();
    load(&client, &rows).await?;
    // the fourth chunk drawn from here is shed
    let _unshed = Unshed;
    faults::shed_row_chunk(Some(3));
    let mut scan = client.scan(FilmScan::new()).start().await?;
    let mut got = Vec::new();
    while let Some(row) = scan.next().await {
        got.push(row?);
    }
    faults::shed_row_chunk(None);
    assert_eq!(ids_once(&got), rows.iter().map(|row| row.id).collect::<BTreeSet<u64>>());
    // the shed page ended short by its budget, and nothing was refused or asked again
    let mut figures = ScanFigures::default();
    for answer in pool
        .read_verb(None, shoal::server::replication::ReadVerb::Walks)
        .expect("the shards answered")
    {
        let shard: ScanFigures =
            serde_json::from_value(answer.expect("a shard's figures")).expect("figures read back");
        figures.absorb(&shard);
    }
    assert_eq!(figures.client.shed, 0, "the shed page was refused whole: {:?}", figures.client);
    assert!(figures.client.ended[5] >= 1, "no page ended by its budget: {:?}", figures.client);
    assert_eq!(scan.stats().asked_again, 0, "the shed page was asked again: {:?}", scan.stats());
    drop(pool);
    Ok(())
}

/// Read a table whole with a client's scan in small pages, every film once
///
/// # Arguments
///
/// * `client` - The client
async fn scan_whole(client: &Shoal<DriveDbClient>) -> Result<Vec<Film>, TestError> {
    let mut scan = client.scan(FilmScan::new()).page(1_000, 64 << 10, 4 << 20).start().await?;
    let mut got = Vec::new();
    while let Some(row) = scan.next().await {
        got.push(row?);
    }
    Ok(got)
}

/// Read a table whole as [`scan_whole`] does at some streams a shard, saying when its first and its
/// last rows came
///
/// # Arguments
///
/// * `client` - The client
/// * `streams` - The pages it asks of each executor at once
async fn scan_whole_timed(
    client: &Shoal<DriveDbClient>,
    streams: usize,
) -> Result<(Vec<Film>, Instant, Instant), TestError> {
    let mut scan = client
        .scan(FilmScan::new())
        .page(1_000, 64 << 10, 4 << 20)
        .streams_per_shard(streams)
        .start()
        .await?;
    let mut got = Vec::new();
    let (mut first, mut last) = (None, Instant::now());
    while let Some(row) = scan.next().await {
        got.push(row?);
        // a page's rows are handed out together, so these are when its first and last pages came
        last = Instant::now();
        first.get_or_insert(last);
    }
    Ok((got, first.unwrap_or(last), last))
}

/// Fold an aggregate of the films' years a page at a time, timing its first and last pages
///
/// # Arguments
///
/// * `client` - The client
/// * `streams` - How many pages it asks at once of each executor
async fn aggregate_whole_timed(
    client: &Shoal<DriveDbClient>,
    streams: usize,
) -> Result<(Partial, Instant, Instant), TestError> {
    // pages of 64 KiB of work, so a table of 4 MB takes many
    let mut scan = client
        .aggregate(FilmScan::new(), Aggregates::new().sum(FilmAggregate::Year))
        .page(0, 0, 64 << 10)
        .streams_per_shard(streams)
        .start()
        .await?;
    let mut total = Partial::empty(scan.terms());
    let (mut first, mut last) = (None, Instant::now());
    while let Some(partial) = scan.next().await {
        total.fold(&partial?).expect("partials fold");
        last = Instant::now();
        first.get_or_insert(last);
    }
    Ok((total, first.unwrap_or(last), last))
}

/// An aggregate's pages are its principal's as a scan's of rows are: one asking eight pages at once beside
/// another principal's scan of rows is held to its share of the shard's scan class, and each reads the
/// table whole ([F156](../../docs/src/features/shard-aggregates.md), [F148](../../docs/src/features/scan-shares.md));
/// since O198 the aggregate's pages past the class wait in the shard's queue, and the scan's page is placed
/// ahead of them, ~~where they were shed for their share~~
#[tokio::test]
async fn an_aggregate_is_held_to_its_principals_share_beside_a_scan() -> Result<(), TestError> {
    let _turn = turn();
    let temp_dir = utils::test_dir();
    let password = "correct horse battery staple";
    let auth = Auth::default()
        .required(true)
        .user("left", password)
        .user("right", password)
        .grant("left", "Film", Privileges::ALL)
        .grant("right", "Film", Privileges::ALL);
    let mut conf = utils::build_config(&temp_dir).auth(auth);
    conf.resources.cores = Some(1);
    let mut pool = ShoalPool::<DriveDb>::start(conf)?;
    let addr = pool.ready(utils::READY_TIMEOUT)?.to_string();
    let left = Shoal::<DriveDbClient>::with_credentials(&addr, Credentials::scram("left", password)).await?;
    let right = Shoal::<DriveDbClient>::with_credentials(&addr, Credentials::scram("right", password)).await?;
    let rows: Vec<Film> = (0..2_000).map(|id| film(id, 2_000)).collect();
    load(&left, &rows).await?;
    let expected: BTreeSet<u64> = rows.iter().map(|row| row.id).collect();
    let years: i128 = rows.iter().map(|row| i128::from(row.year)).sum();
    // what a node's shards have counted of its clients' pages
    let client_figures = |pool: &ShoalPool<DriveDb>| {
        let mut figures = ScanFigures::default();
        for answer in pool
            .read_verb(None, shoal::server::replication::ReadVerb::Walks)
            .expect("the shards answered")
        {
            let shard: ScanFigures = serde_json::from_value(answer.expect("a shard's figures")).expect("figures read back");
            figures.absorb(&shard);
        }
        figures.client
    };
    // side by side, the aggregate asking eight pages at once and the scan of rows one
    let (timed_left, timed_right) = tokio::join!(aggregate_whole_timed(&left, 8), scan_whole_timed(&right, 1));
    let (total, first_left, last_left) = timed_left?;
    let (got_right, first_right, last_right) = timed_right?;
    assert_eq!(total.rows, 2_000);
    assert_eq!(total.sum(FilmAggregate::Year), Some(Number::Int(years)));
    assert_eq!(ids_once(&got_right), expected);
    let figures = client_figures(&pool);
    // the scan's pages were placed ahead of the aggregate's queued before them, and neither waited for
    // the other to end (O198: ~~the aggregate's pages were shed for their share~~)
    assert!(figures.placed_ahead > 0, "an aggregate asking eight pages at once was never held to its share: {figures:?}");
    assert!(
        first_right < last_left && first_left < last_right,
        "one principal's pages kept the class until they ended: {figures:?}"
    );
    assert!(figures.in_aggregates > 0 && figures.in_rows > 0, "{figures:?}");
    drop(pool);
    Ok(())
}

/// Two principals scanning one shard at once share its scan class, and a lone one keeps it whole
/// ([F148](../../docs/src/features/scan-shares.md))
///
/// A node of one executor, whose scan class reads two pages at once. Alone, a principal's scan is never
/// held for its share. Side by side, one principal asks eight pages at once and the other one, so the
/// first holds the class but for the other's one place, and its pages past the class wait in the shard's
/// queue: the other's page is placed ahead of them (~~its pages are shed for its share~~ before O198),
/// each scan's pages come while the other's still come, and each hands out every film once. Two principals asking two pages each proved nothing under load (the After M24 exit's
/// workspace run): a class's two pages ending together passed to the waiting principal whole, in turns,
/// and the share shed nothing because nobody asked while another waited; and they took turns as well
/// with the share turned off, since each was as likely to ask first.
#[tokio::test]
async fn two_principals_share_a_shards_scan_class() -> Result<(), TestError> {
    let _turn = turn();
    let temp_dir = utils::test_dir();
    let password = "correct horse battery staple";
    let auth = Auth::default()
        .required(true)
        .user("left", password)
        .user("right", password)
        .grant("left", "Film", Privileges::ALL)
        .grant("right", "Film", Privileges::ALL);
    let mut conf = utils::build_config(&temp_dir).auth(auth);
    conf.resources.cores = Some(1);
    let mut pool = ShoalPool::<DriveDb>::start(conf)?;
    let addr = pool.ready(utils::READY_TIMEOUT)?.to_string();
    let left = Shoal::<DriveDbClient>::with_credentials(&addr, Credentials::scram("left", password)).await?;
    let right = Shoal::<DriveDbClient>::with_credentials(&addr, Credentials::scram("right", password)).await?;
    let rows: Vec<Film> = (0..2_000).map(|id| film(id, 2_000)).collect();
    load(&left, &rows).await?;
    let expected: BTreeSet<u64> = rows.iter().map(|row| row.id).collect();
    // what a node's shards have counted of its clients' pages
    let client_figures = |pool: &ShoalPool<DriveDb>| {
        let mut figures = ScanFigures::default();
        for answer in pool
            .read_verb(None, shoal::server::replication::ReadVerb::Walks)
            .expect("the shards answered")
        {
            let shard: ScanFigures = serde_json::from_value(answer.expect("a shard's figures")).expect("figures read back");
            figures.absorb(&shard);
        }
        figures.client
    };
    // alone, a principal keeps the whole class
    assert_eq!(ids_once(&scan_whole(&left).await?), expected);
    let alone = client_figures(&pool);
    assert_eq!(alone.shed_share, 0, "a lone principal was shed for its share");
    assert_eq!(alone.placed_ahead, 0, "a lone principal's page was placed ahead of its own queued before it");
    // side by side, one asking eight pages at once and the other one, and each reads the table whole
    let (timed_left, timed_right) = tokio::join!(scan_whole_timed(&left, 8), scan_whole_timed(&right, 1));
    let (got_left, first_left, last_left) = timed_left?;
    let (got_right, first_right, last_right) = timed_right?;
    assert_eq!(ids_once(&got_left), expected);
    assert_eq!(ids_once(&got_right), expected);
    let figures = client_figures(&pool);
    // the page of the principal asking one was placed ahead of those of the one asking eight (O198)
    assert!(
        figures.placed_ahead > alone.placed_ahead,
        "a principal asking eight pages at once beside one asking one was never held to its share: {figures:?}"
    );
    // and neither waited for the other's scan to end before its own pages came
    assert!(
        first_right < last_left && first_left < last_right,
        "one principal's scan kept the class until it ended: {figures:?}"
    );
    drop(pool);
    Ok(())
}

/// A page of a scan of every film, whole, asked as a scan of its own: a fresh page and a fresh scan
fn film_page() -> shoal::shared::protocol::scan::ScanPage {
    use shoal::shared::partitions::PARTITION_LAYOUT;
    use shoal::shared::protocol::scan::{ScanBody, ScanPage, ScanTarget};
    use shoal::shared::traits::RkyvSupport;
    ScanPage {
        page: uuid::Uuid::now_v7(),
        scan: uuid::Uuid::now_v7(),
        target: TableId::of("Film").0,
        fingerprint: DriveDbClient::table_fingerprint_of(TableId::of("Film")).expect("the table's fingerprint"),
        layout: PARTITION_LAYOUT,
        kind: ScanTarget::Table,
        level: None,
        latency: None,
        body: ScanBody::Partitions,
        tablet_bits: 12,
        groups: false,
        rows: 0,
        answer_bytes: 0,
        work: 0,
        deadline_ms: 0,
        tablets: TabletSet::all(),
        cursors: Vec::new(),
        floors: Vec::new(),
        terms: Vec::new(),
        spec: RkyvSupport::serialize(&FilmScan::new().spec()).expect("a spec archives").to_vec().into(),
    }
}

/// A principal's one-page scans, each a new scan, are each answered within their patience beside its
/// other waiting scans: a scan shed that never asks again holds no turn
/// ([item 463](../../docs/src/appendix/resolved/scan-turn-after-asking-again.md))
///
/// A node of one executor whose scan class reads one page at once, held by a page whose reads are held.
/// Beside it the principal, every client of a node that authenticates nobody, starts a scan of the table
/// through the driver, which is shed and asks again under its identity as a client does, and ten one-page
/// scans one after another, each ask a new scan's, asked again as a new scan 20 ms after a shed. Once the
/// hold is let go every one-page scan is answered within its patience of 5 s, and the driven scan reads
/// every film once. Before the fix every one-page scan shed gave the next its turn, so none was answered.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_principals_new_scans_are_never_held_by_its_scans_that_never_ask_again() -> Result<(), TestError> {
    use shoal::server::conf::Scans;
    use shoal::shared::protocol::admin::WalkClass;
    let _turn = turn();
    let temp_dir = utils::test_dir();
    let mut conf = utils::build_config(&temp_dir).scans(Scans::default().pages_in_flight(1));
    conf.resources.cores = Some(1);
    let (client, pool) = utils::start_with_conf::<DriveDb>(conf).await?;
    let client = Arc::new(client);
    let rows: Vec<Film> = (0..300).map(|id| film(id, 200)).collect();
    load(&client, &rows).await?;
    let expected: BTreeSet<u64> = rows.iter().map(|row| row.id).collect();
    // the class's one place held by a page whose reads are held
    let table = TableId::of("Film").0;
    faults::hold_walk_reads(table, WalkClass::Scan, true);
    let holder = {
        let client = client.clone();
        tokio::spawn(async move { client.ask_scan_page(&film_page()).await })
    };
    let deadline = Instant::now() + Duration::from_secs(10);
    while faults::walk_reads_waiting() == 0 {
        assert!(Instant::now() < deadline, "the held page never reached its reads");
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    // the principal's other scan, through the driver: shed while the place is held, it asks again under
    // its own identity
    let driven = scan_whole(&client);
    // and its one-page scans, one after another, each ask a new scan's, asked again 20 ms after a shed
    let patience = Duration::from_secs(5);
    let one_page = async {
        let mut waited = Vec::new();
        for _ in 0..10 {
            let began = Instant::now();
            loop {
                match client.ask_scan_page(&film_page()).await {
                    Ok(_) => break,
                    Err(Errors::Server {
                        code: ErrorCode::Shedding,
                        ..
                    }) if began.elapsed() < patience => tokio::time::sleep(Duration::from_millis(20)).await,
                    other => panic!("a one-page scan was answered {other:?} after {:?}", began.elapsed()),
                }
            }
            waited.push(began.elapsed());
        }
        waited
    };
    // shed beside the held page for a while, then the hold let go and the held page answered
    let release = async {
        tokio::time::sleep(Duration::from_millis(300)).await;
        faults::hold_walk_reads(table, WalkClass::Scan, false);
        holder.await.expect("the held page")
    };
    let (driven, waited, held) = tokio::join!(driven, one_page, release);
    held?;
    // every one-page scan answered within its patience, and the driven scan read every film once
    assert_eq!(waited.len(), 10, "{waited:?}");
    assert_eq!(ids_once(&driven?), expected);
    drop(pool);
    Ok(())
}

/// A node's scan figures, its shards' summed
///
/// # Arguments
///
/// * `pool` - The node
fn node_scan_figures(pool: &ShoalPool<DriveDb>) -> ScanFigures {
    let mut figures = ScanFigures::default();
    for answer in pool
        .read_verb(None, shoal::server::replication::ReadVerb::Walks)
        .expect("the shards answered")
    {
        let shard: ScanFigures = serde_json::from_value(answer.expect("a shard's figures")).expect("figures read back");
        figures.absorb(&shard);
    }
    figures
}

/// A node of one executor whose scan class reads one page at once, its films loaded, and that place held
/// by a page whose reads are held: the node, a client of it and its address, and the held page's task
///
/// # Arguments
///
/// * `temp_dir` - Where the node keeps its files
async fn one_place_held(
    temp_dir: &tempfile::TempDir,
) -> Result<(ShoalPool<DriveDb>, Arc<Shoal<DriveDbClient>>, String, JoinHandle<Result<(), Errors>>), TestError> {
    use shoal::server::conf::Scans;
    use shoal::shared::protocol::admin::WalkClass;
    let mut conf = utils::build_config(temp_dir).scans(Scans::default().pages_in_flight(1));
    conf.resources.cores = Some(1);
    let mut pool = ShoalPool::<DriveDb>::start(conf)?;
    let addr = pool.ready(utils::READY_TIMEOUT)?.to_string();
    let client = Arc::new(Shoal::<DriveDbClient>::new(&addr).await?);
    let rows: Vec<Film> = (0..300).map(|id| film(id, 200)).collect();
    load(&client, &rows).await?;
    // the class's one place held by a page whose reads are held
    faults::hold_walk_reads(TableId::of("Film").0, WalkClass::Scan, true);
    let holder = {
        let client = client.clone();
        tokio::spawn(async move { client.ask_scan_page(&film_page()).await.map(|_| ()) })
    };
    let deadline = Instant::now() + Duration::from_secs(10);
    while faults::walk_reads_waiting() == 0 {
        assert!(Instant::now() < deadline, "the held page never reached its reads");
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    Ok((pool, client, addr, holder))
}

/// Wait until a node's shards have queued this many scan pages for a place since they started
///
/// # Arguments
///
/// * `pool` - The node
/// * `pages` - How many
async fn until_queued(pool: &ShoalPool<DriveDb>, pages: u64) {
    let deadline = Instant::now() + Duration::from_secs(10);
    while node_scan_figures(pool).client.queued < pages {
        assert!(Instant::now() < deadline, "only {} pages were queued", node_scan_figures(pool).client.queued);
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
}

/// A page that finds its shard's scan class full waits in the shard's queue for a place, its first draw
/// given back while it waits, and is answered once a place frees, never shed
/// ([O198](../../docs/src/appendix/optimizations.md#o198-a-page-past-a-shards-scan-places-waits-on-the-shard))
///
/// One place held: a second page, of a scan of its own, is queued and reaches no read, and the node's scan
/// budget holds the held page's draws alone meanwhile. Once the hold is let go both are answered, the second
/// counted queued and its wait counted, and nothing shed. Before O198 the second page was shed by name.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_page_past_its_shards_places_waits_and_starts_as_one_frees() -> Result<(), TestError> {
    use shoal::shared::protocol::admin::WalkClass;
    let _turn = turn();
    let temp_dir = utils::test_dir();
    let (pool, client, _addr, holder) = one_place_held(&temp_dir).await?;
    let held = node_scan_figures(&pool);
    // a second page waits in the queue rather than being shed
    let queued = {
        let client = client.clone();
        tokio::spawn(async move { client.ask_scan_page(&film_page()).await.map(|_| ()) })
    };
    until_queued(&pool, 1).await;
    let waiting = node_scan_figures(&pool);
    assert!(!queued.is_finished(), "a page past the class was answered while the class was held");
    assert_eq!(faults::walk_reads_waiting(), 1, "a queued page reached its reads");
    // its first draw given back while it waits: the budget holds the held page's draws alone
    assert_eq!(waiting.budget_used, held.budget_used, "a queued page held its first draw: {waiting:?}");
    // once the hold is let go both are answered, the second never shed
    faults::hold_walk_reads(TableId::of("Film").0, WalkClass::Scan, false);
    holder.await.expect("the held page's task")?;
    queued.await.expect("the queued page's task")?;
    let after = node_scan_figures(&pool);
    assert_eq!((after.client.queued, after.client.shed), (1, 0), "{after:?}");
    assert!(after.client.queued_us > 0, "a queued page's wait was not counted: {after:?}");
    drop(pool);
    Ok(())
}

/// A queued page whose client cancels it, or whose connection ends, holds no place in the queue and is
/// never started ([O198](../../docs/src/appendix/optimizations.md#o198-a-page-past-a-shards-scan-places-waits-on-the-shard))
///
/// One place held, and the queue's four places filled: two pages whose asks are dropped, which cancels
/// them, and two of a second connection whose asks are dropped with it, which ends it. Four pages after
/// them take the queue's places, asked again if they find it full before the shard has heard the others
/// went, and once the hold is let go they and the held page are answered, the four gone counted given up
/// and never read.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_queued_page_cancelled_holds_no_slot() -> Result<(), TestError> {
    use shoal::shared::protocol::admin::WalkClass;
    let _turn = turn();
    let temp_dir = utils::test_dir();
    let (pool, client, addr, holder) = one_place_held(&temp_dir).await?;
    // two pages of this connection queued, and two of another's
    let mut gone: Vec<JoinHandle<Result<(), Errors>>> = (0..2)
        .map(|_| {
            let client = client.clone();
            tokio::spawn(async move { client.ask_scan_page(&film_page()).await.map(|_| ()) })
        })
        .collect();
    let other = Arc::new(Shoal::<DriveDbClient>::new(&addr).await?);
    for _ in 0..2 {
        let other = other.clone();
        gone.push(tokio::spawn(async move { other.ask_scan_page(&film_page()).await.map(|_| ()) }));
    }
    drop(other);
    until_queued(&pool, 4).await;
    let before = node_scan_figures(&pool);
    // every one of them dropped: this connection's cancelled, and the other connection closed with its last
    for task in gone {
        task.abort();
        let _ = task.await;
    }
    // four pages after them take the queue's places, asked again while the shard has not heard yet
    let patience = Duration::from_secs(5);
    let mut next = Vec::new();
    for _ in 0..4 {
        let began = Instant::now();
        loop {
            // how many were queued before it asks, so its own queuing is seen whenever it lands
            let queued = node_scan_figures(&pool).client.queued;
            let client = client.clone();
            let asked = tokio::spawn(async move { client.ask_scan_page(&film_page()).await.map(|_| ()) });
            // queued, or shed for a full queue and asked again a moment later
            let deadline = Instant::now() + Duration::from_secs(5);
            let finished = loop {
                if node_scan_figures(&pool).client.queued > queued {
                    break false;
                }
                if asked.is_finished() {
                    break true;
                }
                assert!(Instant::now() < deadline, "a page was neither queued nor answered");
                tokio::time::sleep(Duration::from_millis(5)).await;
            };
            if !finished {
                next.push(asked);
                break;
            }
            match asked.await.expect("the page's task") {
                Err(Errors::Server {
                    code: ErrorCode::Shedding,
                    ..
                }) if began.elapsed() < patience => tokio::time::sleep(Duration::from_millis(20)).await,
                other => panic!("a page after the gone ones was answered {other:?} after {:?}", began.elapsed()),
            }
        }
    }
    assert_eq!(faults::walk_reads_waiting(), 1, "a queued page reached its reads");
    // once the hold is let go the held page and the four after the gone ones are answered
    faults::hold_walk_reads(TableId::of("Film").0, WalkClass::Scan, false);
    holder.await.expect("the held page's task")?;
    for page in next {
        page.await.expect("a queued page's task")?;
    }
    let after = node_scan_figures(&pool);
    // the four gone pages counted given up, and none of them read: five pages answered in all
    assert_eq!(after.scan.abandoned - before.scan.abandoned, 4, "{after:?}");
    assert_eq!(after.client.answered, 5, "{after:?}");
    drop(pool);
    Ok(())
}

/// A page past a shard's queue is shed by name, the class's pages and the queue's named in its refusal, and
/// the pages queued keep their places ([O198](../../docs/src/appendix/optimizations.md#o198-a-page-past-a-shards-scan-places-waits-on-the-shard))
///
/// One place held and four pages queued: a sixth page, of a scan that asks for the first time, is ranked
/// behind every queued one at the queue's door and shed. Once the hold is let go the held page and the
/// four queued are answered. Nothing was placed from the queue before the sixth asked, so the queue had
/// measured no drain and held four a place
/// ([O220](../../docs/src/appendix/optimizations.md#o220-a-page-shed-past-a-shards-place-queue-waits-out-its-clients-shed-wait)).
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_page_past_the_queue_is_shed_by_name() -> Result<(), TestError> {
    use shoal::shared::protocol::admin::WalkClass;
    let _turn = turn();
    let temp_dir = utils::test_dir();
    let (pool, client, _addr, holder) = one_place_held(&temp_dir).await?;
    let queued: Vec<JoinHandle<Result<(), Errors>>> = (0..4)
        .map(|_| {
            let client = client.clone();
            tokio::spawn(async move { client.ask_scan_page(&film_page()).await.map(|_| ()) })
        })
        .collect();
    until_queued(&pool, 4).await;
    // the next is shed, naming the class's pages and the queue's
    match client.ask_scan_page(&film_page()).await {
        Err(Errors::Server {
            code: ErrorCode::Shedding,
            msg,
            ..
        }) => assert!(msg.contains("reading 1 scan pages and holds 4 more waiting for a place"), "{msg}"),
        other => panic!("a page past the queue was answered {:?}", other.map(|_| ())),
    }
    faults::hold_walk_reads(TableId::of("Film").0, WalkClass::Scan, false);
    holder.await.expect("the held page's task")?;
    for page in queued {
        page.await.expect("a queued page's task")?;
    }
    let after = node_scan_figures(&pool);
    assert_eq!((after.client.queued, after.client.answered, after.client.shed), (4, 5, 1), "{after:?}");
    assert_eq!(after.scan.shed_full, 1, "{after:?}");
    // four a place with no drain measured, and no more (O220)
    assert_eq!(after.client.queue_peak, 4, "{after:?}");
    drop(pool);
    Ok(())
}

/// An actor's page of a whole scan, read at a latency level or at its kind's default, Bulk, for none
///
/// # Arguments
///
/// * `latency` - The level it names, if any
fn actor_page(latency: Option<LatencyLevel>) -> shoal::shared::protocol::scan::ScanPage {
    use shoal::shared::partitions::PARTITION_LAYOUT;
    use shoal::shared::protocol::scan::{ScanBody, ScanPage, ScanTarget};
    use shoal::shared::traits::RkyvSupport;
    // the film page's shape, of the other table, at the level asked
    ScanPage {
        target: TableId::of("Actor").0,
        fingerprint: DriveDbClient::table_fingerprint_of(TableId::of("Actor")).expect("the table's fingerprint"),
        layout: PARTITION_LAYOUT,
        kind: ScanTarget::Table,
        latency,
        body: ScanBody::Partitions,
        spec: RkyvSupport::serialize(&ActorScan::new().spec()).expect("a spec archives").to_vec().into(),
        ..film_page()
    }
}

/// A Standard scan's page takes a place ahead of every Bulk page waiting for one: each latency level keeps a shard's
/// scan places of its own, so a Standard page waits behind no Bulk page, read or queued
/// ([F178](../../docs/src/features/latency-levels-places-and-budget.md))
///
/// One place a level held by a Bulk page whose reads are held, and the queue's four places filled by Bulk pages,
/// three of films and one of actors. A Standard page of actors, whose reads nothing holds, is answered at once while
/// every Bulk page still waits, the Bulk actors' page among them, so the level decides and not the table. Once the
/// hold is let go every Bulk page is answered. Before F178 the Standard page met the queue full and was shed by name.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_standard_scans_page_takes_a_place_ahead_of_every_bulk_page_waiting_for_one() -> Result<(), TestError> {
    use shoal::shared::protocol::admin::WalkClass;
    let _turn = turn();
    let temp_dir = utils::test_dir();
    let (pool, client, _addr, holder) = one_place_held(&temp_dir).await?;
    // some actors, whose reads nothing holds
    let mut bundle = client.query();
    for id in 0..50 {
        bundle = bundle.add(Actor {
            id,
            name: format!("actor {id}"),
        });
    }
    let mut answers = client.send(bundle).await?;
    while let Some(answer) = answers.next().await? {
        assert!(answer.error().is_none(), "an actor's write failed");
    }
    // the queue's four places filled by Bulk pages: three of films, then one of actors
    let mut waiting: Vec<JoinHandle<Result<(), Errors>>> = (0..3)
        .map(|_| {
            let client = client.clone();
            tokio::spawn(async move { client.ask_scan_page(&film_page()).await.map(|_| ()) })
        })
        .collect();
    until_queued(&pool, 3).await;
    waiting.push({
        let client = client.clone();
        tokio::spawn(async move { client.ask_scan_page(&actor_page(None)).await.map(|_| ()) })
    });
    until_queued(&pool, 4).await;
    // a Standard page of actors is answered at once, taking a place of its own level
    let began = Instant::now();
    let standard = tokio::time::timeout(
        Duration::from_secs(2),
        client.ask_scan_page(&actor_page(Some(LatencyLevel::Standard))),
    )
    .await;
    match standard {
        Ok(Ok(_)) => (),
        Ok(Err(error)) => panic!("the Standard page beside four queued Bulk pages was answered {error:?}"),
        Err(_) => panic!("the Standard page waited past 2 s behind the Bulk pages"),
    }
    let answered_in = began.elapsed();
    // while every Bulk page still waits, none queued past the four, and the Standard page never queued
    assert!(!holder.is_finished(), "the held page was answered before its hold was let go");
    assert!(waiting.iter().all(|page| !page.is_finished()), "a queued Bulk page was answered ahead of the hold");
    let figures = node_scan_figures(&pool);
    assert_eq!(figures.client.queued, 4, "{figures:?}");
    // the hold let go: the held page and every queued Bulk page answered
    faults::hold_walk_reads(TableId::of("Film").0, WalkClass::Scan, false);
    holder.await.expect("the held page's task")?;
    for page in waiting {
        page.await.expect("a queued page's task")?;
    }
    let after = node_scan_figures(&pool);
    assert_eq!(after.client.answered, 6, "{after:?}");
    assert!(answered_in < Duration::from_secs(2), "{answered_in:?}");
    drop(pool);
    Ok(())
}

/// A shard's place queue drain set for every shard of this binary, put back to each shard's own measure when
/// dropped, however the test that set it ends
/// ([O220](../../docs/src/appendix/optimizations.md#o220-a-page-shed-past-a-shards-place-queue-waits-out-its-clients-shed-wait))
struct DrainSet;

impl DrainSet {
    /// Have every shard's place queue take this as the time between pages placed from it
    ///
    /// # Arguments
    ///
    /// * `every` - The time between placements
    fn new(every: Duration) -> Self {
        faults::set_queue_drain(Some(every));
        DrainSet
    }
}

impl Drop for DrainSet {
    /// Let every shard measure its own place queue's drain again
    fn drop(&mut self) {
        faults::set_queue_drain(None);
    }
}

/// While a shard's place queue drains faster than a client's least shed wait, a page past four a place is
/// queued, not shed, and answered once a place frees
/// ([O220](../../docs/src/appendix/optimizations.md#o220-a-page-shed-past-a-shards-place-queue-waits-out-its-clients-shed-wait))
///
/// One place held, and the queue taken to drain a page every 100 µs, so it holds twenty: six pages past the
/// place, of scans of their own, are all queued and none shed, the queue holding all six at once. Once the hold
/// is let go the held page and the six queued are answered. Before O220 the queue held four, and the fifth and
/// sixth were shed by name, as `a_page_past_the_queue_is_shed_by_name`'s sixth still is with no drain measured.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_page_past_four_a_place_waits_while_the_queue_drains_fast() -> Result<(), TestError> {
    use shoal::shared::protocol::admin::WalkClass;
    let _turn = turn();
    let temp_dir = utils::test_dir();
    let (pool, client, _addr, holder) = one_place_held(&temp_dir).await?;
    // the queue taken to drain a page every 100 µs, put back however the test ends
    let _drain = DrainSet::new(Duration::from_micros(100));
    let queued: Vec<JoinHandle<Result<(), Errors>>> = (0..6)
        .map(|_| {
            let client = client.clone();
            tokio::spawn(async move { client.ask_scan_page(&film_page()).await.map(|_| ()) })
        })
        .collect();
    until_queued(&pool, 6).await;
    let waiting = node_scan_figures(&pool);
    // none shed, every one waiting in the queue at once, and none reaching its reads
    assert_eq!((waiting.client.shed, waiting.scan.shed_full), (0, 0), "{waiting:?}");
    assert_eq!(waiting.client.queue_peak, 6, "{waiting:?}");
    assert_eq!(faults::walk_reads_waiting(), 1, "a queued page reached its reads");
    // once the hold is let go the held page and the six queued are answered
    faults::hold_walk_reads(TableId::of("Film").0, WalkClass::Scan, false);
    holder.await.expect("the held page's task")?;
    for page in queued {
        page.await.expect("a queued page's task")?;
    }
    let after = node_scan_figures(&pool);
    assert_eq!((after.client.queued, after.client.answered, after.client.shed), (6, 7, 0), "{after:?}");
    drop(pool);
    Ok(())
}

/// An answer of another kind under a scan page's id is refused at its opener, before anything is
/// allocated for its body ([item 388](../../docs/src/appendix/resolved/scan-body-held-to-its-page.md))
///
/// A forwarder puts an opener of a get's answer declaring 900 MiB, within what the client takes of a
/// get's answer, in place of the first answer a page streams, and passes on none of that page's
/// data frames. The scan ends by name at once: it never reserves the body and waits for it.
#[tokio::test]
async fn an_answer_of_another_kind_to_a_page_is_refused_before_it_is_allocated() -> Result<(), TestError> {
    let _turn = turn();
    let temp_dir = utils::test_dir();
    let (_direct, pool, addr, _rows) = start(&temp_dir, 300, 8_000).await?;
    let meddler = Meddler::start(&addr, Meddle::Disguise).await?;
    let client = Shoal::<DriveDbClient>::new(&meddler.addr).await?;
    let mut scan = client.scan(FilmScan::new()).start().await?;
    // the scan ends well inside the 45 s an ask waits for its answer
    let ended = tokio::time::timeout(Duration::from_secs(10), async {
        while let Some(row) = scan.next().await {
            if let Err(error) = row {
                return Some(error);
            }
        }
        None
    })
    .await
    .expect("the scan waited for a body of another kind of answer");
    assert!(meddler.meddled(), "no answer went through the forwarder streamed");
    // refused by the client, by name, and not as a server's refusal
    let error = ended.expect("the scan ended by an error");
    assert!(!matches!(error, Errors::Server { .. }), "{error:?}");
    assert!(error.to_string().contains("another kind"), "{error}");
    assert!(scan.is_done());
    drop(pool);
    Ok(())
}

/// A scan never asks more pages of a connection than its node serves there
/// ([item 386](../../docs/src/appendix/resolved/scan-pages-held-to-the-bound.md))
///
/// A node of six executors serves eight pages of scans in flight a connection, and a scan named two
/// pages an executor asks them once it has learned them (one is the default since
/// [O182](../../docs/src/future-work/scans/one-stream-a-shard.md)). Read alone in pages of 64 KiB, so
/// every stream has pages to ask for the whole scan, it hands out every film once and no page of it
/// is shed: its client keeps each connection's pages to the node's bound and opens another for the
/// rest.
#[tokio::test]
async fn a_scan_asks_no_more_pages_of_a_connection_than_its_node_serves() -> Result<(), TestError> {
    let _turn = turn();
    let temp_dir = utils::test_dir();
    // a node of six executors, so a scan's two pages an executor pass eight a connection
    let mut conf = utils::build_config(&temp_dir);
    conf.resources.cores = Some(6);
    let (client, pool) = utils::start_with_conf::<DriveDb>(conf).await?;
    let rows: Vec<Film> = (0..3_000).map(|id| film(id, 8_000)).collect();
    load(&client, &rows).await?;
    // small pages, so every stream is asking for as long as the scan lasts, and two streams an
    // executor named, since one a node of six would never pass eight a connection
    let mut scan = client
        .scan(FilmScan::new())
        .page(1_000, 64 << 10, 4 << 20)
        .streams_per_shard(2)
        .start()
        .await?;
    let mut got = Vec::new();
    while let Some(row) = scan.next().await {
        got.push(row?);
    }
    assert_eq!(ids_once(&got), rows.iter().map(|row| row.id).collect::<BTreeSet<u64>>());
    let stats = scan.stats();
    assert!(stats.streams >= 12, "the scan did not reach two streams an executor: {stats:?}");
    // the node shed nothing of it, and it asked nothing again
    let mut figures = ScanFigures::default();
    for answer in pool
        .read_verb(None, shoal::server::replication::ReadVerb::Walks)
        .expect("the shards answered")
    {
        let shard: ScanFigures =
            serde_json::from_value(answer.expect("a shard's figures")).expect("figures read back");
        figures.absorb(&shard);
    }
    assert_eq!(figures.client.shed, 0, "the node shed pages of a lone scan: {:?}", figures.client);
    assert_eq!(stats.asked_again, 0, "a lone scan asked pages again: {stats:?}");
    drop(pool);
    Ok(())
}

/// A client's scan asks one page at a time of each executor unless it names more
/// ([O182](../../docs/src/future-work/scans/one-stream-a-shard.md))
///
/// A node of four executors, each admitting two pages of scans at once. A scan at the default makes
/// one stream an executor, four, and so holds half of each shard's scan class; the same scan named
/// two streams an executor makes eight. Each hands out every film once, asks no page again, and the
/// node sheds neither.
#[tokio::test]
async fn a_scan_asks_one_page_at_a_time_of_each_executor_by_default() -> Result<(), TestError> {
    let _turn = turn();
    let temp_dir = utils::test_dir();
    // a node of four executors
    let mut conf = utils::build_config(&temp_dir);
    conf.resources.cores = Some(4);
    let (client, pool) = utils::start_with_conf::<DriveDb>(conf).await?;
    let rows: Vec<Film> = (0..2_000).map(|id| film(id, 4_000)).collect();
    load(&client, &rows).await?;
    let expected: BTreeSet<u64> = rows.iter().map(|row| row.id).collect();
    // the default, and two streams an executor named, each with the streams it should make
    for (named, made) in [(None, 4), (Some(2), 8)] {
        // small pages, so every executor's streams are learned and asking for as long as the scan lasts
        let mut builder = client.scan(FilmScan::new()).page(1_000, 32 << 10, 4 << 20);
        if let Some(named) = named {
            builder = builder.streams_per_shard(named);
        }
        let mut scan = builder.start().await?;
        let mut got = Vec::new();
        while let Some(row) = scan.next().await {
            got.push(row?);
        }
        assert_eq!(ids_once(&got), expected, "a scan of {named:?} streams an executor missed films");
        // a stream an executor learned, and each settled stream shared out into the streams named
        let stats = scan.stats();
        assert_eq!(stats.streams, made, "a scan of {named:?} streams an executor made {}: {stats:?}", stats.streams);
        assert_eq!(stats.asked_again, 0, "a lone scan asked pages again: {stats:?}");
    }
    // the node shed nothing of either
    let mut figures = ScanFigures::default();
    for answer in pool
        .read_verb(None, shoal::server::replication::ReadVerb::Walks)
        .expect("the shards answered")
    {
        let shard: ScanFigures =
            serde_json::from_value(answer.expect("a shard's figures")).expect("figures read back");
        figures.absorb(&shard);
    }
    assert_eq!(figures.client.shed, 0, "the node shed pages of a lone scan: {:?}", figures.client);
    drop(pool);
    Ok(())
}

/// A client that sends no cancels keeps an abandoned page's place until its answer comes, as its node
/// keeps it, so the next page it places there is never shed for the connection's bound
/// ([Resolved #402](../../docs/src/appendix/resolved/uncancelled-page-place.md))
///
/// A node of one executor, its scan pages held before their reads, and a client built to send no
/// cancels with one connection for its scans. A scan's page reaches its reads and the scan is dropped:
/// the node still owes the page, and so the client still counts its place, until the reads are let go
/// and the page's answer gives it back.
#[tokio::test]
async fn a_client_sending_no_cancels_keeps_a_pages_place_until_its_answer() -> Result<(), TestError> {
    use shoal::shared::protocol::admin::WalkClass;
    let _turn = turn();
    let temp_dir = utils::test_dir();
    let mut conf = utils::build_config(&temp_dir);
    conf.resources.cores = Some(1);
    let (direct, pool) = utils::start_with_conf::<DriveDb>(conf).await?;
    let rows: Vec<Film> = (0..500).map(|id| film(id, 1_000)).collect();
    load(&direct, &rows).await?;
    let addr = pool.bound_addr().to_string();
    let streams = shoal::client::StreamConfig {
        scan_connections: 1,
        ..shoal::client::StreamConfig::default()
    };
    let client = Shoal::<DriveDbClient>::builder()
        .endpoint(&addr)
        .streams(streams)
        .cancel_abandoned(false)
        .build()
        .await?;
    // a page held before its reads, its scan polled until it is there
    let table = TableId::of("Film").0;
    faults::hold_walk_reads(table, WalkClass::Scan, true);
    let mut scan = client.scan(FilmScan::new()).start().await?;
    let polled = tokio::time::timeout(Duration::from_millis(300), scan.next_page()).await;
    assert!(polled.is_err(), "a held page was answered");
    let deadline = Instant::now() + Duration::from_secs(10);
    while faults::walk_reads_waiting() == 0 {
        assert!(Instant::now() < deadline, "the page never reached its reads");
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    assert_eq!(client.scan_pages_owed(), 1);
    // abandoned with no cancel sent, the node owes it still, and the client keeps its place
    drop(scan);
    tokio::time::sleep(Duration::from_millis(200)).await;
    assert_eq!(
        client.scan_pages_owed(),
        1,
        "a client that sends no cancels gave a page's place back while its node still owed the page"
    );
    // its reads let go, its answer comes and gives the place back
    faults::hold_walk_reads(table, WalkClass::Scan, false);
    let deadline = Instant::now() + Duration::from_secs(10);
    while client.scan_pages_owed() > 0 {
        assert!(Instant::now() < deadline, "the abandoned page's answer never gave its place back");
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    // and the client scans on the connection as before
    let mut scan = client.scan(FilmScan::new()).start().await?;
    let mut got = Vec::new();
    while let Some(row) = scan.next().await {
        got.push(row?);
    }
    assert_eq!(ids_once(&got), rows.iter().map(|row| row.id).collect::<BTreeSet<u64>>());
    drop(pool);
    Ok(())
}

/// A forwarder between a client and a node that passes everything on until it is told to cut every
/// connection it carries, as a lost link ends them
struct Cutter {
    /// The address a client dials
    addr: String,
    /// Told once every connection is to end
    cut: Arc<tokio::sync::Notify>,
    /// The loop accepting connections
    acceptor: JoinHandle<()>,
}

impl Cutter {
    /// Start a forwarder to a node
    ///
    /// # Arguments
    ///
    /// * `server` - The node every connection is joined to
    async fn start(server: &str) -> Result<Self, TestError> {
        let listener = TcpListener::bind("127.0.0.1:0").await?;
        let addr = listener.local_addr()?.to_string();
        let cut = Arc::new(tokio::sync::Notify::new());
        let (server, told) = (server.to_owned(), cut.clone());
        let acceptor = tokio::spawn(async move {
            while let Ok((inbound, _)) = listener.accept().await {
                let (server, told) = (server.clone(), told.clone());
                tokio::spawn(async move {
                    let Ok(outbound) = TcpStream::connect(&server).await else {
                        return;
                    };
                    let (mut from_client, mut to_server) = (inbound, outbound);
                    // both ways until either ends or the cut comes, which drops both sockets
                    tokio::select! {
                        _ = tokio::io::copy_bidirectional(&mut from_client, &mut to_server) => {}
                        () = told.notified() => {}
                    }
                });
            }
        });
        Ok(Cutter { addr, cut, acceptor })
    }

    /// End every connection it carries now
    fn cut(&self) {
        self.cut.notify_waiters();
    }
}

impl Drop for Cutter {
    /// Stop accepting
    fn drop(&mut self) {
        self.acceptor.abort();
    }
}

/// A client that sends no cancels forgets a page it left to its connection's reader once that
/// connection ends, its slot and the connection with it, though the answer never came
/// ([Resolved #412](../../docs/src/appendix/resolved/left-page-slot-forgotten.md))
///
/// A node of one executor, its scan pages held before their reads, and a client built to send no
/// cancels, through a forwarder. A scan's page reaches its reads and the scan is dropped, its slot left
/// to the reader; the forwarder then cuts the connection, and the client holds no slot and no place.
#[tokio::test]
async fn a_client_sending_no_cancels_forgets_a_left_page_when_its_connection_ends() -> Result<(), TestError> {
    use shoal::shared::protocol::admin::WalkClass;
    let _turn = turn();
    let temp_dir = utils::test_dir();
    let mut conf = utils::build_config(&temp_dir);
    conf.resources.cores = Some(1);
    let (direct, pool) = utils::start_with_conf::<DriveDb>(conf).await?;
    let rows: Vec<Film> = (0..200).map(|id| film(id, 1_000)).collect();
    load(&direct, &rows).await?;
    drop(direct);
    let cutter = Cutter::start(&pool.bound_addr().to_string()).await?;
    let streams = shoal::client::StreamConfig {
        scan_connections: 1,
        ..shoal::client::StreamConfig::default()
    };
    let client = Shoal::<DriveDbClient>::builder()
        .endpoint(&cutter.addr)
        .streams(streams)
        .cancel_abandoned(false)
        .build()
        .await?;
    // a page held before its reads, its scan polled until it is there, then abandoned
    let table = TableId::of("Film").0;
    faults::hold_walk_reads(table, WalkClass::Scan, true);
    let mut scan = client.scan(FilmScan::new()).start().await?;
    let polled = tokio::time::timeout(Duration::from_millis(300), scan.next_page()).await;
    assert!(polled.is_err(), "a held page was answered");
    let deadline = Instant::now() + Duration::from_secs(10);
    while faults::walk_reads_waiting() == 0 {
        assert!(Instant::now() < deadline, "the page never reached its reads");
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    drop(scan);
    assert_eq!(client.scan_pages_owed(), 1, "the left page's place was given back before its node");
    // the connection that owed it ends, its page still held on the node
    cutter.cut();
    let deadline = Instant::now() + Duration::from_secs(10);
    let mut forgotten = false;
    while Instant::now() < deadline {
        if client.channel_slots() == 0 && client.scan_pages_owed() == 0 {
            forgotten = true;
            break;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    let (slots, places) = (client.channel_slots(), client.scan_pages_owed());
    faults::hold_walk_reads(table, WalkClass::Scan, false);
    assert!(forgotten, "a page left to a connection that ended kept {slots} slots and {places} places");
    drop(pool);
    Ok(())
}

/// A scan whose caller pauses holds no place on a connection its answers have left
/// ([item 386](../../docs/src/appendix/resolved/scan-pages-held-to-the-bound.md))
///
/// A client with one connection for its scans, eight pages' room, and a node of four executors, so
/// one scan named two streams an executor nearly fills it. Two such scans are each read a page at a
/// time until they have pages in flight and then left unpolled, together asking more than the
/// eight; a third scan on the same client, at the default of one stream an executor, is read whole
/// beside them. The paused scans' answers give their places back as they arrive, so the third never
/// waits for callers that are not polling.
#[tokio::test]
async fn a_paused_scan_holds_no_places_its_answers_left() -> Result<(), TestError> {
    let _turn = turn();
    let temp_dir = utils::test_dir();
    let mut conf = utils::build_config(&temp_dir);
    conf.resources.cores = Some(4);
    let (direct, pool) = utils::start_with_conf::<DriveDb>(conf).await?;
    let rows: Vec<Film> = (0..2_000).map(|id| film(id, 4_000)).collect();
    load(&direct, &rows).await?;
    let addr = pool.bound_addr().to_string();
    // one connection for scans: eight pages' room, which one scan's streams fill
    let streams = shoal::client::StreamConfig {
        scan_connections: 1,
        ..shoal::client::StreamConfig::default()
    };
    let client = Shoal::<DriveDbClient>::builder()
        .endpoint(&addr)
        .streams(streams)
        .build()
        .await?;
    // two scans of two streams an executor, each read until its executors' streams have pages in
    // flight, then paused: sixteen asks between them, past the connection's eight
    let mut paused = Vec::new();
    for _ in 0..2 {
        let mut scan = client
            .scan(FilmScan::new())
            .page(1_000, 32 << 10, 4 << 20)
            .streams_per_shard(2)
            .start()
            .await?;
        // far enough that every executor's two streams are learned and asking
        for _ in 0..40 {
            scan.next_page().await.expect("a page")?;
        }
        paused.push(scan);
    }
    // their asks in flight are answered while nobody polls them, and give their places back as
    // their answers arrive, whether or not anyone polls them
    let deadline = std::time::Instant::now() + Duration::from_secs(10);
    while client.scan_pages_owed() > 0 {
        assert!(
            std::time::Instant::now() < deadline,
            "paused scans held {} places after their answers came",
            client.scan_pages_owed()
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    // so a third scan reads the table whole on every place
    let second = tokio::time::timeout(Duration::from_secs(20), async {
        let mut scan = client.scan(FilmScan::new()).start().await?;
        let mut got = Vec::new();
        while let Some(row) = scan.next().await {
            got.push(row?);
        }
        Ok::<_, Errors>(got)
    })
    .await
    .expect("a scan waited for places paused scans' answers had left")?;
    assert_eq!(ids_once(&second), rows.iter().map(|row| row.id).collect::<BTreeSet<u64>>());
    // and the paused scans finish as they would have
    for mut scan in paused {
        let mut rest = Vec::new();
        while let Some(row) = scan.next().await {
            rest.push(row?);
        }
        assert!(!rest.is_empty(), "a paused scan had nothing left to read");
    }
    drop(pool);
    Ok(())
}

/// A tablet another executor hosts is asked in a stream of its own
///
/// A node of two executors: the scan's first page is refused the other executor's tablets
/// `HostedElsewhere`, which become a stream, and both streams read the table between them. In
/// rows and in partitions the scan hands out the same films.
#[tokio::test]
async fn a_tablet_another_shard_hosts_is_asked_in_a_stream_of_its_own() -> Result<(), TestError> {
    let _turn = turn();
    let temp_dir = utils::test_dir();
    let (client, pool, _, rows) = start(&temp_dir, 800, 2_000).await?;
    let expected: BTreeSet<u64> = rows.iter().map(|row| row.id).collect();
    let mut scan = client.scan(FilmScan::new()).streams_per_shard(1).start().await?;
    let mut got = Vec::new();
    while let Some(row) = scan.next().await {
        got.push(row?);
    }
    assert_eq!(ids_once(&got), expected);
    let stats = scan.stats();
    assert!(stats.hosted_elsewhere > 0, "no tablet was another executor's: {stats:?}");
    assert_eq!(stats.streams, 2, "a stream an executor: {stats:?}");
    // the same films in partitions
    let mut scan = client.scan(FilmScan::new().partitions()).start().await?;
    let mut whole = Vec::new();
    while let Some(row) = scan.next().await {
        whole.push(row?);
    }
    whole.sort_by_key(|row| row.id);
    got.sort_by_key(|row| row.id);
    assert_eq!(whole, got);
    // and a projection of them, by a filter
    let filter = FilmFilter {
        year: Some(vec![1990, 1991]),
        ..Default::default()
    };
    let mut scan = client
        .scan(FilmScan::new().filters(filter).projection::<FilmTitle>().limit(7))
        .start()
        .await?;
    let mut titles = Vec::new();
    while let Some(row) = scan.next().await {
        titles.push(row?);
    }
    assert_eq!(titles.len(), 7, "a scan hands out no more than its limit");
    assert!(titles.iter().all(|title| matches!(1980 + title.id % 40, 1990 | 1991)));
    drop(pool);
    Ok(())
}

/// A scan split in parts reads every tablet once
#[tokio::test]
async fn a_scan_split_in_parts_reads_every_tablet_once() -> Result<(), TestError> {
    let _turn = turn();
    let temp_dir = utils::test_dir();
    let (client, pool, _, rows) = start(&temp_dir, 800, 2_000).await?;
    let parts = client.scan(FilmScan::new()).split(3);
    assert_eq!(parts.len(), 3);
    // the parts' tablets are disjoint and are every tablet
    let mut seen = TabletSet::new();
    for part in &parts {
        for tablet in part.reads().iter() {
            assert!(!seen.contains(tablet), "tablet {tablet} is in two parts");
            seen.insert(tablet);
        }
    }
    assert_eq!(seen, TabletSet::all());
    // each part run by a worker of its own
    let workers = parts.into_iter().map(|part| async move {
        let mut scan = part.start().await?;
        let mut got = Vec::new();
        while let Some(row) = scan.next().await {
            got.push(row?);
        }
        Ok::<_, Errors>(got)
    });
    let mut got = Vec::new();
    for part in futures::future::join_all(workers).await {
        let part = part?;
        // a part's films are those of its own tablets
        got.extend(part);
    }
    let expected: BTreeSet<u64> = rows.iter().map(|row| row.id).collect();
    assert_eq!(ids_once(&got), expected);
    drop(pool);
    Ok(())
}

/// A scan beside writes and deletes hands out every live partition once, held to the scan oracle
///
/// One writer sets and removes films in a few tablets while each of those tablets is scanned a
/// page at a time. The test's own count of acknowledged writes is the clock: a write's index is
/// its place in the writer's order, and a page's boundary is the count when its page was asked
/// for, which the page read no earlier than. The oracle judges P20 to P22 from that history.
#[tokio::test]
async fn a_scan_hands_out_every_live_partition_once() -> Result<(), TestError> {
    let _turn = turn();
    let temp_dir = utils::test_dir();
    let (client, pool, addr, _) = start(&temp_dir, 0, 0).await?;
    // films of four tablets, enough in each for several pages
    let mut by_tablet: BTreeMap<u16, Vec<u64>> = BTreeMap::new();
    for id in 0..400_000u64 {
        let tablet = tablet_of(film(id, 0).get_partition_key()) as u16;
        if tablet % 1024 == 7 {
            by_tablet.entry(tablet).or_default().push(id);
        }
    }
    assert_eq!(by_tablet.len(), 4);
    let ids: Vec<u64> = by_tablet.values().flatten().copied().collect();
    // the clock: how many writes were acknowledged, and every write in the writer's order
    let acked = Arc::new(AtomicU64::new(0));
    let writes = Arc::new(Mutex::new(Vec::<ScanWrite>::new()));
    let stop = Arc::new(AtomicBool::new(false));
    // one write: a film set to a value, or removed
    async fn write(
        client: &Shoal<DriveDbClient>,
        id: u64,
        value: Option<u64>,
        acked: &AtomicU64,
        writes: &Mutex<Vec<ScanWrite>>,
    ) -> Result<(), TestError> {
        let key = film(id, 0).get_partition_key();
        let index = acked.load(Ordering::SeqCst) + 1;
        // recorded before it is sent, since a page may read it before its answer comes back
        writes.lock().unwrap().push(ScanWrite {
            group: 1,
            tablet: tablet_of(key) as u16,
            key,
            index,
            value,
        });
        match value {
            Some(value) => {
                let mut row = film(id, 300);
                row.year = value as u32;
                client.send_one(row).await?;
            }
            None => {
                client.send_one(FilmDelete::new(id)).await?;
            }
        }
        acked.store(index, Ordering::SeqCst);
        Ok(())
    }
    // every film written once before the scan begins
    for id in &ids {
        write(&client, *id, Some(1), &acked, &writes).await?;
    }
    // then a writer that keeps setting and removing every third film
    let writer = {
        let (acked, writes, stop, ids) = (acked.clone(), writes.clone(), stop.clone(), ids.clone());
        let client = Shoal::<DriveDbClient>::new(&addr).await?;
        tokio::spawn(async move {
            let mut round = 2u64;
            while !stop.load(Ordering::SeqCst) {
                for id in ids.iter().step_by(3) {
                    // removed on every other round, set on the rest
                    let value = (round % 2 == 0).then_some(round);
                    write(&client, *id, value, &acked, &writes).await?;
                }
                round += 1;
            }
            Ok::<_, TestError>(())
        })
    };
    // each tablet scanned alone, a page at a time, so a page's place is known
    let mut history = ScanHistory::default();
    for tablet in by_tablet.keys() {
        history.tablets.insert(*tablet, 1);
        let only: TabletSet = [*tablet].into_iter().collect();
        let mut scan = client
            .scan(FilmScan::new())
            .tablets(only)
            .page(8, 0, 0)
            .start()
            .await?;
        let mut after = None;
        loop {
            let asked = acked.load(Ordering::SeqCst);
            let Some(page) = scan.next_page().await else {
                break;
            };
            let page = page?;
            let settled = acked.load(Ordering::SeqCst);
            // where the scan stands in the tablet after the page, from its token
            let token = ScanToken::decode(&scan.checkpoint()).expect("a scan's own token reads");
            let next = if token.unfinished.contains(*tablet) {
                token.cursors.first().map(|cursor| cursor.key)
            } else {
                None
            };
            // a page that covered nothing is no page of the walk
            if next == after && page.is_empty() && token.unfinished.contains(*tablet) {
                continue;
            }
            let mut partitions: Vec<(u64, u64)> = page
                .iter()
                .map(|row| (row.get_partition_key(), u64::from(row.year)))
                .collect();
            partitions.sort_unstable();
            history.pages.push(ModelPage {
                group: 1,
                tablet: *tablet,
                boundary: asked,
                asked,
                settled,
                after,
                next,
                partitions,
            });
            after = next;
        }
    }
    stop.store(true, Ordering::SeqCst);
    writer.await.expect("the writer ran")?;
    history.writes = writes.lock().unwrap().clone();
    assert!(history.pages.len() > by_tablet.len(), "no tablet took more than a page");
    assert!(history.writes.len() > ids.len(), "nothing was written beside the scan");
    if let Err(violation) = check(&history) {
        panic!("the scan broke its contract: {violation:?}");
    }
    drop(pool);
    Ok(())
}

/// A scan needs its grant: `read` without `scan` is refused by name, on a standalone node from
/// its file, and `scan` or `all` scans
#[tokio::test]
async fn a_scan_needs_its_grant() -> Result<(), TestError> {
    let _turn = turn();
    let temp_dir = utils::test_dir();
    let password = "correct horse battery staple";
    let auth = Auth::default()
        .required(true)
        .user("reader", password)
        .user("scanner", password)
        .user("owner", password)
        .grant("reader", "Film", Privileges::READ)
        .grant("scanner", "Film", Privileges::READ.union(Privileges::SCAN))
        .grant("owner", "Film", Privileges::ALL);
    let conf = utils::build_config(&temp_dir).auth(auth);
    let mut pool = ShoalPool::<DriveDb>::start(conf)?;
    let addr = pool.ready(utils::READY_TIMEOUT)?.to_string();
    let connect = |user: &'static str| {
        let addr = addr.clone();
        async move { Shoal::<DriveDbClient>::with_credentials(&addr, Credentials::scram(user, password)).await }
    };
    let owner = connect("owner").await?;
    let rows: Vec<Film> = (0..50).map(|id| film(id, 100)).collect();
    load(&owner, &rows).await?;
    // a reader gets a film by its key, and is refused a scan of the same table by name
    let reader = connect("reader").await?;
    let got = reader.send_one(FilmGet::new(vec![7])).await?;
    assert!(got.access::<Film>()?.is_some_and(|films| films.len() == 1));
    let mut scan = reader.scan(FilmScan::new()).start().await?;
    match scan.next().await {
        Some(Err(Errors::Server { code, msg, .. })) => {
            assert_eq!(code, ErrorCode::Unauthorized, "{msg}");
            assert!(msg.contains("scan") && msg.contains("Film"), "{msg}");
        }
        other => panic!("a reader's scan was not refused: {:?}", other.map(|row| row.map(|film| film.id))),
    }
    assert!(scan.next().await.is_none(), "a refused scan went on");
    // `scan` scans, and so does `all`
    for user in ["scanner", "owner"] {
        let client = connect(user).await?;
        let mut scan = client.scan(FilmScan::new()).start().await?;
        let mut got = Vec::new();
        while let Some(row) = scan.next().await {
            got.push(row?);
        }
        assert_eq!(ids_once(&got).len(), rows.len(), "{user} could not scan");
    }
    // and nobody scans a table it holds nothing on
    let scanner = connect("scanner").await?;
    let mut scan = scanner.scan(ActorScan::new()).start().await?;
    assert!(matches!(
        scan.next().await,
        Some(Err(Errors::Server { code: ErrorCode::Unauthorized, .. }))
    ));
    drop(pool);
    Ok(())
}

/// A scan at Critical needs `critical` on its table beside `scan`, which `all` never implies: without it its first page
/// is refused `Unauthorized` by name and the scan goes no further; with it, it reads every row; and a scan at Bulk, or
/// at none, needs nothing past `scan` ([F173](../../docs/src/features/latency-levels-on-the-wire.md)), ~~or
/// Standard~~, which needs `standard` or `critical` since Resolved #537 (`a_standard_scan_needs_its_grant`)
#[tokio::test]
async fn a_critical_scan_needs_its_grant() -> Result<(), TestError> {
    let _turn = turn();
    let temp_dir = utils::test_dir();
    let password = "correct horse battery staple";
    let auth = Auth::default()
        .required(true)
        .user("owner", password)
        .user("pager", password)
        .grant("owner", "Film", Privileges::ALL)
        .grant("pager", "Film", Privileges::ALL.union(Privileges::CRITICAL));
    let conf = utils::build_config(&temp_dir).auth(auth);
    let mut pool = ShoalPool::<DriveDb>::start(conf)?;
    let addr = pool.ready(utils::READY_TIMEOUT)?.to_string();
    let connect = |user: &'static str| {
        let addr = addr.clone();
        async move { Shoal::<DriveDbClient>::with_credentials(&addr, Credentials::scram(user, password)).await }
    };
    let owner = connect("owner").await?;
    let rows: Vec<Film> = (0..50).map(|id| film(id, 100)).collect();
    load(&owner, &rows).await?;
    // the owner's scan at Critical is refused by name
    let mut scan = owner.scan(FilmScan::new()).latency(LatencyLevel::Critical).start().await?;
    match scan.next().await {
        Some(Err(Errors::Server { code, msg, .. })) => {
            assert_eq!(code, ErrorCode::Unauthorized, "{msg}");
            assert!(msg.contains("scan Film at critical"), "{msg}");
        }
        other => panic!("a scan at critical was not refused: {:?}", other.map(|row| row.map(|film| film.id))),
    }
    assert!(scan.next().await.is_none(), "a refused scan went on");
    // at Bulk it reads every row, and Standard takes a grant of its own since Resolved #537
    for level in [LatencyLevel::Bulk] {
        let mut scan = owner.scan(FilmScan::new()).latency(level).start().await?;
        let mut got = Vec::new();
        while let Some(row) = scan.next().await {
            got.push(row?);
        }
        assert_eq!(ids_once(&got).len(), rows.len(), "the owner could not scan at {level}");
    }
    // and the pager reads every row at Critical
    let pager = connect("pager").await?;
    let mut scan = pager.scan(FilmScan::new()).latency(LatencyLevel::Critical).start().await?;
    let mut got = Vec::new();
    while let Some(row) = scan.next().await {
        got.push(row?);
    }
    assert_eq!(ids_once(&got).len(), rows.len(), "the pager could not scan at critical");
    drop(pool);
    Ok(())
}

/// A whole scan or an aggregate at Standard, above its kind's default of Bulk, needs `standard` or `critical` on its table
/// beside `scan`, which `all` never implies: without either its first page is refused `Unauthorized` by name, naming
/// `standard`, and goes no further; unnamed or at Bulk it reads every row as before; and once granted `standard` a
/// principal's scan at Standard beside another principal's at Bulk is served at Standard, its pages counted there
/// ([Resolved #537](../../docs/src/appendix/resolved/standard-scans-granted.md), Q67)
#[tokio::test]
async fn a_standard_scan_needs_its_grant() -> Result<(), TestError> {
    let _turn = turn();
    let temp_dir = utils::test_dir();
    let password = "correct horse battery staple";
    let auth = Auth::default()
        .required(true)
        .user("owner", password)
        .user("stander", password)
        .user("pager", password)
        .grant("owner", "Film", Privileges::ALL)
        .grant("stander", "Film", Privileges::ALL.union(Privileges::STANDARD))
        .grant("pager", "Film", Privileges::ALL.union(Privileges::CRITICAL));
    let conf = utils::build_config(&temp_dir).auth(auth);
    let mut pool = ShoalPool::<DriveDb>::start(conf)?;
    let addr = pool.ready(utils::READY_TIMEOUT)?.to_string();
    let connect = |user: &'static str| {
        let addr = addr.clone();
        async move { Shoal::<DriveDbClient>::with_credentials(&addr, Credentials::scram(user, password)).await }
    };
    let owner = connect("owner").await?;
    let rows: Vec<Film> = (0..50).map(|id| film(id, 100)).collect();
    load(&owner, &rows).await?;
    // the owner's scan at Standard is refused by name, and goes no further
    let mut scan = owner.scan(FilmScan::new()).latency(LatencyLevel::Standard).start().await?;
    match scan.next().await {
        Some(Err(Errors::Server { code, msg, .. })) => {
            assert_eq!(code, ErrorCode::Unauthorized, "{msg}");
            assert!(msg.contains("scan Film at standard"), "{msg}");
        }
        other => panic!("a scan at standard was not refused: {:?}", other.map(|row| row.map(|film| film.id))),
    }
    assert!(scan.next().await.is_none(), "a refused scan went on");
    // and so is its aggregate at Standard
    let mut aggregate = owner
        .aggregate(FilmScan::new(), Aggregates::new().sum(FilmAggregate::Year))
        .latency(LatencyLevel::Standard)
        .start()
        .await?;
    match aggregate.next().await {
        Some(Err(Errors::Server { code, msg, .. })) => {
            assert_eq!(code, ErrorCode::Unauthorized, "{msg}");
            assert!(msg.contains("scan Film at standard"), "{msg}");
        }
        other => panic!("an aggregate at standard was not refused: {:?}", other.map(|partial| partial.is_ok())),
    }
    drop((scan, aggregate));
    // unnamed and at Bulk the owner reads every row as before
    for level in [None, Some(LatencyLevel::Bulk)] {
        let mut builder = owner.scan(FilmScan::new());
        if let Some(level) = level {
            builder = builder.latency(level);
        }
        let mut scan = builder.start().await?;
        let mut got = Vec::new();
        while let Some(row) = scan.next().await {
            got.push(row?);
        }
        assert_eq!(ids_once(&got).len(), rows.len(), "the owner could not scan at {level:?}");
    }
    // the stander, granted `standard`, scans at Standard beside the owner's scan at Bulk, and each reads every row
    let stander = connect("stander").await?;
    let before = level_figures(&pool);
    let read = |client: Shoal<DriveDbClient>, level: LatencyLevel| async move {
        let mut scan = client.scan(FilmScan::new()).latency(level).start().await?;
        let mut got = Vec::new();
        while let Some(row) = scan.next().await {
            got.push(row?);
        }
        Ok::<_, TestError>(got)
    };
    let (standard, bulk) = tokio::join!(read(stander, LatencyLevel::Standard), read(owner, LatencyLevel::Bulk));
    assert_eq!(ids_once(&standard?).len(), rows.len(), "the stander could not scan at standard");
    assert_eq!(ids_once(&bulk?).len(), rows.len(), "the owner could not scan at bulk beside it");
    // and its pages were served at Standard, the owner's at Bulk
    let after = level_figures(&pool);
    assert!(
        after.standard.pages > before.standard.pages,
        "the stander's scan was not served at standard: {before:?} then {after:?}"
    );
    assert!(after.bulk.pages > before.bulk.pages, "the owner's scan was not served at bulk: {before:?} then {after:?}");
    assert_eq!(after.critical.pages, before.critical.pages, "a page was served at critical: {after:?}");
    // the pager, whose `critical` admits Standard too, reads every row at Standard
    let pager = connect("pager").await?;
    let mut scan = pager.scan(FilmScan::new()).latency(LatencyLevel::Standard).start().await?;
    let mut got = Vec::new();
    while let Some(row) = scan.next().await {
        got.push(row?);
    }
    assert_eq!(ids_once(&got).len(), rows.len(), "the pager could not scan at standard");
    drop(pool);
    Ok(())
}

/// Every shard's figures by latency level, summed
/// ([Resolved #537](../../docs/src/appendix/resolved/standard-scans-granted.md))
///
/// # Arguments
///
/// * `pool` - The node
fn level_figures(pool: &ShoalPool<DriveDb>) -> LevelsFigures {
    let mut figures = LevelsFigures::default();
    for answer in pool
        .read_verb(None, shoal::server::replication::ReadVerb::Levels)
        .expect("the shards answered")
    {
        let shard: LevelsFigures =
            serde_json::from_value(answer.expect("a shard's figures")).expect("figures read back");
        figures.absorb(&shard);
    }
    figures
}

/// A get with no keys is still refused: it is answered `InvalidRequest` by name, reads nothing
/// of its table, with a filter every row passes or without, and no page of a scan runs for it
///
/// Before item 381's fix such a get was routed to no shard and never answered at all.
#[tokio::test]
async fn a_get_with_no_keys_is_still_refused() -> Result<(), TestError> {
    let _turn = turn();
    let temp_dir = utils::test_dir();
    let (client, pool, _, _) = start(&temp_dir, 200, 100).await?;
    let filter = FilmFilter {
        year: Some((1980..2020).collect()),
        ..Default::default()
    };
    for get in [FilmGet::new(Vec::new()), FilmGet::new(Vec::new()).filters(filter)] {
        let answered = tokio::time::timeout(Duration::from_secs(10), client.send_one(get)).await;
        let refusal = match answered.expect("a get that names no key was never answered") {
            Ok(response) => {
                let refusal = response.error().map(|error| (error.code(), error.msg.to_string()));
                refusal.expect("a get that names no key was answered as though it read")
            }
            Err(Errors::Server { code, msg, .. }) => (code, msg),
            Err(other) => return Err(other.into()),
        };
        assert_eq!(refusal.0, ErrorCode::InvalidRequest, "{}", refusal.1);
        assert!(refusal.1.contains("no partition key"), "{}", refusal.1);
    }
    // a get that names a key beside it in the same bundle is answered as ever
    let mut answers = client
        .send(client.query().add(FilmGet::new(Vec::new())).add(FilmGet::new(vec![3])))
        .await?;
    let (mut refused, mut read) = (0, 0);
    while let Some(answer) = answers.next().await? {
        match answer.error() {
            Some(_) => refused += 1,
            None => read += answer.access::<Film>()?.map_or(0, |films| films.len()),
        }
    }
    assert_eq!((refused, read), (1, 1));
    // and none of it ran as a scan
    let mut figures = ScanFigures::default();
    for answer in pool
        .read_verb(None, shoal::server::replication::ReadVerb::Walks)
        .expect("the shards answered")
    {
        let shard: ScanFigures =
            serde_json::from_value(answer.expect("a shard's figures")).expect("figures read back");
        figures.absorb(&shard);
    }
    assert_eq!(figures.client.answered, 0, "a get ran a scan's page");
    drop(pool);
    Ok(())
}

/// Every shard's scan figures, summed
///
/// # Arguments
///
/// * `pool` - The node
fn scan_figures(pool: &ShoalPool<DriveDb>) -> ScanFigures {
    let mut figures = ScanFigures::default();
    for answer in pool
        .read_verb(None, shoal::server::replication::ReadVerb::Walks)
        .expect("the shards answered")
    {
        let shard: ScanFigures =
            serde_json::from_value(answer.expect("a shard's figures")).expect("figures read back");
        figures.absorb(&shard);
    }
    figures
}

/// A scan's pages count their merges' own cpu and their tasks' own cpu on their shards, each read
/// across its polls alone, so a scan that read every film spent some of each, and none of it is
/// counted as a driver's ([F157](../../docs/src/features/scan-cpu-by-part.md))
#[tokio::test]
async fn a_scans_pages_count_their_merges_and_tasks_own_cpu() -> Result<(), TestError> {
    let _turn = turn();
    let temp_dir = utils::test_dir();
    let (client, pool, _, rows) = start(&temp_dir, 2_000, 1_000).await?;
    let before = scan_figures(&pool);
    // a scan of every film, and one whose filter keeps none, which reads every row as much
    let got = scan_whole(&client).await?;
    assert_eq!(ids_once(&got).len(), rows.len());
    let filter = FilmFilter {
        year: Some(vec![1]),
        ..Default::default()
    };
    let mut none = client.scan(FilmScan::new().filters(filter)).start().await?;
    while let Some(row) = none.next().await {
        panic!("a filter of no year kept {:?}", row?.id);
    }
    let after = scan_figures(&pool);
    let (merges, tasks) = (
        after.scan.merge_cpu_ns - before.scan.merge_cpu_ns,
        after.scan.task_cpu_ns - before.scan.task_cpu_ns,
    );
    // each part spent something on its shards' cpus, never a second for 4,000 rows
    assert!(merges > 0 && tasks > 0, "merges {merges} ns and tasks {tasks} ns over two scans");
    assert!(tasks < 1_000_000_000 && merges < 1_000_000_000, "merges {merges} ns and tasks {tasks} ns");
    // and a driver read nothing, so neither counted a driver's work
    assert_eq!(after.driver.task_cpu_ns, 0);
    assert_eq!(after.driver.merge_cpu_ns, before.driver.merge_cpu_ns);
    drop(pool);
    Ok(())
}

/// SHQL's `SCAN` names a table, filters by its filter fields, keeps a limit, and refuses a key;
/// `SELECT` without a key is still an error and never a scan
#[tokio::test]
async fn shql_scan_names_filters_and_refuses_a_key() -> Result<(), TestError> {
    let _turn = turn();
    let temp_dir = utils::test_dir();
    let (client, pool, _, rows) = start(&temp_dir, 400, 500).await?;
    // every row of the table, each as its values under the table's headers
    let scan = DriveDbClient::parse_scan("SCAN Film;").expect("a scan of a table parses");
    assert_eq!(scan.table_name, "Film");
    assert_eq!(scan.headers, vec!["id", "year", "title", "body"]);
    let mut all = client.scan_shql(scan).start().await?;
    let mut ids = BTreeSet::new();
    while let Some(row) = all.next().await {
        let row = row?;
        assert_eq!(row.len(), 4);
        assert!(ids.insert(row[0].parse::<u64>().expect("an id")), "a row twice");
    }
    assert_eq!(ids, rows.iter().map(|row| row.id).collect());
    // a filter field in its WHERE, several values and a limit
    let scan = DriveDbClient::parse_scan("SCAN Film WHERE year IN (1985, 1986) LIMIT 12;")
        .expect("a filtered scan parses");
    assert_eq!(scan.limit, Some(12));
    let mut some = client.scan_shql(scan).start().await?;
    let mut got = Vec::new();
    while let Some(row) = some.next().await {
        got.push(row?);
    }
    assert_eq!(got.len(), 12);
    assert!(got.iter().all(|row| row[1] == "1985" || row[1] == "1986"), "{got:?}");
    // a partition key named is a get, and is refused where it is written
    let query = "SCAN Film WHERE id = 7";
    let refused = DriveDbClient::parse_scan(query).expect_err("a key in a scan");
    assert!(refused.to_string().contains("not a filter field"), "{refused}");
    // a field that is no filter's, a table that is not there, a bad value and a stray tail
    for (query, why) in [
        ("SCAN Film WHERE title = 'film 3'", "not a filter field"),
        ("SCAN Films", "Unknown table"),
        ("SCAN Film WHERE year = 'nineteen'", "Type mismatch"),
        ("SCAN Film WHERE nope = 1", "Unknown field"),
        ("SCAN Film LIMIT", "LIMIT"),
        ("SCAN Film 12", "trailing"),
        ("SCAN", "SCAN <table>"),
        ("SELECT * FROM Film WHERE id = 1", "SCAN <table>"),
    ] {
        let refused = DriveDbClient::parse_scan(query).expect_err(query);
        assert!(refused.to_string().contains(why), "{query}: {refused}");
    }
    // and a SELECT that names no key is still an error, never a scan
    for query in ["SELECT * FROM Film", "SELECT * FROM Film WHERE year = 1985", "SCAN Film"] {
        assert!(DriveDbClient::parse(query).is_err(), "{query} parsed as a query");
    }
    drop(pool);
    Ok(())
}

/// SHQL's `SCAN` of a projection hands out only its fields, under a filter on a field it leaves out and under a limit
/// ([F197](../../docs/src/features/shql-scan-projection.md))
#[tokio::test]
async fn shql_scans_a_projection_of_its_table() -> Result<(), TestError> {
    let _turn = turn();
    let temp_dir = utils::test_dir();
    let (client, pool, _, rows) = start(&temp_dir, 400, 500).await?;
    // each statement, the films it keeps and how many of them it hands out
    let kept = |year: Option<u32>| rows.iter().filter(|row| year.is_none_or(|year| row.year == year)).count();
    for (query, year, count) in [
        ("SCAN FilmTitle FROM Film", None, kept(None)),
        ("SCAN FilmTitle FROM Film WHERE year = 1985", Some(1985), kept(Some(1985))),
        ("SCAN FilmTitle FROM Film WHERE year = 1985 LIMIT 3;", Some(1985), 3),
    ] {
        let scan = DriveDbClient::parse_scan(query).expect(query);
        assert_eq!(scan.headers, ["id", "title"], "{query}");
        let mut scanned = client.scan_shql(scan).start().await?;
        let mut ids = BTreeSet::new();
        while let Some(row) = scanned.next().await {
            let row = row?;
            // the film's own title beside its key, and nothing of the year it was kept by or of its body
            let id = row[0].parse::<u64>().expect("an id");
            let film = rows.iter().find(|film| film.id == id).expect("a film that was written");
            assert_eq!(row, [id.to_string(), format!("{:?}", film.title)], "{query}");
            assert!(year.is_none_or(|year| film.year == year), "{query} kept {film:?}");
            assert!(ids.insert(id), "{query} handed out {id} twice");
        }
        assert_eq!(ids.len(), count, "{query}");
    }
    drop(pool);
    Ok(())
}

/// SHQL's `SCAN` of aggregates binds each to its table's fields, folds its total where the rows are, and
/// draws it as a row of the statement's columns; one that names a field that does not aggregate or a limit
/// is refused where it is written, and each kind of statement is refused by the other's call
/// ([F156](../../docs/src/features/shard-aggregates.md))
#[tokio::test]
async fn shql_aggregates_bind_to_their_tables_fields_and_draw_a_total() -> Result<(), TestError> {
    let _turn = turn();
    let temp_dir = utils::test_dir();
    let (client, pool, _, rows) = start(&temp_dir, 400, 500).await?;
    let query = "SCAN COUNT(*), SUM(year), AVG(year), MIN(year), MAX(year) FROM Film WHERE year IN (1985, 1986);";
    let scan = DriveDbClient::parse_scan(query).expect("an aggregate parses");
    let aggregate = scan.aggregate.clone().expect("an aggregate's statement");
    // an average shares its field's sum, so three terms answer five columns
    assert_eq!(aggregate.terms.len(), 3);
    assert_eq!(
        aggregate.headings,
        vec!["COUNT(*)", "SUM(year)", "AVG(year)", "MIN(year)", "MAX(year)"]
    );
    let total = client.aggregate_shql(scan).start().await?.total().await?;
    let kept: Vec<u64> = rows
        .iter()
        .filter(|row| row.year == 1985 || row.year == 1986)
        .map(|row| u64::from(row.year))
        .collect();
    let sum: u64 = kept.iter().sum();
    #[allow(clippy::cast_precision_loss)]
    let average = sum as f64 / kept.len() as f64;
    assert_eq!(
        aggregate.row(&total),
        vec![
            kept.len().to_string(),
            sum.to_string(),
            average.to_string(),
            "1985".to_owned(),
            "1986".to_owned()
        ]
    );
    // the same as text, every row
    let all = client.aggregate_text("SCAN COUNT(*) FROM Film")?.start().await?.total().await?;
    assert_eq!(all.rows, 400);
    // a field that does not aggregate, and a limit, are refused where they are written
    for (query, why) in [
        ("SCAN SUM(title) FROM Film", "no field of this table an aggregate may name"),
        ("SCAN MAX(nope) FROM Film", "no field of this table an aggregate may name"),
        ("SCAN COUNT(*) FROM Film LIMIT 3", "no LIMIT"),
        ("SCAN COUNT(*) FROM Films", "Unknown table"),
    ] {
        let refused = DriveDbClient::parse_scan(query).expect_err(query);
        assert!(refused.to_string().contains(why), "{query}: {refused}");
    }
    // a statement of aggregates is no scan of rows, and a scan of rows no aggregate
    assert!(matches!(client.scan_text("SCAN COUNT(*) FROM Film"), Err(Errors::Config(_))));
    let rows_scan = DriveDbClient::parse_scan("SCAN COUNT(*) FROM Film").expect("an aggregate parses");
    assert!(matches!(client.scan_shql(rows_scan).start().await, Err(Errors::Config(_))));
    let plain = DriveDbClient::parse_scan("SCAN Film").expect("a scan parses");
    assert!(matches!(client.aggregate_shql(plain).start().await, Err(Errors::Config(_))));
    drop(pool);
    Ok(())
}

/// A scan's body under kernel TLS is written in pieces: no data frame of it is longer than
/// `SCAN_DATA_FRAME_BYTES`, with TLS and without
#[tokio::test(flavor = "multi_thread")]
async fn a_scan_frame_under_ktls_is_written_in_pieces() -> Result<(), TestError> {
    let _turn = turn();
    // without TLS first: a megabyte a page, in frames of a quarter of one
    let temp_dir = utils::test_dir();
    let (client, pool, _, rows) = start(&temp_dir, 300, 20_000).await?;
    let mut scan = client.scan(FilmScan::new().partitions()).start().await?;
    let mut got = Vec::new();
    while let Some(row) = scan.next().await {
        got.push(row?);
    }
    assert_eq!(ids_once(&got).len(), rows.len());
    let plain = scan.stats();
    assert!(plain.bytes > 4 * SCAN_DATA_FRAME_BYTES as u64, "{plain:?}");
    assert!(plain.longest_frame as usize <= SCAN_DATA_FRAME_BYTES, "{plain:?}");
    assert!(plain.longest_frame as usize > SCAN_DATA_FRAME_BYTES / 2, "{plain:?}");
    drop(pool);
    // then the same under kernel TLS, where the module is loaded
    if !utils::ktls_available() {
        eprintln!("a_scan_frame_under_ktls_is_written_in_pieces: kernel TLS is not available; its TLS half is skipped");
        return Ok(());
    }
    let temp_dir = utils::test_dir();
    let cert = utils::TestCertificate::new();
    let conf = utils::build_tls_config(&temp_dir, &cert);
    let mut pool = ShoalPool::<DriveDb>::start(conf)?;
    let addr = pool.ready(utils::READY_TIMEOUT)?.to_string();
    let client = Shoal::<DriveDbClient>::builder()
        .endpoint(&addr)
        .tls(cert.client_options())
        .build()
        .await?;
    load(&client, &rows).await?;
    for partitions in [true, false] {
        let ask = if partitions { FilmScan::new().partitions() } else { FilmScan::new() };
        let mut scan = client.scan(ask).start().await?;
        let mut got = Vec::new();
        while let Some(row) = scan.next().await {
            got.push(row?);
        }
        assert_eq!(ids_once(&got).len(), rows.len());
        let stats = scan.stats();
        assert!(stats.bytes > 4 * SCAN_DATA_FRAME_BYTES as u64, "{stats:?}");
        assert!(stats.longest_frame as usize <= SCAN_DATA_FRAME_BYTES, "{stats:?}");
    }
    drop(pool);
    Ok(())
}

/// A scan's pages go on connections of their own, apart from those set apart for long streams, so
/// a node that paces a connection to its scans' share of its link holds back no object's answer
/// ([F147](../../docs/src/features/scan-link-pace.md))
#[tokio::test]
async fn a_scan_takes_connections_of_its_own() -> Result<(), TestError> {
    let _turn = turn();
    let temp_dir = utils::test_dir();
    let (client, pool, _, rows) = start(&temp_dir, 300, 1_000).await?;
    // none opened before a scan
    assert_eq!((client.connections().1, client.scan_connections()), (0, 0));
    let mut scan = client.scan(FilmScan::new()).start().await?;
    let mut got = Vec::new();
    while let Some(row) = scan.next().await {
        got.push(row?);
    }
    assert_eq!(ids_once(&got).len(), rows.len());
    // the scan's own connections opened, and none of those set apart for long streams
    assert!(client.scan_connections() >= 1, "a scan's page went on no connection of the scans'");
    assert_eq!(client.connections().1, 0, "a scan's page went on a connection set apart for long streams");
    // and a whole scan is Bulk, so none of those kept for Standard and Critical pages (F177)
    assert_eq!(client.foreground_scan_connections(), 0, "a Bulk page went on a Standard page's connection");
    drop(pool);
    Ok(())
}

/// A client that scanned and is dropped closes every connection it opened, its scans' too
/// ([Resolved #565](../../docs/src/appendix/resolved/dropped-scans-connections.md))
///
/// A page's slot held its connection's write half until the map of slots let go of it, which a client
/// that is gone never has it do, so the connection its scan went on was open for as long as both processes.
#[tokio::test(flavor = "multi_thread")]
async fn a_dropped_client_closes_its_scans_connections() -> Result<(), TestError> {
    let _turn = turn();
    let temp_dir = utils::test_dir();
    let (client, pool, addr, _) = start(&temp_dir, 300, 1_000).await?;
    let held = || -> Result<Vec<usize>, TestError> { Ok(pool.transport()?.iter().map(|view| view.clients).collect()) };
    let before = held()?;
    // a client that reads one film of a scan and goes
    let gone = Shoal::<DriveDbClient>::new(&addr).await?;
    let mut scan = gone.scan(FilmScan::new()).start().await?;
    scan.next().await.expect("a first film")?;
    assert!(gone.scan_connections() >= 1, "the scan went on no connection of its own");
    drop(scan);
    drop(gone);
    let deadline = Instant::now() + Duration::from_secs(10);
    while held()? != before {
        assert!(Instant::now() < deadline, "the node holds {:?} connections a shard, {before:?} before", held()?);
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    drop(client);
    drop(pool);
    Ok(())
}
