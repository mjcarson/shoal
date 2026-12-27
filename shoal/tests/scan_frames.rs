//! Integration tests for a scan's page on the wire (F144)
//!
//! A client granted scans sends a `ScanPage` and is answered a `ScanAnswer`, its body in data
//! frames under the page's id ([F144](../../docs/src/features/scan-pages-on-the-wire.md)). These
//! speak the frames by hand on a raw socket against a standalone node, so what is asserted is
//! what is on the wire: what is granted, what is answered by name, what ends a connection, and
//! what a cancel stops.
//!
//! Some of them hold a class's reads, which is process wide, so every test takes a turn.

use deepsize2::DeepSizeOf;
use rkyv::util::AlignedVec;
use rkyv::{Archive, Deserialize, Serialize};
use shoal::client::Shoal;
use shoal::server::conf::{Conf, LinkSpeed, Share};
use shoal::server::faults;
use shoal::shared::identity::{BucketId, TableId};
use shoal::shared::partitions::PARTITION_LAYOUT;
use shoal::shared::protocol::admin::WalkClass;
use shoal::shared::protocol::auth::AuthMechanisms;
use shoal::shared::protocol::cancel::{self, CLIENT_CAP_CANCEL};
use shoal::shared::protocol::error::{self as proto_error, ErrorCode};
use shoal::shared::aggregates::{AggregateKind, AggregateOp, AggregateTerm, Number, Partial};
use shoal::shared::protocol::scan::{
    PageExpect, PageKeys, PartitionPage, RowsPage, ScanAnswer, ScanBody, ScanCursor, ScanEnded, ScanPage,
    ScanTarget, TabletSet, CLIENT_CAP_SCANS, CLIENT_CAP_SCAN_AGGREGATES, SCAN_DATA_FRAME_BYTES,
    SCAN_MAX_ANSWER_BYTES,
};
use shoal::shared::protocol::stats::ScanFigures;
use shoal::shared::protocol::stream::{CLIENT_CAPS, CLIENT_CAP_STREAMS};
use shoal::shared::protocol::{self, handshake, Flags, MessageType};
use shoal::shared::traits::{QuerySupport, RkyvSupport};
use shoal::storage::FileSystem;
use shoal::tables::PersistentUnsortedTable;
use shoal::ShoalPool;
use shoal_derive::{db, ShoalProjection, ShoalUnsortedTable};
use std::collections::BTreeMap;
use std::sync::{Mutex, MutexGuard, PoisonError};
use std::time::{Duration, Instant};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;
use uuid::Uuid;

mod utils;

use utils::TestError;

/// A row with a field a scan can filter on
#[derive(
    Debug, Archive, Serialize, Deserialize, Clone, ShoalUnsortedTable, PartialEq, Eq, DeepSizeOf,
)]
#[rkyv(derive(Debug))]
#[shoal_table(db = "WireDb")]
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

/// A schema of one table
#[db]
pub struct WireDb {
    /// The table
    #[shoal(projections(FilmTitle))]
    pub films: PersistentUnsortedTable<Film, FileSystem>,
}

/// The lock every test takes a turn by, since a hold of a class's reads is process wide
static SERIAL: Mutex<()> = Mutex::new(());

/// Take a turn, with no hold left over from a test that failed inside one
fn turn() -> MutexGuard<'static, ()> {
    let guard = SERIAL.lock().unwrap_or_else(PoisonError::into_inner);
    faults::hold_walk_reads(TableId::of("Film").0, WalkClass::Scan, false);
    // and no capture step's bound fixed (O174)
    faults::fix_ahead_time(None);
    guard
}

/// Every capability a client that scans asks for
const SCAN_CAPS: u8 = CLIENT_CAPS | CLIENT_CAP_SCANS;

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

/// Start a node and write some films to it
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
) -> Result<(Shoal<WireDbClient>, ShoalPool<WireDb>, String, Vec<Film>), TestError> {
    let conf = utils::build_single_shard_config(temp_dir);
    let (client, pool) = utils::start_with_conf::<WireDb>(conf).await?;
    let rows: Vec<Film> = (0..films).map(|id| film(id, body)).collect();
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
    let addr = pool.bound_addr().to_string();
    Ok((client, pool, addr, rows))
}

/// Start a node of one shard, its config tuned, and write some films to it
///
/// # Arguments
///
/// * `temp_dir` - The node's storage directory
/// * `films` - How many films
/// * `body` - How long each one's body is
/// * `tune` - What the test changes of the node's config
async fn start_tuned(
    temp_dir: &tempfile::TempDir,
    films: u64,
    body: usize,
    tune: impl FnOnce(Conf) -> Conf,
) -> Result<(Shoal<WireDbClient>, ShoalPool<WireDb>, String, Vec<Film>), TestError> {
    let conf = tune(utils::build_single_shard_config(temp_dir));
    let (client, pool) = utils::start_with_conf::<WireDb>(conf).await?;
    let rows: Vec<Film> = (0..films).map(|id| film(id, body)).collect();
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
    let addr = pool.bound_addr().to_string();
    Ok((client, pool, addr, rows))
}

/// Open a raw connection and shake hands, asking for some capabilities
///
/// # Arguments
///
/// * `addr` - The node
/// * `caps` - The capabilities to ask for
/// * `bufs` - The socket's buffers, if they are to be small
async fn raw(addr: &str, caps: u8, bufs: Option<u32>) -> Result<(TcpStream, handshake::HelloAck), TestError> {
    raw_with(addr, caps, bufs, None).await
}

/// Open a raw connection, shake hands asking for some capabilities, and prove a principal by SCRAM
///
/// # Arguments
///
/// * `addr` - The node
/// * `caps` - The capabilities to ask for
/// * `bufs` - The socket's buffers, if they are to be small
/// * `who` - The principal's name and password, or none on a node that authenticates nobody
async fn raw_with(
    addr: &str,
    caps: u8,
    bufs: Option<u32>,
    who: Option<(&str, &str)>,
) -> Result<(TcpStream, handshake::HelloAck), TestError> {
    use shoal::shared::auth::scram::{ClientStep, ScramClient};
    use shoal::shared::protocol::auth::{self as proto_auth, AuthMechanism, AuthStatus};
    // small buffers have to be set before the connection opens to stick
    let socket = tokio::net::TcpSocket::new_v4()?;
    if let Some(bytes) = bufs {
        socket.set_recv_buffer_size(bytes)?;
        socket.set_send_buffer_size(bytes)?;
    }
    let mut sock = socket.connect(addr.parse().expect("the address parses")).await?;
    sock.set_nodelay(true)?;
    let hello = handshake::Hello {
        schema_fingerprint: WireDbClient::SCHEMA_FINGERPRINT,
        max_frame_bytes: protocol::DEFAULT_MAX_FRAME_BYTES,
        mechanisms: if who.is_some() { AuthMechanisms::SCRAM_SHA_256 } else { AuthMechanisms::NONE },
        caps,
        max_body_log2: 30,
    };
    sock.write_all(&hello.frame(protocol::DEFAULT_MAX_FRAME_BYTES).expect("a hello frames"))
        .await?;
    let mut frame = [0u8; handshake::HANDSHAKE_FRAME_LEN];
    sock.read_exact(&mut frame).await?;
    let mut body = [0u8; handshake::HANDSHAKE_BODY_LEN];
    body.copy_from_slice(&frame[protocol::HEADER_LEN..]);
    let ack = handshake::HelloAck::decode(&body);
    assert!(ack.reason.is_accepted());
    // the principal proved as a client proves it, each challenge answered until the node accepts
    if let Some((name, password)) = who {
        assert_eq!(ack.mechanism, Some(AuthMechanism::ScramSha256), "the node asked no proof");
        let mut scram = ScramClient::new(name, password);
        let mut payload = scram.first().expect("a first message");
        loop {
            let frame = proto_auth::encode_auth(AuthMechanism::ScramSha256, &payload, ack.max_frame_bytes)
                .expect("an auth frame");
            sock.write_all(&frame).await?;
            let mut header = [0u8; protocol::HEADER_LEN];
            sock.read_exact(&mut header).await?;
            let header = protocol::Header::decode(&header, proto_auth::MAX_AUTH_FRAME_BODY)
                .expect("an auth answer's header")
                .expect(MessageType::AuthResponse)
                .expect("an auth answer");
            let mut body = vec![0u8; header.body_len()];
            sock.read_exact(&mut body).await?;
            let (status, answer) = proto_auth::decode_auth_response_body(&body).expect("an auth answer's body");
            match status {
                AuthStatus::Challenge => {
                    let ClientStep::Send(next) = scram.step(answer).expect("a challenge answered");
                    payload = next;
                }
                AuthStatus::Success => {
                    scram.finish(answer).expect("the node proved itself");
                    break;
                }
                AuthStatus::Failed => panic!("{name} was refused: {}", String::from_utf8_lossy(answer)),
            }
        }
    }
    Ok((sock, ack))
}

/// The one principal of a node that authenticates, granted every privilege on `Film`
const ALICE: (&str, &str) = ("alice", "correct horse battery staple");

/// Start a node of one shard that authenticates alice alone, and write some films to it as her
///
/// # Arguments
///
/// * `temp_dir` - The node's storage directory
/// * `films` - How many films
/// * `body` - How long each one's body is
/// * `tune` - What the test changes of the node's config
async fn start_as_alice(
    temp_dir: &tempfile::TempDir,
    films: u64,
    body: usize,
    tune: impl FnOnce(Conf) -> Conf,
) -> Result<(Shoal<WireDbClient>, ShoalPool<WireDb>, String, Vec<Film>), TestError> {
    use shoal::server::conf::Auth;
    use shoal::shared::auth::Credentials;
    use shoal::shared::grants::Privileges;
    let auth = Auth::default()
        .required(true)
        .user(ALICE.0, ALICE.1)
        .grant(ALICE.0, "Film", Privileges::ALL);
    let conf = tune(utils::build_single_shard_config(temp_dir).auth(auth));
    let mut pool = ShoalPool::<WireDb>::start(conf)?;
    let addr = pool.ready(utils::READY_TIMEOUT)?.to_string();
    let client = Shoal::<WireDbClient>::with_credentials(&addr, Credentials::scram(ALICE.0, ALICE.1)).await?;
    let rows: Vec<Film> = (0..films).map(|id| film(id, body)).collect();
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
    Ok((client, pool, addr, rows))
}

/// A page of the films, over every tablet, in a body, by a spec
///
/// # Arguments
///
/// * `body` - What the answer carries its rows as
/// * `spec` - The scan's spec, archived
fn page_of(body: ScanBody, spec: Vec<u8>) -> ScanPage {
    ScanPage {
        page: Uuid::now_v7(),
        scan: Uuid::now_v7(),
        target: TableId::of("Film").0,
        fingerprint: WireDbClient::table_fingerprint_of(TableId::of("Film")).expect("the table's fingerprint"),
        layout: if body == ScanBody::Partitions { PARTITION_LAYOUT } else { 0 },
        kind: ScanTarget::Table,
        level: None,
        latency: None,
        body,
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
        spec: spec.into(),
    }
}

/// The spec of a scan of every film, whole
fn plain() -> Vec<u8> {
    RkyvSupport::serialize(&FilmScan::new().spec()).expect("a spec archives").to_vec()
}

/// What a connection answered a page with
struct Answered {
    /// The answer's head, for a page that was read
    answer: Option<ScanAnswer>,
    /// Its body, as its data frames brought it
    body: AlignedVec,
    /// Each data frame's payload bytes
    frames: Vec<usize>,
    /// The code of the error frame it was refused with, and what the frame said
    refused: Option<(ErrorCode, String)>,
    /// The id the answer or the refusal came under
    id: Uuid,
}

/// Read a page's whole answer: its head and every data frame of its body, or its refusal
///
/// # Arguments
///
/// * `sock` - The connection
async fn read_answer(sock: &mut TcpStream) -> Result<Answered, TestError> {
    let mut preamble = [0u8; protocol::RESPONSE_PREAMBLE_LEN];
    sock.read_exact(&mut preamble).await?;
    let frame = protocol::decode_server_frame(&preamble, protocol::DEFAULT_MAX_FRAME_BYTES)?;
    let mut rest = vec![0u8; frame.rest_len];
    sock.read_exact(&mut rest).await?;
    let mut answered = Answered {
        answer: None,
        body: AlignedVec::new(),
        frames: Vec::new(),
        refused: None,
        id: frame.query_id,
    };
    if frame.header.kind == MessageType::Error {
        let (code, told) = proto_error::decode_error_tail(&rest).expect("an error's tail");
        answered.refused = Some((code, told.into_owned()));
        return Ok(answered);
    }
    assert_eq!(frame.header.kind, MessageType::ScanAnswer, "a page is answered by a ScanAnswer");
    let answer = ScanAnswer::decode(&frame.header, frame.query_id, &rest)?;
    // its body, in data frames under its id, in order, the last flagged
    while (answered.body.len() as u64) < answer.body_len {
        let mut preamble = [0u8; protocol::RESPONSE_PREAMBLE_LEN];
        sock.read_exact(&mut preamble).await?;
        let data = protocol::decode_server_frame(&preamble, protocol::DEFAULT_MAX_FRAME_BYTES)?;
        assert_eq!(data.header.kind, MessageType::Data);
        assert_eq!(data.query_id, frame.query_id);
        let mut rest = vec![0u8; data.rest_len];
        sock.read_exact(&mut rest).await?;
        let offset = u64::from_le_bytes(rest[..8].try_into().expect("eight bytes"));
        assert_eq!(offset, answered.body.len() as u64, "a data frame out of order");
        answered.body.extend_from_slice(&rest[8..]);
        answered.frames.push(rest.len() - 8);
        let last = answered.body.len() as u64 == answer.body_len;
        assert_eq!(data.header.flags.contains(Flags::LAST), last);
    }
    answered.answer = Some(answer);
    Ok(answered)
}

/// Send a page and read what it is answered with
///
/// # Arguments
///
/// * `sock` - The connection
/// * `page` - The page
async fn ask(sock: &mut TcpStream, page: &ScanPage) -> Result<Answered, TestError> {
    sock.write_all(&page.encode(protocol::DEFAULT_MAX_FRAME_BYTES)?).await?;
    let answered = read_answer(sock).await?;
    assert_eq!(answered.id, page.page);
    Ok(answered)
}

/// What a body's answer says of it, for a client's reader
///
/// # Arguments
///
/// * `answer` - The answer's head
fn expect_of(answer: &ScanAnswer) -> PageExpect<'static> {
    PageExpect {
        layout: answer.layout,
        body_len: answer.body_len,
        chunks: answer.chunks,
        partitions: answer.partitions_out,
        rows: answer.rows_out,
        reached: answer.reached,
        max_body: u64::from(SCAN_MAX_ANSWER_BYTES) * 2,
        cut: !answer.position.is_empty(),
        keys: PageKeys::ANY,
    }
}

/// Scan the whole table over a connection in a body, returning every film and every page's answer
///
/// # Arguments
///
/// * `sock` - The connection
/// * `body` - What the answers carry their rows as
/// * `answer_bytes` - The bytes a page's answer may reach, or zero for the default
async fn scan(sock: &mut TcpStream, body: ScanBody, answer_bytes: u32) -> Result<(Vec<Film>, Vec<Answered>), TestError> {
    let mut unfinished = TabletSet::all();
    let mut cursors: BTreeMap<u16, ScanCursor> = BTreeMap::new();
    let mut films = Vec::new();
    let mut pages = Vec::new();
    while !unfinished.is_empty() {
        let mut page = page_of(body, plain());
        page.answer_bytes = answer_bytes;
        page.tablets = unfinished.clone();
        page.cursors = cursors.values().cloned().collect();
        let answered = ask(sock, &page).await?;
        assert!(answered.refused.is_none(), "a page was refused: {:?}", answered.refused);
        let answer = answered.answer.as_ref().expect("an answer");
        // held to its page before its body is read, as a client holds it
        assert_eq!(answer.check_against(&page, u64::from(SCAN_MAX_ANSWER_BYTES) * 2), Ok(()));
        let mut aligned = AlignedVec::new();
        aligned.extend_from_slice(&answered.body);
        let rows = match body {
            ScanBody::Rows => RowsPage::<Film>::read(aligned, &expect_of(answer))
                .expect("a body in rows a client reads")
                .into_rows()
                .expect("rows"),
            ScanBody::Partitions => PartitionPage::<Film>::read(aligned, &expect_of(answer))
                .expect("a body in partitions a client reads")
                .into_rows()
                .expect("rows"),
            ScanBody::Aggregate => panic!("a scan of rows asked for an aggregate"),
        };
        films.extend(rows);
        for tablet in answer.finished(&page).iter() {
            unfinished.remove(tablet);
            cursors.remove(&tablet);
        }
        if let Some(cursor) = answer.cursor() {
            cursors.insert(cursor.tablet(), cursor);
        }
        pages.push(answered);
        assert!(pages.len() < 10_000, "the scan never ended");
    }
    films.sort_by_key(|film| film.id);
    Ok((films, pages))
}

/// A node's scan figures, every shard's summed
///
/// # Arguments
///
/// * `pool` - The node
fn figures(pool: &ShoalPool<WireDb>) -> ScanFigures {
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

/// Whether a connection has been ended by its node
///
/// # Arguments
///
/// * `sock` - The connection
async fn ended(sock: &mut TcpStream) -> bool {
    let mut byte = [0u8; 1];
    matches!(
        tokio::time::timeout(Duration::from_secs(10), sock.read(&mut byte)).await,
        Ok(Ok(0) | Err(_))
    )
}

/// A node grants scans only beside streams and cancels, and a page on a connection it did not
/// grant them to ends that connection
#[tokio::test]
async fn a_scan_is_refused_without_the_capability() -> Result<(), TestError> {
    let _turn = turn();
    let temp_dir = utils::test_dir();
    let (client, pool, addr, _) = start(&temp_dir, 50, 100).await?;
    // asked for beside everything it needs, it is granted
    let (_, ack) = raw(&addr, SCAN_CAPS, None).await?;
    assert_ne!(ack.caps & CLIENT_CAP_SCANS, 0, "a standalone node granted no scans");
    // without cancels, or without streams, it is not
    let (_, ack) = raw(&addr, SCAN_CAPS & !CLIENT_CAP_CANCEL, None).await?;
    assert_eq!(ack.caps & CLIENT_CAP_SCANS, 0, "scans were granted without cancels");
    let (_, ack) = raw(&addr, SCAN_CAPS & !CLIENT_CAP_STREAMS, None).await?;
    assert_eq!(ack.caps & CLIENT_CAP_SCANS, 0, "scans were granted without streams");
    // a page on a connection that never asked ends it; a client's own capabilities ask for
    // scans since its driver was built, so they are taken out here
    let (mut sock, ack) = raw(&addr, CLIENT_CAPS & !CLIENT_CAP_SCANS, None).await?;
    assert_eq!(ack.caps & CLIENT_CAP_SCANS, 0);
    let page = page_of(ScanBody::Rows, plain());
    sock.write_all(&page.encode(protocol::DEFAULT_MAX_FRAME_BYTES)?).await?;
    assert!(ended(&mut sock).await, "a page without the capability was not refused");
    // and nothing of it was read
    assert_eq!(figures(&pool).client.answered, 0);
    pool.exit()?;
    drop(client);
    Ok(())
}

/// An unfiltered scan answered in partitions hands out the rows a scan answered in rows does,
/// over the wire, in data frames no longer than a scan's may be
#[tokio::test]
async fn an_unfiltered_scan_in_partitions_hands_out_the_rows_a_scan_in_rows_does() -> Result<(), TestError> {
    let _turn = turn();
    let temp_dir = utils::test_dir();
    // some three mebibytes of films, so a page's body is several data frames
    let (client, pool, addr, written) = start(&temp_dir, 3000, 1000).await?;
    let (mut sock, _) = raw(&addr, SCAN_CAPS, None).await?;
    let (in_rows, rows_pages) = scan(&mut sock, ScanBody::Rows, 0).await?;
    let (in_partitions, partition_pages) = scan(&mut sock, ScanBody::Partitions, 0).await?;
    assert_eq!(in_rows, written);
    assert_eq!(in_partitions, written);
    for pages in [&rows_pages, &partition_pages] {
        assert!(pages.len() >= 3, "three mebibytes took {} pages of one", pages.len());
        // each body came in more than one data frame, none past a scan's bound
        assert!(pages.iter().any(|page| page.frames.len() > 1));
        for frame in pages.iter().flat_map(|page| page.frames.iter()) {
            assert!(*frame <= SCAN_DATA_FRAME_BYTES, "a data frame of {frame} bytes");
        }
        // every page but the last ended at its answer's bytes, and the last at its tablets
        let last = pages.last().and_then(|page| page.answer.as_ref()).expect("an answer");
        assert_eq!(last.ended, ScanEnded::Tablets);
    }
    // an answer in rows names no layout, and one in partitions names the node's
    assert!(rows_pages.iter().all(|page| page.answer.as_ref().is_some_and(|answer| answer.layout == 0)));
    assert!(partition_pages
        .iter()
        .all(|page| page.answer.as_ref().is_some_and(|answer| answer.layout == PARTITION_LAYOUT)));
    pool.exit()?;
    drop(client);
    Ok(())
}

/// A page the node will not serve is answered by one error frame by name, and its connection goes
/// on: partitions with a filter, a projection or of a listing, a fingerprint that is not the
/// table's, a bound past its most, and a table the schema does not have
#[tokio::test]
async fn partitions_are_refused_with_a_filter_a_projection_or_a_listing() -> Result<(), TestError> {
    let _turn = turn();
    let temp_dir = utils::test_dir();
    let (client, pool, addr, written) = start(&temp_dir, 60, 100).await?;
    let (mut sock, _) = raw(&addr, SCAN_CAPS, None).await?;
    let filtered = RkyvSupport::serialize(
        &FilmScan::new()
            .filters(FilmFilter {
                year: Some(vec![1990]),
                ..Default::default()
            })
            .spec(),
    )
    .expect("a spec archives")
    .to_vec();
    let projected = RkyvSupport::serialize(&FilmScan::new().projection::<FilmTitle>().spec())
        .expect("a spec archives")
        .to_vec();
    let mut refused = Vec::new();
    // partitions with a filter, and with a projection
    refused.push((page_of(ScanBody::Partitions, filtered.clone()), ErrorCode::InvalidRequest));
    refused.push((page_of(ScanBody::Partitions, projected.clone()), ErrorCode::InvalidRequest));
    // a listing in partitions or with a spec, which a listing is never answered with or reads, and one
    // of a bucket this schema does not declare (F158)
    let mut listing = page_of(ScanBody::Partitions, plain());
    listing.kind = ScanTarget::Listing;
    refused.push((listing, ErrorCode::InvalidRequest));
    let mut listing = page_of(ScanBody::Rows, plain());
    listing.kind = ScanTarget::Listing;
    refused.push((listing, ErrorCode::InvalidRequest));
    let mut listing = page_of(ScanBody::Rows, Vec::new());
    (listing.kind, listing.target) = (ScanTarget::Listing, BucketId::of("Posters").0);
    refused.push((listing, ErrorCode::UnknownOperation));
    // another build's table, a bound past its most, a table nobody declared, a spec of no table
    let mut other = page_of(ScanBody::Rows, plain());
    other.fingerprint ^= 1;
    refused.push((other, ErrorCode::WrongFingerprint));
    let mut greedy = page_of(ScanBody::Rows, plain());
    greedy.rows = 10_001;
    refused.push((greedy, ErrorCode::InvalidRequest));
    let mut unknown = page_of(ScanBody::Rows, plain());
    unknown.target = TableId::of("Nonexistent").0;
    refused.push((unknown, ErrorCode::UnknownOperation));
    refused.push((page_of(ScanBody::Rows, vec![0xff; 48]), ErrorCode::InvalidRequest));
    for (page, code) in &refused {
        let answered = ask(&mut sock, page).await?;
        let (got, told) = answered.refused.expect("the page was refused");
        assert_eq!(got, *code, "{told}");
        assert!(!told.is_empty(), "a refusal that says nothing");
    }
    // the connection is as it was: a filter and a projection in rows are answered on it
    let answered = ask(&mut sock, &page_of(ScanBody::Rows, filtered)).await?;
    let answer = answered.answer.expect("a filtered scan in rows is answered");
    assert_eq!((answer.rows_read, answer.rows_out), (60, written.iter().filter(|film| film.year == 1990).count() as u32));
    let answered = ask(&mut sock, &page_of(ScanBody::Rows, projected)).await?;
    let answer = answered.answer.expect("a projected scan in rows is answered");
    let mut aligned = AlignedVec::new();
    aligned.extend_from_slice(&answered.body);
    let titles = RowsPage::<FilmTitle>::read(aligned, &expect_of(&answer)).expect("titles").into_rows().expect("rows");
    assert_eq!(titles.len(), 60);
    let seen = figures(&pool).client;
    assert_eq!(seen.refused, refused.len() as u64);
    assert_eq!(seen.answered, 2);
    pool.exit()?;
    drop(client);
    Ok(())
}

/// A page asking for partitions in a layout the node does not write is refused by name before
/// anything is read
#[tokio::test]
async fn a_page_asking_a_layout_the_node_does_not_write_reads_nothing() -> Result<(), TestError> {
    let _turn = turn();
    let temp_dir = utils::test_dir();
    let (client, pool, addr, _) = start(&temp_dir, 60, 100).await?;
    let (mut sock, _) = raw(&addr, SCAN_CAPS, None).await?;
    let before = figures(&pool);
    let mut page = page_of(ScanBody::Partitions, plain());
    page.layout = PARTITION_LAYOUT ^ 0x55;
    let answered = ask(&mut sock, &page).await?;
    assert_eq!(answered.refused.map(|(code, _)| code), Some(ErrorCode::UnknownLayout));
    // no page of the scan class was admitted, captured or read for it
    let after = figures(&pool);
    assert_eq!(after.scan.pages, before.scan.pages);
    assert_eq!(after.scan.captures, before.scan.captures);
    assert_eq!(after.budget_used, 0);
    // and the client asks again in rows, on the same connection
    let answered = ask(&mut sock, &page_of(ScanBody::Rows, plain())).await?;
    assert_eq!(answered.answer.map(|answer| answer.rows_out), Some(60));
    pool.exit()?;
    drop(client);
    Ok(())
}

/// A scan's frame that cannot be right ends its connection, and no other connection's
#[tokio::test]
async fn a_scan_frame_that_cannot_be_right_ends_its_connection() -> Result<(), TestError> {
    let _turn = turn();
    let temp_dir = utils::test_dir();
    let (client, pool, addr, _) = start(&temp_dir, 60, 100).await?;
    let (mut bystander, _) = raw(&addr, SCAN_CAPS, None).await?;
    let good = page_of(ScanBody::Rows, plain()).encode(protocol::DEFAULT_MAX_FRAME_BYTES)?;
    let head = protocol::HEADER_LEN;
    // each a frame no client of this build writes
    let broken: Vec<(&str, Vec<u8>)> = vec![
        ("a reserved byte", {
            let mut frame = good.clone();
            frame[head + 90] = 1;
            frame
        }),
        ("a flag nothing reads", {
            let mut frame = good.clone();
            frame[head + 61] = 0x80;
            frame
        }),
        ("an id that is not v7", {
            let mut frame = good.clone();
            frame[head + 6] = 0x40;
            frame
        }),
        ("no tablet", {
            let mut frame = good.clone();
            frame[head + 96..head + 608].fill(0);
            frame
        }),
        ("more cursors than a frame may carry", {
            let mut frame = good.clone();
            frame[head + 62..head + 64].copy_from_slice(&65u16.to_le_bytes());
            frame
        }),
        ("sections that do not fill the frame", {
            let mut frame = good.clone();
            frame.push(0);
            let len = (frame.len() - head) as u32;
            frame[4..8].copy_from_slice(&len.to_le_bytes());
            frame
        }),
        ("a frame longer than any page", {
            let mut frame = good[..head].to_vec();
            frame[4..8].copy_from_slice(&(4u32 << 20).to_le_bytes());
            frame
        }),
    ];
    for (what, frame) in broken {
        let (mut sock, _) = raw(&addr, SCAN_CAPS, None).await?;
        sock.write_all(&frame).await?;
        assert!(ended(&mut sock).await, "{what} did not end its connection");
    }
    // a page under an id its connection has in flight is one too, told so before it is ended
    let (mut sock, _) = raw(&addr, SCAN_CAPS, None).await?;
    faults::hold_walk_reads(TableId::of("Film").0, WalkClass::Scan, true);
    sock.write_all(&good).await?;
    let deadline = Instant::now() + Duration::from_secs(10);
    while faults::walk_reads_waiting() == 0 {
        assert!(Instant::now() < deadline, "the page never reached its reads");
        tokio::time::sleep(Duration::from_millis(1)).await;
    }
    sock.write_all(&good).await?;
    let told = read_answer(&mut sock).await?;
    assert_eq!(told.refused.map(|(code, _)| code), Some(ErrorCode::InvalidRequest));
    assert!(ended(&mut sock).await, "a page under an id in flight did not end its connection");
    faults::hold_walk_reads(TableId::of("Film").0, WalkClass::Scan, false);
    // the client lets go of the connection its node ended, and the page it had in flight goes with it
    drop(sock);
    // none of it reached another connection, and nothing is left drawn for the page that was let go
    let answered = ask(&mut bystander, &page_of(ScanBody::Rows, plain())).await?;
    assert_eq!(answered.answer.map(|answer| answer.rows_out), Some(60));
    let deadline = Instant::now() + Duration::from_secs(10);
    while figures(&pool).budget_used != 0 {
        assert!(Instant::now() < deadline, "a page whose connection ended kept its draw");
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    pool.exit()?;
    drop(client);
    Ok(())
}

/// A cancelled page stops at its next step: it is answered once, by one `Cancelled` under its
/// id, nothing of it is written, and what it drew goes back
#[tokio::test]
async fn a_cancelled_page_stops_at_its_next_step() -> Result<(), TestError> {
    let _turn = turn();
    let temp_dir = utils::test_dir();
    let (client, pool, addr, _) = start(&temp_dir, 400, 500).await?;
    let (mut sock, _) = raw(&addr, SCAN_CAPS, None).await?;
    // a page whose first tablet's reads are held, so it is in flight when its cancel arrives
    faults::hold_walk_reads(TableId::of("Film").0, WalkClass::Scan, true);
    let page = page_of(ScanBody::Rows, plain());
    sock.write_all(&page.encode(protocol::DEFAULT_MAX_FRAME_BYTES)?).await?;
    let deadline = Instant::now() + Duration::from_secs(10);
    while faults::walk_reads_waiting() == 0 {
        assert!(Instant::now() < deadline, "the page never reached its reads");
        tokio::time::sleep(Duration::from_millis(1)).await;
    }
    assert!(figures(&pool).budget_used > 0, "a page in flight drew nothing");
    sock.write_all(&cancel::cancel_frame(&page.page, protocol::DEFAULT_MAX_FRAME_BYTES).expect("a cancel frames"))
        .await?;
    // answered once, by the cancel
    let answered = read_answer(&mut sock).await?;
    assert_eq!(answered.id, page.page);
    assert_eq!(answered.refused.map(|(code, _)| code), Some(ErrorCode::Cancelled));
    // the page stops where it waits, though its reads are still held, and gives its draw back
    let deadline = Instant::now() + Duration::from_secs(10);
    loop {
        let seen = figures(&pool);
        if seen.budget_used == 0 && faults::walk_reads_waiting() == 0 {
            assert_eq!(seen.client.cancelled, 1);
            assert_eq!(seen.client.answered, 0, "a cancelled page was answered");
            break;
        }
        assert!(Instant::now() < deadline, "a cancelled page read on: {seen:?}");
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    faults::hold_walk_reads(TableId::of("Film").0, WalkClass::Scan, false);
    // nothing of it follows: the next frame on the connection is the next page's answer
    let next = page_of(ScanBody::Rows, plain());
    let answered = ask(&mut sock, &next).await?;
    assert!(answered.answer.is_some_and(|answer| answer.rows_out > 0));
    // and a cancel of a page already answered is answered once too, and stops nothing
    sock.write_all(&cancel::cancel_frame(&next.page, protocol::DEFAULT_MAX_FRAME_BYTES).expect("a cancel frames"))
        .await?;
    let answered = read_answer(&mut sock).await?;
    assert_eq!((answered.id, answered.refused.map(|(code, _)| code)), (next.page, Some(ErrorCode::Cancelled)));
    pool.exit()?;
    drop(client);
    Ok(())
}

/// A page cancelled while it waits at its level in its shard's queue is answered once, by the cancel, and never read
/// ([Resolved #511](../../docs/src/appendix/resolved/cancel-bounded-at-arrival.md))
///
/// The shard held while a page and its cancel arrive, so both wait in its queue: the cancel, waiting at System since
/// its bound is taken as it is drained, is handled first, and the page, still covered when its turn comes at Bulk, is
/// answered `Cancelled` without being served. Nothing of it is written past the cancel's answer, it draws nothing, and
/// the next page on the connection is answered in full. Were the page served once its cancel had been handled, it
/// would be read to its end, its answer dropped by the relay and counted answered.
#[tokio::test]
async fn a_page_cancelled_in_its_shards_queue_is_never_read() -> Result<(), TestError> {
    let _turn = turn();
    let temp_dir = utils::test_dir();
    let (client, pool, addr, _) = start(&temp_dir, 400, 500).await?;
    let (mut sock, _) = raw(&addr, SCAN_CAPS, None).await?;
    let before = figures(&pool);
    // the shard held, so the page and its cancel wait in its queue together
    pool.hold_shard(0, 500)?;
    tokio::time::sleep(Duration::from_millis(50)).await;
    let page = page_of(ScanBody::Rows, plain());
    let mut frames = page.encode(protocol::DEFAULT_MAX_FRAME_BYTES)?;
    frames.extend_from_slice(
        &cancel::cancel_frame(&page.page, protocol::DEFAULT_MAX_FRAME_BYTES).expect("a cancel frames"),
    );
    sock.write_all(&frames).await?;
    // answered once, by the cancel
    let answered = read_answer(&mut sock).await?;
    assert_eq!((answered.id, answered.refused.map(|(code, _)| code)), (page.page, Some(ErrorCode::Cancelled)));
    // the next frame on the connection is the next page's answer, so nothing of the cancelled one followed
    let next = page_of(ScanBody::Rows, plain());
    let answered = ask(&mut sock, &next).await?;
    assert_eq!(answered.id, next.page);
    assert!(answered.answer.is_some_and(|answer| answer.rows_out > 0));
    // the cancelled page was counted cancelled, never answered, and holds no draw
    let seen = figures(&pool);
    assert_eq!(seen.client.cancelled - before.client.cancelled, 1, "{seen:?}");
    assert_eq!(seen.client.answered - before.client.answered, 1, "the cancelled page was read and answered: {seen:?}");
    assert_eq!(seen.budget_used, 0, "{seen:?}");
    pool.exit()?;
    drop(client);
    Ok(())
}

/// A cancelled page lets go of every tablet its capture step took ahead of their walks: its first tablet's
/// reads held, so it is in flight with them taken, and once its cancel ends it every one is let go, none
/// left on its shard and none read
/// ([O174](../../docs/src/appendix/optimizations.md#o174-a-page-takes-one-round-trip-of-its-shards-loop-for-every-tablet-that-holds-anything))
#[tokio::test]
async fn a_cancelled_page_leaves_no_capture_ahead() -> Result<(), TestError> {
    let _turn = turn();
    // a step takes every tablet its run may, whatever a debug build's captures cost
    faults::fix_ahead_time(Some(Duration::from_secs(1)));
    let temp_dir = utils::test_dir();
    // four hundred films, about one a tablet
    let (client, pool, addr, _) = start(&temp_dir, 400, 50).await?;
    let (mut sock, _) = raw(&addr, SCAN_CAPS, None).await?;
    let before = figures(&pool);
    // a page whose first tablet's reads are held, so it is in flight with its tablets taken ahead
    faults::hold_walk_reads(TableId::of("Film").0, WalkClass::Scan, true);
    let page = page_of(ScanBody::Rows, plain());
    sock.write_all(&page.encode(protocol::DEFAULT_MAX_FRAME_BYTES)?).await?;
    let deadline = Instant::now() + Duration::from_secs(10);
    while faults::walk_reads_waiting() == 0 {
        assert!(Instant::now() < deadline, "the page never reached its reads");
        tokio::time::sleep(Duration::from_millis(1)).await;
    }
    let taken = figures(&pool).scan.ahead - before.scan.ahead;
    assert!(taken > 0, "the page's first capture took no tablet ahead");
    sock.write_all(&cancel::cancel_frame(&page.page, protocol::DEFAULT_MAX_FRAME_BYTES).expect("a cancel frames"))
        .await?;
    let answered = read_answer(&mut sock).await?;
    assert_eq!(answered.refused.map(|(code, _)| code), Some(ErrorCode::Cancelled));
    // once the page has stopped, every tablet it took ahead is let go and none was read
    let deadline = Instant::now() + Duration::from_secs(10);
    loop {
        let seen = figures(&pool);
        let (ahead, read, dropped) = (
            seen.scan.ahead - before.scan.ahead,
            seen.scan.ahead_read - before.scan.ahead_read,
            seen.scan.ahead_dropped - before.scan.ahead_dropped,
        );
        if seen.budget_used == 0 && faults::walk_reads_waiting() == 0 && ahead == read + dropped {
            assert_eq!((ahead, read, dropped), (taken, 0, taken), "a cancelled page's tablets taken ahead");
            break;
        }
        assert!(Instant::now() < deadline, "a cancelled page kept its tablets taken ahead: {seen:?}");
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    faults::hold_walk_reads(TableId::of("Film").0, WalkClass::Scan, false);
    pool.exit()?;
    drop(client);
    Ok(())
}

/// A page's answer holds its draw from the scan budget until its last frame is written: a client
/// that does not read holds its own pages' bytes and no more, and they go back once it reads, or
/// once it goes away
#[tokio::test]
async fn a_pages_answer_holds_its_draw_until_written() -> Result<(), TestError> {
    let _turn = turn();
    let temp_dir = utils::test_dir();
    // six mebibytes of films, and a page asked for four of them
    let (client, pool, addr, _) = start(&temp_dir, 3000, 2000).await?;
    let mut page = page_of(ScanBody::Rows, plain());
    page.answer_bytes = SCAN_MAX_ANSWER_BYTES;
    page.rows = 10_000;
    let frame = page.encode(protocol::DEFAULT_MAX_FRAME_BYTES)?;
    // a client with small buffers that sends the page and reads nothing
    let (mut slow, _) = raw(&addr, SCAN_CAPS, Some(4096)).await?;
    slow.write_all(&frame).await?;
    let deadline = Instant::now() + Duration::from_secs(20);
    while figures(&pool).client.answered == 0 {
        assert!(Instant::now() < deadline, "the page was never read");
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    // the page was read and handed to the connection's writer, which cannot write it: its bytes
    // are still drawn, a second later too
    tokio::time::sleep(Duration::from_secs(1)).await;
    let held = figures(&pool).budget_used;
    assert!(held >= 3 << 20, "an unwritten answer of four mebibytes holds {held} bytes of the budget");
    assert!(held <= 6 << 20, "an unwritten answer of four mebibytes holds {held} bytes of the budget");
    // another client is answered meanwhile
    let (mut quick, _) = raw(&addr, SCAN_CAPS, None).await?;
    let answered = ask(&mut quick, &page_of(ScanBody::Rows, plain())).await?;
    assert!(answered.answer.is_some());
    // once the slow client reads its answer, its draw goes back
    let answered = read_answer(&mut slow).await?;
    assert!(answered.answer.is_some_and(|answer| answer.body_len >= 3 << 20));
    let deadline = Instant::now() + Duration::from_secs(10);
    while figures(&pool).budget_used != 0 {
        assert!(Instant::now() < deadline, "a written answer kept its draw");
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    // and a client that goes away with its answer unread gives it back too
    let mut again = page_of(ScanBody::Rows, plain());
    again.answer_bytes = SCAN_MAX_ANSWER_BYTES;
    again.rows = 10_000;
    let (mut gone, _) = raw(&addr, SCAN_CAPS, Some(4096)).await?;
    gone.write_all(&again.encode(protocol::DEFAULT_MAX_FRAME_BYTES)?).await?;
    let deadline = Instant::now() + Duration::from_secs(20);
    while figures(&pool).client.answered < 3 {
        assert!(Instant::now() < deadline, "the page was never read");
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    assert!(figures(&pool).budget_used >= 3 << 20);
    drop(gone);
    let deadline = Instant::now() + Duration::from_secs(10);
    while figures(&pool).budget_used != 0 {
        assert!(Instant::now() < deadline, "an answer whose client left kept its draw");
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    pool.exit()?;
    drop(client);
    Ok(())
}

/// A node counts its clients' scan pages: those answered, by why each ended and by body, their
/// rows and bytes, and those refused
#[tokio::test]
async fn a_node_counts_its_scans() -> Result<(), TestError> {
    let _turn = turn();
    let temp_dir = utils::test_dir();
    let (client, pool, addr, written) = start(&temp_dir, 500, 300).await?;
    let (mut sock, _) = raw(&addr, SCAN_CAPS, None).await?;
    assert_eq!(figures(&pool).client, Default::default());
    // a scan in rows in pages of 32 KiB, then one page in partitions, then a page refused
    let (_, pages) = scan(&mut sock, ScanBody::Rows, 32 << 10).await?;
    ask(&mut sock, &page_of(ScanBody::Partitions, plain())).await?;
    let mut other = page_of(ScanBody::Rows, plain());
    other.fingerprint ^= 1;
    ask(&mut sock, &other).await?;
    let deadline = Instant::now() + Duration::from_secs(10);
    let seen = loop {
        let seen = figures(&pool).client;
        if seen.answered == pages.len() as u64 + 1 {
            break seen;
        }
        assert!(Instant::now() < deadline, "the node counted {seen:?}");
        tokio::time::sleep(Duration::from_millis(10)).await;
    };
    assert_eq!(seen.in_rows, pages.len() as u64);
    assert_eq!(seen.in_partitions, 1);
    assert_eq!(seen.rows, written.len() as u64 * 2);
    assert_eq!(seen.ended.iter().sum::<u64>(), seen.answered);
    // every page but the scans' last ended at its answer's bytes
    assert_eq!(seen.ended[ScanEnded::AnswerBytes as usize - 1], pages.len() as u64 - 1);
    assert_eq!(seen.ended[ScanEnded::Tablets as usize - 1], 2);
    let bytes: u64 = pages.iter().filter_map(|page| page.answer.as_ref()).map(|answer| answer.body_len).sum();
    assert!(seen.bytes >= bytes);
    assert_eq!((seen.refused, seen.unauthorized, seen.cancelled), (1, 0, 0));
    // and the pages' reads are the scan class's, counted there as a walk's are
    assert!(figures(&pool).scan.pages > 0);
    pool.exit()?;
    drop(client);
    Ok(())
}

/// A page that makes no progress for a whole query deadline is answered once, by a `Timeout` under
/// its id, where it was given up and its client heard nothing
/// ([Resolved #383](../../docs/src/appendix/resolved/stalled-page-answered.md))
#[tokio::test]
async fn a_page_given_up_for_no_progress_is_answered_a_timeout() -> Result<(), TestError> {
    let _turn = turn();
    let temp_dir = utils::test_dir();
    // a node whose pages are given up after a second without progress
    let mut conf = utils::build_single_shard_config(&temp_dir);
    conf.networking = conf.networking.query_deadline(Duration::from_secs(1));
    let (client, pool) = utils::start_with_conf::<WireDb>(conf).await?;
    let mut bundle = client.query();
    for id in 0..60 {
        bundle = bundle.add(film(id, 500));
    }
    let mut answers = client.send(bundle).await?;
    while let Some(answer) = answers.next().await? {
        assert!(answer.error().is_none(), "a write failed");
    }
    let addr = pool.bound_addr().to_string();
    let (mut sock, _) = raw(&addr, SCAN_CAPS, None).await?;
    // a page whose first tablet's reads are held, so it moves nowhere
    faults::hold_walk_reads(TableId::of("Film").0, WalkClass::Scan, true);
    let page = page_of(ScanBody::Rows, plain());
    sock.write_all(&page.encode(protocol::DEFAULT_MAX_FRAME_BYTES)?).await?;
    // its waiter gives it up at the deadline, and says so to the client that asked it
    let answered = tokio::time::timeout(Duration::from_secs(8), read_answer(&mut sock)).await;
    faults::hold_walk_reads(TableId::of("Film").0, WalkClass::Scan, false);
    let answered = answered.expect("a page given up for no progress was never answered")?;
    assert_eq!(answered.id, page.page);
    assert_eq!(answered.refused.map(|(code, _)| code), Some(ErrorCode::Timeout));
    // it gives back what it drew, and the connection serves its next page
    let deadline = Instant::now() + Duration::from_secs(10);
    while figures(&pool).budget_used != 0 {
        assert!(Instant::now() < deadline, "a page given up kept its draw");
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    let answered = ask(&mut sock, &page_of(ScanBody::Rows, plain())).await?;
    assert_eq!(answered.answer.map(|answer| answer.rows_out), Some(60));
    pool.exit()?;
    drop(client);
    Ok(())
}

/// A node's config with a scan budget of 256 MiB, so a principal's share of it, half, is far past
/// eight answers of the most a page holds and only a connection's own bound is met
///
/// # Arguments
///
/// * `conf` - The config
fn room_for_eight_answers(mut conf: Conf) -> Conf {
    conf.resources.scan_memory = Some(256 << 20);
    conf
}

/// Send pages to a client that reads nothing, one at a time, each read and answered before the
/// next, until a node has answered some of them; returns the pages sent
///
/// # Arguments
///
/// * `pool` - The node
/// * `slow` - The client's connection
/// * `pages` - How many pages to have answered
/// * `answered` - How many pages the node had answered before
async fn owe_pages(
    pool: &ShoalPool<WireDb>,
    slow: &mut TcpStream,
    pages: u64,
    answered: u64,
) -> Result<Vec<ScanPage>, TestError> {
    let mut sent = Vec::new();
    for at in 1..=pages {
        // a page of the most answer a page may hold, which no kernel's buffers between a node and a
        // client with 4 KiB of its own take whole
        let mut page = page_of(ScanBody::Rows, plain());
        page.answer_bytes = SCAN_MAX_ANSWER_BYTES;
        page.rows = 10_000;
        slow.write_all(&page.encode(protocol::DEFAULT_MAX_FRAME_BYTES)?).await?;
        sent.push(page);
        let deadline = Instant::now() + Duration::from_secs(20);
        while figures(pool).client.answered < answered + at {
            assert!(Instant::now() < deadline, "page {at} was never answered");
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    }
    Ok(sent)
}

/// A connection owes at most eight pages of scans, their answers written or not: a client that reads
/// nothing has its ninth page shed, so it holds no more than eight answers' draws of the scan budget
/// ([item 380](../../docs/src/appendix/resolved/unread-scan-answers-bounded.md))
#[tokio::test]
async fn a_connection_owes_no_more_than_eight_pages_written_or_not() -> Result<(), TestError> {
    let _turn = turn();
    let temp_dir = utils::test_dir();
    let (client, pool, addr, _) = start_tuned(&temp_dir, 3000, 2000, room_for_eight_answers).await?;
    // a client with small buffers whose eight pages are read and answered, none of them written
    let (mut slow, _) = raw(&addr, SCAN_CAPS, Some(4096)).await?;
    owe_pages(&pool, &mut slow, 8, 0).await?;
    // its ninth is shed by name, not read
    let mut ninth = page_of(ScanBody::Rows, plain());
    ninth.answer_bytes = SCAN_MAX_ANSWER_BYTES;
    ninth.rows = 10_000;
    slow.write_all(&ninth.encode(protocol::DEFAULT_MAX_FRAME_BYTES)?).await?;
    let deadline = Instant::now() + Duration::from_secs(20);
    loop {
        let client = figures(&pool).client;
        if client.answered + client.shed >= 9 {
            assert_eq!((client.answered, client.shed), (8, 1), "{client:?}");
            break;
        }
        assert!(Instant::now() < deadline, "the ninth page was neither answered nor shed: {client:?}");
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    pool.exit()?;
    drop(client);
    Ok(())
}

/// Have a client that reads nothing owe a node a page whose answer it never takes, then seven whose answers
/// hold nothing, then an eighth of those: the eighth is shed, eight being owed, their answers unwritten
///
/// # Arguments
///
/// * `empty` - A page whose answer holds no body
async fn eight_owed_with_empty_answers(empty: impl Fn() -> ScanPage) -> Result<(), TestError> {
    let temp_dir = utils::test_dir();
    let (client, pool, addr, _) = start_tuned(&temp_dir, 3000, 2000, room_for_eight_answers).await?;
    // a client with small buffers whose first page is answered and none of it written
    let (mut slow, _) = raw(&addr, SCAN_CAPS, Some(4096)).await?;
    owe_pages(&pool, &mut slow, 1, 0).await?;
    // pages answered with no body, behind the first's unwritten answer
    for at in 2..=8 {
        slow.write_all(&empty().encode(protocol::DEFAULT_MAX_FRAME_BYTES)?).await?;
        let deadline = Instant::now() + Duration::from_secs(20);
        while figures(&pool).client.answered < at {
            assert!(Instant::now() < deadline, "page {at} was never answered");
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    }
    // its ninth is shed by name: eight are owed, none of their answers written
    slow.write_all(&empty().encode(protocol::DEFAULT_MAX_FRAME_BYTES)?).await?;
    let deadline = Instant::now() + Duration::from_secs(20);
    loop {
        let client = figures(&pool).client;
        if client.answered + client.shed >= 9 {
            assert_eq!((client.answered, client.shed), (8, 1), "{client:?}");
            break;
        }
        assert!(Instant::now() < deadline, "the ninth page was neither answered nor shed: {client:?}");
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    pool.exit()?;
    drop(client);
    Ok(())
}

/// The spec of a scan of the films of a year no film came out in, archived
fn of_no_year() -> Vec<u8> {
    RkyvSupport::serialize(
        &FilmScan::new()
            .filters(FilmFilter {
                year: Some(vec![1]),
                ..Default::default()
            })
            .spec(),
    )
    .expect("a spec archives")
    .to_vec()
}

/// A page whose answer holds nothing, its filter keeping no row, owes its connection's place until its
/// frame is written, as one with a body does: a client that reads nothing owes eight pages at most
/// ([item 430](../../docs/src/appendix/resolved/empty-answers-hold-their-place.md))
#[tokio::test]
async fn an_empty_answer_holds_its_place_until_it_is_written() -> Result<(), TestError> {
    let _turn = turn();
    eight_owed_with_empty_answers(|| page_of(ScanBody::Rows, of_no_year())).await
}

/// A page answered as an aggregate's partial, which never has a body, owes its connection's place until
/// its frame is written too (F156, item 430)
#[tokio::test]
async fn an_aggregates_answer_holds_its_place_until_it_is_written() -> Result<(), TestError> {
    let _turn = turn();
    eight_owed_with_empty_answers(|| page_of(ScanBody::Aggregate, plain())).await
}

/// The year's field, by its position in a film
const YEAR: u16 = 1;

/// The kind of number a film's field at a position is, if an aggregate may name it
///
/// # Arguments
///
/// * `position` - The field's position
fn film_kind(position: u16) -> Option<AggregateKind> {
    (position == YEAR).then_some(AggregateKind::Unsigned(32))
}

/// Fold a whole table's pages of an aggregate over a connection, each page's partial held to the page it
/// answered before it is folded, as a client holds it
///
/// # Arguments
///
/// * `sock` - The connection
/// * `spec` - The scan's filter, archived
/// * `terms` - The aggregate's terms
async fn aggregate(
    sock: &mut TcpStream,
    spec: Vec<u8>,
    terms: Vec<AggregateTerm>,
) -> Result<(Partial, Vec<Answered>), TestError> {
    let mut unfinished = TabletSet::all();
    let mut cursors: BTreeMap<u16, ScanCursor> = BTreeMap::new();
    let mut total = Partial::empty(&terms);
    let mut pages = Vec::new();
    while !unfinished.is_empty() {
        let mut page = page_of(ScanBody::Aggregate, spec.clone());
        page.terms = terms.clone();
        page.tablets = unfinished.clone();
        page.cursors = cursors.values().cloned().collect();
        let answered = ask(sock, &page).await?;
        assert!(answered.refused.is_none(), "a page was refused: {:?}", answered.refused);
        let answer = answered.answer.as_ref().expect("an answer");
        // no body, its partial in its frame, held to its page and folded
        assert_eq!(answer.check_against(&page, page.body_bound()), Ok(()));
        assert!(answered.body.is_empty() && answered.frames.is_empty(), "an aggregate's answer had a body");
        let partial = Partial::from_answer(answer.rows_out, &terms, answer.values.clone(), film_kind)
            .expect("a partial a client folds");
        total.fold(&partial).expect("partials fold");
        for tablet in answer.finished(&page).iter() {
            unfinished.remove(tablet);
            cursors.remove(&tablet);
        }
        if let Some(cursor) = answer.cursor() {
            cursors.insert(cursor.tablet(), cursor);
        }
        pages.push(answered);
        assert!(pages.len() < 10_000, "the aggregate never ended");
    }
    Ok((total, pages))
}

/// A page answered as an aggregate's partial reads what a page in rows reads and answers in its frame: its
/// count the rows its filter kept, and each term's sum, least or greatest over them
/// ([F156](../../docs/src/features/shard-aggregates.md))
#[tokio::test]
async fn an_aggregate_page_answers_its_partial_in_its_frame() -> Result<(), TestError> {
    let _turn = turn();
    let temp_dir = utils::test_dir();
    let (client, pool, addr, written) = start(&temp_dir, 400, 100).await?;
    let (mut sock, ack) = raw(&addr, SCAN_CAPS, None).await?;
    assert_ne!(ack.caps & CLIENT_CAP_SCAN_AGGREGATES, 0, "a standalone node grants aggregates beside scans");
    // a count of every film, which reads no row
    let (count, pages) = aggregate(&mut sock, plain(), Vec::new()).await?;
    assert_eq!(count.rows, written.len() as u64);
    assert!(count.values.is_empty());
    // the sum, least and greatest of every film's year
    let terms = vec![
        AggregateTerm {
            op: AggregateOp::Sum,
            field: YEAR,
        },
        AggregateTerm {
            op: AggregateOp::Min,
            field: YEAR,
        },
        AggregateTerm {
            op: AggregateOp::Max,
            field: YEAR,
        },
    ];
    let years: Vec<i128> = written.iter().map(|film| i128::from(film.year)).collect();
    let (all, _) = aggregate(&mut sock, plain(), terms.clone()).await?;
    assert_eq!(all.rows, 400);
    assert_eq!(all.values[0].value, Some(Number::Int(years.iter().sum())));
    assert_eq!(all.values[0].counted, 400);
    assert_eq!(all.values[1].value, Some(Number::Int(1980)));
    assert_eq!(all.values[2].value, Some(Number::Int(2019)));
    // and over the films of two years alone
    let filtered = RkyvSupport::serialize(
        &FilmScan::new()
            .filters(FilmFilter {
                year: Some(vec![1990, 1991]),
                ..Default::default()
            })
            .spec(),
    )
    .expect("a spec archives")
    .to_vec();
    let (two, _) = aggregate(&mut sock, filtered, terms).await?;
    assert_eq!(two.rows, 20);
    assert_eq!(two.values[0].value, Some(Number::Int(10 * 1990 + 10 * 1991)));
    assert_eq!(two.values[1].value, Some(Number::Int(1990)));
    assert_eq!(two.values[2].value, Some(Number::Int(1991)));
    // counted apart from pages in rows, and as handing no row out
    let figures = figures(&pool).client;
    assert!(figures.in_aggregates >= pages.len() as u64 * 3 - 2, "{figures:?}");
    assert_eq!((figures.in_rows, figures.in_partitions, figures.rows), (0, 0, 0), "{figures:?}");
    pool.exit()?;
    drop(client);
    Ok(())
}

/// A page answered as an aggregate that its node cannot fold is refused by name and the connection goes
/// on: a projection, no spec, a field its table does not aggregate or that no row has, a term asked twice,
/// and a bound on rows it never hands out (F156)
#[tokio::test]
async fn an_aggregate_page_that_cannot_be_folded_is_refused_by_name() -> Result<(), TestError> {
    let _turn = turn();
    let temp_dir = utils::test_dir();
    let (client, pool, addr, _) = start(&temp_dir, 60, 100).await?;
    let (mut sock, _) = raw(&addr, SCAN_CAPS, None).await?;
    let projected = RkyvSupport::serialize(&FilmScan::new().projection::<FilmTitle>().spec())
        .expect("a spec archives")
        .to_vec();
    let sum_of = |field| AggregateTerm {
        op: AggregateOp::Sum,
        field,
    };
    let pages: Vec<(&str, ScanPage)> = vec![
        ("a projection", page_of(ScanBody::Aggregate, projected)),
        ("no spec", page_of(ScanBody::Aggregate, Vec::new())),
        ("a field that does not aggregate", {
            let mut page = page_of(ScanBody::Aggregate, plain());
            page.terms = vec![sum_of(2)];
            page
        }),
        ("a field no row has", {
            let mut page = page_of(ScanBody::Aggregate, plain());
            page.terms = vec![sum_of(9)];
            page
        }),
        ("a term asked twice", {
            let mut page = page_of(ScanBody::Aggregate, plain());
            page.terms = vec![sum_of(YEAR), sum_of(YEAR)];
            page
        }),
        ("a bound on rows", {
            let mut page = page_of(ScanBody::Aggregate, plain());
            page.rows = 10;
            page
        }),
    ];
    for (what, page) in pages {
        let answered = ask(&mut sock, &page).await?;
        let (code, why) = answered.refused.unwrap_or_else(|| panic!("{what} was answered"));
        assert_eq!(code, ErrorCode::InvalidRequest, "{what}: {why}");
    }
    // and the connection still answers an aggregate it can fold
    let (count, _) = aggregate(&mut sock, plain(), Vec::new()).await?;
    assert_eq!(count.rows, 60);
    pool.exit()?;
    drop(client);
    Ok(())
}

/// A page answered as an aggregate on a connection not granted aggregates ends the connection, as a scan's
/// page on one not granted scans does: no client of a build that reads them sends one (F156)
#[tokio::test]
async fn an_aggregate_page_on_a_connection_not_granted_one_ends_it() -> Result<(), TestError> {
    let _turn = turn();
    let temp_dir = utils::test_dir();
    let (client, pool, addr, _) = start(&temp_dir, 60, 100).await?;
    let (mut sock, ack) = raw(&addr, SCAN_CAPS & !CLIENT_CAP_SCAN_AGGREGATES, None).await?;
    assert_eq!(ack.caps & CLIENT_CAP_SCAN_AGGREGATES, 0, "aggregates granted to a client that asked none");
    sock.write_all(&page_of(ScanBody::Aggregate, plain()).encode(protocol::DEFAULT_MAX_FRAME_BYTES)?)
        .await?;
    let mut sink = vec![0u8; 4096];
    match tokio::time::timeout(Duration::from_secs(10), sock.read(&mut sink)).await {
        Ok(Ok(0) | Err(_)) => {}
        Ok(Ok(read)) => panic!("the connection answered {read} bytes"),
        Err(_) => panic!("the connection was never ended"),
    }
    assert_eq!(figures(&pool).client.answered, 0);
    pool.exit()?;
    drop(client);
    Ok(())
}

/// A page cancelled while its answer waits unwritten gives its place back as its cancel is read, so
/// the page its client sends behind the cancel is not shed
/// ([item 380](../../docs/src/appendix/resolved/unread-scan-answers-bounded.md))
#[tokio::test]
async fn a_cancelled_unwritten_page_frees_its_place_before_the_next() -> Result<(), TestError> {
    let _turn = turn();
    let temp_dir = utils::test_dir();
    let (client, pool, addr, _) = start_tuned(&temp_dir, 3000, 2000, room_for_eight_answers).await?;
    // eight pages owed and unwritten
    let (mut slow, _) = raw(&addr, SCAN_CAPS, Some(4096)).await?;
    let sent = owe_pages(&pool, &mut slow, 8, 0).await?;
    // the last cancelled, then a ninth behind it
    let last = sent.last().expect("eight pages were sent");
    slow.write_all(&cancel::cancel_frame(&last.page, protocol::DEFAULT_MAX_FRAME_BYTES).expect("a cancel frames"))
        .await?;
    owe_pages(&pool, &mut slow, 1, 8).await?;
    let client_figures = figures(&pool).client;
    assert_eq!((client_figures.shed, client_figures.cancelled), (0, 1), "{client_figures:?}");
    pool.exit()?;
    drop(client);
    Ok(())
}

/// A client that reads none of a scan's answer for the node's bound has its connection ended, and
/// its answer's draw let go, though it keeps its socket open
/// ([item 380](../../docs/src/appendix/resolved/unread-scan-answers-bounded.md))
#[tokio::test]
async fn a_client_that_reads_nothing_is_ended_at_the_stall_bound() -> Result<(), TestError> {
    let _turn = turn();
    let temp_dir = utils::test_dir();
    // a node that ends a connection whose scan's answer waits a second with none of it taken
    let (client, pool, addr, _) = start_tuned(&temp_dir, 3000, 2000, |conf| {
        let scans = conf.scans.clone().stall_after(Duration::from_secs(1));
        conf.scans(scans)
    })
    .await?;
    // a client with small buffers whose page is answered and which reads none of it
    let (mut slow, _) = raw(&addr, SCAN_CAPS, Some(4096)).await?;
    owe_pages(&pool, &mut slow, 1, 0).await?;
    assert!(figures(&pool).budget_used >= 3 << 20, "the unwritten answer held no draw");
    // let go at the bound, its connection ended and counted, while the client still holds its socket
    let deadline = Instant::now() + Duration::from_secs(15);
    while figures(&pool).budget_used != 0 {
        assert!(Instant::now() < deadline, "an answer its client took none of kept its draw past the bound");
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    assert_eq!(figures(&pool).client.stalled, 1);
    // and the client finds its connection ended, after what it was sent
    let mut sink = vec![0u8; 1 << 20];
    let deadline = Instant::now() + Duration::from_secs(10);
    loop {
        match tokio::time::timeout(Duration::from_secs(10), slow.read(&mut sink)).await {
            Ok(Ok(0) | Err(_)) => break,
            Ok(Ok(_)) => assert!(Instant::now() < deadline, "the connection was never ended"),
            Err(_) => panic!("the connection was never ended"),
        }
    }
    pool.exit()?;
    drop(client);
    Ok(())
}

/// A get of films framed whole under an id, as a client writes it
///
/// # Arguments
///
/// * `ids` - The films
fn get_frame(ids: Vec<u64>) -> Vec<u8> {
    let mut bundle = shoal::shared::queries::Queries::<WireDbClient>::default();
    bundle.id = Uuid::now_v7();
    bundle = bundle.add(FilmGet::new(ids));
    let body = rkyv::to_bytes::<rkyv::rancor::Error>(&bundle).expect("a bundle archives");
    let mut frame = protocol::request_preamble(body.len(), protocol::DEFAULT_MAX_FRAME_BYTES)
        .expect("a request preamble")
        .to_vec();
    frame.extend_from_slice(&body);
    frame
}

/// Wait until a node has ended a connection for a stall and let its answers' draws go
///
/// # Arguments
///
/// * `pool` - The node
/// * `what` - What the connection did, for the failure
async fn wait_stalled(pool: &ShoalPool<WireDb>, what: &str) {
    let deadline = Instant::now() + Duration::from_secs(15);
    while figures(pool).budget_used != 0 || figures(pool).client.stalled == 0 {
        assert!(Instant::now() < deadline, "{what}: its connection was never ended, its scan's draw kept");
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}

/// A connection owing a scan's answer whose client stops reading while its node writes another kind
/// of frame is ended at the stall bound too: every frame a scan's connection is written is watched,
/// not a scan's alone ([item 397](../../docs/src/appendix/resolved/every-frame-held-to-the-stall-bound.md))
#[tokio::test]
async fn a_connection_blocked_on_another_kind_of_frame_is_ended_at_the_stall_bound() -> Result<(), TestError> {
    let _turn = turn();
    let temp_dir = utils::test_dir();
    let (client, pool, addr, _) = start_tuned(&temp_dir, 3000, 2000, |conf| {
        let scans = conf.scans.clone().stall_after(Duration::from_secs(1));
        conf.scans(scans)
    })
    .await?;
    // a client with small buffers asks a get whose answer streams, then a page of a scan, and reads
    // nothing: its node's writer blocks in the get's frames while the page's answer holds its draw
    let (mut slow, _) = raw(&addr, SCAN_CAPS, Some(4096)).await?;
    slow.write_all(&get_frame((0..2_000).collect())).await?;
    let mut page = page_of(ScanBody::Rows, plain());
    page.answer_bytes = SCAN_MAX_ANSWER_BYTES;
    page.rows = 10_000;
    slow.write_all(&page.encode(protocol::DEFAULT_MAX_FRAME_BYTES)?).await?;
    let deadline = Instant::now() + Duration::from_secs(15);
    while figures(&pool).client.answered == 0 {
        assert!(Instant::now() < deadline, "the page was never answered");
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    wait_stalled(&pool, "a client blocked on a get's frames").await;
    drop(slow);
    pool.exit()?;
    drop(client);
    Ok(())
}

/// A client that takes a byte now and then of a scan's answer is held to a floor of bytes a stall
/// bound, never kept alive by its trickle ([item 397](../../docs/src/appendix/resolved/every-frame-held-to-the-stall-bound.md))
#[tokio::test]
async fn a_client_that_trickles_is_held_to_the_stall_floor() -> Result<(), TestError> {
    let _turn = turn();
    let temp_dir = utils::test_dir();
    let (client, pool, addr, _) = start_tuned(&temp_dir, 3000, 2000, |conf| {
        let scans = conf.scans.clone().stall_after(Duration::from_secs(1));
        conf.scans(scans)
    })
    .await?;
    let (mut slow, _) = raw(&addr, SCAN_CAPS, Some(4096)).await?;
    owe_pages(&pool, &mut slow, 1, 0).await?;
    // four kibibytes every quarter second, enough to open its window each time, which once reset
    // the bound at every read: 16 KB a second, under the floor of 64 KiB a bound of a second
    let trickle = tokio::spawn(async move {
        let mut bytes = [0u8; 4096];
        while matches!(slow.read(&mut bytes).await, Ok(read) if read > 0) {
            tokio::time::sleep(Duration::from_millis(250)).await;
        }
    });
    wait_stalled(&pool, "a client that trickled").await;
    trickle.abort();
    pool.exit()?;
    drop(client);
    Ok(())
}

/// A connection whose node ended it by writing a refusal, its client keeping the socket open and
/// sending nothing more, holds no draw of a scan's page that was in flight: its read relay ends with
/// its write relay ([item 380](../../docs/src/appendix/resolved/unread-scan-answers-bounded.md))
#[tokio::test]
async fn a_connection_its_node_ended_holds_no_draw_while_its_client_stays() -> Result<(), TestError> {
    let _turn = turn();
    let temp_dir = utils::test_dir();
    let (client, pool, addr, _) = start(&temp_dir, 3000, 2000).await?;
    let table = TableId::of("Film").0;
    // a page of the most answer, its reads held so it is still in flight below
    faults::hold_walk_reads(table, WalkClass::Scan, true);
    let (mut sock, _) = raw(&addr, SCAN_CAPS, None).await?;
    let mut page = page_of(ScanBody::Rows, plain());
    page.answer_bytes = SCAN_MAX_ANSWER_BYTES;
    page.rows = 10_000;
    sock.write_all(&page.encode(protocol::DEFAULT_MAX_FRAME_BYTES)?).await?;
    let deadline = Instant::now() + Duration::from_secs(20);
    while faults::walk_reads_waiting() == 0 {
        assert!(Instant::now() < deadline, "the page never reached its reads");
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    // then a bundle no archive can be, which the node refuses by name and ends the connection for
    let garbage = [0xFFu8; 64];
    let preamble = protocol::request_preamble(garbage.len(), protocol::DEFAULT_MAX_FRAME_BYTES)
        .expect("failed to build a request preamble");
    sock.write_all(&preamble).await?;
    sock.write_all(&garbage).await?;
    sock.flush().await?;
    let refused = read_answer(&mut sock).await?;
    assert_eq!(refused.refused.map(|(code, _)| code), Some(ErrorCode::InvalidRequest));
    // the page in flight holds its draw, and goes on once its reads are let go, its answer having
    // nobody to be written to; the client stays, sending nothing
    assert!(figures(&pool).budget_used > 0, "the page in flight held no draw");
    faults::hold_walk_reads(table, WalkClass::Scan, false);
    let deadline = Instant::now() + Duration::from_secs(15);
    while figures(&pool).budget_used != 0 {
        assert!(
            Instant::now() < deadline,
            "a page of a connection its node ended held {} bytes while its client stayed",
            figures(&pool).budget_used
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    drop(sock);
    pool.exit()?;
    drop(client);
    Ok(())
}

/// A connection whose client takes none of a scan's answer for a second stops counting among its
/// link's streaming connections, so it takes no share of the link from those reading, and counts
/// again once its client reads ([item 380](../../docs/src/appendix/resolved/unread-scan-answers-bounded.md))
#[tokio::test]
async fn a_stalled_connection_takes_no_share_of_its_link() -> Result<(), TestError> {
    let _turn = turn();
    let temp_dir = utils::test_dir();
    // loopback paced as a link of 80 Mbit at half of it, the fault read as the node reads its links
    faults::pace_loopback(true);
    let started = start_tuned(&temp_dir, 3000, 2000, |mut conf| {
        // the speed under networking since F177, and the share under levels.bulk since F175
        conf.networking = conf.networking.link_speed(Some(LinkSpeed::parse("80Mbit").expect("a speed")));
        let bulk = conf.levels.bulk.clone().link_share(Some(Share::parse("50%").expect("a share")));
        let levels = conf.levels.clone().bulk(bulk);
        conf.levels(levels)
    })
    .await;
    faults::pace_loopback(false);
    let (client, pool, addr, _) = started?;
    // a client with small buffers whose page is answered and which reads none of it
    let (mut slow, _) = raw(&addr, SCAN_CAPS, Some(4096)).await?;
    let sent = owe_pages(&pool, &mut slow, 1, 0).await?;
    // counted on its link while its frames are taken, and not once none of it is for a while
    let deadline = Instant::now() + Duration::from_secs(10);
    while figures(&pool).link_streaming != 0 {
        assert!(Instant::now() < deadline, "a connection whose client takes nothing kept its share of its link");
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    assert_eq!(figures(&pool).client.stalled, 0, "the connection was ended, not stood aside");
    // its client reads the whole answer, which the connection counts on its link for again
    let answered = read_answer(&mut slow).await?;
    assert_eq!(answered.id, sent[0].page);
    assert!(answered.answer.is_some_and(|answer| answer.body_len >= 3 << 20));
    assert!(figures(&pool).link_paced >= 1);
    pool.exit()?;
    drop(client);
    Ok(())
}

/// A principal's burst of pages across connections, none of whose answers are read, is held to its
/// share of the scan budget too: every page reserves its draw against its principal as it is admitted,
/// so the pages admitted together can never hold more than the share between them
/// ([item 396](../../docs/src/appendix/resolved/principal-share-reserved-at-admission.md))
#[tokio::test]
async fn a_principals_burst_of_pages_is_held_to_its_share() -> Result<(), TestError> {
    let _turn = turn();
    let temp_dir = utils::test_dir();
    // a scan class wide enough to read the whole burst at once, as a node of many shards' classes do
    // together, on a node that tells its principals apart (Resolved #401)
    let (client, pool, addr, _) = start_as_alice(&temp_dir, 3000, 2000, |mut conf| {
        conf.scans = conf.scans.pages_in_flight(32);
        conf
    })
    .await?;
    let limit = pool.scan_budget().limit();
    // four connections of one principal that read nothing, each asking eight pages of the most answer
    // at once
    let mut socks = Vec::new();
    for _ in 0..4 {
        let (mut sock, _) = raw_with(&addr, SCAN_CAPS, Some(4096), Some(ALICE)).await?;
        for _ in 0..8 {
            let mut page = page_of(ScanBody::Rows, plain());
            page.answer_bytes = SCAN_MAX_ANSWER_BYTES;
            page.rows = 10_000;
            sock.write_all(&page.encode(protocol::DEFAULT_MAX_FRAME_BYTES)?).await?;
        }
        socks.push(sock);
    }
    // every page answered or shed, and what the budget held at its most
    let (deadline, mut most) = (Instant::now() + Duration::from_secs(30), 0u64);
    loop {
        let figures = figures(&pool);
        most = most.max(figures.budget_used);
        if figures.client.answered + figures.client.shed >= 32 {
            break;
        }
        assert!(Instant::now() < deadline, "the burst's pages were neither answered nor shed: {:?}", figures.client);
        tokio::time::sleep(Duration::from_millis(2)).await;
    }
    let figures_now = figures(&pool);
    most = most.max(figures_now.budget_used);
    // the principal held no more than its share and one page's answer past it, and its pages past
    // that were shed by name, never by the budget running dry
    assert!(
        most <= limit / 2 + u64::from(SCAN_MAX_ANSWER_BYTES) * 2,
        "a burst held {most} bytes of a {limit}-byte budget: {:?}",
        figures_now.client
    );
    assert_eq!(figures_now.budget_shed, 0, "the budget ran dry before the principal's share was held to");
    assert!(figures_now.client.shed_held > 0, "{:?}", figures_now.client);
    drop(socks);
    pool.exit()?;
    drop(client);
    Ok(())
}

/// One principal's scan answers waiting to be written hold at most its share of the scan budget,
/// half of it: past that its next page is shed by name before it draws, never by the budget itself
/// running dry, and once its answers go its pages are served again
/// ([F148](../../docs/src/features/scan-shares.md))
///
/// Every raw connection here is alice's, on a node that authenticates her: a node that authenticates
/// nobody counts each connection apart since [Resolved #401](../../docs/src/appendix/resolved/anonymous-scan-share.md).
#[tokio::test]
async fn a_principals_unwritten_answers_hold_at_most_its_share_of_the_budget() -> Result<(), TestError> {
    let _turn = turn();
    let temp_dir = utils::test_dir();
    let (client, pool, addr, _) = start_as_alice(&temp_dir, 3000, 2000, |conf| conf).await?;
    // clients with small buffers owe pages of the most answer, none written, until the principal's
    // next page is shed for its share: once its answers and the page it asks would pass half the
    // budget, as two connections ask (since item 396 a page being read counts as an answer does)
    let (mut first, _) = raw_with(&addr, SCAN_CAPS, Some(4096), Some(ALICE)).await?;
    owe_pages(&pool, &mut first, 6, 0).await?;
    let (mut second, _) = raw_with(&addr, SCAN_CAPS, Some(4096), Some(ALICE)).await?;
    let mut answered = 6;
    for _ in 0..8 {
        let mut page = page_of(ScanBody::Rows, plain());
        page.answer_bytes = SCAN_MAX_ANSWER_BYTES;
        page.rows = 10_000;
        second.write_all(&page.encode(protocol::DEFAULT_MAX_FRAME_BYTES)?).await?;
        let deadline = Instant::now() + Duration::from_secs(20);
        loop {
            let figures = figures(&pool);
            if figures.client.shed_held > 0 || figures.client.answered > answered {
                break;
            }
            assert!(Instant::now() < deadline, "a page was neither answered nor shed: {:?}", figures.client);
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        if figures(&pool).client.shed_held > 0 {
            break;
        }
        answered += 1;
    }
    let figures_now = figures(&pool);
    assert_eq!(figures_now.client.shed_held, 1, "{:?}", figures_now.client);
    assert_eq!(figures_now.budget_shed, 0, "the budget ran dry before the principal's share was held to");
    // a page of the most answer on a connection that reads is refused by the same name: the share is
    // of bytes, so a page that would pass it is refused whatever connection asks it
    let (mut quick, _) = raw_with(&addr, SCAN_CAPS, None, Some(ALICE)).await?;
    let mut most = page_of(ScanBody::Rows, plain());
    most.answer_bytes = SCAN_MAX_ANSWER_BYTES;
    most.rows = 10_000;
    let refused = ask(&mut quick, &most).await?;
    let (code, why) = refused.refused.expect("the principal's page was refused");
    assert_eq!(code, ErrorCode::Shedding, "{why}");
    assert!(why.contains("share of this node's scan budget"), "{why}");
    // once the clients that read nothing go, their answers' draws go, and the principal is served
    drop((first, second));
    let deadline = Instant::now() + Duration::from_secs(10);
    while figures(&pool).budget_used != 0 {
        assert!(Instant::now() < deadline, "the answers of clients that left kept their draws");
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    let served = ask(&mut quick, &page_of(ScanBody::Rows, plain())).await?;
    assert!(served.answer.is_some(), "{:?}", served.refused);
    pool.exit()?;
    drop(client);
    Ok(())
}

/// On a node that authenticates nobody, a connection whose answers wait unwritten holds its own share
/// of the scan budget and no other connection's: another client's page of the most answer beside it is
/// read, not shed for the slow one's share ([Resolved #401](../../docs/src/appendix/resolved/anonymous-scan-share.md))
#[tokio::test]
async fn a_slow_reader_on_a_node_that_authenticates_nobody_holds_only_its_own_share() -> Result<(), TestError> {
    let _turn = turn();
    let temp_dir = utils::test_dir();
    let (client, pool, addr, _) = start(&temp_dir, 3000, 2000).await?;
    // a client that reads nothing owes pages of the most answer, none written, until its next is shed
    // for what its answers hold
    let (mut slow, _) = raw(&addr, SCAN_CAPS, Some(4096)).await?;
    let mut answered = 0;
    for _ in 0..shoal::shared::protocol::scan::SCAN_PAGES_A_CONNECTION {
        let mut page = page_of(ScanBody::Rows, plain());
        page.answer_bytes = SCAN_MAX_ANSWER_BYTES;
        page.rows = 10_000;
        slow.write_all(&page.encode(protocol::DEFAULT_MAX_FRAME_BYTES)?).await?;
        let deadline = Instant::now() + Duration::from_secs(20);
        loop {
            let figures = figures(&pool);
            if figures.client.shed_held > 0 || figures.client.answered > answered {
                break;
            }
            assert!(Instant::now() < deadline, "a page was neither answered nor shed: {:?}", figures.client);
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        if figures(&pool).client.shed_held > 0 {
            break;
        }
        answered += 1;
    }
    assert_eq!(figures(&pool).client.shed_held, 1, "the slow connection was never held to its share");
    // another client's page of the most answer is read beside it, the budget's other half its own
    let (mut quick, _) = raw(&addr, SCAN_CAPS, None).await?;
    let mut most = page_of(ScanBody::Rows, plain());
    most.answer_bytes = SCAN_MAX_ANSWER_BYTES;
    most.rows = 10_000;
    let beside = ask(&mut quick, &most).await?;
    assert!(
        beside.answer.is_some(),
        "another client's page was refused for the slow reader's share: {:?}",
        beside.refused
    );
    drop(slow);
    pool.exit()?;
    drop(client);
    Ok(())
}
