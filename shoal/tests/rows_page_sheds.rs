//! A page in rows whose chunk the scan budget sheds keeps every partition that ended inside a chunk it placed
//! ([O183](../../docs/src/appendix/optimizations.md#o183-a-page-in-rows-shed-at-a-chunk-cuts-back-further-than-it-needs))
//!
//! A page in rows writes a tablet's rows into chunks of about a step's bytes, each drawn from the scan budget before
//! it is made, and a shed chunk cuts the body back to the last partition it holds whole
//! ([Resolved #389](../../docs/src/appendix/resolved/rows-page-shed-answers-what-it-covered.md)). These read one
//! tablet of documents of many lines, none of whose ends falls on a chunk's, through the in-process seam, and read
//! each page's body with the client's own reader.
//!
//! Its own binary, since the shed it arms (`faults::shed_row_chunk`) is process wide and every page in rows draws its
//! chunks through it; its tests take turns.

use deepsize2::DeepSizeOf;
use rkyv::{Archive, Deserialize, Serialize};
use shoal::server::faults;
use shoal::server::shard::scan::{ScanAsk, ScanRead};
use shoal::server::shard::walk::WalkRefusal;
use shoal::shared::identity::TableId;
use shoal::shared::placement::tablet_of;
use shoal::shared::protocol::scan::{
    PageExpect, PageKeys, RowsPage, ScanBody, ScanCursor, ScanEnded, ScanPage, ScanTarget, SCAN_MAX_ANSWER_BYTES,
};
use shoal::shared::responses::ArchivedGetRows;
use shoal::shared::traits::{PartitionKeySupport, RkyvSupport};
use shoal::storage::FileSystem;
use shoal::tables::PersistentSortedTable;
use shoal::ShoalPool;
use shoal_derive::{db, ShoalProjection, ShoalSortedTable};
use std::sync::{Mutex, MutexGuard, PoisonError};
use uuid::Uuid;

mod utils;

use utils::TestError;

/// A line of a document: a sorted table whose partitions hold many rows
#[derive(
    Debug, Archive, Serialize, Deserialize, Clone, ShoalSortedTable, PartialEq, Eq, DeepSizeOf,
)]
#[rkyv(derive(Debug))]
#[shoal_table(db = "ShedRowsDb")]
pub struct Line {
    /// The document, which keys its partition
    #[shoal(partition)]
    pub doc: u64,
    /// Where the line falls in its document
    #[shoal(sort)]
    pub seq: u64,
    /// What kind of line it is, which a scan can filter on
    #[shoal(filter)]
    pub kind: u32,
    /// Some bytes, so a row has a size
    pub body: String,
}

/// A line's place alone, which a page builds from each row it keeps
#[derive(Debug, Archive, Serialize, Deserialize, Clone, ShoalProjection, PartialEq, Eq, DeepSizeOf)]
#[rkyv(derive(Debug))]
#[shoal_projection(table = "Line")]
pub struct LineSeq {
    /// The document
    #[shoal(partition)]
    pub doc: u64,
    /// Where the line falls in it
    pub seq: u64,
}

/// A schema of one sorted table
#[db]
pub struct ShedRowsDb {
    /// The documents' lines
    #[shoal(projections(LineSeq))]
    pub lines: PersistentSortedTable<Line, FileSystem>,
}

/// The lines in each document
const LINES: u64 = 10;

/// The bytes of a line's body: 8 KiB, so a chunk of a step's bytes is eight lines and a document's ten end inside one
const BODY: usize = 8 << 10;

/// The lock every test takes a turn by: the shed each arms is process wide
static SERIAL: Mutex<()> = Mutex::new(());

/// Take a turn, with nothing shed
fn turn() -> MutexGuard<'static, ()> {
    let turn = SERIAL.lock().unwrap_or_else(PoisonError::into_inner);
    faults::shed_row_chunk(None);
    turn
}

/// Stops a test's shed of a chunk of rows however the test ends
struct Unshed;

impl Drop for Unshed {
    /// Stop shedding
    fn drop(&mut self) {
        faults::shed_row_chunk(None);
    }
}

/// A line of a document
///
/// # Arguments
///
/// * `doc` - The document
/// * `seq` - Where it falls in it
/// * `kind` - What kind of line it is
fn line(doc: u64, seq: u64, kind: u32) -> Line {
    Line {
        doc,
        seq,
        kind,
        body: "l".repeat(BODY),
    }
}

/// The partition key of a document
///
/// # Arguments
///
/// * `doc` - The document
fn key_of(doc: u64) -> u64 {
    Line::get_partition_key_from_values(&doc)
}

/// The first documents whose partitions all lie in one tablet, in the order a walk hands them out, and that tablet
///
/// # Arguments
///
/// * `count` - How many documents
fn docs_in_one_tablet(count: usize) -> (u16, Vec<u64>) {
    // the tablet of the first document, and every later document hashed into it
    let tablet = tablet_of(key_of(0));
    let mut docs: Vec<u64> = (0u64..).filter(|doc| tablet_of(key_of(*doc)) == tablet).take(count).collect();
    // a walk hands a tablet's partitions out in their keys' order
    docs.sort_by_key(|doc| key_of(*doc));
    (u16::try_from(tablet).expect("a tablet is twelve bits"), docs)
}

/// Write every line of some documents
///
/// # Arguments
///
/// * `client` - The client
/// * `lines` - The lines
async fn insert(client: &shoal::client::Shoal<ShedRowsDbClient>, lines: &[Line]) -> Result<(), TestError> {
    let mut bundle = client.query();
    for line in lines {
        bundle = bundle.add(line.clone());
    }
    let mut answers = client.send(bundle).await?;
    while let Some(answer) = answers.next().await? {
        assert!(answer.error().is_none(), "a write failed");
    }
    Ok(())
}

/// A scan in rows of one tablet, as a client holds it between pages
struct TabletScan {
    /// The scan's identity
    id: Uuid,
    /// The scan's spec, its table's archived filter and projection
    spec: Vec<u8>,
    /// The tablet
    tablet: u16,
    /// Where the page before left the tablet, if it left it part way
    cursor: Option<ScanCursor>,
    /// Whether the tablet was read to its end
    finished: bool,
}

impl TabletScan {
    /// A scan of one tablet of the lines by a spec
    ///
    /// # Arguments
    ///
    /// * `tablet` - The tablet
    /// * `spec` - What it asks of each row, archived
    fn of(tablet: u16, spec: Vec<u8>) -> Self {
        TabletScan {
            id: Uuid::now_v7(),
            spec,
            tablet,
            cursor: None,
            finished: false,
        }
    }

    /// The frame the scan's next page is asked by
    fn frame(&self) -> ScanPage {
        ScanPage {
            page: Uuid::now_v7(),
            scan: self.id,
            target: TableId::of("Line").0,
            fingerprint: 0,
            layout: 0,
            kind: ScanTarget::Table,
            level: None,
            latency: None,
            body: ScanBody::Rows,
            tablet_bits: 12,
            groups: false,
            rows: 0,
            answer_bytes: 0,
            work: 0,
            deadline_ms: 0,
            tablets: [self.tablet].into_iter().collect(),
            cursors: self.cursor.iter().cloned().collect(),
            floors: Vec::new(),
            terms: Vec::new(),
            spec: self.spec.clone().into(),
        }
    }

    /// Ask the scan's next page, read its body as a client reads it, and take its progress
    ///
    /// Returns the page as the node read it and its rows, each beside its partition's key, or the page's refusal.
    ///
    /// # Arguments
    ///
    /// * `pool` - The node
    fn page<P>(&mut self, pool: &ShoalPool<ShedRowsDb>) -> Result<(ScanRead, Vec<(u64, P)>), WalkRefusal>
    where
        P: Archive,
        ArchivedGetRows<P>: rkyv::Portable
            + for<'a> rkyv::bytecheck::CheckBytes<shoal::shared::partitions::PartitionValidator<'a>>,
        <P as Archive>::Archived: rkyv::Deserialize<P, rkyv::api::high::HighDeserializer<rkyv::rancor::Error>>,
    {
        let asked = self.frame();
        // through its own encoder and decoder, as a server reads it
        asked.encode(1 << 20).expect("a frame a client may send");
        let read = pool.scan_page(ScanAsk::of_page(&asked)).expect("a shard answered")?;
        let body = read.rows_body.as_ref().expect("a page asked in rows is answered in rows");
        // the answer's head, held to its page before its body is read
        let answer = read.answer(&asked, body.chunks(), body.len());
        assert_eq!(answer.check_against(&asked, u64::from(SCAN_MAX_ANSWER_BYTES) * 2), Ok(()));
        let expect = PageExpect {
            layout: answer.layout,
            body_len: answer.body_len,
            chunks: answer.chunks,
            partitions: answer.partitions_out,
            rows: answer.rows_out,
            reached: answer.reached,
            max_body: u64::from(SCAN_MAX_ANSWER_BYTES) * 2,
            cut: !answer.position.is_empty(),
            // every key under what the page asked (item 431)
            keys: PageKeys::of(&asked, &answer),
        };
        // every row past the last key the page covered is refused by the reader, a cut body's too
        let page = RowsPage::<P>::read(body.to_aligned(), &expect).expect("a body a client reads");
        let rows: Vec<(u64, P)> = page
            .keyed_rows()
            .map(|(key, row)| (key, rkyv::deserialize::<P, rkyv::rancor::Error>(row).expect("a row")))
            .collect();
        assert_eq!(rows.len() as u64, read.rows);
        // the tablet read to its end, or the cursor the next page goes on from
        self.finished = answer.finished(&asked).contains(self.tablet);
        self.cursor = answer.cursor();
        Ok((read, rows))
    }
}

/// A page in rows whose fourth chunk the scan budget sheds keeps every document that ended inside a chunk it placed,
/// the chunk the second ended inside made again up to that end, and ends there by its budget; the next page hands out
/// the rest, every line once (O183)
///
/// Lines of 8 KiB make chunks of eight, so the first three chunks end inside the first three documents and the second
/// document ends inside the third chunk, which the shed of the fourth leaves the body cut inside.
#[tokio::test(flavor = "multi_thread")]
async fn a_page_in_rows_shed_at_a_chunk_keeps_every_partition_that_ended_inside_its_chunks() -> Result<(), TestError> {
    let _turn = turn();
    let temp_dir = utils::test_dir();
    let (client, pool) = utils::start_with_conf::<ShedRowsDb>(utils::build_single_shard_config(&temp_dir)).await?;
    // four documents of ten lines in one tablet, in the order a walk hands them out
    let (tablet, docs) = docs_in_one_tablet(4);
    let lines: Vec<Line> = docs.iter().flat_map(|doc| (0..LINES).map(move |seq| line(*doc, seq, 0))).collect();
    insert(&client, &lines).await?;
    // the fourth chunk drawn from here is shed, as a budget with no room within its wait would shed it
    let unshed = Unshed;
    faults::shed_row_chunk(Some(3));
    let spec = RkyvSupport::serialize(&LineScan::new().spec()).expect("a spec archives").to_vec();
    let mut scan = TabletScan::of(tablet, spec);
    let (read, rows) = scan
        .page::<Line>(&pool)
        .unwrap_or_else(|refusal| panic!("the shed page was refused whole: {refusal:?}"));
    drop(unshed);
    // it ended by its budget at the second document, both whole, and nothing past them
    assert_eq!(read.ended, ScanEnded::Budget);
    assert_eq!(read.reached, Some(key_of(docs[1])), "the shed page ended at another document");
    assert!(read.position.is_empty(), "the shed page handed out a place inside a document");
    let kept: Vec<Line> = rows.into_iter().map(|(_, row)| row).collect();
    assert_eq!(kept, lines[..2 * LINES as usize].to_vec(), "the shed page's rows are not its first two documents");
    assert!(!scan.finished, "the shed page finished its tablet");
    // and the next page, unshed, hands out the other two whole
    let (read, rows) = scan.page::<Line>(&pool).expect("the next page was read");
    assert_eq!(read.ended, ScanEnded::Tablets, "{:?}", read.ended);
    let rest: Vec<Line> = rows.into_iter().map(|(_, row)| row).collect();
    assert_eq!(rest, lines[2 * LINES as usize..].to_vec(), "the next page's rows are not the last two documents");
    assert!(scan.finished, "the tablet was not read to its end");
    pool.exit()?;
    drop(client);
    Ok(())
}

/// A shed page of projections whose filter left nothing of a document that ended inside a chunk it placed ends at
/// that document, the chunk made again with the rows before it, and the client reads its body; the next page hands
/// out the rest (O183)
///
/// The first document's last two lines and the third's first six fill the second chunk, the second document's every
/// line dropped between them, and the third chunk is shed.
#[tokio::test(flavor = "multi_thread")]
async fn a_shed_page_of_projections_ends_at_a_partition_its_filter_left_nothing_of() -> Result<(), TestError> {
    let _turn = turn();
    let temp_dir = utils::test_dir();
    let (client, pool) = utils::start_with_conf::<ShedRowsDb>(utils::build_single_shard_config(&temp_dir)).await?;
    // four documents of ten lines in one tablet, every line of the second of a kind the filter drops
    let (tablet, docs) = docs_in_one_tablet(4);
    let lines: Vec<Line> = docs
        .iter()
        .enumerate()
        .flat_map(|(at, doc)| (0..LINES).map(move |seq| line(*doc, seq, u32::from(at == 1))))
        .collect();
    insert(&client, &lines).await?;
    // the third chunk drawn from here is shed
    let unshed = Unshed;
    faults::shed_row_chunk(Some(2));
    let filter = LineFilter {
        kind: Some(vec![0]),
        ..Default::default()
    };
    let spec = LineScan::new().filters(filter).projection::<LineSeq>().spec();
    let spec = RkyvSupport::serialize(&spec).expect("a spec archives").to_vec();
    let mut scan = TabletScan::of(tablet, spec);
    let (read, rows) = scan
        .page::<LineSeq>(&pool)
        .unwrap_or_else(|refusal| panic!("the shed page was refused whole: {refusal:?}"));
    drop(unshed);
    // it ended by its budget at the second document, which it read whole and handed nothing out of
    let seqs = |doc: u64| (0..LINES).map(move |seq| LineSeq { doc, seq });
    assert_eq!(read.ended, ScanEnded::Budget);
    assert_eq!(read.reached, Some(key_of(docs[1])), "the shed page ended at another document");
    assert!(read.position.is_empty(), "the shed page handed out a place inside a document");
    let kept: Vec<LineSeq> = rows.into_iter().map(|(_, row)| row).collect();
    assert_eq!(kept, seqs(docs[0]).collect::<Vec<_>>(), "the shed page's rows are not its first document");
    // and the next page, unshed, hands out the other two
    let (read, rows) = scan.page::<LineSeq>(&pool).expect("the next page was read");
    assert_eq!(read.ended, ScanEnded::Tablets, "{:?}", read.ended);
    let rest: Vec<LineSeq> = rows.into_iter().map(|(_, row)| row).collect();
    let want: Vec<LineSeq> = seqs(docs[2]).chain(seqs(docs[3])).collect();
    assert_eq!(rest, want, "the next page's rows are not the last two documents");
    assert!(scan.finished, "the tablet was not read to its end");
    pool.exit()?;
    drop(client);
    Ok(())
}
