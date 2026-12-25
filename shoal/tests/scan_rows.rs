//! Integration tests for a scan's answer in rows (F143)
//!
//! A scan is answered in rows unless it asks for partitions: each row held to the scan's filter
//! and built as its projection on the shard, in chunks a client validates before it reads any of
//! them ([F143](../../docs/src/features/scan-rows.md)). These drive pages on a standalone node
//! through the in-process seam and read each page's body with the client's own reader.

use deepsize2::DeepSizeOf;
use rkyv::{Archive, Deserialize, Serialize};
use shoal::client::Shoal;
use shoal::server::faults;
use shoal::server::shard::scan::{ScanAsk, ScanRead};
use shoal::shared::identity::TableId;
use shoal::shared::placement::tablet_of;
use shoal::shared::protocol::error::ErrorCode;
use shoal::shared::protocol::stats::ScanFigures;
use shoal::shared::protocol::scan::{
    PageExpect, PageKeys, RowsPage, ScanBody, ScanCursor, ScanEnded, ScanPage, ScanTarget, TabletSet,
    SCAN_MAX_ANSWER_BYTES,
};
use shoal::shared::queries::ScanSpec;
use shoal::shared::responses::ArchivedGetRows;
use shoal::shared::traits::{PartitionKeySupport, RkyvSupport};
use shoal::storage::FileSystem;
use shoal::tables::{PersistentSortedTable, PersistentUnsortedTable};
use shoal::ShoalPool;
use shoal_derive::{db, ShoalProjection, ShoalSortedTable, ShoalUnsortedTable};
use std::collections::{BTreeMap, BTreeSet};
use std::time::{Duration, Instant};
use uuid::Uuid;

mod utils;

use utils::TestError;

/// A row of an unsorted table with a field a scan can filter on
#[derive(
    Debug, Archive, Serialize, Deserialize, Clone, ShoalUnsortedTable, PartialEq, Eq, DeepSizeOf,
)]
#[rkyv(derive(Debug))]
#[shoal_table(db = "RowsDb")]
pub struct Film {
    /// The partition key
    #[shoal(partition)]
    pub id: u64,
    /// The year it came out, which a scan can filter on
    #[shoal(filter)]
    pub year: u32,
    /// Its title
    pub title: String,
    /// Some bytes a projection leaves behind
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

/// A row of a sorted table with a field a scan can filter on
#[derive(
    Debug, Archive, Serialize, Deserialize, Clone, ShoalSortedTable, PartialEq, Eq, DeepSizeOf,
)]
#[rkyv(derive(Debug))]
#[shoal_table(db = "RowsDb")]
pub struct Line {
    /// The partition key
    #[shoal(partition)]
    pub doc: u64,
    /// The sort key
    #[shoal(sort)]
    pub seq: u64,
    /// What kind of line it is, which a scan can filter on
    #[shoal(filter)]
    pub kind: u32,
    /// Some bytes, so a row has a size
    pub body: String,
}

/// A schema of an unsorted table and a sorted one, each with a filter
#[db]
pub struct RowsDb {
    /// The unsorted table
    #[shoal(projections(FilmTitle))]
    pub films: PersistentUnsortedTable<Film, FileSystem>,
    /// The sorted table
    pub lines: PersistentSortedTable<Line, FileSystem>,
}

/// A film
///
/// # Arguments
///
/// * `id` - The film
fn film(id: u64) -> Film {
    Film {
        id,
        year: 1980 + (id % 40) as u32,
        title: format!("film {id}"),
        body: "b".repeat(200 + (id % 100) as usize),
    }
}

/// A line of a document, about a kibibyte
///
/// # Arguments
///
/// * `doc` - The document
/// * `seq` - Its place in it
fn line(doc: u64, seq: u64) -> Line {
    Line {
        doc,
        seq,
        kind: (seq % 3) as u32,
        body: format!("{seq:08} {}", "l".repeat(1000)),
    }
}

/// Insert films through the client, a bundle at a time
///
/// # Arguments
///
/// * `client` - The client
/// * `rows` - The films
async fn insert_films(client: &Shoal<RowsDbClient>, rows: &[Film]) -> Result<(), TestError> {
    for chunk in rows.chunks(500) {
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

/// Insert lines through the client, a bundle at a time
///
/// # Arguments
///
/// * `client` - The client
/// * `rows` - The lines
async fn insert_lines(client: &Shoal<RowsDbClient>, rows: &[Line]) -> Result<(), TestError> {
    for chunk in rows.chunks(500) {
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

/// A scan in rows as a client holds it between pages
struct Scan {
    /// The table
    table: TableId,
    /// The scan's identity
    id: Uuid,
    /// The scan's spec, its table's archived filter and projection
    spec: Vec<u8>,
    /// The tablets not finished
    unfinished: TabletSet,
    /// A cursor for each tablet left part way
    cursors: BTreeMap<u16, ScanCursor>,
    /// The bytes a page's answer may reach, or zero for the default
    answer_bytes: u32,
    /// The bytes a page may read, or zero for the default
    work: u32,
}

impl Scan {
    /// A scan of a whole table by a spec
    ///
    /// # Arguments
    ///
    /// * `table` - The table's name
    /// * `spec` - What it asks of each row, archived
    fn of(table: &str, spec: Vec<u8>) -> Self {
        Scan {
            table: TableId::of(table),
            id: Uuid::now_v7(),
            spec,
            unfinished: TabletSet::all(),
            cursors: BTreeMap::new(),
            answer_bytes: 0,
            work: 0,
        }
    }

    /// The frame the scan's next page is asked by
    fn frame(&self) -> ScanPage {
        ScanPage {
            page: Uuid::now_v7(),
            scan: self.id,
            target: self.table.0,
            fingerprint: 0,
            layout: 0,
            kind: ScanTarget::Table,
            level: None,
            latency: None,
            body: ScanBody::Rows,
            tablet_bits: 12,
            groups: false,
            rows: 0,
            answer_bytes: self.answer_bytes,
            work: self.work,
            deadline_ms: 0,
            tablets: self.unfinished.clone(),
            cursors: self.cursors.values().cloned().collect(),
            floors: Vec::new(),
            terms: Vec::new(),
            spec: self.spec.clone().into(),
        }
    }

    /// Ask the scan's next page, read its body as a client reads it, and take its progress
    ///
    /// Returns the page as the node read it and its rows, each beside its partition's key.
    ///
    /// # Arguments
    ///
    /// * `pool` - The node
    fn page<P>(&mut self, pool: &ShoalPool<RowsDb>) -> (ScanRead, Vec<(u64, P)>)
    where
        P: Archive,
        ArchivedGetRows<P>: rkyv::Portable
            + for<'a> rkyv::bytecheck::CheckBytes<shoal::shared::partitions::PartitionValidator<'a>>,
        <P as Archive>::Archived: rkyv::Deserialize<P, rkyv::api::high::HighDeserializer<rkyv::rancor::Error>>,
    {
        let asked = self.frame();
        // through its own encoder and decoder, as a server reads it
        asked.encode(1 << 20).expect("a frame a client may send");
        let read = pool
            .scan_page(ScanAsk::of_page(&asked))
            .expect("a shard answered")
            .expect("the page was read");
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
        let page = RowsPage::<P>::read(body.to_aligned(), &expect).expect("a body a client reads");
        let rows: Vec<(u64, P)> = page
            .keyed_rows()
            .map(|(key, row)| (key, rkyv::deserialize::<P, rkyv::rancor::Error>(row).expect("a row")))
            .collect();
        assert_eq!(rows.len() as u64, read.rows);
        // every row's partition is one the page asked, and its keys never step back
        assert!(rows.windows(2).all(|pair| pair[0].0 <= pair[1].0));
        for (key, _) in &rows {
            #[allow(clippy::cast_possible_truncation)]
            let tablet = tablet_of(*key) as u16;
            assert!(asked.tablets.contains(tablet));
        }
        for tablet in answer.finished(&asked).iter() {
            self.unfinished.remove(tablet);
            self.cursors.remove(&tablet);
        }
        if let Some(cursor) = answer.cursor() {
            self.cursors.insert(cursor.tablet(), cursor);
        }
        (read, rows)
    }

    /// Scan to the end, returning every page and every row with its partition's key
    ///
    /// # Arguments
    ///
    /// * `pool` - The node
    fn whole<P>(mut self, pool: &ShoalPool<RowsDb>) -> (Vec<ScanRead>, Vec<(u64, P)>)
    where
        P: Archive,
        ArchivedGetRows<P>: rkyv::Portable
            + for<'a> rkyv::bytecheck::CheckBytes<shoal::shared::partitions::PartitionValidator<'a>>,
        <P as Archive>::Archived: rkyv::Deserialize<P, rkyv::api::high::HighDeserializer<rkyv::rancor::Error>>,
    {
        let mut pages = Vec::new();
        let mut rows = Vec::new();
        while !self.unfinished.is_empty() {
            let (read, got) = self.page::<P>(pool);
            rows.extend(got);
            pages.push(read);
            assert!(pages.len() < 100_000, "the scan never ended");
        }
        (pages, rows)
    }
}

/// A spec's archived bytes
///
/// # Arguments
///
/// * `spec` - The spec
fn bytes_of<R: shoal::shared::traits::ShoalTableSupport>(spec: &ScanSpec<R>) -> Vec<u8>
where
    ScanSpec<R>: RkyvSupport,
{
    RkyvSupport::serialize(spec).expect("a spec archives").to_vec()
}

/// A scan in rows hands out the rows its table holds, each once, read by the client's reader,
/// resident and archived alike, in chunks of about a step's bytes
#[tokio::test]
async fn a_scan_in_rows_hands_out_the_rows_its_table_holds() -> Result<(), TestError> {
    let temp_dir = utils::test_dir();
    let mut conf = utils::build_config(&temp_dir);
    conf.resources.memory = 1;
    let (client, pool) = utils::start_with_conf::<RowsDb>(conf.clone()).await?;
    let films: Vec<Film> = (0..1500).map(film).collect();
    insert_films(&client, &films).await?;
    let check = |pool: &ShoalPool<RowsDb>| {
        let scan = Scan::of("Film", bytes_of(&FilmScan::new().spec()));
        let (pages, rows) = scan.whole::<Film>(pool);
        let mut got: Vec<Film> = rows.iter().map(|(_, row)| row.clone()).collect();
        got.sort_by_key(|row| row.id);
        assert_eq!(got, films, "a scan in rows did not hand out its table's rows, each once");
        // each row beside the key of the partition it came from
        for (key, row) in &rows {
            assert_eq!(*key, row.get_partition_key());
        }
        // what was read is what was handed out, with no filter
        for page in &pages {
            let body = page.rows_body.as_ref().expect("rows");
            assert_eq!(body.rows_read(), body.rows());
            assert_eq!(body.partitions_read(), body.partitions());
            assert!(page.partitions.is_empty(), "a page in rows hands out partitions too");
            // a chunk is about a step's bytes, and what the body drew is about what it holds
            for part in body.parts() {
                assert!(part.len() <= (64 << 10) + (32 << 10), "a chunk of {} bytes", part.len());
            }
            assert!(body.drawn() >= body.len());
            assert!(body.drawn() <= body.len() + u64::from(body.chunks()) * 64 + 4096);
        }
        pages
    };
    // resident, as written
    check(&pool);
    // and archived, after a restart compacted every log and the loops evicted what it archived
    pool.exit()?;
    drop(client);
    let (client, pool) = utils::start_with_conf::<RowsDb>(conf).await?;
    let deadline = Instant::now() + Duration::from_secs(30);
    loop {
        let pages = check(&pool);
        if pages.iter().map(|page| page.from_memory).sum::<u64>() == 0 {
            assert!(pages.iter().map(|page| page.from_archives).sum::<u64>() > 0);
            break;
        }
        assert!(Instant::now() < deadline, "the films never left memory");
        std::thread::sleep(Duration::from_millis(100));
    }
    pool.exit()?;
    drop(client);
    Ok(())
}

/// A scan's filter and its projection are applied where the rows are: only the rows that match
/// are handed out, as the projection, and the answer says what was read before the filter
#[tokio::test]
async fn a_filter_and_a_projection_are_applied_on_the_shard() -> Result<(), TestError> {
    let temp_dir = utils::test_dir();
    let (client, pool) = utils::start::<RowsDb>(&temp_dir).await?;
    let films: Vec<Film> = (0..1200).map(film).collect();
    insert_films(&client, &films).await?;
    // two years of forty, as titles alone
    let filter = FilmFilter {
        year: Some(vec![1990, 1991]),
        ..Default::default()
    };
    let scan = FilmScan::new().filters(filter).projection::<FilmTitle>();
    let (pages, rows) = Scan::of("Film", bytes_of(&scan.spec())).whole::<FilmTitle>(&pool);
    let mut got: Vec<FilmTitle> = rows.into_iter().map(|(_, row)| row).collect();
    got.sort_by_key(|row| row.id);
    let expected: Vec<FilmTitle> = films
        .iter()
        .filter(|row| row.year == 1990 || row.year == 1991)
        .map(|row| FilmTitle {
            id: row.id,
            title: row.title.clone(),
        })
        .collect();
    assert_eq!(expected.len(), 60);
    assert_eq!(got, expected);
    // every row was read, and a twentieth of them handed out
    let read: u64 = pages.iter().map(|page| page.rows_body.as_ref().unwrap().rows_read()).sum();
    let partitions_read: u32 = pages.iter().map(|page| page.rows_body.as_ref().unwrap().partitions_read()).sum();
    let out: u64 = pages.iter().map(|page| page.rows).sum();
    assert_eq!((read, partitions_read, out), (1200, 1200, 60));
    // and the answer's bytes are the projection's, a fraction of what was read
    let answer: u64 = pages.iter().map(|page| page.bytes).sum();
    let work: u64 = pages.iter().map(|page| page.work).sum();
    assert!(answer * 20 < work, "{answer} bytes answered of {work} read");
    // the same filter with whole rows hands out the rows themselves
    let filter = FilmFilter {
        year: Some(vec![1990, 1991]),
        ..Default::default()
    };
    let (_, rows) = Scan::of("Film", bytes_of(&FilmScan::new().filters(filter).spec())).whole::<Film>(&pool);
    let ids: BTreeSet<u64> = rows.iter().map(|(_, row)| row.id).collect();
    assert_eq!(ids, expected.iter().map(|row| row.id).collect());
    assert!(rows.iter().all(|(_, row)| row == &film(row.id)));
    pool.exit()?;
    drop(client);
    Ok(())
}

/// A filter that keeps nothing still moves its scan: a page ends at its work with no row and a
/// position that moved, and the scan ends when its tablets do, never at an empty page
#[tokio::test]
async fn a_filter_that_keeps_nothing_still_moves_its_scan() -> Result<(), TestError> {
    let temp_dir = utils::test_dir();
    let (client, pool) = utils::start::<RowsDb>(&temp_dir).await?;
    insert_films(&client, &(0..1200).map(film).collect::<Vec<Film>>()).await?;
    let filter = FilmFilter {
        year: Some(vec![1066]),
        ..Default::default()
    };
    // a page may read 64 KiB, so a table of some 400 KiB takes several
    let mut scan = Scan::of("Film", bytes_of(&FilmScan::new().filters(filter).spec()));
    scan.work = 64 << 10;
    let (pages, rows) = scan.whole::<Film>(&pool);
    assert!(rows.is_empty());
    assert!(pages.len() > 4, "a table past a page's work took {} pages", pages.len());
    assert!(pages.iter().any(|page| page.ended == ScanEnded::Work));
    for page in &pages {
        assert_eq!(page.rows, 0);
        assert_eq!(page.bytes, 0, "a page that kept nothing answered bytes");
        assert!(page.work <= (64 << 10) + 4096, "a page read {} bytes", page.work);
    }
    let read: u64 = pages.iter().map(|page| page.rows_body.as_ref().unwrap().rows_read()).sum();
    assert_eq!(read, 1200, "a scan that kept nothing did not read every row");
    // the rows it read and dropped were counted into its steps, so the page offered its core up
    // as it read them: a filter that keeps nothing never holds its shard for a page's whole work
    // ([Resolved #382](../../docs/src/appendix/resolved/dropped-rows-stepped.md))
    for page in pages.iter().filter(|page| page.work > 0) {
        let stepped = page.rows_body.as_ref().unwrap().stepped();
        assert!(
            stepped >= page.work / 2,
            "a page that read {} bytes and kept none told its steps of {stepped}",
            page.work
        );
    }
    pool.exit()?;
    drop(client);
    Ok(())
}

/// A filtered page reads its tablet on past what one walk of it reads, to its work, and never ends as if its
/// deadline had passed
/// ([item 429](../../docs/src/appendix/resolved/sub-walks-to-the-pages-bound.md))
#[tokio::test]
async fn a_filtered_page_reads_its_tablet_to_its_work() -> Result<(), TestError> {
    let temp_dir = utils::test_dir();
    let (client, pool) = utils::start::<RowsDb>(&temp_dir).await?;
    // 1,500 films of about 3 KiB, every one in one tablet: about 4.5 MiB, past one walk's thousand
    // partitions and its megabyte of answer
    let films: Vec<Film> = (0u64..)
        .filter(|id| tablet_of(Film::get_partition_key_from_values(id)) == 7)
        .take(1500)
        .map(|id| Film {
            body: "b".repeat(3000),
            ..film(id)
        })
        .collect();
    insert_films(&client, &films).await?;
    // a fortieth of them kept
    let filter = FilmFilter {
        year: Some(vec![1990]),
        ..Default::default()
    };
    let (pages, rows) = Scan::of("Film", bytes_of(&FilmScan::new().filters(filter).spec())).whole::<Film>(&pool);
    let got: BTreeSet<u64> = rows.iter().map(|(_, row)| row.id).collect();
    let expected: BTreeSet<u64> = films.iter().filter(|row| row.year == 1990).map(|row| row.id).collect();
    assert_eq!(rows.len(), expected.len(), "a row was handed out twice");
    assert_eq!(got, expected);
    // no page ended as if its deadline had passed, and every page of the tablet but the last read to its
    // work: its 4.5 MiB in two pages, never a page a walk, the other executor's empty tablets a page apart
    let ended: Vec<(ScanEnded, u64)> = pages.iter().map(|page| (page.ended, page.work)).collect();
    assert!(
        pages.iter().all(|page| page.ended != ScanEnded::Deadline),
        "a page ended as if its deadline had passed: {ended:?}"
    );
    let read: Vec<&ScanRead> = pages.iter().filter(|page| page.work > 0).collect();
    assert_eq!(read.len(), 2, "the tablet took {} pages: {ended:?}", read.len());
    assert_eq!(read[0].ended, ScanEnded::Work, "{ended:?}");
    // to its work, past it by no more than the one walk that crossed it, or short of it by less than a row where
    // its last walk had no room for one: a page whose rows are held to its filter on the loop counts each by its
    // estimate, and its walks end where the next does not fit
    // ([O188](../../docs/src/appendix/optimizations.md#o188-a-resident-partitions-encode-step-costs-its-loop-about-half-a-microsecond))
    assert!(read[0].work + 4096 >= 4 << 20 && read[0].work < (4 << 20) + (1 << 20), "{ended:?}");
    pool.exit()?;
    drop(client);
    Ok(())
}

/// Stops refusing a tablet's walks however the test ends
struct Unrefuse {
    /// The table, by its identity
    table: u64,
    /// The tablet
    tablet: u16,
}

impl Drop for Unrefuse {
    /// Stop refusing
    fn drop(&mut self) {
        faults::refuse_walk_tablet(self.table, self.tablet, None);
    }
}

/// A page that read part of a tablet and is refused a later walk of it ends where its last walk left the
/// tablet, naming no refusal, so its rows are handed out once and its scan goes on from there
/// ([item 429](../../docs/src/appendix/resolved/sub-walks-to-the-pages-bound.md))
#[tokio::test]
async fn a_later_walk_refused_ends_its_page_at_the_last_key_it_covered() -> Result<(), TestError> {
    let temp_dir = utils::test_dir();
    let (client, pool) = utils::start::<RowsDb>(&temp_dir).await?;
    // a tablet no other test's film falls in, since a refusal is the whole binary's
    let others: BTreeSet<usize> = (0u64..20_000)
        .map(|id| tablet_of(Film::get_partition_key_from_values(&id)))
        .collect();
    let at = (0usize..4096).find(|tablet| !others.contains(tablet)).expect("an empty tablet");
    #[allow(clippy::cast_possible_truncation)]
    let tablet = at as u16;
    // 1,500 films of about 3 KiB in it, read in several walks of a page
    let films: Vec<Film> = (20_000u64..)
        .filter(|id| tablet_of(Film::get_partition_key_from_values(id)) == at)
        .take(1500)
        .map(|id| Film {
            body: "b".repeat(3000),
            ..film(id)
        })
        .collect();
    insert_films(&client, &films).await?;
    // the tablet's second walk refused at its admission, once, as a copy that moved under the page would
    // refuse it: its first walk's copy is checked at its admission and at its capture
    let table = TableId::of("Film").0;
    let _unrefuse = Unrefuse { table, tablet };
    faults::refuse_walk_tablet_after(table, tablet, Some(ErrorCode::Unavailable), 2, Some(1));
    let filter = FilmFilter {
        year: Some(vec![1990]),
        ..Default::default()
    };
    let mut scan = Scan::of("Film", bytes_of(&FilmScan::new().filters(filter).spec()));
    let mut pages = Vec::new();
    let mut rows = Vec::new();
    while !scan.unfinished.is_empty() {
        let (read, got) = scan.page::<Film>(&pool);
        rows.extend(got);
        pages.push(read);
        assert!(pages.len() < 100, "the scan never ended");
    }
    // the page whose second walk was refused ended at what its first read, naming no refusal of the tablet
    let cut = pages
        .iter()
        .find(|page| page.work > 0)
        .expect("a page read the tablet");
    assert!(cut.refusals.is_empty(), "a tablet read part of was refused: {:?}", cut.refusals);
    assert!(cut.work < 2 << 20, "the page read {} bytes, past its first walk", cut.work);
    // and every film of the year was handed out once
    let expected: BTreeSet<u64> = films.iter().filter(|row| row.year == 1990).map(|row| row.id).collect();
    let got: BTreeSet<u64> = rows.iter().map(|(_, row)| row.id).collect();
    assert_eq!(rows.len(), expected.len(), "a row was handed out twice");
    assert_eq!(got, expected);
    pool.exit()?;
    drop(client);
    Ok(())
}

/// A sorted table is answered in rows too, a partition past a page across pages: each row that
/// passes the filter once, in sort order
#[tokio::test]
async fn a_sorted_table_is_answered_in_rows_across_a_split_partition() -> Result<(), TestError> {
    let temp_dir = utils::test_dir();
    let conf = utils::build_single_shard_config(&temp_dir);
    let (client, pool) = utils::start_with_conf::<RowsDb>(conf).await?;
    let mut lines: Vec<Line> = (0..30).flat_map(|doc| (0..4).map(move |seq| line(doc, seq))).collect();
    lines.extend((0..500).map(|seq| line(9000, seq)));
    insert_lines(&client, &lines).await?;
    // lines of one kind of three, in pages of 64 KiB, so the large document is cut several times
    let filter = LineFilter {
        kind: Some(vec![1]),
        ..Default::default()
    };
    let mut scan = Scan::of("Line", bytes_of(&LineScan::new().filters(filter).spec()));
    scan.answer_bytes = 64 << 10;
    scan.work = 128 << 10;
    let (pages, rows) = scan.whole::<Line>(&pool);
    assert!(pages.iter().filter(|page| !page.position.is_empty()).count() >= 3);
    let mut by_doc: BTreeMap<u64, Vec<u64>> = BTreeMap::new();
    for (key, row) in &rows {
        assert_eq!(*key, row.get_partition_key());
        assert_eq!(row.kind, 1);
        by_doc.entry(row.doc).or_default().push(row.seq);
    }
    let expected: Vec<u64> = (0..500).filter(|seq| seq % 3 == 1).collect();
    assert_eq!(by_doc.get(&9000), Some(&expected), "the large document's lines");
    for doc in 0..30 {
        assert_eq!(by_doc.get(&doc), Some(&vec![1]), "document {doc}");
    }
    pool.exit()?;
    drop(client);
    Ok(())
}

/// A filtered page of a sorted table that cuts a partition ends there by the bound that sized its walk, its answer's
/// bytes, never as if its deadline had passed, and every kept line is handed out once in sort order: a page whose rows
/// are held to its filter on the loop reads on past a walk full of its bytes, but never from inside a partition
/// ([item 493](../../docs/src/appendix/resolved/aggregate-pages-read-on-to-their-work.md))
#[tokio::test]
async fn a_filtered_page_cut_inside_a_partition_ends_by_its_bound() -> Result<(), TestError> {
    let temp_dir = utils::test_dir();
    let conf = utils::build_single_shard_config(&temp_dir);
    let (client, pool) = utils::start_with_conf::<RowsDb>(conf).await?;
    // a few small documents, and one of 500 lines of a kibibyte, cut by a walk of 64 KiB several times
    let mut lines: Vec<Line> = (0..30).flat_map(|doc| (0..4).map(move |seq| line(doc, seq))).collect();
    lines.extend((0..500).map(|seq| line(9000, seq)));
    insert_lines(&client, &lines).await?;
    // lines of one kind of three, in pages of 64 KiB of answer and the default work
    let filter = LineFilter {
        kind: Some(vec![1]),
        ..Default::default()
    };
    let mut scan = Scan::of("Line", bytes_of(&LineScan::new().filters(filter).spec()));
    scan.answer_bytes = 64 << 10;
    let (pages, rows) = scan.whole::<Line>(&pool);
    // the large document was cut, and every page that cut it ended at its answer's bytes, none at its deadline
    let ended: Vec<(ScanEnded, bool, u64)> = pages
        .iter()
        .map(|page| (page.ended, !page.position.is_empty(), page.work))
        .collect();
    let cut: Vec<&ScanRead> = pages.iter().filter(|page| !page.position.is_empty()).collect();
    assert!(cut.len() >= 3, "the large document was cut {} times: {ended:?}", cut.len());
    assert!(
        pages.iter().all(|page| page.ended != ScanEnded::Deadline),
        "a page ended as if its deadline had passed: {ended:?}"
    );
    assert!(
        cut.iter().all(|page| page.ended == ScanEnded::AnswerBytes),
        "a page cut inside a partition ended by another bound than its walk's: {ended:?}"
    );
    // every kept line once, in sort order within its document
    let mut by_doc: BTreeMap<u64, Vec<u64>> = BTreeMap::new();
    for (key, row) in &rows {
        assert_eq!(*key, row.get_partition_key());
        assert_eq!(row.kind, 1);
        by_doc.entry(row.doc).or_default().push(row.seq);
    }
    let expected: Vec<u64> = (0..500).filter(|seq| seq % 3 == 1).collect();
    assert_eq!(by_doc.get(&9000), Some(&expected), "the large document's lines");
    for doc in 0..30 {
        assert_eq!(by_doc.get(&doc), Some(&vec![1]), "document {doc}");
    }
    pool.exit()?;
    drop(client);
    Ok(())
}

/// A page is refused by name when its body and its spec do not go together: partitions with a
/// filter or a projection, rows with no spec, and a spec that is not its table's
#[tokio::test]
async fn a_page_whose_body_and_spec_do_not_go_together_is_refused() -> Result<(), TestError> {
    let temp_dir = utils::test_dir();
    let (client, pool) = utils::start::<RowsDb>(&temp_dir).await?;
    insert_films(&client, &(0..50).map(film).collect::<Vec<Film>>()).await?;
    let table = TableId::of("Film");
    let refused = |ask: ScanAsk| {
        let refusal = pool.scan_page(ask).expect("a shard answered").expect_err("the page was read");
        assert_eq!(refusal.code, ErrorCode::InvalidRequest, "{}", refusal.msg);
    };
    let plain = bytes_of(&FilmScan::new().spec());
    let filtered = bytes_of(
        &FilmScan::new()
            .filters(FilmFilter {
                year: Some(vec![1990]),
                ..Default::default()
            })
            .spec(),
    );
    let projected = bytes_of(&FilmScan::new().projection::<FilmTitle>().spec());
    // partitions with a filter, and with a projection
    let mut ask = ScanAsk::of(table, TabletSet::all());
    ask.spec = filtered.clone().into();
    refused(ask);
    let mut ask = ScanAsk::of(table, TabletSet::all());
    ask.spec = projected.into();
    refused(ask);
    // rows with no spec, a spec of another table, and bytes that are no spec
    refused(ScanAsk::of(table, TabletSet::all()).in_rows(Vec::new()));
    refused(ScanAsk::of(table, TabletSet::all()).in_rows(vec![0xff; 64]));
    refused(ScanAsk::of(table, TabletSet::all()).in_rows(vec![7; 3]));
    // and a plain spec is answered either way
    let mut ask = ScanAsk::of(table, TabletSet::all());
    ask.spec = plain.clone().into();
    assert!(pool.scan_page(ask)?.is_ok());
    assert!(pool.scan_page(ScanAsk::of(table, TabletSet::all()).in_rows(plain))?.is_ok());
    assert!(pool.scan_page(ScanAsk::of(table, TabletSet::all()).in_rows(filtered))?.is_ok());
    pool.exit()?;
    drop(client);
    Ok(())
}

/// What every shard of a node's scans did since it started, its shards' figures summed
///
/// # Arguments
///
/// * `pool` - The node
fn walks(pool: &ShoalPool<RowsDb>) -> ScanFigures {
    // each shard's figures, summed as the control thread sums them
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

/// A page in rows reads its spec once, at its admission, however many tablets and walks it reads and
/// whichever of its node's shards it lands on: a filter keeping one year in forty over films spread
/// across every tablet of a node of several shards, each page reading on from tablet to tablet
/// ([O176](../../docs/src/appendix/optimizations.md#o176-a-scans-spec-is-copied-for-every-page-and-read-again-for-every-tablet))
#[tokio::test]
async fn a_page_in_rows_reads_its_spec_once() -> Result<(), TestError> {
    let temp_dir = utils::test_dir();
    let (client, pool) = utils::start::<RowsDb>(&temp_dir).await?;
    let films: Vec<Film> = (0..3000).map(film).collect();
    insert_films(&client, &films).await?;
    // one year in forty, and each kept film's title alone
    let filter = FilmFilter {
        year: Some(vec![1985]),
        ..Default::default()
    };
    let before = walks(&pool);
    let mut scan = client
        .scan(FilmScan::new().filters(filter).projection::<FilmTitle>())
        .start()
        .await?;
    let mut kept = 0usize;
    while let Some(page) = scan.next_page().await {
        kept += page?.len();
    }
    drop(scan);
    let after = walks(&pool);
    assert_eq!(kept, films.iter().filter(|film| film.year == 1985).count());
    // every page answered, each over many walks, and each read its spec once
    let pages = after.client.answered - before.client.answered;
    let walked = after.scan.pages - before.scan.pages;
    let specs = after.specs_read - before.specs_read;
    assert_eq!(after.client.refused, before.client.refused, "a page was refused");
    assert!(walked >= pages * 4, "{walked} walks in {pages} pages, too few for a spec read a walk to show");
    assert_eq!(specs, pages, "{pages} pages over {walked} walks read their spec {specs} times");
    pool.exit()?;
    drop(client);
    Ok(())
}
