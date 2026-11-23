//! A client's ordered scan on one node ([F167](../../docs/src/features/client-ordered-scan.md)): one placement
//! value's partitions of a declared table in their declared order, its entries or its whole rows, a spread's
//! tablets merged, resumed from a checkpoint on a fresh client
//!
//! A standalone node of a schema with a table spread over one tablet a value and one spread over four.

use deepsize2::DeepSizeOf;
use rkyv::{Archive, Deserialize, Serialize};
use shoal::client::Shoal;
use shoal::shared::order::OrderedTable;
use shoal::storage::FileSystem;
use shoal::tables::PersistentUnsortedTable;
use shoal_derive::{db, ShoalUnsortedTable};
use std::collections::BTreeMap;
use std::time::Duration;

mod utils;

use utils::TestError;

/// One sensor's reading a day, in day order under its sensor, its value covered
#[derive(Debug, Archive, Serialize, Deserialize, Clone, ShoalUnsortedTable, PartialEq, DeepSizeOf)]
#[rkyv(derive(Debug))]
#[shoal_table(db = "OrderedDb", spread = 1)]
pub struct Reading {
    /// The sensor, which places its partition
    #[shoal(partition, place)]
    pub sensor: u64,
    /// The day, which orders a sensor's partitions
    #[shoal(partition, order)]
    pub day: u32,
    /// What the sensor read, covered
    #[shoal(update, cover)]
    pub value: i64,
    /// A note no entry covers
    pub note: String,
}

/// A tenant's documents by name, newest revision first, spread over four tablets a tenant
#[derive(Debug, Archive, Serialize, Deserialize, Clone, ShoalUnsortedTable, PartialEq, DeepSizeOf)]
#[rkyv(derive(Debug))]
#[shoal_table(db = "OrderedDb", spread = 4)]
pub struct Doc {
    /// The tenant, whose hash places the partition
    #[shoal(partition, place)]
    pub tenant: String,
    /// The document's name, ascending
    #[shoal(partition, order)]
    pub name: String,
    /// Its revision, descending, so the newest of a name comes first
    #[shoal(partition, order = desc)]
    pub revision: i64,
    /// Its title, covered
    #[shoal(cover)]
    pub title: String,
    /// Its size, which no entry covers
    pub size: u32,
}

/// The schema every row here belongs to
#[db]
pub struct OrderedDb {
    /// The readings
    pub readings: PersistentUnsortedTable<Reading, FileSystem>,
    /// The documents
    pub docs: PersistentUnsortedTable<Doc, FileSystem>,
}

/// A client of the schema
type Client = Shoal<OrderedDbClient>;

/// Write four sensors' 300 days in a scattered order, every eleventh of sensor 1's deleted
///
/// # Arguments
///
/// * `client` - The client
async fn write_readings(client: &Client) -> Result<BTreeMap<(u64, u32), Reading>, TestError> {
    let mut model = BTreeMap::new();
    for sensor in 0..4u64 {
        for step in 0..300u32 {
            let day = (step * 7) % 300;
            let row = Reading {
                sensor,
                day,
                value: i64::from(day) - 100,
                note: format!("{sensor}/{day}"),
            };
            client.send_one(row.clone()).await?;
            model.insert((sensor, day), row);
        }
    }
    for day in (0..300u32).step_by(11) {
        client.send_one(ReadingDelete::new(1, day)).await?;
        model.remove(&(1, day));
    }
    Ok(model)
}

/// Write two tenants' documents, sixty names of up to four revisions each
///
/// # Arguments
///
/// * `client` - The client
async fn write_docs(client: &Client) -> Result<Vec<Doc>, TestError> {
    let mut docs = Vec::new();
    for tenant in ["acme", "globex"] {
        for name in 0..60u32 {
            for revision in 0..i64::from(1 + name % 4) {
                let doc = Doc {
                    tenant: tenant.to_owned(),
                    name: format!("doc-{:03}", (name * 37) % 60),
                    revision,
                    title: format!("{tenant} {name} r{revision}"),
                    size: name * 10,
                };
                client.send_one(doc.clone()).await?;
                docs.push(doc);
            }
        }
    }
    Ok(docs)
}

/// A sensor's entries between two days, as its index holds them, in day order
///
/// # Arguments
///
/// * `model` - The rows the writes left
/// * `sensor` - The sensor
/// * `days` - The days, from inclusive to exclusive
fn reading_entries(model: &BTreeMap<(u64, u32), Reading>, sensor: u64, days: std::ops::Range<u32>) -> Vec<ReadingEntry> {
    model
        .range((sensor, days.start)..(sensor, days.end))
        .map(|(_, row)| ReadingEntry {
            sensor: row.sensor,
            day: row.day,
            value: row.value,
        })
        .collect()
}

/// A tenant's documents' entries in the declared order: names ascending, a name's revisions descending
///
/// # Arguments
///
/// * `docs` - Every document written
/// * `tenant` - The tenant
fn doc_entries(docs: &[Doc], tenant: &str) -> Vec<DocEntry> {
    let mut entries: Vec<DocEntry> = docs
        .iter()
        .filter(|doc| doc.tenant == tenant)
        .map(|doc| DocEntry {
            tenant: doc.tenant.clone(),
            name: doc.name.clone(),
            revision: doc.revision,
            title: doc.title.clone(),
        })
        .collect();
    entries.sort_by(|left, right| left.name.cmp(&right.name).then(right.revision.cmp(&left.revision)));
    entries
}

/// Read an ordered stream to its end
///
/// # Arguments
///
/// * `stream` - The stream
async fn drain<T>(stream: &mut shoal::client::scans::OrderedStream<'_, OrderedDbClient, T>) -> Result<Vec<T>, TestError> {
    let mut got = Vec::new();
    while let Some(item) = stream.next().await {
        got.push(item?);
    }
    Ok(got)
}

/// A placement value's entries come in their declared order between its bounds, a few a page, and a
/// limit stops it there
#[tokio::test]
async fn an_ordered_scan_hands_out_a_placement_values_partitions_in_order() -> Result<(), TestError> {
    let temp_dir = utils::test_dir();
    let (client, pool) = utils::start_with_conf::<OrderedDb>(utils::build_config(&temp_dir)).await?;
    let model = write_readings(&client).await?;
    // sensor 1's days 40 to 260, nine entries a page, its deleted days left out
    let scan = ReadingScan::under(ReadingPlacement { sensor: 1 })
        .from(ReadingOrder { day: 40 })
        .to(ReadingOrder { day: 260 });
    let mut stream = client.ordered(scan).page(9, 0, 0).start().await?;
    assert_eq!(drain(&mut stream).await?, reading_entries(&model, 1, 40..260));
    assert!(stream.stats().pages >= 20, "{:?}", stream.stats());
    // every day of every sensor, and the first twenty-five of one
    for sensor in 0..4u64 {
        let mut stream = client.ordered(ReadingScan::under(ReadingPlacement { sensor })).start().await?;
        assert_eq!(drain(&mut stream).await?, reading_entries(&model, sensor, 0..300), "sensor {sensor}");
    }
    let mut stream = client
        .ordered(ReadingScan::under(ReadingPlacement { sensor: 3 }).limit(25))
        .start()
        .await?;
    assert_eq!(drain(&mut stream).await?, reading_entries(&model, 3, 0..25));
    pool.exit()?;
    Ok(())
}

/// A spread value's four tablets are merged in the declared order, each read a few at a time, so the
/// entries come out as one ordered range
#[tokio::test]
async fn a_spread_scan_merges_its_buckets_in_order() -> Result<(), TestError> {
    let temp_dir = utils::test_dir();
    let (client, pool) = utils::start_with_conf::<OrderedDb>(utils::build_config(&temp_dir)).await?;
    let docs = write_docs(&client).await?;
    let placement = DocPlacement { tenant: "acme".to_owned() };
    assert_eq!(Doc::placement_tablets(&placement).len(), 4, "a tenant spreads over four tablets");
    let mut stream = client.ordered(DocScan::under(placement.clone())).page(5, 0, 0).start().await?;
    let got = drain(&mut stream).await?;
    assert_eq!(got, doc_entries(&docs, "acme"));
    // bounded by a name and a revision: from doc-010's revision 1, before doc-020's newest
    let mut stream = client
        .ordered(
            DocScan::under(placement)
                .from(DocOrder { name: "doc-010".to_owned(), revision: 1 })
                .to(DocOrder { name: "doc-020".to_owned(), revision: i64::MAX }),
        )
        .page(3, 0, 0)
        .start()
        .await?;
    let want: Vec<DocEntry> = doc_entries(&docs, "acme")
        .into_iter()
        .filter(|entry| {
            (entry.name.as_str(), std::cmp::Reverse(entry.revision)) >= ("doc-010", std::cmp::Reverse(1))
                && (entry.name.as_str(), std::cmp::Reverse(entry.revision)) < ("doc-020", std::cmp::Reverse(i64::MAX))
        })
        .collect();
    assert_eq!(drain(&mut stream).await?, want);
    pool.exit()?;
    Ok(())
}

/// A spread value's ordered scan keeps, once asked, what each page its tablets read was: each one tablet's page,
/// asked of the node, every entry handed out in one of them; and a scan not asked keeps none
/// ([item 451](../../docs/src/appendix/resolved/ordered-pages-recorded-by-tablet.md))
#[tokio::test]
async fn an_ordered_scan_keeps_each_tablets_pages_facts_once_asked() -> Result<(), TestError> {
    let temp_dir = utils::test_dir();
    let (client, pool) = utils::start_with_conf::<OrderedDb>(utils::build_config(&temp_dir)).await?;
    let docs = write_docs(&client).await?;
    let placement = DocPlacement { tenant: "acme".to_owned() };
    let tablets: std::collections::BTreeSet<u16> = Doc::placement_tablets(&placement).into_iter().collect();
    // five entries a page, so each of its four tablets reads several, taken sixteen at a time
    let mut stream = client.ordered(DocScan::under(placement.clone())).page(5, 0, 0).start().await?;
    stream.keep_page_facts();
    let (mut got, mut read) = (Vec::new(), Vec::new());
    while let Some(page) = stream.next_page(16).await {
        got.extend(page?);
        read.extend(stream.take_page_facts());
    }
    read.extend(stream.take_page_facts());
    assert_eq!(got, doc_entries(&docs, "acme"));
    // every page its tablets' scans were answered, each of one of its tablets and asked of the node's endpoints
    let stats = stream.stats();
    assert_eq!(read.len() as u64, stats.pages, "{stats:?}");
    assert!(read.len() >= 2 * tablets.len(), "{} pages", read.len());
    for page in &read {
        assert!(page.facts.node.is_none() && page.rows <= 5, "{page:?}");
        assert!(page.facts.tablets.len() <= 1, "a tablet's page read another tablet: {page:?}");
        assert!(page.facts.tablets.iter().all(|read| tablets.contains(&read.tablet)), "{page:?}");
    }
    let read_tablets: std::collections::BTreeSet<u16> =
        read.iter().flat_map(|page| page.facts.tablets.iter().map(|read| read.tablet)).collect();
    assert_eq!(read_tablets, tablets);
    // every entry handed out came in one of them, and every byte its scans counted
    assert_eq!(read.iter().map(|page| page.rows).sum::<u64>(), got.len() as u64);
    assert_eq!(read.iter().map(|page| page.bytes).sum::<u64>(), stats.bytes);
    // and a scan not asked to keep them keeps none, its entries the same
    let mut stream = client.ordered(DocScan::under(placement)).page(5, 0, 0).start().await?;
    assert_eq!(drain(&mut stream).await?, got);
    assert!(stream.take_page_facts().is_empty());
    pool.exit()?;
    Ok(())
}

/// Whole rows come in their declared order, each read where it lies, before a restart and after one
#[tokio::test]
async fn an_ordered_scan_of_whole_rows_reads_them_in_order() -> Result<(), TestError> {
    let temp_dir = utils::test_dir();
    let conf = || utils::build_config(&temp_dir);
    let (client, pool) = utils::start_with_conf::<OrderedDb>(conf()).await?;
    let model = write_readings(&client).await?;
    let docs = write_docs(&client).await?;
    let want: Vec<Reading> = model.range((2, 50)..(2, 150)).map(|(_, row)| row.clone()).collect();
    let scan = || {
        ReadingScan::under(ReadingPlacement { sensor: 2 })
            .from(ReadingOrder { day: 50 })
            .to(ReadingOrder { day: 150 })
            .rows()
    };
    let mut stream = client.ordered_rows(scan())?.page(11, 0, 0).start().await?;
    assert_eq!(drain(&mut stream).await?, want);
    pool.exit()?;
    tokio::time::sleep(Duration::from_secs(1)).await;
    let (client, pool) = utils::start_with_conf::<OrderedDb>(conf()).await?;
    let mut stream = client.ordered_rows(scan())?.start().await?;
    assert_eq!(drain(&mut stream).await?, want);
    // a spread's whole rows merged too
    let mut stream = client
        .ordered_rows(DocScan::under(DocPlacement { tenant: "globex".to_owned() }).rows())?
        .page(4, 0, 0)
        .start()
        .await?;
    let names: Vec<(String, i64)> = drain(&mut stream).await?.into_iter().map(|doc| (doc.name, doc.revision)).collect();
    let want: Vec<(String, i64)> =
        doc_entries(&docs, "globex").into_iter().map(|entry| (entry.name, entry.revision)).collect();
    assert_eq!(names, want);
    pool.exit()?;
    Ok(())
}

/// A checkpoint taken part way is resumed on a fresh client, which hands out exactly what is left, a
/// spread's tablets each going on past the last entry handed out
#[tokio::test]
async fn an_ordered_scan_resumes_from_its_checkpoint() -> Result<(), TestError> {
    let temp_dir = utils::test_dir();
    let (client, mut pool) = utils::start_with_conf::<OrderedDb>(utils::build_config(&temp_dir)).await?;
    let docs = write_docs(&client).await?;
    let placement = DocPlacement { tenant: "globex".to_owned() };
    let mut stream = client.ordered(DocScan::under(placement.clone())).page(4, 0, 0).start().await?;
    let mut first = Vec::new();
    for _ in 0..37 {
        first.push(stream.next().await.expect("an entry")?);
    }
    let token = stream.checkpoint();
    drop(stream);
    // a fresh client goes on from the checkpoint
    let fresh = Shoal::<OrderedDbClient>::new(&pool.ready(utils::READY_TIMEOUT)?.to_string()).await?;
    let mut resumed = fresh.ordered(DocScan::under(placement.clone())).resume_from(&token)?.start().await?;
    let rest = drain(&mut resumed).await?;
    first.extend(rest);
    assert_eq!(first, doc_entries(&docs, "globex"));
    // and a checkpoint of another scan is refused by name
    assert!(fresh.ordered(DocScan::under(DocPlacement { tenant: "acme".to_owned() })).resume_from(&token).is_err());
    pool.exit()?;
    drop(client);
    Ok(())
}

/// Read an ordered SCAN statement to its end, each entry's or row's values
///
/// # Arguments
///
/// * `client` - The client
/// * `query` - The statement
async fn shql(client: &Client, query: &str) -> Result<(Vec<&'static str>, Vec<Vec<String>>), TestError> {
    let (builder, headers) = client.ordered_text(query)?;
    let mut stream = builder.start().await?;
    let mut rows = Vec::new();
    while let Some(page) = stream.next_page(7).await {
        rows.extend(page?);
    }
    Ok((headers, rows))
}

/// SHQL's ordered SCAN reads a placement value in its declared order, its entries' values under their
/// fields or its whole rows', bounded and limited, a spread's tablets merged, and a statement its table
/// cannot bind is refused by name (F169)
#[tokio::test]
async fn shql_scan_under_reads_a_placement_value_in_order() -> Result<(), TestError> {
    let temp_dir = utils::test_dir();
    let (client, pool) = utils::start_with_conf::<OrderedDb>(utils::build_config(&temp_dir)).await?;
    let model = write_readings(&client).await?;
    let docs = write_docs(&client).await?;
    // a sensor's entries between two days, each field as a row's are shown
    let (headers, rows) = shql(&client, "SCAN Reading UNDER sensor = 1 FROM day = 40 TO day = 260").await?;
    assert_eq!(headers, vec!["sensor", "day", "value"]);
    let want: Vec<Vec<String>> = reading_entries(&model, 1, 40..260)
        .iter()
        .map(|entry| vec![format!("{:?}", entry.sensor), format!("{:?}", entry.day), format!("{:?}", entry.value)])
        .collect();
    assert_eq!(rows, want);
    // a limit, and whole rows under the table's own fields
    let (_, rows) = shql(&client, "SCAN Reading UNDER sensor = 2 LIMIT 12;").await?;
    assert_eq!(rows.len(), 12);
    let (headers, rows) = shql(&client, "SCAN Reading UNDER sensor = 3 FROM day = 10 TO day = 20 ROWS").await?;
    assert_eq!(headers, vec!["sensor", "day", "value", "note"]);
    let notes: Vec<String> = rows.iter().map(|row| row[3].clone()).collect();
    let want: Vec<String> = model.range((3, 10)..(3, 20)).map(|(_, row)| format!("{:?}", row.note)).collect();
    assert_eq!(notes, want);
    // a spread's four tablets merged: names ascending, revisions descending
    let (_, rows) = shql(&client, "SCAN Doc UNDER tenant = 'acme'").await?;
    let names: Vec<(String, String)> = rows.iter().map(|row| (row[1].clone(), row[2].clone())).collect();
    let want: Vec<(String, String)> = doc_entries(&docs, "acme")
        .iter()
        .map(|entry| (format!("{:?}", entry.name), format!("{:?}", entry.revision)))
        .collect();
    assert_eq!(names, want);
    // refused by name: a field that is no placement field, a bound naming one order field of two, a value
    // its field cannot hold, and a table nobody declared
    for (query, says) in [
        ("SCAN Reading UNDER day = 3", "not a placement field"),
        ("SCAN Doc UNDER tenant = 'acme' FROM name = 'doc-010'", "left out"),
        ("SCAN Reading UNDER sensor = 'seven'", "cannot hold"),
        ("SCAN Nothing UNDER sensor = 1", "Unknown table"),
    ] {
        match client.ordered_text(query) {
            Err(shoal::client::Errors::ShqlParse(error)) => assert!(format!("{error:?}").contains(says), "{query}: {error:?}"),
            Err(other) => panic!("{query} was refused another way: {other:?}"),
            Ok(_) => panic!("{query} was bound"),
        }
    }
    // and an ordered statement is never read as a whole table's scan that leaves its bounds unread (Resolved #440)
    match client.scan_text("SCAN Reading UNDER sensor = 1 FROM day = 3") {
        Err(shoal::client::Errors::ShqlParse(error)) => assert!(format!("{error:?}").contains("ordered scan"), "{error:?}"),
        Err(other) => panic!("an ordered statement was refused another way as a table's scan: {other:?}"),
        Ok(_) => panic!("an ordered statement was bound as a table's scan"),
    }
    pool.exit()?;
    Ok(())
}
