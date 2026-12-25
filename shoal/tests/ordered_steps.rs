//! An ordered page counted among its node's scan figures
//! ([item 450](../../docs/src/appendix/known-issues.md#450-an-ordered-page-of-entries-is-counted-in-no-scan-classs-pages-or-steps))
//!
//! An ordered page reads its tablet's order index a step at a time on its page's task. A page of entries is
//! counted among its scan class's pages, and each of its index's steps is timed by a step clock of a kind of
//! its own beside a walk's captures and encode steps. Each chunk of a page's entries is placed in a step of its own,
//! the core offered up before it
//! ([item 455](../../docs/src/appendix/resolved/ordered-chunks-placed-apart.md)).
//! Its own binary, since a row stretches the index's steps through `faults::stretch_steps` and a chunk's placement
//! through `faults::stretch_chunk_places`, which are process wide, so the rows take their turns.

use deepsize2::DeepSizeOf;
use rkyv::{Archive, Deserialize, Serialize};
use shoal::client::Shoal;
use shoal::server::faults;
use shoal::shared::identity::TableId;
use shoal::shared::ordered::{ordered_fingerprint, OrderedEntry, OrderedSpec};
use shoal::shared::placement::tablet_range;
use shoal::shared::protocol::scan::{
    OrderedPage, PageExpect, PageKeys, RowsPage, ScanAnswer, ScanBody, ScanCursor, ScanEnded, ScanPage, ScanTarget,
    SCAN_MAX_ANSWER_BYTES,
};
use shoal::server::tables::walk::ordered::CHUNK_BYTES;
use shoal::shared::protocol::stats::{OrderStats, ScanFigures, StepFigures, StepKind, WalkClassFigures};
use shoal::shared::traits::{QuerySupport, RkyvSupport};
use shoal::storage::FileSystem;
use shoal::tables::PersistentUnsortedTable;
use shoal::ShoalPool;
use shoal_derive::{db, ShoalUnsortedTable};
use std::sync::{Mutex, MutexGuard, PoisonError};
use std::time::Duration;
use uuid::Uuid;

mod utils;

use utils::TestError;

/// One sensor's reading a day, in day order under its sensor, its value covered
#[derive(Debug, Archive, Serialize, Deserialize, Clone, ShoalUnsortedTable, PartialEq, DeepSizeOf)]
#[rkyv(derive(Debug))]
#[shoal_table(db = "StepDb", spread = 1)]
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
    #[shoal(update)]
    pub note: String,
}

/// The schema every row here belongs to
#[db]
pub struct StepDb {
    /// The readings, which declare an order
    pub readings: PersistentUnsortedTable<Reading, FileSystem>,
}

/// A client of the schema
type Client = Shoal<StepDbClient>;

/// The days every sensor reads
const DAYS: u32 = 200;

/// Held by each row for its whole length: a stretch of the index's steps is process wide
static SERIAL: Mutex<()> = Mutex::new(());

/// Take a row's turn, whichever row before it panicked, with no index step nor chunk's placement stretched and no
/// cost a key said
fn turn() -> MutexGuard<'static, ()> {
    let turn = SERIAL.lock().unwrap_or_else(PoisonError::into_inner);
    faults::stretch_steps(StepKind::Index, None);
    faults::stretch_chunk_places(None);
    faults::fix_index_key_cost(None);
    faults::stretch_index_keys(None);
    faults::hold_index_ranges_to(None);
    turn
}

/// Write two sensors' days in a scattered order, and delete every seventh of sensor 2's from day 3
///
/// # Arguments
///
/// * `client` - The client
async fn write(client: &Client) -> Result<(), TestError> {
    for sensor in [2u64, 4] {
        for step in 0..DAYS {
            // a day in a scattered order, every one once
            let day = (step * 73) % DAYS;
            client
                .send_one(Reading {
                    sensor,
                    day,
                    value: i64::from(day),
                    note: format!("note {day}"),
                })
                .await?;
        }
    }
    for day in (3..DAYS).step_by(7) {
        client.send_one(ReadingDelete::new(2, day)).await?;
    }
    Ok(())
}

/// The bounds of every day of a sensor, in its tablet
///
/// # Arguments
///
/// * `sensor` - The sensor
/// * `rows` - For whole rows, the scan's row spec
fn bounds(sensor: u64, rows: bool) -> OrderedSpec {
    let scan = ReadingScan::under(ReadingPlacement { sensor });
    let tablet = scan.tablets()[0];
    let (lower, upper) = scan.bounds(tablet);
    OrderedSpec {
        lower,
        upper,
        rows: rows.then(|| RkyvSupport::serialize(&ReadingScan::new().spec()).expect("a spec archives").to_vec()),
    }
}

/// An ordered page of a sensor's days, at a position or its lower bound
///
/// # Arguments
///
/// * `spec` - The page's bounds
/// * `position` - Where the page before it left the range, empty for none
/// * `rows` - The most entries or rows it hands out
fn ordered_page(spec: &OrderedSpec, position: &[u8], rows: u32) -> ScanPage {
    let tablet = spec.tablet().expect("its bounds are in a tablet");
    let table = TableId::of("Reading");
    let fingerprint = StepDbClient::table_fingerprint_of(table).map(ordered_fingerprint).unwrap_or(0);
    ScanPage {
        page: Uuid::now_v7(),
        scan: Uuid::now_v7(),
        target: table.0,
        fingerprint,
        layout: 0,
        kind: ScanTarget::Ordered,
        level: None,
        latency: None,
        body: ScanBody::Rows,
        tablet_bits: 12,
        groups: false,
        rows,
        answer_bytes: 0,
        work: 0,
        deadline_ms: 0,
        tablets: [tablet].into_iter().collect(),
        cursors: match position.is_empty() {
            true => Vec::new(),
            false => vec![ScanCursor {
                key: tablet_range(tablet).0,
                position: position.to_vec(),
            }],
        },
        floors: Vec::new(),
        terms: Vec::new(),
        spec: spec.encode().into(),
    }
}

/// What an answer says of its body, for a client's reader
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
        cut: false,
        keys: PageKeys::ANY,
    }
}

/// Read a sensor's range through ordered pages of some entries or rows each, each held to its page before the
/// next asks past it, and say how many it handed out and what each page answered
///
/// # Arguments
///
/// * `client` - The client
/// * `spec` - The range
/// * `rows` - The most entries or rows a page hands out
async fn read(client: &Client, spec: &OrderedSpec, rows: u32) -> Result<(u64, Vec<ScanAnswer>), TestError> {
    let (mut handed, mut answers, mut position) = (0u64, Vec::new(), Vec::new());
    loop {
        let page = ordered_page(spec, &position, rows);
        let (answer, body) = client.ask_scan_page(&page).await?;
        answer.check_against(&page, page.body_bound()).expect("the answer is its page's");
        // every entry or row read back, so the page's figures are of what a client took
        handed += match spec.rows.is_some() {
            true => RowsPage::<Reading>::read_ordered(body, &expect_of(&answer))
                .expect("rows a client reads")
                .into_rows()
                .expect("its rows")
                .len() as u64,
            false => {
                let read: Vec<OrderedEntry> = OrderedPage::read(body, &expect_of(&answer), &spec.from(&position), &spec.upper)
                    .expect("an ordered page a client reads")
                    .into_entries()
                    .expect("its entries");
                read.len() as u64
            }
        };
        let cursor = answer.cursor();
        answers.push(answer);
        match cursor {
            Some(cursor) => position = cursor.position,
            None => break,
        }
    }
    Ok((handed, answers))
}

/// A node's scan figures, its shards' summed
///
/// # Arguments
///
/// * `pool` - The node
fn figures(pool: &ShoalPool<StepDb>) -> ScanFigures {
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

/// Every ordered page of entries is one page of its node's scan class, counted by why it ended with what it
/// handed out, and every step its index read held its core for is a scan step
#[tokio::test]
async fn an_ordered_page_of_entries_is_counted_with_its_index_steps() -> Result<(), TestError> {
    let _turn = turn();
    let temp_dir = utils::test_dir();
    let (client, pool) = utils::start_with_conf::<StepDb>(utils::build_config(&temp_dir)).await?;
    write(&client).await?;
    // sensor 2's days, seventeen entries a page, its removals passed over
    let before = figures(&pool).scan;
    let (entries, answers) = read(&client, &bounds(2, false), 17).await?;
    let after = figures(&pool).scan;
    let pages = answers.len() as u64;
    assert!(pages >= 8 && entries > 150, "{pages} pages of {entries} entries");
    assert_eq!(answers.last().map(|answer| answer.ended), Some(ScanEnded::Tablets));
    // every page among its class's pages, every one but the last at its rows and the last at its range's end,
    // with the entries it handed out
    assert_eq!(after.pages - before.pages, pages, "an ordered page of entries is one page of its class");
    assert_eq!(after.ended_limit - before.ended_limit, pages - 1);
    assert_eq!(after.ended_range - before.ended_range, 1);
    assert_eq!(after.rows - before.rows, entries);
    assert!(after.bytes > before.bytes);
    // it read no partition and took no walk's step
    assert_eq!(
        (after.partitions, after.resident, after.archived),
        (before.partitions, before.resident, before.archived)
    );
    assert_eq!(after.captures.all.steps + after.encodes.all.steps, before.captures.all.steps + before.encodes.all.steps);
    // its index's steps, a step a page at least, the entries they looked at and handed out, each one's own
    // cpu inside its wall, and every step among every step the class counts
    let (now, then) = (after.indexes.all, before.indexes.all);
    assert!(now.steps - then.steps >= pages, "{} index steps for {pages} pages", now.steps - then.steps);
    assert_eq!(now.rows - then.rows, entries, "every entry handed out counted once");
    assert!(now.keys - then.keys >= entries, "{} entries looked at", now.keys - then.keys);
    assert!(now.bytes > then.bytes);
    assert!(now.cpu_ns - then.cpu_ns <= now.wall_ns - then.wall_ns);
    assert_eq!(after.steps - before.steps, now.steps - then.steps, "an index step is a step of its class");
    let steps = |scan: &WalkClassFigures| scan.captures.all.steps + scan.encodes.all.steps + scan.indexes.all.steps;
    assert_eq!(steps(&after), after.steps, "the kinds' steps are every step");
    // a read of whole rows: its pages counted by their walks, as before, and its index's steps beside them
    let before = figures(&pool).scan;
    let (rows, answers) = read(&client, &bounds(4, true), 10).await?;
    let after = figures(&pool).scan;
    let pages = answers.len() as u64;
    assert_eq!(rows, u64::from(DAYS));
    // every page but the last, which found its range's end and walked nothing, as a scan's page over tablets
    // that hold nothing counts no walk
    assert!(after.pages - before.pages >= pages - 1, "{} walk pages for {pages} pages", after.pages - before.pages);
    assert!(after.captures.all.steps > before.captures.all.steps, "its walks' captures counted");
    let (now, then) = (after.indexes.all, before.indexes.all);
    assert!(now.steps - then.steps >= pages, "{} index steps for {pages} pages", now.steps - then.steps);
    assert!(now.keys - then.keys >= rows, "{} entries looked at", now.keys - then.keys);
    // its index's steps hand nothing out themselves: its walks do
    assert_eq!((now.rows - then.rows, now.bytes - then.bytes), (0, 0));
    assert_eq!(steps(&after) - steps(&before), after.steps - before.steps);
    pool.exit()?;
    Ok(())
}

/// Stops a test's stretch of the index's steps and of its chunks' placements however the test ends
struct Unstretch;

impl Drop for Unstretch {
    /// Stop stretching
    fn drop(&mut self) {
        faults::stretch_steps(StepKind::Index, None);
        faults::stretch_chunk_places(None);
        faults::stretch_index_keys(None);
    }
}

/// An index step held 300 µs on its own cpu is past 100 µs by the wall and on its cpu, and one held 1 ms off
/// its cpu is past it by the wall alone, switched out inside it: each step's hold is timed, its wait for
/// nothing else in it
#[tokio::test]
async fn an_index_steps_hold_is_timed_on_its_own_cpu() -> Result<(), TestError> {
    let _turn = turn();
    let _unstretch = Unstretch;
    let temp_dir = utils::test_dir();
    let (client, pool) = utils::start_with_conf::<StepDb>(utils::build_config(&temp_dir)).await?;
    write(&client).await?;
    // every step's range read held 300 µs more on its thread's cpu: one stretched step a page at least
    faults::stretch_steps(StepKind::Index, Some((Duration::from_micros(300), faults::Stretch::Spin)));
    let before = figures(&pool).scan.indexes;
    let (_, answers) = read(&client, &bounds(4, false), 17).await?;
    let after = figures(&pool).scan.indexes;
    let pages = answers.len() as u64;
    assert!(after.past[0] - before.past[0] >= pages, "{:?} past 100 µs for {pages} pages", after.past);
    assert!(after.past_cpu[0] - before.past_cpu[0] >= pages, "{:?} past on their cpu", after.past_cpu);
    assert!(after.long.cpu_ns - before.long.cpu_ns >= pages * 300_000);
    assert!(after.longest.cpu_ns >= 300_000, "{:?}", after.longest);
    // held 1 ms off its cpu, as a preemption holds it: past 100 µs by the wall alone, switched inside it
    faults::stretch_steps(StepKind::Index, Some((Duration::from_millis(1), faults::Stretch::Sleep)));
    let before = figures(&pool).scan.indexes;
    let (_, answers) = read(&client, &bounds(2, false), 17).await?;
    let after = figures(&pool).scan.indexes;
    faults::stretch_steps(StepKind::Index, None);
    let pages = answers.len() as u64;
    assert!(after.past[0] - before.past[0] >= pages, "{:?} past 100 µs for {pages} pages", after.past);
    assert!(
        after.past_by_wall_alone() - before.past_by_wall_alone() >= pages,
        "{} past by the wall alone for {pages} pages",
        after.past_by_wall_alone() - before.past_by_wall_alone()
    );
    assert!(after.past_switched - before.past_switched >= pages);
    assert!(after.longest.wall_ns >= 1_000_000 && after.longest.cpu_ns < after.longest.wall_ns / 2, "{:?}", after.longest);
    pool.exit()?;
    Ok(())
}

/// The sensor written with days enough for a page's entries to fill several chunks
const LONG_SENSOR: u64 = 6;

/// The days the long sensor reads: four whole chunks of entries and part of a fifth
const LONG_DAYS: u32 = 3_000;

/// How long each stretched part of an index step is held on its cpu: one placement and one range read together are
/// past twice it, and either alone, with a debug build's own work, is under it
const PART_STRETCH: Duration = Duration::from_millis(20);

/// Write the long sensor's days, a bundle of 1,024 rows at a time
///
/// # Arguments
///
/// * `client` - The client
async fn write_long(client: &Client) -> Result<(), TestError> {
    let days: Vec<u32> = (0..LONG_DAYS).collect();
    for chunk in days.chunks(1_024) {
        // a bundle of the days, every one a row of its own
        let mut bundle = client.query();
        for day in chunk {
            bundle = bundle.add(Reading {
                sensor: LONG_SENSOR,
                day: *day,
                value: i64::from(*day),
                note: String::new(),
            });
        }
        // every write answered, none refused
        let mut answers = client.send(bundle).await?;
        while let Some(answer) = answers.next().await? {
            assert!(answer.error().is_none(), "a write was refused");
        }
    }
    Ok(())
}

/// How many of a sensor's entries fill a chunk: a page places a chunk once its entries' weights come to a chunk's
/// bytes, and every one of a sensor's entries weighs the same
///
/// # Arguments
///
/// * `client` - The client
/// * `sensor` - The sensor
async fn entries_a_chunk(client: &Client, sensor: u64) -> Result<u32, TestError> {
    // one entry of the sensor, read back as a client reads it
    let spec = bounds(sensor, false);
    let page = ordered_page(&spec, &[], 1);
    let (answer, body) = client.ask_scan_page(&page).await?;
    let entries: Vec<OrderedEntry> = OrderedPage::read(body, &expect_of(&answer), &spec.from(&Vec::new()), &spec.upper)
        .expect("an ordered page a client reads")
        .into_entries()
        .expect("its entries");
    // the fewest entries whose weights reach a chunk's bytes
    let weight = entries.first().expect("the sensor has an entry").weight();
    Ok(u32::try_from(CHUNK_BYTES.div_ceil(weight)).expect("a chunk's entries fit"))
}

/// Read a sensor's range in pages of some entries with every range read and every chunk's placement held on its cpu,
/// and say what the read's index steps came to and what its pages answered
///
/// # Arguments
///
/// * `client` - The client
/// * `pool` - The node
/// * `sensor` - The sensor
/// * `rows` - The most entries a page hands out
async fn read_stretched(
    client: &Client,
    pool: &ShoalPool<StepDb>,
    sensor: u64,
    rows: u32,
) -> Result<(StepFigures, StepFigures, u64, Vec<ScanAnswer>), TestError> {
    let before = figures(pool).scan.indexes;
    let (entries, answers) = read(client, &bounds(sensor, false), rows).await?;
    let after = figures(pool).scan.indexes;
    Ok((before, after, entries, answers))
}

/// A chunk of an ordered page's entries is placed in a step of its own, the core offered up before it: with each range
/// read and each placement held 20 ms on its cpu, no index step holds both, whether the chunk filled inside a step,
/// at the page's rows bound, or is the last a page gathered
/// ([item 455](../../docs/src/appendix/resolved/ordered-chunks-placed-apart.md))
#[tokio::test]
async fn a_chunks_placement_is_a_step_of_its_own() -> Result<(), TestError> {
    let _turn = turn();
    let _unstretch = Unstretch;
    let temp_dir = utils::test_dir();
    let (client, pool) = utils::start_with_conf::<StepDb>(utils::build_config(&temp_dir)).await?;
    write(&client).await?;
    write_long(&client).await?;
    let full = entries_a_chunk(&client, LONG_SENSOR).await?;
    assert!(full > 256 && full < LONG_DAYS / 2, "{full} entries a chunk");
    // every range read and every placement held on the thread's own cpu, inside their steps, a key said to cost a
    // nanosecond so the stretches teach no step to take fewer entries than it ever does (item 468)
    faults::fix_index_key_cost(Some(Duration::from_nanos(1)));
    faults::stretch_steps(StepKind::Index, Some((PART_STRETCH, faults::Stretch::Spin)));
    faults::stretch_chunk_places(Some((PART_STRETCH, faults::Stretch::Spin)));
    let stretch = u64::try_from(PART_STRETCH.as_nanos()).expect("a stretch's nanoseconds fit");
    // each read held to the same rule: every stretch ran, and none ran in a step beside another
    let judge = |label: &str, before: &StepFigures, after: &StepFigures, answers: &[ScanAnswer]| {
        let pages = answers.len() as u64;
        let chunks: u64 = answers.iter().map(|answer| u64::from(answer.chunks)).sum();
        // a range read a page at least and every chunk placed were each held a stretch on their cpu
        assert!(
            after.long.cpu_ns - before.long.cpu_ns >= (pages + chunks) * stretch,
            "{label}: {} ns held past 100 us for {pages} pages and {chunks} chunks",
            after.long.cpu_ns - before.long.cpu_ns
        );
        // and no step held two: a chunk's placement is never in the step that read a range
        assert!(
            after.longest.cpu_ns < 2 * stretch,
            "{label}: a step held its cpu {} ns, a range read and a placement together",
            after.longest.cpu_ns
        );
    };
    // sensor 2 in pages of 17: each page's last chunk placed after the step that ended it
    let (before, after, entries, answers) = read_stretched(&client, &pool, 2, 17).await?;
    assert!(answers.len() >= 8 && entries > 150, "{} pages of {entries} entries", answers.len());
    assert!(answers.iter().all(|answer| answer.chunks <= 1), "a page of 17 entries is one chunk");
    judge("pages of 17", &before, &after, &answers);
    // the long sensor in one page: two chunks filled inside steps, the rest of each step's entries handed out after
    let (before, after, entries, answers) = read_stretched(&client, &pool, LONG_SENSOR, 4_096).await?;
    assert_eq!(entries, u64::from(LONG_DAYS), "every day handed out once");
    assert_eq!(answers.len(), 1, "the long sensor fits one page");
    let chunks = LONG_DAYS.div_ceil(full);
    assert!(chunks >= 3, "{chunks} chunks of {full} entries");
    assert_eq!(answers[0].chunks, chunks, "the chunks filled inside the page and its last");
    assert_eq!(answers[0].ended, ScanEnded::Tablets);
    judge("one page of 4,096", &before, &after, &answers);
    // and in pages of a chunk's entries: each chunk filled by the entry that meets the page's rows
    let (before, after, entries, answers) = read_stretched(&client, &pool, LONG_SENSOR, full).await?;
    assert_eq!(entries, u64::from(LONG_DAYS), "every day handed out once");
    assert!(
        answers.iter().all(|answer| answer.chunks == 1),
        "{:?} chunks a page",
        answers.iter().map(|answer| answer.chunks).collect::<Vec<_>>()
    );
    assert!(answers[..answers.len() - 1].iter().all(|answer| answer.ended == ScanEnded::Rows));
    judge("pages of a chunk", &before, &after, &answers);
    pool.exit()?;
    Ok(())
}

/// An ordered page's index step takes no more entries than a step's time holds at what a key has cost: a host or an
/// index whose keys cost more takes fewer a step, at least the fewest a step takes, and one whose keys cost little
/// takes as many as a step ever does
/// ([item 468](../../docs/src/appendix/resolved/ordered-index-steps-by-their-cost.md))
#[tokio::test]
async fn an_index_steps_entries_follow_what_a_key_has_cost() -> Result<(), TestError> {
    let _turn = turn();
    let temp_dir = utils::test_dir();
    let (client, pool) = utils::start_with_conf::<StepDb>(utils::build_config(&temp_dir)).await?;
    write_long(&client).await?;
    // a key said to cost 2 us: a step of 50 us takes 25 of them, so the long sensor's days take 120 steps at least
    faults::fix_index_key_cost(Some(Duration::from_micros(2)));
    let (before, after, entries, answers) = read_stretched(&client, &pool, LONG_SENSOR, 4_096).await?;
    assert_eq!(entries, u64::from(LONG_DAYS), "every day handed out once, in order");
    assert_eq!(answers.len(), 1, "the long sensor fits one page");
    let dear = after.all.steps - before.all.steps;
    assert!(dear >= u64::from(LONG_DAYS) / 25, "{dear} index steps for {LONG_DAYS} entries at 25 a step");
    // a key said to cost 20 us: a step takes the fewest a step ever does, 16, never none
    faults::fix_index_key_cost(Some(Duration::from_micros(20)));
    let (before, after, entries, _) = read_stretched(&client, &pool, LONG_SENSOR, 4_096).await?;
    assert_eq!(entries, u64::from(LONG_DAYS), "every day handed out once at the fewest a step");
    let fewest = after.all.steps - before.all.steps;
    assert!(fewest >= u64::from(LONG_DAYS) / 16, "{fewest} index steps for {LONG_DAYS} entries at 16 a step");
    assert!(fewest <= u64::from(LONG_DAYS) / 16 * 2, "{fewest} index steps: a step took fewer than 16");
    // a key said to cost a nanosecond: a step takes as many as a step ever does, 256, its range held to a second so a
    // debug build's keys never stop it for its time (item 487)
    faults::fix_index_key_cost(Some(Duration::from_nanos(1)));
    faults::hold_index_ranges_to(Some(Duration::from_secs(1)));
    let (before, after, entries, _) = read_stretched(&client, &pool, LONG_SENSOR, 4_096).await?;
    faults::hold_index_ranges_to(None);
    assert_eq!(entries, u64::from(LONG_DAYS), "every day handed out once at the most a step");
    let cheap = after.all.steps - before.all.steps;
    assert!(cheap < u64::from(LONG_DAYS) / 25, "{cheap} index steps for {LONG_DAYS} entries at 256 a step");
    faults::fix_index_key_cost(None);
    pool.exit()?;
    Ok(())
}

/// How long each key a stretched range takes is held on its cpu: a step of its most, 256 keys, holds its core 5 ms at it,
/// and a range that stops at its time holds it that time and sixteen keys more, under a millisecond with a debug
/// build's own work
const KEY_STRETCH: Duration = Duration::from_micros(20);

/// An index step whose keys cost far more than its step was sized for stops at its time: with each key held 20 µs on
/// its cpu and a key said to cost a nanosecond, so each step asks for its most, every range stops past its fewest keys,
/// no step that read a range holds more than twice them, and the read still hands out every entry once, in order
/// ([item 487](../../docs/src/appendix/resolved/ordered-index-steps-held-to-their-time.md))
#[tokio::test]
async fn an_index_steps_range_stops_at_its_time() -> Result<(), TestError> {
    let _turn = turn();
    let _unstretch = Unstretch;
    let temp_dir = utils::test_dir();
    let (client, pool) = utils::start_with_conf::<StepDb>(utils::build_config(&temp_dir)).await?;
    write_long(&client).await?;
    // a key said to cost a nanosecond, so each step asks for its most, and each key held 20 µs on its cpu
    faults::fix_index_key_cost(Some(Duration::from_nanos(1)));
    faults::stretch_index_keys(Some(KEY_STRETCH));
    let before = figures(&pool).scan.indexes;
    let (entries, answers) = read(&client, &bounds(LONG_SENSOR, false), LONG_DAYS).await?;
    let after = figures(&pool).scan.indexes;
    faults::stretch_index_keys(None);
    faults::fix_index_key_cost(None);
    // every day handed out once, each page's in order past the last
    assert_eq!(entries, u64::from(LONG_DAYS), "over {} pages", answers.len());
    // every day's key held its 20 µs
    let (steps, keys) = (after.all.steps - before.all.steps, after.all.keys - before.all.keys);
    assert!(keys >= u64::from(LONG_DAYS), "{keys} keys looked at for {LONG_DAYS} days");
    // each range stopped at its time, past its sixteen keys and well short of the 256 it asked for: the read took a
    // step for every 32 of its keys at least, and its longest step that looked at keys looked at no more than 32
    assert!(steps >= keys / 32, "{steps} steps for {keys} keys");
    assert!(after.longest.keys <= 32, "the longest step looked at {} keys: {:?}", after.longest.keys, after.longest);
    pool.exit()?;
    Ok(())
}

/// Each shard's order index figures of the readings
/// ([item 468](../../docs/src/appendix/resolved/ordered-index-steps-by-their-cost.md))
///
/// # Arguments
///
/// * `pool` - The node
fn order_stats(pool: &ShoalPool<StepDb>) -> Vec<OrderStats> {
    // a shard's answer each, read back
    pool.replication_verb(shoal::server::replication::ReplicationVerb::OrderStats { table: TableId::of("Reading") })
        .expect("the shards answered")
        .into_iter()
        .filter_map(|answer| answer.ok().and_then(|json| serde_json::from_value::<OrderStats>(json).ok()))
        .collect()
}

/// What an ordered page of entries' index steps cost on their shard, each hold of its core by the wall and on
/// its own cpu, over a sensor of 50,000 days read in pages of 4,096 entries, before and after a restart, which
/// reads its runs: a timing, ignored, run in release where `SHOAL_ORDERED_DIR` names a filesystem
///
/// `SHOAL_ORDERED_LOG` sets the intent logs' size in bytes, each rotation's job one commit of the index, so a
/// small one gives the index many runs, as a node loaded through large logs has a few
/// ([item 468](../../docs/src/appendix/resolved/ordered-index-steps-by-their-cost.md)).
#[tokio::test]
#[ignore = "a timing, run in release"]
async fn what_an_index_step_costs() -> Result<(), TestError> {
    let _turn = turn();
    // under the directory named, or cargo's own
    let temp_dir = match std::env::var("SHOAL_ORDERED_DIR") {
        Ok(dir) => {
            std::fs::create_dir_all(&dir)?;
            tempfile::TempDir::new_in(dir)?
        }
        Err(_) => utils::test_dir(),
    };
    // the intent logs' size, if one is named: a small one commits the index often
    let log = std::env::var("SHOAL_ORDERED_LOG").ok().and_then(|log| log.parse::<u64>().ok());
    let conf = || {
        let mut conf = utils::build_config(&temp_dir);
        if let Some(log) = log {
            conf.storage.default.filesystem.latency_sensitive.intent_log_size = log;
        }
        // on cores nothing else pins (item 472)
        utils::place_timing(&mut conf);
        conf
    };
    let (client, pool) = utils::start_with_conf::<StepDb>(conf()).await?;
    utils::report_placement(pool.shard_cpus());
    // one sensor's 50,000 days, a bundle of 1,024 rows at a time
    let days: Vec<u32> = (0..50_000).collect();
    for chunk in days.chunks(1_024) {
        let mut bundle = client.query();
        for day in chunk {
            bundle = bundle.add(Reading {
                sensor: 9,
                day: *day,
                value: i64::from(*day),
                note: String::new(),
            });
        }
        let mut answers = client.send(bundle).await?;
        while let Some(answer) = answers.next().await? {
            assert!(answer.error().is_none(), "a write was refused");
        }
    }
    // each read of every day, its index's steps beside what it handed out, what a key they looked at cost, and
    // what the steps past 100 us looked at (item 468)
    #[allow(clippy::cast_precision_loss)]
    let measure = |label: &str, before: &ScanFigures, after: &ScanFigures, entries: u64| {
        let (now, then) = (after.scan.indexes, before.scan.indexes);
        let steps = (now.all.steps - then.all.steps).max(1);
        let long = (now.long.steps - then.long.steps).max(1);
        println!(
            "{label}: {entries} entries in {} pages, {steps} index steps: {:.1} us mean by the wall, {:.1} us on \
             their own cpu, {:.0} ns a key on their cpu, {} past 100 us by the wall and {} on their cpu, those \
             {:.1} us and {:.1} keys each, the longest {:.1} us",
            after.scan.pages - before.scan.pages,
            (now.all.wall_ns - then.all.wall_ns) as f64 / steps as f64 / 1_000.0,
            (now.all.cpu_ns - then.all.cpu_ns) as f64 / steps as f64 / 1_000.0,
            (now.all.cpu_ns - then.all.cpu_ns) as f64 / (now.all.keys - then.all.keys).max(1) as f64,
            now.past[0] - then.past[0],
            now.past_cpu[0] - then.past_cpu[0],
            (now.long.cpu_ns - then.long.cpu_ns) as f64 / long as f64 / 1_000.0,
            (now.long.keys - then.long.keys) as f64 / long as f64,
            now.longest.wall_ns as f64 / 1_000.0,
        );
    };
    // each shard's runs and open generations, which a step's merge reads across
    let shape = |label: &str, pool: &ShoalPool<StepDb>| {
        let stats = order_stats(pool);
        let runs: Vec<u64> = stats.iter().map(|stats| stats.runs).collect();
        let open: Vec<u64> = stats.iter().map(|stats| stats.open_generations).collect();
        let commits: Vec<u64> = stats.iter().map(|stats| stats.commits).collect();
        println!("{label}: runs {runs:?}, open generations {open:?}, commits {commits:?}");
    };
    shape("loaded", &pool);
    for round in 0..3 {
        let before = figures(&pool);
        let (entries, _) = read(&client, &bounds(9, false), 4_096).await?;
        measure(&format!("resident, round {round}"), &before, &figures(&pool), entries);
    }
    pool.exit()?;
    tokio::time::sleep(std::time::Duration::from_secs(1)).await;
    // its rows archived by the next start's merge, its index read from its runs
    let (client, pool) = utils::start_with_conf::<StepDb>(conf()).await?;
    shape("restarted", &pool);
    for round in 0..3 {
        let before = figures(&pool);
        let (entries, _) = read(&client, &bounds(9, false), 4_096).await?;
        measure(&format!("after a restart, round {round}"), &before, &figures(&pool), entries);
    }
    pool.exit()?;
    Ok(())
}
