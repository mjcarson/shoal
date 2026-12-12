//! A listing's fields kept apart from inline bytes
//! ([F155](../../docs/src/features/listing-fields-apart.md))
//!
//! A bucket's `ObjectMeta` partition is written by a merge as its whole record and, beside it, a
//! fields record: the row with its objects' inline bytes left out, which only a walk of fields
//! alone reads. These tests read the map a node leaves on disk, and the node itself, to hold that a
//! merge writes them where a listing reads them together, that a pass, an install and a rehome
//! carry them, that every other reader reads the whole row as it did, and that a walk of fields
//! alone reads less and hands out every entry.
//!
//! Every test takes one lock, since `faults::hold_fields_records` is process wide.

use shoal::client::Shoal;
use shoal::server::conf::Conf;
use shoal::shared::identity::TableId;
use shoal::shared::objects::{path_key, MarkerOps, ObjectOps};
use shoal::storage::fs::conf::{FileSystemLatencyWriterConf, FileSystemTableConf, FileSystemThroughputWriterConf};
use shoal::storage::fs::{ArchiveMap, ChainEntry};
use shoal::ShoalPool;
use std::collections::{BTreeMap, BTreeSet, HashSet};
use std::path::Path;
use std::sync::Mutex;
use std::time::Duration;
use tempfile::TempDir;

mod utils;

use utils::TestError;

/// A schema of one table and one bucket
mod media {
    use deepsize2::DeepSizeOf;
    use rkyv::{Archive, Deserialize, Serialize};
    use shoal::storage::FileSystem;
    use shoal::tables::{Bucket, PersistentUnsortedTable};
    use shoal_derive::{db, ShoalUnsortedTable};

    /// A movie, keyed by its id
    #[derive(Debug, Archive, Serialize, Deserialize, Clone, ShoalUnsortedTable, PartialEq, DeepSizeOf)]
    #[rkyv(derive(Debug))]
    #[shoal_table(db = "Media")]
    pub struct Movie {
        /// The movie's id
        #[shoal(partition)]
        pub id: u64,
        /// Its title
        #[shoal(update)]
        pub title: String,
    }

    /// Names the bucket our posters are kept in
    pub struct Posters;

    /// The database our media service is built on
    #[db]
    pub struct Media {
        /// The movies we know about
        pub movies: PersistentUnsortedTable<Movie, FileSystem>,
        /// The posters for those movies
        pub posters: Bucket<Posters>,
    }
}

use media::{Media, MediaClient, Posters};

/// One test at a time in this binary, since a held fields record is held process wide
static ONE_AT_A_TIME: Mutex<()> = Mutex::new(());

/// The size of an object a listing reads 58 times its fields of, X19's default threshold
const INLINE: usize = 16 << 10;

/// A node of `cores` executors, Posters bound to a pool holding objects to the default threshold
/// inline, and an archive pass with no wait
///
/// # Arguments
///
/// * `temp_dir` - The node's storage directory
/// * `cores` - How many executors it runs
fn conf(temp_dir: &TempDir, cores: usize) -> Conf {
    // one pool of one copy, every object of it held inline at the default threshold
    let mut conf = utils::bind_buckets(utils::build_config(temp_dir), &["Posters"]);
    conf.resources.cores = Some(cores);
    let throughput = &mut conf.storage.default.filesystem.throughput_sensitive;
    *throughput = throughput.clone().archive_pass_interval(Duration::ZERO);
    conf
}

/// Bytes that differ at every offset and from every other object's
///
/// # Arguments
///
/// * `len` - How many
/// * `seed` - What makes them this object's
fn bytes(len: usize, seed: u64) -> Vec<u8> {
    (0..len)
        .map(|at| (at as u64).wrapping_mul(31).wrapping_add(seed.wrapping_mul(7)) as u8)
        .collect()
}

/// The table a bucket's object rows are in, by its name
fn object_table() -> &'static str {
    <MarkerOps<Posters> as ObjectOps<MediaClient>>::object_table(&MarkerOps::<Posters>::new())
}

/// The partition key a path's object row is placed under, as its map names it
///
/// # Arguments
///
/// * `path` - The object's path
fn key_of(path: &str) -> u64 {
    // the row is keyed by its path's hash and placed by the hash of that key
    <MarkerOps<Posters> as ObjectOps<MediaClient>>::route_key(&MarkerOps::<Posters>::new(), path_key(path))
}

/// Every partition of the object table and its chain, read from each executor's map on disk once
/// its node stopped
///
/// # Arguments
///
/// * `dir` - The storage directory
/// * `shards` - How many executors' maps to read
fn chains_on_disk(dir: &Path, shards: usize) -> BTreeMap<u64, ChainEntry> {
    let dir = dir.to_path_buf();
    // the maps are read through direct I/O, on an executor of their own
    std::thread::spawn(move || {
        shoal::glommio::LocalExecutor::default().run(async move {
            let conf = FileSystemTableConf::default()
                .latency_sensitive(FileSystemLatencyWriterConf::default().path(dir.as_path()))
                .throughput_sensitive(FileSystemThroughputWriterConf::default().path(dir.as_path()));
            let mut chains = BTreeMap::new();
            for shard in 0..shards {
                // each executor's map, opened as a start opens it
                let map = ArchiveMap::new(&format!("Shard-{shard}"), object_table(), &conf)
                    .await
                    .expect("the table's map opens");
                let mut scan = map.scan_all();
                while let Some((key, chain)) = scan.next().await.expect("the map scans") {
                    chains.insert(key, chain);
                }
                drop(scan);
                map.close_all().await.expect("the map closes");
            }
            chains
        })
    })
    .join()
    .expect("the maps' reader")
}

/// Start a node, give its start's merge and the passes behind it a moment, and stop it
///
/// # Arguments
///
/// * `conf` - The node's settings
async fn cycle(conf: &Conf) -> Result<(), TestError> {
    let (_client, pool) = utils::start_with_conf::<Media>(conf.clone()).await?;
    tokio::time::sleep(Duration::from_secs(2)).await;
    stop(pool).await
}

/// Stop a node and let its port go
///
/// # Arguments
///
/// * `pool` - The node
async fn stop(pool: ShoalPool<Media>) -> Result<(), TestError> {
    pool.exit()?;
    tokio::time::sleep(Duration::from_secs(1)).await;
    Ok(())
}

/// Put objects, each its path's bytes, and hold them in a model
///
/// # Arguments
///
/// * `client` - The client to put through
/// * `model` - What the bucket holds
/// * `paths` - The paths, each with its size and seed
async fn put_all(
    client: &Shoal<MediaClient>,
    model: &mut BTreeMap<String, Vec<u8>>,
    paths: impl IntoIterator<Item = (String, usize, u64)>,
) -> Result<(), TestError> {
    let posters = client.bucket::<Posters>();
    for (path, len, seed) in paths {
        let held = bytes(len, seed);
        posters.put(&path, &held).await?;
        model.insert(path, held);
    }
    Ok(())
}

/// Fail unless every object of a model reads back as it was put, whole and by its stat
///
/// # Arguments
///
/// * `client` - The client to read through
/// * `model` - What the bucket holds
/// * `when` - When this is asked, for a failure's message
async fn assert_reads(client: &Shoal<MediaClient>, model: &BTreeMap<String, Vec<u8>>, when: &str) -> Result<(), TestError> {
    let posters = client.bucket::<Posters>();
    for (path, held) in model {
        let (info, read) = posters.get(path).await?;
        assert!(read == *held, "{path} read back other bytes {when}");
        assert_eq!(info.size, held.len() as u64, "{path}'s size {when}");
        let stat = posters.stat(path).await?;
        assert_eq!(stat.size, held.len() as u64, "{path}'s stat {when}");
    }
    Ok(())
}

/// A merge writes a fields record beside each row of inline objects past twice its fields, after
/// every whole record of its job and in key order, and none beside a row whose bytes are fewer than
/// its fields; every get and stat still reads the whole row (F155)
#[tokio::test(flavor = "multi_thread")]
async fn a_merge_keeps_a_listings_fields_apart() -> Result<(), TestError> {
    let _one = ONE_AT_A_TIME.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
    let temp_dir = utils::test_dir();
    let conf = conf(&temp_dir, 1);
    let mut model = BTreeMap::new();
    // objects at the threshold, and small ones whose bytes are fewer than their fields
    let (client, pool) = utils::start_with_conf::<Media>(conf.clone()).await?;
    put_all(&client, &mut model, (0..40).map(|at| (format!("big/{at:03}"), INLINE, at))).await?;
    put_all(&client, &mut model, (0..40).map(|at| (format!("small/{at:03}"), 100, 100 + at))).await?;
    stop(pool).await?;
    // the next start's merge writes them
    cycle(&conf).await?;
    let chains = chains_on_disk(temp_dir.path(), 1);
    let mut fields_at: BTreeMap<u64, (u64, uuid::Uuid)> = BTreeMap::new();
    for at in 0..40 {
        let big = &chains[&key_of(&format!("big/{at:03}"))];
        let fields = big.fields.expect("a row of an object at the threshold has a fields record");
        // at most half its whole record, and a fold reads the base alone
        assert!(fields.size * 2 <= big.base.size, "{big:?}");
        assert!(big.is_single() && big.records().count() == 1, "{big:?}");
        fields_at.insert(big.base.key, (fields.offset, fields.archive));
        let small = &chains[&key_of(&format!("small/{at:03}"))];
        assert_eq!(small.fields, None, "a row whose bytes are fewer than its fields keeps none apart: {small:?}");
    }
    // each archive's records in the order they lie: a job writes its whole records, then its fields
    // records together in key order, so fields records lie in a run a job, each after its own base
    let fields_archives: HashSet<uuid::Uuid> = fields_at.values().map(|(_, archive)| *archive).collect();
    for archive in fields_archives {
        let mut laid: Vec<(u64, u64, bool)> = chains
            .values()
            .filter(|chain| chain.base.archive == archive)
            .map(|chain| (chain.base.offset, chain.base.key, false))
            .chain(
                fields_at
                    .iter()
                    .filter(|(_, (_, held))| *held == archive)
                    .map(|(key, (offset, _))| (*offset, *key, true)),
            )
            .collect();
        laid.sort_unstable();
        // the runs of fields records, which a job's stretch writes back to back
        let mut runs: Vec<Vec<u64>> = Vec::new();
        let mut in_run = false;
        for (_, key, fields) in &laid {
            match (*fields, in_run) {
                (true, true) => runs.last_mut().expect("a run").push(*key),
                (true, false) => runs.push(vec![*key]),
                (false, _) => (),
            }
            in_run = *fields;
        }
        assert!(!runs.is_empty() && runs.len() <= 3, "fields records lie scattered among whole records: {} runs", runs.len());
        for run in &runs {
            let mut sorted = run.clone();
            sorted.sort_unstable();
            assert_eq!(*run, sorted, "a run of fields records lies in the key order of its partitions");
        }
    }
    for (key, (offset, archive)) in &fields_at {
        let base = chains[key].base;
        assert!(base.archive != *archive || base.offset < *offset, "a fields record lies before its own base");
    }
    // every object reads back whole, from records alone after a start
    let (client, pool) = utils::start_with_conf::<Media>(conf.clone()).await?;
    assert_reads(&client, &model, "with fields records beside their rows").await?;
    // and a row changed since writes its fields record anew beside its new whole record
    put_all(&client, &mut model, [("big/000".to_string(), INLINE, 999)]).await?;
    stop(pool).await?;
    cycle(&conf).await?;
    let chains = chains_on_disk(temp_dir.path(), 1);
    let changed = &chains[&key_of("big/000")];
    assert!(changed.fields.is_some_and(|fields| fields.archive == changed.base.archive), "{changed:?}");
    let (client, pool) = utils::start_with_conf::<Media>(conf).await?;
    assert_reads(&client, &model, "after a row was rewritten").await?;
    stop(pool).await?;
    Ok(())
}

/// Every executor's canonical cut of some tablets of the object table: the rows and the digest each
/// read
///
/// # Arguments
///
/// * `pool` - The node
/// * `tablets` - The tablets
fn cuts_of(pool: &ShoalPool<Media>, tablets: &BTreeSet<u16>) -> Result<Vec<(u64, u64)>, TestError> {
    let answers = pool.replication_verb(shoal::server::replication::ReplicationVerb::Cut {
        table: TableId::of(object_table()),
        tablets: tablets.iter().copied().collect(),
    })?;
    let mut cuts = Vec::new();
    for answer in answers {
        let answer = answer.expect("a shard takes and reads its cut");
        assert_eq!(answer["integrity"], serde_json::json!("Verified"), "{answer}");
        cuts.push((answer["rows"].as_u64().unwrap_or(0), answer["digest"].as_u64().unwrap_or(0)));
    }
    Ok(cuts)
}

/// Records written before fields records - held here as a build before them wrote them - gain one as
/// an archive pass moves them, and a canonical cut of their tablets reads the same rows and digest
/// with the fields records beside them as without (F155)
#[tokio::test(flavor = "multi_thread")]
async fn a_pass_gives_old_records_fields_records_and_a_cut_reads_as_it_did() -> Result<(), TestError> {
    let _one = ONE_AT_A_TIME.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
    let temp_dir = utils::test_dir();
    let conf = conf(&temp_dir, 1);
    let mut model = BTreeMap::new();
    // the objects kept, and fillers in tablets none of them is in, which are rewritten so the
    // archive they share is mostly dead and a pass moves what lives in it
    let kept: Vec<String> = (0..12).map(|at| format!("kept/{at:03}")).collect();
    let tablets: BTreeSet<u16> = kept.iter().map(|path| shoal::shared::placement::tablet_of(key_of(path)) as u16).collect();
    let fillers: Vec<String> = (0..400)
        .map(|at| format!("filler/{at:04}"))
        .filter(|path| !tablets.contains(&(shoal::shared::placement::tablet_of(key_of(path)) as u16)))
        .take(80)
        .collect();
    // written as a build before fields records writes them
    shoal::server::faults::hold_fields_records(true);
    let (client, pool) = utils::start_with_conf::<Media>(conf.clone()).await?;
    put_all(&client, &mut model, kept.iter().enumerate().map(|(at, path)| (path.clone(), INLINE, at as u64))).await?;
    put_all(&client, &mut model, fillers.iter().enumerate().map(|(at, path)| (path.clone(), INLINE, 500 + at as u64))).await?;
    stop(pool).await?;
    cycle(&conf).await?;
    let before = chains_on_disk(temp_dir.path(), 1);
    assert!(kept.iter().all(|path| before[&key_of(path)].fields.is_none()), "a held merge wrote a fields record");
    let (_client, pool) = utils::start_with_conf::<Media>(conf.clone()).await?;
    let cut_before = cuts_of(&pool, &tablets)?;
    stop(pool).await?;
    // fields records let be, and every filler rewritten, which leaves the old archive mostly dead
    shoal::server::faults::hold_fields_records(false);
    let (client, pool) = utils::start_with_conf::<Media>(conf.clone()).await?;
    put_all(&client, &mut model, fillers.iter().enumerate().map(|(at, path)| (path.clone(), INLINE, 900 + at as u64))).await?;
    stop(pool).await?;
    // a pass moves the kept records, each gaining its fields record as it moves
    let mut moved = None;
    for _ in 0..6 {
        cycle(&conf).await?;
        let now = chains_on_disk(temp_dir.path(), 1);
        if kept.iter().all(|path| now[&key_of(path)].base.archive != before[&key_of(path)].base.archive) {
            moved = Some(now);
            break;
        }
    }
    let moved = moved.expect("no pass moved the kept records");
    for path in &kept {
        let chain = &moved[&key_of(path)];
        let fields = chain.fields.expect("a moved record gains its fields record");
        assert!(fields.size * 2 <= chain.base.size, "{chain:?}");
        assert_eq!(chain.base.size, before[&key_of(path)].base.size, "the whole record moved as it lay");
    }
    // a cut of their tablets reads what it read without them, and every object reads back
    let (client, pool) = utils::start_with_conf::<Media>(conf).await?;
    assert_eq!(cuts_of(&pool, &tablets)?, cut_before, "a fields record changed what a cut reads");
    assert!(cut_before.iter().map(|(rows, _)| rows).sum::<u64>() >= kept.len() as u64);
    assert_reads(&client, &model, "after the pass").await?;
    stop(pool).await?;
    Ok(())
}

/// A rehome to fewer executors carries every fields record with its whole record, and every object
/// reads back from the executor it moved to (F155)
#[tokio::test(flavor = "multi_thread")]
async fn a_rehome_carries_fields_records() -> Result<(), TestError> {
    let _one = ONE_AT_A_TIME.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
    let temp_dir = utils::test_dir();
    let mut model = BTreeMap::new();
    // objects enough to land on every executor of four, merged with their fields records at four
    let (client, pool) = utils::start_with_conf::<Media>(conf(&temp_dir, 4)).await?;
    put_all(&client, &mut model, (0..48).map(|at| (format!("moved/{at:03}"), INLINE, at))).await?;
    stop(pool).await?;
    cycle(&conf(&temp_dir, 4)).await?;
    let before = chains_on_disk(temp_dir.path(), 4);
    assert!(before.values().all(|chain| chain.fields.is_some()), "every row has its fields record");
    // a start at two rehomes the vanished executors' records
    let (client, pool) = utils::start_with_conf::<Media>(conf(&temp_dir, 2)).await?;
    assert!(pool.rehome().is_some(), "the start at two executors ran no rehome");
    assert_reads(&client, &model, "after a rehome").await?;
    stop(pool).await?;
    // every row kept its fields record, the same size, moved with it
    let after = chains_on_disk(temp_dir.path(), 2);
    assert_eq!(after.len(), before.len());
    for (key, chain) in &after {
        let was = &before[key];
        let fields = chain.fields.expect("a rehome carries the fields record");
        assert_eq!(Some(fields.size), was.fields.map(|fields| fields.size), "{chain:?}");
        assert_eq!(chain.base.size, was.base.size);
        assert!(chain.is_single(), "the fields record landed among a fold's records: {chain:?}");
    }
    Ok(())
}

/// What a listed entry says of its object, every field a listing or the reclaimer reads
///
/// # Arguments
///
/// * `entry` - The entry
fn said(entry: &shoal::server::shard::walk::ListedEntry) -> (String, u128, u64, u64, u64, bool, String) {
    (
        entry.path().to_string(),
        entry.object(),
        entry.size(),
        entry.content_version(),
        entry.modified_ms(),
        entry.is_inline(),
        format!("{:?}", entry.state()),
    )
}

/// A walk of fields alone hands out every entry a walk of whole records does, each saying what it
/// says, from far fewer archived bytes, and its page never hands its rows out as rows to commit
/// (F155)
#[tokio::test(flavor = "multi_thread")]
async fn a_fields_walk_reads_less_and_hands_out_every_entry() -> Result<(), TestError> {
    use shoal::server::shard::walk::WalkAsk;
    let _one = ONE_AT_A_TIME.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
    let temp_dir = utils::test_dir();
    let conf = conf(&temp_dir, 1);
    let mut model = BTreeMap::new();
    let (client, pool) = utils::start_with_conf::<Media>(conf.clone()).await?;
    put_all(&client, &mut model, (0..40).map(|at| (format!("big/{at:03}"), INLINE, at))).await?;
    put_all(&client, &mut model, (0..40).map(|at| (format!("small/{at:03}"), 100, 100 + at))).await?;
    stop(pool).await?;
    cycle(&conf).await?;
    // after a start every row is archived, none resident
    let (_client, pool) = utils::start_with_conf::<Media>(conf).await?;
    let table = TableId::of(object_table());
    let tablets: BTreeSet<u16> = model.keys().map(|path| shoal::shared::placement::tablet_of(key_of(path)) as u16).collect();
    let (mut whole_bytes, mut fields_bytes, mut entries) = (0u64, 0u64, 0usize);
    for tablet in tablets {
        let whole = pool.walk(WalkAsk::tablet(table, tablet).as_scan())?.expect("a page of whole records");
        let fields = pool.walk(WalkAsk::tablet(table, tablet).as_scan().fields_only())?.expect("a page of fields alone");
        // the same entries, each saying the same of its object
        let listed = |page: &shoal::server::shard::walk::WalkPage| -> Result<Vec<_>, TestError> {
            Ok(page
                .object_fields::<Media>()?
                .iter()
                .flat_map(|row| row.entries.iter().map(said).collect::<Vec<_>>())
                .collect())
        };
        let listed_fields = listed(&fields)?;
        assert_eq!(listed(&whole)?, listed_fields, "tablet {tablet}");
        entries += listed_fields.len();
        whole_bytes += whole.from_archives;
        fields_bytes += fields.from_archives;
        assert!(fields.ask.fields && !whole.ask.fields);
        // and a fields page's rows are never rows a commit may take
        assert!(fields.objects::<Media>().is_err(), "a page of fields alone handed out rows to commit");
        assert!(whole.objects::<Media>().is_ok());
    }
    assert_eq!(entries, model.len(), "every entry was listed");
    assert!(
        fields_bytes * 10 < whole_bytes,
        "a walk of fields alone read {fields_bytes} archived bytes against {whole_bytes} whole"
    );
    stop(pool).await?;
    Ok(())
}

/// The bytes this process has read from its devices, by its kernel's own count
fn device_read_bytes() -> u64 {
    // a direct read is counted where the block layer issues it, which is every read of an archive
    std::fs::read_to_string("/proc/self/io")
        .ok()
        .and_then(|io| {
            io.lines()
                .find_map(|line| line.strip_prefix("read_bytes: ").and_then(|bytes| bytes.trim().parse().ok()))
        })
        .unwrap_or(0)
}

/// What a listing of a bucket reads an entry, by walking every tablet of its object table for fields
/// alone and whole, at three inline sizes: the archived bytes each walk read, the device's bytes, and
/// its reads, each an entry (F155). A measurement, not a check: run it on a quiet host with its storage
/// on a filesystem that reads directly, which btrfs does not, so the device's bytes are the reads'. Its
/// shard is placed by `utils::place_timing`, off every core another process pins and off the taskset's,
/// which places only the client ([item 472](../../docs/src/appendix/resolved/timings-placed-off-pinned-cores.md))
///
/// `SHOAL_FIELDS_DIR=/optane/f155 taskset -c 12-14 cargo test --release -p shoal --test fields_records -- --ignored --nocapture what_a_listing_reads_an_entry`
#[tokio::test(flavor = "multi_thread")]
#[ignore = "a measurement of what a listing reads, printed rather than judged"]
async fn what_a_listing_reads_an_entry() -> Result<(), TestError> {
    use shoal::server::shard::walk::WalkAsk;
    use shoal::shared::pools::{PoolSpec, Redundancy};
    let _one = ONE_AT_A_TIME.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
    println!("| Inline | Entries | Whole, archived bytes an entry | Whole, device bytes an entry | Whole, reads | Fields, archived bytes an entry | Fields, device bytes an entry | Fields, reads | Device bytes, whole over fields |");
    println!("| ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |");
    for (size, objects) in [(1usize << 10, 4096u64), (16 << 10, 4096), (64 << 10, 1024)] {
        // under the directory named, or cargo's own
        let temp_dir = match std::env::var("SHOAL_FIELDS_DIR") {
            Ok(dir) => {
                std::fs::create_dir_all(&dir)?;
                TempDir::new_in(dir)?
            }
            Err(_) => utils::test_dir(),
        };
        // one executor, Posters held inline to the size measured
        let mut conf = utils::build_config(&temp_dir);
        conf.resources.cores = Some(1);
        let pool = PoolSpec::new("ssd", Redundancy::Replicas(1)).inline(64 << 10);
        conf.storage = conf.storage.clone().pool("local", pool).bind("Posters", "local");
        // on a core nothing else pins, said where (item 472)
        utils::place_timing(&mut conf);
        let mut model = BTreeMap::new();
        let (client, pool) = utils::start_with_conf::<Media>(conf.clone()).await?;
        utils::report_placement(pool.shard_cpus());
        put_all(&client, &mut model, (0..objects).map(|at| (format!("listed/{at:06}"), size, at))).await?;
        stop(pool).await?;
        cycle(&conf).await?;
        // every row archived after a start, the walks asked as a listing's scan pages are
        let (_client, pool) = utils::start_with_conf::<Media>(conf).await?;
        utils::report_placement(pool.shard_cpus());
        let table = TableId::of(object_table());
        // fields first, so nothing the whole walk read is where the fields walk finds it
        let mut sides = Vec::new();
        for fields in [true, false] {
            let (mut archived, mut reads, mut entries) = (0u64, 0u64, 0u64);
            let before = device_read_bytes();
            for tablet in 0..shoal::shared::placement::TABLET_COUNT as u16 {
                let ask = WalkAsk::tablet(table, tablet).as_scan();
                let ask = if fields { ask.fields_only() } else { ask };
                let page = pool.walk(ask)?.expect("a page of a tablet");
                archived += page.from_archives;
                reads += page.reads;
                entries += page.object_fields::<Media>()?.iter().map(|row| row.entries.len() as u64).sum::<u64>();
            }
            let device = device_read_bytes().saturating_sub(before);
            assert_eq!(entries, objects, "every entry walked");
            sides.push((archived / entries, device / entries, reads));
        }
        stop(pool).await?;
        let (fields, whole) = (sides[0], sides[1]);
        println!(
            "| {} KiB | {objects} | {} | {} | {} | {} | {} | {} | {:.1} |",
            size >> 10,
            whole.0,
            whole.1,
            whole.2,
            fields.0,
            fields.1,
            fields.2,
            whole.1 as f64 / fields.1.max(1) as f64
        );
    }
    Ok(())
}
