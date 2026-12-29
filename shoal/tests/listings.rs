//! A bucket's listing, end to end through a node (M26: [F158](../../docs/src/features/bucket-listing-on-the-shard.md),
//! [F159](../../docs/src/features/client-listing.md))
//!
//! W9's acceptance rows that a standalone node can show: every live object listed once, colliding
//! paths each, never an object's bytes, the bucket's `scan` grant, and a generated table still
//! refused by name ([W9](../../docs/src/future-work/scans/bucket-listing.md#acceptance-tests)). The
//! cluster's rows, `Quorum`'s promise among them, are the cluster fixture's.

// a database struct and a bucket's marker are named as types and never built
#![allow(dead_code)]

use std::collections::{BTreeMap, BTreeSet};
use std::sync::{Mutex, MutexGuard, PoisonError};
use std::time::{Duration, Instant};

use rkyv::util::AlignedVec;
use shoal::client::{Errors, LatencyLevel, ListedObject, Shoal};
use shoal::server::conf::{Auth, Conf};
use shoal::server::faults;
use shoal::server::ShoalPool;
use shoal::shared::auth::Credentials;
use shoal::shared::grants::Privileges;
use shoal::shared::identity::{BucketId, TableId};
use shoal::shared::listing::listing_fingerprint;
use shoal::shared::objects::{path_key, Attributes, BucketRows};
use shoal::shared::protocol::error::ErrorCode;
use shoal::shared::protocol::scan::{
    ListingPage, PageExpect, PageKeys, ScanAnswer, ScanBody, ScanEnded, ScanPage, ScanTarget, TabletSet, SCAN_MAX_ANSWER_BYTES,
};
use shoal::shared::protocol::stats::ScanFigures;
use shoal::shared::traits::QuerySupport;
use tempfile::TempDir;
use uuid::Uuid;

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
    #[derive(
        Debug, Archive, Serialize, Deserialize, Clone, ShoalUnsortedTable, PartialEq, DeepSizeOf,
    )]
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

use media::{Media, MediaClient, Movie, MovieGet, Posters, PostersObjectMetaGet, PostersObjectMetaScan};

/// The lock every test takes a turn by: some arm process-wide faults
static SERIAL: Mutex<()> = Mutex::new(());

/// Take a turn
fn turn() -> MutexGuard<'static, ()> {
    SERIAL.lock().unwrap_or_else(PoisonError::into_inner)
}

/// Bytes that differ at every offset, so a byte of one object found anywhere shows
///
/// # Arguments
///
/// * `len` - How many
/// * `seed` - What makes them this object's
fn bytes(len: usize, seed: u64) -> Vec<u8> {
    (0..len)
        .map(|at| (at as u64).wrapping_mul(31).wrapping_add(seed.wrapping_mul(7)) as u8 ^ 0x5a)
        .collect()
}

/// A node of the media schema at a configuration, and a client of it
///
/// # Arguments
///
/// * `conf` - The node's configuration
async fn start(conf: Conf) -> Result<(ShoalPool<Media>, Shoal<MediaClient>, String), TestError> {
    let mut pool = ShoalPool::<Media>::start(conf)?;
    let addr = pool.ready(utils::READY_TIMEOUT)?.to_string();
    let client = Shoal::<MediaClient>::new(&addr).await?;
    Ok((pool, client, addr))
}

/// A configuration of the media schema over a directory, Posters bound to a local pool held inline
///
/// # Arguments
///
/// * `dir` - The node's storage
fn conf_of(dir: &TempDir) -> Conf {
    utils::bind_buckets(utils::build_config(dir), &["Posters"])
}

/// Stop a node and let its port go, its rows archived by the next start's merge
///
/// # Arguments
///
/// * `pool` - The node
async fn stop(pool: ShoalPool<Media>) -> Result<(), TestError> {
    pool.exit()?;
    tokio::time::sleep(Duration::from_secs(1)).await;
    Ok(())
}

/// Every object of a listing, read to its end through the client
///
/// # Arguments
///
/// * `client` - The client
async fn list_all(client: &Shoal<MediaClient>) -> Result<Vec<ListedObject>, Errors> {
    let mut listing = client.bucket::<Posters>().list().start().await?;
    let mut got = Vec::new();
    while let Some(object) = listing.next().await {
        got.push(object?);
    }
    Ok(got)
}

/// Every path a listing handed out, failing if any was handed out twice
///
/// # Arguments
///
/// * `listed` - The listing's objects
fn paths_once(listed: &[ListedObject]) -> BTreeSet<String> {
    let mut paths = BTreeSet::new();
    for object in listed {
        assert!(paths.insert(object.path.clone()), "{} was listed twice", object.path);
    }
    paths
}

/// The `ObjectMeta` table Posters' objects are listed from
fn objects_table() -> TableId {
    TableId::of(MediaClient::object_queries(Posters::id()).expect("Posters is declared").object_table())
}

/// A listing's page of Posters over some tablets, at its defaults
///
/// # Arguments
///
/// * `tablets` - The tablets it may read
fn listing_page(tablets: TabletSet) -> ScanPage {
    ScanPage {
        page: Uuid::now_v7(),
        scan: Uuid::now_v7(),
        target: Posters::id().0,
        fingerprint: listing_fingerprint(MediaClient::table_fingerprint_of(objects_table()).expect("its fingerprint")),
        layout: 0,
        kind: ScanTarget::Listing,
        level: None,
        latency: None,
        body: ScanBody::Rows,
        tablet_bits: 12,
        groups: false,
        rows: 0,
        answer_bytes: 0,
        work: 0,
        deadline_ms: 0,
        tablets,
        cursors: Vec::new(),
        floors: Vec::new(),
        terms: Vec::new(),
        spec: Vec::new().into(),
    }
}

/// What a listing's answer says of its body, for a client's reader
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

/// List Posters through raw pages, each executor's tablets a page, every body kept
///
/// A page is read by the executor hosting its lowest tablet and refuses the rest as another
/// executor's, which the next page asks; every page here is expected to read its tablets to their end.
///
/// # Arguments
///
/// * `client` - The client its pages go through
async fn list_raw(client: &Shoal<MediaClient>) -> Result<(Vec<ListedObject>, Vec<AlignedVec>), TestError> {
    // the route key Posters' rows are placed by, which every entry is held to its row by (item 431)
    let route_key = MediaClient::object_queries(Posters::id()).expect("Posters is declared").router();
    let mut left = TabletSet::all();
    let (mut listed, mut bodies) = (Vec::new(), Vec::new());
    while !left.is_empty() {
        let asked = listing_page(left.clone());
        let (answer, body) = client.ask_scan_page(&asked).await?;
        assert_eq!(answer.ended, ScanEnded::Tablets, "a page of a few objects reads its tablets to their end");
        // held to what the page asked, as a client's reader holds it
        let expect = PageExpect {
            keys: PageKeys::of(&asked, &answer),
            ..expect_of(&answer)
        };
        let page = ListingPage::read(body.clone(), &expect, route_key).expect("a listing's page a client reads");
        listed.extend(page.into_entries().expect("its entries"));
        bodies.push(body);
        // what another executor hosts is asked next
        let refused: TabletSet = answer
            .refusals
            .iter()
            .filter(|refusal| refusal.code == ErrorCode::HostedElsewhere)
            .map(|refusal| refusal.tablet)
            .collect();
        assert!(refused.len() < left.len(), "a page read none of its tablets");
        left = refused;
    }
    Ok((listed, bodies))
}

/// A node's scan figures, its shards' summed
///
/// # Arguments
///
/// * `pool` - The node
fn figures(pool: &ShoalPool<Media>) -> ScanFigures {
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

/// Whether a run of bytes of one object lies anywhere in a body
///
/// # Arguments
///
/// * `body` - The body
/// * `run` - The bytes
fn holds(body: &[u8], run: &[u8]) -> bool {
    body.windows(run.len()).any(|window| window == run)
}

/// A page of kind 2 naming a bucket is answered in entries of its live objects alone, a deleted
/// object's entry read and never listed, and its node counts it as a listing
/// ([F158](../../docs/src/features/bucket-listing-on-the-shard.md))
#[tokio::test(flavor = "multi_thread")]
async fn a_listing_page_is_answered_in_entries_of_live_objects() -> Result<(), TestError> {
    let _turn = turn();
    let temp_dir = utils::test_dir();
    let (pool, client, _) = start(conf_of(&temp_dir)).await?;
    let posters = client.bucket::<Posters>();
    let typed = Attributes {
        content_type: "image/png".to_owned(),
        ..Attributes::default()
    };
    for at in 0..3u64 {
        let options = shoal::client::PutOptions::default().attributes(typed.clone());
        posters.put_with(&format!("raw/{at}"), &bytes(500, at), &options).await?;
    }
    assert!(posters.delete("raw/1").await?);
    let before = figures(&pool).client;
    let (listed, _) = list_raw(&client).await?;
    let paths = paths_once(&listed);
    assert_eq!(paths, BTreeSet::from(["raw/0".to_owned(), "raw/2".to_owned()]));
    // each entry is its object's stat, its ETag the stat's
    for object in &listed {
        let stat = posters.stat(&object.path).await?;
        assert_eq!((object.object, object.content_version, object.size), (stat.object, stat.content_version, 500));
        assert_eq!((object.created_ms, object.modified_ms), (stat.created_ms, stat.modified_ms));
        assert_eq!(object.content_type, "image/png");
        assert_eq!(object.etag(), stat.etag());
    }
    // counted as listings beside the node's other scans, an entry each
    let after = figures(&pool).client;
    assert!(after.listings > before.listings, "no listing was counted");
    assert_eq!(after.entries_listed - before.entries_listed, 2);
    drop(client);
    stop(pool).await
}

/// Every live object of a bucket is listed once, across every tablet: a replaced object as its new
/// one, a deleted one not at all, resident and again once every row is archived
///
/// W9's `a_listing_lists_every_live_object_once` ([F159](../../docs/src/features/client-listing.md)).
#[tokio::test(flavor = "multi_thread")]
async fn a_listing_lists_every_live_object_once() -> Result<(), TestError> {
    let _turn = turn();
    let temp_dir = utils::test_dir();
    let (pool, client, _) = start(conf_of(&temp_dir)).await?;
    let posters = client.bucket::<Posters>();
    // what the bucket holds, by path: each object's id and size
    let mut model = BTreeMap::new();
    for at in 0..400u64 {
        let path = format!("{:02x}/poster-{at}", at % 37);
        let put = posters.put(&path, &bytes(64 + at as usize, at)).await?;
        model.insert(path, (put.object, put.size));
    }
    // some replaced, some deleted
    for at in (0..400u64).step_by(9) {
        let path = format!("{:02x}/poster-{at}", at % 37);
        let put = posters.put(&path, &bytes(32, at + 1_000)).await?;
        model.insert(path, (put.object, put.size));
    }
    for at in (3..400u64).step_by(11) {
        let path = format!("{:02x}/poster-{at}", at % 37);
        assert!(posters.delete(&path).await?);
        model.remove(&path);
    }
    // resident, then after a restart that archives every row
    let check = |listed: Vec<ListedObject>, when: &str| {
        let paths = paths_once(&listed);
        assert_eq!(paths.len(), model.len(), "every live object, {when}");
        for object in &listed {
            let (id, size) = model.get(&object.path).unwrap_or_else(|| panic!("{} is not live, {when}", object.path));
            assert_eq!((object.object, object.size), (*id, *size), "{}, {when}", object.path);
        }
    };
    check(list_all(&client).await?, "resident");
    drop(client);
    stop(pool).await?;
    let (pool, client, _) = start(conf_of(&temp_dir)).await?;
    check(list_all(&client).await?, "archived");
    drop(client);
    stop(pool).await
}

/// Entries of inline objects carry no bytes: no run of any object's bytes is in any listing's body,
/// resident or archived, and a listing's entries hold its fields alone
///
/// W9's `a_listing_never_carries_an_objects_bytes` ([F158](../../docs/src/features/bucket-listing-on-the-shard.md)).
#[tokio::test(flavor = "multi_thread")]
async fn a_listing_never_carries_an_objects_bytes() -> Result<(), TestError> {
    let _turn = turn();
    let temp_dir = utils::test_dir();
    let (pool, client, _) = start(conf_of(&temp_dir)).await?;
    let posters = client.bucket::<Posters>();
    let mut held = Vec::new();
    for at in 0..40u64 {
        let object = bytes(8 << 10, at);
        posters.put(&format!("inline/{at}"), &object).await?;
        held.push(object);
    }
    // a run of every object's bytes, from inside it, which an entry's fields could not hold by chance
    let runs: Vec<&[u8]> = held.iter().map(|object| &object[1_000..1_064]).collect();
    let judge = |bodies: &[AlignedVec], listed: &[ListedObject], when: &str| {
        assert_eq!(paths_once(listed).len(), held.len(), "every object, {when}");
        for body in bodies {
            for run in &runs {
                assert!(!holds(body, run), "a listing's body carried an object's bytes, {when}");
            }
        }
    };
    let (listed, bodies) = list_raw(&client).await?;
    judge(&bodies, &listed, "resident");
    drop(client);
    stop(pool).await?;
    let (pool, client, _) = start(conf_of(&temp_dir)).await?;
    let (listed, bodies) = list_raw(&client).await?;
    judge(&bodies, &listed, "archived");
    // every object got, so a row a get read is held as its archive's bytes (O190)
    for at in 0..40u64 {
        assert_eq!(client.bucket::<Posters>().get(&format!("inline/{at}")).await?.1, held[at as usize]);
    }
    let (listed, bodies) = list_raw(&client).await?;
    judge(&bodies, &listed, "read");
    drop(client);
    stop(pool).await
}

/// Restart a node until every row it holds is archived and none is resident
///
/// A start's merge leaves the rows it archived resident, so a second start, with nothing left to
/// merge, holds none of them in memory (reef's notes `archived-reads-need-eviction-in-tests` and
/// `rows-held-as-archive-bytes-in-tests`)
///
/// # Arguments
///
/// * `pool` - The node
/// * `client` - Its client, dropped before it stops
/// * `conf` - Its configuration
async fn restart_archived(
    pool: ShoalPool<Media>,
    client: Shoal<MediaClient>,
    conf: &Conf,
) -> Result<(ShoalPool<Media>, Shoal<MediaClient>), TestError> {
    // the first restart merges what the node logged, leaving its rows resident
    drop(client);
    stop(pool).await?;
    let (pool, client, _) = start(conf.clone()).await?;
    // and the second has nothing to merge, so its rows are only on disk
    drop(client);
    stop(pool).await?;
    let (pool, client, _) = start(conf.clone()).await?;
    Ok((pool, client))
}

/// A listing of rows each read since a restart hands its pages each row's fields alone, as it does
/// rows loaded in memory, never the inline bytes a get left resident with it
///
/// O190: a get leaves the row it read resident as its archive's bytes, which a page of fields alone
/// shared whole before, so every entry walked the object's bytes against its page's work and draw.
#[tokio::test(flavor = "multi_thread")]
async fn a_recently_read_row_is_listed_as_its_fields() -> Result<(), TestError> {
    let _turn = turn();
    let temp_dir = utils::test_dir();
    let conf = conf_of(&temp_dir);
    let (pool, client, _) = start(conf.clone()).await?;
    let mut held = Vec::new();
    for at in 0..40u64 {
        let object = bytes(8 << 10, at);
        client.bucket::<Posters>().put(&format!("read/{at}"), &object).await?;
        held.push(object);
    }
    // every row on disk alone: a listing reads each from its archive and none from memory
    let (pool, client) = restart_archived(pool, client, &conf).await?;
    let before = figures(&pool);
    assert_eq!(list_all(&client).await?.len(), held.len(), "every object, archived");
    let after = figures(&pool);
    assert_eq!(after.scan.resident - before.scan.resident, 0, "no row was resident after the restarts");
    assert_eq!(after.scan.archived - before.scan.archived, held.len() as u64, "every row read from its archive");
    // every object got, so each row is resident again as its archive's bytes
    for (at, object) in held.iter().enumerate() {
        assert_eq!(&client.bucket::<Posters>().get(&format!("read/{at}")).await?.1, object);
    }
    // a listing now reads every row from memory, each as its fields alone
    let before = figures(&pool);
    let listed = list_all(&client).await?;
    let after = figures(&pool);
    assert_eq!(listed.len(), held.len(), "every object, read");
    let entries = listed.len() as u64;
    assert_eq!(after.scan.resident - before.scan.resident, entries, "every row a get read is resident");
    assert_eq!(after.scan.archived - before.scan.archived, 0, "no row read from its archive");
    let handed = (after.scan.bytes - before.scan.bytes) / entries;
    assert!(
        handed < 1 << 10,
        "a recently read row was handed to its page with its inline bytes: {handed} bytes an entry"
    );
    drop(client);
    stop(pool).await
}

/// Two paths whose keys collide, found by `shoal-proto`'s `find_two_colliding_paths`
const COLLIDING: [&str; 2] = ["collide/22d356801e60df65", "collide/5345c5fb411b3ed4"];

/// Two paths of one row are both listed, and a deleted one of them is not
///
/// W9's `colliding_paths_are_each_listed`. The two paths' keys truly collide, found by a search of about
/// 2^32 paths (`find_two_colliding_paths`), so no fault is armed and the client holds each entry to its
/// row as it holds any (item 431).
#[tokio::test(flavor = "multi_thread")]
async fn colliding_paths_are_each_listed() -> Result<(), TestError> {
    let _turn = turn();
    // the two paths are one row's
    assert_eq!(path_key(COLLIDING[0]), path_key(COLLIDING[1]), "the colliding paths no longer collide");
    let temp_dir = utils::test_dir();
    let (pool, client, _) = start(conf_of(&temp_dir)).await?;
    let posters = client.bucket::<Posters>();
    for path in [COLLIDING[0], COLLIDING[1], "apart"] {
        posters.put(path, &bytes(100, 1)).await?;
    }
    // both entries of the one row are listed, each once
    let listed = list_all(&client).await?;
    let want = BTreeSet::from(["apart", COLLIDING[0], COLLIDING[1]].map(str::to_owned));
    assert_eq!(paths_once(&listed), want);
    // and once one is deleted, only the other
    assert!(posters.delete(COLLIDING[1]).await?);
    let listed = list_all(&client).await?;
    let want = BTreeSet::from(["apart", COLLIDING[0]].map(str::to_owned));
    assert_eq!(paths_once(&listed), want);
    drop(client);
    stop(pool).await
}

/// A listing whose node hands out an entry under a row its path does not key is refused whole, the entry
/// never handed out
///
/// Item 431's reproduction ([resolved](../../docs/src/appendix/resolved/scanned-keys-held-to-their-page.md)).
/// The node stands in for one broken or hostile: its object layer is told to key every path under a prefix
/// by a key no path hashes to (`faults::force_path_key`), so its listing names `invented/x` under a row
/// `invented/x`'s path never routes to.
#[tokio::test(flavor = "multi_thread")]
async fn an_entry_under_a_row_its_path_does_not_key_is_refused() -> Result<(), TestError> {
    let _turn = turn();
    let temp_dir = utils::test_dir();
    let (pool, client, _) = start(conf_of(&temp_dir)).await?;
    // the node keys the path wrongly, as a broken node would list it
    faults::force_path_key("invented/", 0x1431_1431);
    let posters = client.bucket::<Posters>();
    posters.put("invented/x", &bytes(100, 1)).await?;
    posters.put("apart", &bytes(100, 2)).await?;
    let listed = list_all(&client).await;
    faults::clear_path_keys();
    match listed {
        Err(error) => {
            let said = format!("{error:?}");
            assert!(said.contains("path is not its row's"), "{said}");
        }
        other => panic!(
            "a listing handed out an entry under a row its path does not key: {:?}",
            other.map(|listed| listed.into_iter().map(|object| object.path).collect::<Vec<_>>())
        ),
    }
    drop(client);
    stop(pool).await
}

/// A principal with `read` on the bucket and not `scan` is refused a listing by name; `scan` lists,
/// and so does `all`; and a principal holding `scan` on another bucket's table lists nothing
///
/// W9's `a_listing_needs_the_buckets_scan_grant` ([F158](../../docs/src/features/bucket-listing-on-the-shard.md)).
#[tokio::test(flavor = "multi_thread")]
async fn a_listing_needs_the_buckets_scan_grant() -> Result<(), TestError> {
    let _turn = turn();
    let temp_dir = utils::test_dir();
    let password = "correct horse battery staple";
    let auth = Auth::default()
        .required(true)
        .user("reader", password)
        .user("lister", password)
        .user("owner", password)
        .user("movies", password)
        .grant_bucket("reader", "Posters", Privileges::READ)
        .grant_bucket("lister", "Posters", Privileges::SCAN)
        .grant_bucket("owner", "Posters", Privileges::ALL)
        .grant("movies", "Movie", Privileges::ALL);
    let (pool, _, addr) = {
        let conf = conf_of(&temp_dir).auth(auth);
        let mut pool = ShoalPool::<Media>::start(conf)?;
        let addr = pool.ready(utils::READY_TIMEOUT)?.to_string();
        (pool, (), addr)
    };
    let connect = |user: &'static str| {
        let addr = addr.clone();
        async move { Shoal::<MediaClient>::with_credentials(&addr, Credentials::scram(user, password)).await }
    };
    let owner = connect("owner").await?;
    for at in 0..20u64 {
        owner.bucket::<Posters>().put(&format!("granted/{at}"), &bytes(100, at)).await?;
    }
    // a reader gets an object by its path, and is refused a listing of the same bucket by name
    let reader = connect("reader").await?;
    assert_eq!(reader.bucket::<Posters>().get("granted/7").await?.1, bytes(100, 7));
    for user in ["reader", "movies"] {
        let client = connect(user).await?;
        match list_all(&client).await {
            Err(Errors::Server { code, msg, .. }) => {
                assert_eq!(code, ErrorCode::Unauthorized, "{msg}");
                assert!(msg.contains("list") && msg.contains("Posters"), "{msg}");
            }
            other => panic!("{user}'s listing was not refused: {:?}", other.map(|listed| listed.len())),
        }
    }
    // `scan` lists, and so does `all`
    for user in ["lister", "owner"] {
        let client = connect(user).await?;
        assert_eq!(paths_once(&list_all(&client).await?).len(), 20, "{user} could not list");
    }
    // and a listing's grant reaches nothing else: the lister reads no object by its path
    let lister = connect("lister").await?;
    assert!(lister.bucket::<Posters>().get("granted/7").await.is_err());
    drop(pool);
    Ok(())
}

/// An object's operation and a bucket's listing at Critical need `critical` on the bucket, which `all` never implies:
/// without it each is refused `Unauthorized` by name, naming `critical`; with it each is answered; and at Standard or
/// Bulk each needs nothing past what it did ([F173](../../docs/src/features/latency-levels-on-the-wire.md)), ~~a
/// listing at Standard included~~, which needs `standard` or `critical` since Resolved #537
/// (`a_standard_listing_needs_its_grant`)
#[tokio::test(flavor = "multi_thread")]
async fn a_critical_object_or_listing_needs_its_grant() -> Result<(), TestError> {
    let _turn = turn();
    let temp_dir = utils::test_dir();
    let password = "correct horse battery staple";
    let auth = Auth::default()
        .required(true)
        .user("owner", password)
        .user("pager", password)
        .grant_bucket("owner", "Posters", Privileges::ALL)
        .grant_bucket("pager", "Posters", Privileges::ALL.union(Privileges::CRITICAL));
    let conf = conf_of(&temp_dir).auth(auth);
    let mut pool = ShoalPool::<Media>::start(conf)?;
    let addr = pool.ready(utils::READY_TIMEOUT)?.to_string();
    let connect = |user: &'static str| {
        let addr = addr.clone();
        async move { Shoal::<MediaClient>::with_credentials(&addr, Credentials::scram(user, password)).await }
    };
    let owner = connect("owner").await?;
    for at in 0..5u64 {
        owner.bucket::<Posters>().put(&format!("paged/{at}"), &bytes(100, at)).await?;
    }
    // the owner's get at Critical is refused by name, and its put at Critical writes nothing
    let critical = owner.bucket::<Posters>().latency(LatencyLevel::Critical);
    match critical.get("paged/1").await {
        Err(Errors::Server { code, msg, .. }) => {
            assert_eq!(code, ErrorCode::Unauthorized, "{msg}");
            assert!(msg.contains("read bucket Posters at critical"), "{msg}");
        }
        other => panic!("a get at critical was answered without the grant: {:?}", other.map(|(info, _)| info)),
    }
    assert!(critical.put("paged/new", &bytes(100, 9)).await.is_err(), "a put at critical was answered");
    assert!(owner.bucket::<Posters>().get("paged/new").await.is_err(), "a refused put wrote its object");
    // and its listing at Critical
    let mut listing = owner.bucket::<Posters>().list().latency(LatencyLevel::Critical).start().await?;
    match listing.next().await {
        Some(Err(Errors::Server { code, msg, .. })) => {
            assert_eq!(code, ErrorCode::Unauthorized, "{msg}");
            assert!(msg.contains("list bucket Posters at critical"), "{msg}");
        }
        other => panic!("a listing at critical was not refused: {:?}", other.map(|object| object.map(|object| object.path))),
    }
    // and its listing through its handle at Critical, which lists at the handle's level as its every operation asks
    // ([Resolved #532](../../docs/src/appendix/resolved/m40-review-edges.md))
    let mut listing = critical.list().start().await?;
    match listing.next().await {
        Some(Err(Errors::Server { code, msg, .. })) => assert_eq!(code, ErrorCode::Unauthorized, "{msg}"),
        other => panic!(
            "a listing through a handle at critical was not refused: {:?}",
            other.map(|object| object.map(|object| object.path))
        ),
    }
    // at Standard and Bulk the owner gets as before, and lists at Bulk, since Standard on a listing takes a grant of
    // its own (Resolved #537)
    for level in [LatencyLevel::Standard, LatencyLevel::Bulk] {
        assert_eq!(owner.bucket::<Posters>().latency(level).get("paged/1").await?.1, bytes(100, 1));
    }
    for level in [LatencyLevel::Bulk] {
        let mut listing = owner.bucket::<Posters>().list().latency(level).start().await?;
        let mut got = Vec::new();
        while let Some(object) = listing.next().await {
            got.push(object?);
        }
        assert_eq!(paths_once(&got).len(), 5, "the owner could not list at {level}");
    }
    // the pager gets, puts and lists at Critical
    let pager = connect("pager").await?;
    let paged = pager.bucket::<Posters>().latency(LatencyLevel::Critical);
    assert_eq!(paged.get("paged/2").await?.1, bytes(100, 2));
    paged.put("paged/5", &bytes(100, 5)).await?;
    let mut listing = pager.bucket::<Posters>().list().latency(LatencyLevel::Critical).start().await?;
    let mut got = Vec::new();
    while let Some(object) = listing.next().await {
        got.push(object?);
    }
    assert_eq!(paths_once(&got).len(), 6, "the pager could not list at critical");
    drop(pool);
    Ok(())
}

/// A bucket's listing at Standard, above its kind's default of Bulk, needs `standard` or `critical` on the bucket beside
/// `scan`, which `all` never implies: without either it is refused `Unauthorized` by name, naming `standard`, through
/// its own level or its handle's, while the bucket's objects are read and written at Standard as before, which is
/// their default; unnamed or at Bulk it lists every object; and with `standard` or `critical` it lists at Standard
/// ([Resolved #537](../../docs/src/appendix/resolved/standard-scans-granted.md), Q67)
#[tokio::test(flavor = "multi_thread")]
async fn a_standard_listing_needs_its_grant() -> Result<(), TestError> {
    let _turn = turn();
    let temp_dir = utils::test_dir();
    let password = "correct horse battery staple";
    let auth = Auth::default()
        .required(true)
        .user("owner", password)
        .user("stander", password)
        .user("pager", password)
        .grant_bucket("owner", "Posters", Privileges::ALL)
        .grant_bucket("stander", "Posters", Privileges::ALL.union(Privileges::STANDARD))
        .grant_bucket("pager", "Posters", Privileges::ALL.union(Privileges::CRITICAL));
    let conf = conf_of(&temp_dir).auth(auth);
    let mut pool = ShoalPool::<Media>::start(conf)?;
    let addr = pool.ready(utils::READY_TIMEOUT)?.to_string();
    let connect = |user: &'static str| {
        let addr = addr.clone();
        async move { Shoal::<MediaClient>::with_credentials(&addr, Credentials::scram(user, password)).await }
    };
    let owner = connect("owner").await?;
    for at in 0..5u64 {
        owner.bucket::<Posters>().put(&format!("listed/{at}"), &bytes(100, at)).await?;
    }
    // the owner's listing at Standard is refused by name
    let mut listing = owner.bucket::<Posters>().list().latency(LatencyLevel::Standard).start().await?;
    match listing.next().await {
        Some(Err(Errors::Server { code, msg, .. })) => {
            assert_eq!(code, ErrorCode::Unauthorized, "{msg}");
            assert!(msg.contains("list bucket Posters at standard"), "{msg}");
        }
        other => panic!("a listing at standard was not refused: {:?}", other.map(|object| object.map(|object| object.path))),
    }
    // and through its handle at Standard, whose get and put are answered as ever, Standard being an object's default
    let standard = owner.bucket::<Posters>().latency(LatencyLevel::Standard);
    assert_eq!(standard.get("listed/1").await?.1, bytes(100, 1));
    standard.put("listed/5", &bytes(100, 5)).await?;
    let mut listing = standard.list().start().await?;
    match listing.next().await {
        Some(Err(Errors::Server { code, msg, .. })) => assert_eq!(code, ErrorCode::Unauthorized, "{msg}"),
        other => panic!(
            "a listing through a handle at standard was not refused: {:?}",
            other.map(|object| object.map(|object| object.path))
        ),
    }
    // unnamed and at Bulk the owner lists every object
    for level in [None, Some(LatencyLevel::Bulk)] {
        let mut builder = owner.bucket::<Posters>().list();
        if let Some(level) = level {
            builder = builder.latency(level);
        }
        let mut listing = builder.start().await?;
        let mut got = Vec::new();
        while let Some(object) = listing.next().await {
            got.push(object?);
        }
        assert_eq!(paths_once(&got).len(), 6, "the owner could not list at {level:?}");
    }
    // the stander, granted `standard`, and the pager, whose `critical` admits it too, list at Standard
    for user in ["stander", "pager"] {
        let client = connect(user).await?;
        let mut listing = client.bucket::<Posters>().list().latency(LatencyLevel::Standard).start().await?;
        let mut got = Vec::new();
        while let Some(object) = listing.next().await {
            got.push(object?);
        }
        assert_eq!(paths_once(&got).len(), 6, "{user} could not list at standard");
    }
    drop(pool);
    Ok(())
}

/// A query or a scan naming a bucket's `ObjectMeta` is still refused `GeneratedTable` by name, while
/// its listing is answered
///
/// W9's `a_generated_table_is_still_refused_by_name`.
#[tokio::test(flavor = "multi_thread")]
async fn a_generated_table_is_still_refused_by_name() -> Result<(), TestError> {
    let _turn = turn();
    let temp_dir = utils::test_dir();
    let (pool, client, _) = start(conf_of(&temp_dir)).await?;
    client.bucket::<Posters>().put("generated/one", &bytes(100, 1)).await?;
    // a get of the generated table, beside one of the declared table
    let bundle = client
        .query()
        .add(PostersObjectMetaGet::new(vec![shoal::shared::objects::path_key("generated/one")]))
        .add(MovieGet::new(vec![1]));
    let mut answers = client.send(bundle).await?;
    let mut codes = Vec::new();
    while let Some(answer) = answers.next().await? {
        codes.push(answer.error().map(|error| error.code()));
    }
    assert_eq!(codes, vec![Some(ErrorCode::GeneratedTable), None]);
    // a scan of it, typed and as a page naming the table
    let mut scan = client.scan(PostersObjectMetaScan::new()).start().await?;
    assert!(matches!(
        scan.next().await,
        Some(Err(Errors::Server { code: ErrorCode::GeneratedTable, .. }))
    ));
    drop(scan);
    let mut page = listing_page(TabletSet::all());
    (page.kind, page.target) = (ScanTarget::Table, objects_table().0);
    page.fingerprint = MediaClient::table_fingerprint_of(objects_table()).expect("its fingerprint");
    match client.ask_scan_page(&page).await {
        Err(Errors::Server { code, .. }) => assert_eq!(code, ErrorCode::GeneratedTable),
        other => panic!("a page naming a generated table was not refused: {:?}", other.map(|got| got.0.rows_out)),
    }
    // SHQL never names it either
    assert!(MediaClient::parse_scan("SCAN PostersObjectMeta").is_err());
    // and the bucket's listing is answered
    assert_eq!(paths_once(&list_all(&client).await?).len(), 1);
    let _ = Movie {
        id: 1,
        title: String::new(),
    };
    drop(client);
    stop(pool).await
}

/// A listing resumed from its checkpoint lists every object once, those handed out before it and
/// after it together, and a token of a listing is refused for a scan of a table
/// ([F159](../../docs/src/features/client-listing.md))
#[tokio::test(flavor = "multi_thread")]
async fn a_listing_resumes_from_its_checkpoint() -> Result<(), TestError> {
    let _turn = turn();
    let temp_dir = utils::test_dir();
    let (pool, client, addr) = start(conf_of(&temp_dir)).await?;
    let posters = client.bucket::<Posters>();
    for at in 0..300u64 {
        posters.put(&format!("resume/{at:03}"), &bytes(50, at)).await?;
    }
    // a listing of small pages, stopped after a few of them
    let mut first = posters.list().page(25, 0, 0).start().await?;
    let mut handed = Vec::new();
    for _ in 0..3 {
        if let Some(page) = first.next_page().await {
            handed.extend(page?);
        }
    }
    let token = first.checkpoint();
    drop(first);
    assert!(!handed.is_empty() && handed.len() < 300, "{} handed out before the checkpoint", handed.len());
    // the rest from the token, on a fresh client
    let other = Shoal::<MediaClient>::new(&addr).await?;
    let mut rest = other.bucket::<Posters>().resume_listing(&token)?.start().await?;
    while let Some(object) = rest.next().await {
        handed.push(object?);
    }
    drop(rest);
    assert_eq!(paths_once(&handed).len(), 300);
    // a listing's token names its bucket, never a table
    assert!(other.resume(&token, media::MovieScan::new()).is_err());
    drop((client, other));
    stop(pool).await
}

/// A bucket this client's schema does not declare is refused by name before anything is sent, and a
/// page naming one is refused by the node by name too
#[tokio::test(flavor = "multi_thread")]
async fn a_listing_of_an_undeclared_bucket_is_refused_by_name() -> Result<(), TestError> {
    let _turn = turn();
    let temp_dir = utils::test_dir();
    let (pool, client, _) = start(conf_of(&temp_dir)).await?;
    match client.listing(BucketId::of("Stills")).start().await {
        Err(Errors::Config(why)) => assert!(why.contains("no bucket"), "{why}"),
        other => panic!("an undeclared bucket was listed: {:?}", other.map(|_| ())),
    }
    let mut page = listing_page(TabletSet::all());
    page.target = BucketId::of("Stills").0;
    match client.ask_scan_page(&page).await {
        Err(Errors::Server { code, .. }) => assert_eq!(code, ErrorCode::UnknownOperation),
        other => panic!("a page naming an undeclared bucket was answered: {:?}", other.map(|got| got.0.rows_out)),
    }
    // and one whose fingerprint is not the node's listing's
    let mut page = listing_page(TabletSet::all());
    page.fingerprint ^= 1;
    match client.ask_scan_page(&page).await {
        Err(Errors::Server { code, .. }) => assert_eq!(code, ErrorCode::WrongFingerprint),
        other => panic!("a page of another listing's build was answered: {:?}", other.map(|got| got.0.rows_out)),
    }
    drop(client);
    stop(pool).await
}

/// A bucket listed by SHQL's `LIST` hands out each live object's path, size, ETag, modified time and
/// content type as text, held to its limit, and a bucket the schema does not declare is refused by name
/// ([F160](../../docs/src/features/shql-list.md))
#[tokio::test(flavor = "multi_thread")]
async fn shql_list_lists_a_bucket_as_text() -> Result<(), TestError> {
    use shoal::shared::queries::ShqlList;
    let _turn = turn();
    let temp_dir = utils::test_dir();
    let (pool, client, _) = start(conf_of(&temp_dir)).await?;
    let posters = client.bucket::<Posters>();
    for at in 0..30u64 {
        posters.put(&format!("shql/{at:02}"), &bytes(10 + at as usize, at)).await?;
    }
    // every object, each row its stat's values under the statement's headers
    let mut listing = client.list_text("list Posters;")?.start().await?;
    let mut rows = Vec::new();
    while let Some(row) = listing.next().await {
        rows.push(row?);
    }
    drop(listing);
    assert_eq!(rows.len(), 30);
    for row in &rows {
        assert_eq!(row.len(), ShqlList::HEADERS.len());
        let stat = posters.stat(&row[0]).await?;
        assert_eq!(row[1], stat.size.to_string());
        assert_eq!(row[2], stat.etag());
        assert_eq!(row[3], stat.modified_ms.to_string());
    }
    // held to its limit
    let mut limited = client.list_text("LIST Posters LIMIT 7")?.start().await?;
    let mut seen = 0;
    while let Some(row) = limited.next().await {
        row?;
        seen += 1;
    }
    drop(limited);
    assert_eq!(seen, 7);
    // a bucket the schema does not declare, by name, and a table is no bucket
    for statement in ["LIST Stills", "LIST Movie"] {
        match client.list_text(statement) {
            Err(error) => assert!(format!("{error:?}").contains("Unknown bucket"), "{statement}: {error:?}"),
            Ok(_) => panic!("{statement} was listed"),
        }
    }
    drop(client);
    stop(pool).await
}

/// One listing measured
struct Measured {
    /// What was measured
    label: &'static str,
    /// The objects it listed
    entries: u64,
    /// How long it took
    took: Duration,
    /// The bytes its pages copied off their loops from resident rows
    copied: u64,
    /// The bytes its walks handed its pages, from memory and archives
    handed: u64,
    /// The bytes the process read from its devices meanwhile
    device: u64,
    /// The listing's pages
    pages: u64,
    /// The cpu its pages' captures and encode steps held their loops for, in nanoseconds (O190)
    loop_ns: u64,
    /// Those steps that held their loop past 100 µs
    past: u64,
}

/// The bytes this process has read from its devices, as the block layer counts them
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

/// List a bucket once, timed, with what its pages read
///
/// # Arguments
///
/// * `label` - What is measured
/// * `pool` - The node
/// * `client` - The client
async fn measure(label: &'static str, pool: &ShoalPool<Media>, client: &Shoal<MediaClient>) -> Result<Measured, TestError> {
    let (before, device) = (figures(pool), device_read_bytes());
    let began = Instant::now();
    let listed = list_all(client).await?;
    let took = began.elapsed();
    let after = figures(pool);
    Ok(Measured {
        label,
        entries: listed.len() as u64,
        took,
        copied: after.scan.resident_bytes.saturating_sub(before.scan.resident_bytes),
        handed: after.scan.bytes.saturating_sub(before.scan.bytes),
        device: device_read_bytes().saturating_sub(device),
        pages: after.client.listings.saturating_sub(before.client.listings),
        loop_ns: (after.scan.captures.all.cpu_ns + after.scan.encodes.all.cpu_ns)
            .saturating_sub(before.scan.captures.all.cpu_ns + before.scan.encodes.all.cpu_ns),
        past: after.scan.steps_past[0].saturating_sub(before.scan.steps_past[0]),
    })
}

/// The median of some figures and their range, as `median (low..high)`
///
/// # Arguments
///
/// * `figures` - The figures
fn spread(mut figures: Vec<f64>) -> String {
    figures.sort_by(f64::total_cmp);
    let median = figures[figures.len() / 2];
    format!("{median:.0} ({:.0}..{:.0})", figures[0], figures[figures.len() - 1])
}

/// What a listing costs an entry in process: entries a second, and the bytes its pages copied off their
/// loops, were handed by their walks and read from the device an entry, and the cpu their captures and
/// encode steps held their loops for, at 1 KiB and 16 KiB inline;
/// resident with rows captured as their fields and whole as before F158, four of each alternating,
/// archived after a restart, and resident again as their archives' bytes once every object was read, captured
/// as their fields and shared whole as before O190, four of each alternating
/// ([F158](../../docs/src/features/bucket-listing-on-the-shard.md#performance),
/// [O190](../../docs/src/appendix/optimizations.md#o190-a-listing-shares-a-recently-read-row-whole-its-inline-bytes-counted-against-its-page)).
/// A measurement, not a check: run it on a quiet host with its storage on a filesystem that reads
/// directly, which btrfs does not. Its shards are placed by `utils::place_timing`, off every core another
/// process pins and off the taskset's, which places only the client
/// ([item 472](../../docs/src/appendix/resolved/timings-placed-off-pinned-cores.md))
///
/// `SHOAL_LISTING_DIR=/optane/f158 taskset -c 12-14 cargo test --release -p shoal --test listings -- --ignored --nocapture what_a_listing_costs_an_entry`
#[tokio::test(flavor = "multi_thread")]
#[ignore = "a measurement of what a listing costs, printed rather than judged"]
async fn what_a_listing_costs_an_entry() -> Result<(), TestError> {
    use shoal::shared::pools::{PoolSpec, Redundancy};
    let _turn = turn();
    println!("| Inline | Objects | Read | Entries a second | Copied on the loop an entry | Walked an entry | Device bytes an entry | Pages | Loop ns an entry | Steps past 100 µs |");
    println!("| ---: | ---: | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |");
    for (size, objects) in [(1usize << 10, 20_000u64), (16 << 10, 20_000)] {
        // under the directory named, or cargo's own
        let temp_dir = match std::env::var("SHOAL_LISTING_DIR") {
            Ok(dir) => {
                std::fs::create_dir_all(&dir)?;
                TempDir::new_in(dir)?
            }
            Err(_) => utils::test_dir(),
        };
        // room for every row resident, so the resident listings read none from a device
        let mut conf = utils::build_config(&temp_dir);
        conf.resources = conf.resources.clone().memory("4GiB").expect("a node's memory");
        let held = PoolSpec::new("ssd", Redundancy::Replicas(1)).inline(64 << 10);
        conf.storage = conf.storage.clone().pool("local", held).bind("Posters", "local");
        // on cores nothing else pins, said where (item 472)
        utils::place_timing(&mut conf);
        let (pool, client, _) = start(conf.clone()).await?;
        utils::report_placement(pool.shard_cpus());
        let posters = client.bucket::<Posters>();
        for at in 0..objects {
            posters.put(&format!("{:02x}/cost-{at:06}", at % 251), &bytes(size, at)).await?;
        }
        // resident: fields and whole alternating, the first of each round alternating too
        let mut sides: BTreeMap<&'static str, Vec<Measured>> = BTreeMap::new();
        for whole in [false, true, true, false, false, true, true, false] {
            faults::capture_resident_whole(whole);
            let label = if whole { "resident, whole" } else { "resident, fields" };
            sides.entry(label).or_default().push(measure(label, &pool, &client).await?);
        }
        faults::capture_resident_whole(false);
        drop(client);
        stop(pool).await?;
        // archived: every row on disk after a restart, its first listing read from its device
        let (pool, client, _) = start(conf).await?;
        sides.entry("archived").or_default().push(measure("archived", &pool, &client).await?);
        // read: every object got once, so its row is held as its archive's bytes, captured as its fields
        // or shared whole as before O190, alternating as the resident sides do
        let posters = client.bucket::<Posters>();
        for at in 0..objects {
            posters.get(&format!("{:02x}/cost-{at:06}", at % 251)).await?;
        }
        for whole in [false, true, true, false, false, true, true, false] {
            faults::capture_resident_whole(whole);
            let label = if whole { "read, shared" } else { "read, fields" };
            sides.entry(label).or_default().push(measure(label, &pool, &client).await?);
        }
        faults::capture_resident_whole(false);
        for (label, runs) in sides {
            for run in &runs {
                assert_eq!(run.entries, objects, "every object listed");
            }
            let each = |of: fn(&Measured) -> u64| spread(runs.iter().map(|run| (of(run) / run.entries) as f64).collect());
            println!(
                "| {} KiB | {objects} | {label} ({} runs) | {} | {} | {} | {} | {} | {} | {} |",
                size >> 10,
                runs.len(),
                spread(runs.iter().map(|run| run.entries as f64 / run.took.as_secs_f64()).collect()),
                each(|run| run.copied),
                each(|run| run.handed),
                each(|run| run.device),
                spread(runs.iter().map(|run| run.pages as f64).collect()),
                each(|run| run.loop_ns),
                spread(runs.iter().map(|run| run.past as f64).collect()),
            );
        }
        drop(client);
        stop(pool).await?;
    }
    Ok(())
}

/// The first tablet of the run of tablets a scattered listing's objects lie in: a run of the key space,
/// as every tablet of the lab's bucket is filled
const SCATTERED_FIRST: usize = 1024;

/// How many tablets in a run the scattered listing's objects lie in
const SCATTERED_TABLETS: usize = 256;

/// How many objects each of those tablets holds: the lab's 262,144 over its 4,096 tablets
const SCATTERED_EACH: usize = 64;

/// How many rows of each tablet one merge job holds, as a job of the lab's cluster holds about
const SCATTERED_JOB_ROWS: usize = 3;

/// The paths of a scattered listing's objects, each tablet's in a list of its own: the first paths of a
/// search whose objects' rows lie in a run of tablets, so many a tablet
///
/// # Arguments
///
/// * `first` - The run's first tablet
/// * `count` - How many tablets it holds
/// * `each` - How many objects each tablet holds
fn scattered_paths(first: usize, count: usize, each: usize) -> Vec<Vec<String>> {
    use shoal::shared::placement::tablet_of;
    // the route key Posters' rows are placed by
    let route = MediaClient::object_queries(Posters::id()).expect("Posters is declared").router();
    let mut tablets = vec![Vec::with_capacity(each); count];
    let mut filled = 0;
    let mut at = 0u64;
    // each candidate path's row placed by its key's tablet, kept while its tablet has room
    while filled < count {
        let path = format!("scatter/{at:08x}");
        at += 1;
        let tablet = tablet_of(route(path_key(&path)));
        let Some(place) = tablet.checked_sub(first).filter(|place| *place < count) else {
            continue;
        };
        let held = &mut tablets[place];
        if held.len() < each {
            held.push(path);
            filled += usize::from(held.len() == each);
        }
    }
    tablets
}

/// A one-shard node of Posters held inline whose merge jobs hold a few rows of each of a run of tablets,
/// its objects put a round of every tablet at a time so each job holds as many of each
///
/// Returns the node, its client, its configuration and every object's path.
///
/// # Arguments
///
/// * `temp_dir` - The node's storage
/// * `tablets` - How many tablets the objects lie in, from tablet 1024 on
/// * `each` - How many objects each tablet holds
/// * `size` - Each object's bytes
async fn scattered(
    temp_dir: &TempDir,
    tablets: usize,
    each: usize,
    size: usize,
) -> Result<(ShoalPool<Media>, Shoal<MediaClient>, Conf, Vec<String>), TestError> {
    use shoal::shared::pools::{PoolSpec, Redundancy};
    // one shard, its objects inline, and an intent log of three rows of every tablet a job
    let mut conf = utils::build_config(temp_dir);
    conf.resources.cores = Some(1);
    let held = PoolSpec::new("ssd", Redundancy::Replicas(1)).inline(64 << 10);
    conf.storage = conf.storage.clone().pool("local", held).bind("Posters", "local");
    conf.storage.default.filesystem.latency_sensitive.intent_log_size =
        (size as u64 + 512) * (SCATTERED_JOB_ROWS * tablets) as u64;
    let (pool, client, _) = start(conf.clone()).await?;
    let paths = scattered_paths(SCATTERED_FIRST, tablets, each);
    for round in 0..each {
        for (tablet, held) in paths.iter().enumerate() {
            client
                .bucket::<Posters>()
                .put(&held[round], &bytes(size, (tablet * each + round) as u64))
                .await?;
        }
    }
    Ok((pool, client, conf, paths.into_iter().flatten().collect()))
}

/// Wait up to five seconds for a node's scan budget to hold nothing, failing the row past it
///
/// # Arguments
///
/// * `pool` - The node
/// * `when` - What had just ended, for the failure
async fn budget_empties(pool: &ShoalPool<Media>, when: &str) {
    let deadline = Instant::now() + Duration::from_secs(5);
    loop {
        let used = figures(pool).budget_used;
        if used == 0 {
            return;
        }
        assert!(Instant::now() < deadline, "the scan budget held {used} bytes after {when}");
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}

/// A listing of a bucket whose fields records lie scattered over many merge jobs lists every entry once
/// with reading on held and on, and with it on its walks read fewer archive reads, taking the records an
/// earlier walk of their page read on with no read
/// ([O191](../../docs/src/appendix/optimizations.md#o191-a-listing-of-inline-objects-reads-its-fields-records-a-few-at-a-time-scattered-by-merge-job))
#[tokio::test(flavor = "multi_thread")]
async fn a_scattered_listing_reads_on_and_lists_every_entry_once() -> Result<(), TestError> {
    let _turn = turn();
    let temp_dir = utils::test_dir();
    let (pool, client, conf, paths) = scattered(&temp_dir, 16, 12, 1 << 10).await?;
    let (pool, client) = restart_archived(pool, client, &conf).await?;
    let want: BTreeSet<String> = paths.iter().cloned().collect();
    // the map read into the scans' cache once, by a listing of either way
    assert_eq!(paths_once(&list_all(&client).await?), want);
    // held: every walk reads its own tablet's records alone
    faults::hold_read_on(true);
    let before = figures(&pool).scan;
    let held = list_all(&client).await;
    faults::hold_read_on(false);
    assert_eq!(paths_once(&held?), want, "every entry once, held");
    let mid = figures(&pool).scan;
    assert_eq!((mid.read_on - before.read_on, mid.kept - before.kept), (0, 0), "a held listing read on");
    // on: every entry once again, in fewer reads, its later walks taking what an earlier one read on
    assert_eq!(paths_once(&list_all(&client).await?), want, "every entry once, read on");
    let after = figures(&pool).scan;
    let (reads_held, reads_on) = (mid.reads - before.reads, after.reads - mid.reads);
    assert_eq!(after.archived - mid.archived, mid.archived - before.archived, "every entry from its archive each way");
    assert!(after.read_on > mid.read_on && after.kept > mid.kept, "nothing was read on or kept: {after:?}");
    assert!(reads_on < reads_held, "reading on read {reads_on} archive reads against {reads_held} held");
    drop(client);
    stop(pool).await
}

/// A page's kept records go with it: the scan budget holds nothing once a listing ends whole, once it
/// ends in pages too small for their walks to take what they read on, and once it is given up after its
/// first page (O191)
#[tokio::test(flavor = "multi_thread")]
async fn a_pages_kept_records_go_with_it() -> Result<(), TestError> {
    let _turn = turn();
    let temp_dir = utils::test_dir();
    let (pool, client, conf, paths) = scattered(&temp_dir, 16, 12, 1 << 10).await?;
    let (pool, client) = restart_archived(pool, client, &conf).await?;
    // whole
    assert_eq!(list_all(&client).await?.len(), paths.len());
    budget_empties(&pool, "a whole listing").await;
    // in pages of five entries, each ending inside a tablet its walk read on past
    let before = figures(&pool).scan;
    let mut small = client.bucket::<Posters>().list().page(5, 0, 0).start().await?;
    let mut listed = Vec::new();
    while let Some(object) = small.next().await {
        listed.push(object?);
    }
    drop(small);
    assert_eq!(paths_once(&listed).len(), paths.len());
    budget_empties(&pool, "a listing of small pages").await;
    let after = figures(&pool).scan;
    assert!(after.read_on > before.read_on, "small pages read nothing on");
    // given up after its first page
    let mut given_up = client.bucket::<Posters>().list().page(5, 0, 0).start().await?;
    if let Some(page) = given_up.next_page().await {
        page?;
    }
    drop(given_up);
    budget_empties(&pool, "a listing given up").await;
    drop(client);
    stop(pool).await
}

/// A fields record that fails its checksum where an earlier walk of its page reads on through it is never
/// kept, and its own tablet's walk reads it alone and falls back to its whole record as before: the
/// listing hands every entry out once (O191, F155's `a_lost_or_corrupt_fields_record_falls_back_to_its_base`)
#[tokio::test(flavor = "multi_thread")]
async fn a_corrupt_fields_record_read_on_falls_back_to_its_base() -> Result<(), TestError> {
    use shoal::shared::placement::tablet_of;
    use shoal::storage::fs::conf::{FileSystemLatencyWriterConf, FileSystemTableConf, FileSystemThroughputWriterConf};
    use std::io::{Read, Seek, SeekFrom, Write};
    let _turn = turn();
    let temp_dir = utils::test_dir();
    let (pool, client, conf, paths) = scattered(&temp_dir, 16, 12, 1 << 10).await?;
    // every row archived, and the node stopped while a fields record of the run's second tablet is flipped
    drop(client);
    stop(pool).await?;
    let (pool, client, _) = start(conf.clone()).await?;
    drop(client);
    stop(pool).await?;
    let chains = chains_on_disk(temp_dir.path());
    let fields = chains
        .values()
        .filter_map(|chain| chain.fields)
        .find(|fields| tablet_of(fields.key) == SCATTERED_FIRST + 1)
        .expect("a fields record of the second tablet");
    let table = MediaClient::object_queries(Posters::id()).expect("Posters is declared").object_table();
    let archives = FileSystemTableConf::default()
        .latency_sensitive(FileSystemLatencyWriterConf::default().path(temp_dir.path()))
        .throughput_sensitive(FileSystemThroughputWriterConf::default().path(temp_dir.path()))
        .get_archive_path(table);
    let mut file = std::fs::OpenOptions::new()
        .read(true)
        .write(true)
        .open(archives.join(fields.archive.to_string()))?;
    let at = fields.offset + fields.size as u64 / 2;
    let mut byte = [0u8; 1];
    file.seek(SeekFrom::Start(at))?;
    file.read_exact(&mut byte)?;
    byte[0] ^= 0x40;
    file.seek(SeekFrom::Start(at))?;
    file.write_all(&byte)?;
    file.sync_all()?;
    drop(file);
    // listed with reading on: every entry once, the corrupt record's from its whole record
    let (pool, client, _) = start(conf).await?;
    let before = figures(&pool).scan;
    let listed = list_all(&client).await?;
    let want: BTreeSet<String> = paths.iter().cloned().collect();
    assert_eq!(paths_once(&listed), want);
    assert!(figures(&pool).scan.read_on > before.read_on, "nothing was read on past the corrupt record's tablet");
    drop(client);
    stop(pool).await
}

/// Every partition of Posters' object table and its chain, read from a one-shard node's map on disk
/// once the node stopped
///
/// # Arguments
///
/// * `dir` - The node's storage directory
fn chains_on_disk(dir: &std::path::Path) -> BTreeMap<u64, shoal::storage::fs::ChainEntry> {
    use shoal::storage::fs::conf::{FileSystemLatencyWriterConf, FileSystemTableConf, FileSystemThroughputWriterConf};
    let dir = dir.to_path_buf();
    let table = MediaClient::object_queries(Posters::id()).expect("Posters is declared").object_table();
    // the map is read through direct I/O, on an executor of its own
    std::thread::spawn(move || {
        shoal::glommio::LocalExecutor::default().run(async move {
            let conf = FileSystemTableConf::default()
                .latency_sensitive(FileSystemLatencyWriterConf::default().path(dir.as_path()))
                .throughput_sensitive(FileSystemThroughputWriterConf::default().path(dir.as_path()));
            // the one executor's map, opened as a start opens it
            let map = shoal::storage::fs::ArchiveMap::new("Shard-0", table, &conf)
                .await
                .expect("the table's map opens");
            let mut chains = BTreeMap::new();
            let mut scan = map.scan_all();
            while let Some((key, chain)) = scan.next().await.expect("the map scans") {
                chains.insert(key, chain);
            }
            drop(scan);
            map.close_all().await.expect("the map closes");
            chains
        })
    })
    .join()
    .expect("the map's reader")
}

/// How the fields records of a bucket's rows lie on disk: the merge jobs that wrote them, the rows of a
/// tablet each job holds on average, and the jobs a tablet's rows lie in on average
///
/// A job's fields records lie in one stretch in key order, so a job begins wherever a record's key is
/// not past the one before it, or its archive is another.
///
/// # Arguments
///
/// * `chains` - Every partition and its chain
fn jobs_of(chains: &BTreeMap<u64, shoal::storage::fs::ChainEntry>) -> (usize, f64, f64) {
    use shoal::shared::placement::tablet_of;
    // every fields record in disk order
    let mut fields: Vec<(Uuid, u64, u64)> = chains
        .values()
        .filter_map(|chain| chain.fields.map(|fields| (fields.archive, fields.offset, fields.key)))
        .collect();
    fields.sort_unstable();
    // each job's rows a tablet, a job begun where the keys start again
    let mut jobs: Vec<BTreeMap<usize, usize>> = Vec::new();
    let mut last: Option<(Uuid, u64)> = None;
    for (archive, _, key) in fields {
        let begun = last.is_none_or(|(was, before)| was != archive || key <= before);
        if begun {
            jobs.push(BTreeMap::new());
        }
        if let Some(job) = jobs.last_mut() {
            *job.entry(tablet_of(key)).or_default() += 1;
        }
        last = Some((archive, key));
    }
    // a tablet's rows a job, over the tablets each job holds, and the jobs each tablet's rows lie in
    let held: usize = jobs.iter().map(BTreeMap::len).sum();
    let rows: usize = jobs.iter().flat_map(BTreeMap::values).sum();
    let mut by_tablet: BTreeMap<usize, usize> = BTreeMap::new();
    for job in &jobs {
        for tablet in job.keys() {
            *by_tablet.entry(*tablet).or_default() += 1;
        }
    }
    let spread = by_tablet.values().sum::<usize>() as f64 / by_tablet.len().max(1) as f64;
    (jobs.len(), rows as f64 / held.max(1) as f64, spread)
}

/// One listing of a scattered bucket measured: what its walks read
struct ScatteredRun {
    /// The objects it listed
    entries: u64,
    /// How long it took
    took: Duration,
    /// The bytes the process read from its devices meanwhile
    device: u64,
    /// The bytes its walks read of their archive maps from the device
    map_bytes: u64,
    /// The partitions its walks took from archives
    archived: u64,
    /// The archive reads its walks issued
    reads: u64,
    /// Its tablets' walks
    walks: u64,
    /// Its pages
    pages: u64,
    /// The records its waves read on past their tablets (O191)
    read_on: u64,
    /// The archived partitions its walks took from what their page kept, with no read (O191)
    kept: u64,
}

/// List a scattered bucket once, timed, with what its walks read
///
/// # Arguments
///
/// * `pool` - The node
/// * `client` - The client
async fn measure_scattered(pool: &ShoalPool<Media>, client: &Shoal<MediaClient>) -> Result<ScatteredRun, TestError> {
    let (before, device) = (figures(pool), device_read_bytes());
    let began = Instant::now();
    let listed = list_all(client).await?;
    let took = began.elapsed();
    let after = figures(pool);
    Ok(ScatteredRun {
        entries: paths_once(&listed).len() as u64,
        took,
        device: device_read_bytes().saturating_sub(device),
        map_bytes: after.scan.map_bytes.saturating_sub(before.scan.map_bytes),
        archived: after.scan.archived.saturating_sub(before.scan.archived),
        reads: after.scan.reads.saturating_sub(before.scan.reads),
        walks: after.scan.pages.saturating_sub(before.scan.pages),
        pages: after.client.listings.saturating_sub(before.client.listings),
        read_on: after.scan.read_on.saturating_sub(before.scan.read_on),
        kept: after.scan.kept.saturating_sub(before.scan.kept),
    })
}

/// What a listing reads of a bucket whose fields records lie scattered over many merge jobs, as M26's
/// exit found them on the lab: 256 tablets of 64 inline objects each, put a round of every tablet at a
/// time into an intent log sized so each merge job holds about three rows of every tablet, which puts a
/// tablet's fields records in about 21 jobs' stretches, each followed at once by its next tablets'
/// ([O191](../../docs/src/appendix/optimizations.md#o191-a-listing-of-inline-objects-reads-its-fields-records-a-few-at-a-time-scattered-by-merge-job)).
/// One shard, its rows archived and none resident, at 16 KiB and at 1 KiB inline, each listed with reading
/// on held and on, alternating, `SHOAL_LISTING_RUNS` of each (four). It prints the layout its map holds,
/// then each way's entries a second, archived entries a device read, device bytes, map bytes and record
/// bytes an entry, its walks and its pages, and the records it read on and took kept. A measurement, not
/// a check: run it on a quiet host in release, its storage on a filesystem that reads directly
///
/// `SHOAL_LISTING_DIR=/optane/o191 SHOAL_LISTING_EXCLUDE_CORES=0,1,2,3,4,5,6,7 taskset -c 12-14 cargo test --release -p shoal --test listings -- --ignored --nocapture --exact what_a_scattered_listing_reads`
#[tokio::test(flavor = "multi_thread")]
#[ignore = "a measurement of what a scattered listing reads, printed rather than judged"]
async fn what_a_scattered_listing_reads() -> Result<(), TestError> {
    use shoal::shared::pools::{PoolSpec, Redundancy};
    let _turn = turn();
    // the runs each size is listed, and the physical cores its shard is kept off
    let runs: usize = std::env::var("SHOAL_LISTING_RUNS").ok().and_then(|runs| runs.parse().ok()).unwrap_or(4);
    let exclude: Vec<usize> = std::env::var("SHOAL_LISTING_EXCLUDE_CORES")
        .ok()
        .map(|cores| cores.split(',').filter_map(|core| core.trim().parse().ok()).collect())
        .unwrap_or_default();
    let tablets = scattered_paths(SCATTERED_FIRST, SCATTERED_TABLETS, SCATTERED_EACH);
    let objects = (SCATTERED_TABLETS * SCATTERED_EACH) as u64;
    for size in [16usize << 10, 1 << 10] {
        // under the directory named, or cargo's own
        let temp_dir = match std::env::var("SHOAL_LISTING_DIR") {
            Ok(dir) => {
                std::fs::create_dir_all(&dir)?;
                TempDir::new_in(dir)?
            }
            Err(_) => utils::test_dir(),
        };
        // one shard, its objects held inline, and an intent log a merge job of a few rows a tablet holds
        let mut conf = utils::build_config(&temp_dir);
        conf.resources.cores = Some(1);
        conf.resources.exclude_cores.clone_from(&exclude);
        conf.resources = conf.resources.clone().memory("1GiB").expect("a node's memory");
        let held = PoolSpec::new("ssd", Redundancy::Replicas(1)).inline(64 << 10);
        conf.storage = conf.storage.clone().pool("local", held).bind("Posters", "local");
        let row = size as u64 + 512;
        conf.storage.default.filesystem.latency_sensitive.intent_log_size = row * (SCATTERED_JOB_ROWS * SCATTERED_TABLETS) as u64;
        // the cores named, or else cores nothing else pins, said where (item 472)
        utils::place_timing(&mut conf);
        let (pool, client, _) = start(conf.clone()).await?;
        utils::report_placement(pool.shard_cpus());
        // a round of every tablet at a time, so each job holds as many rows of each
        let posters = client.bucket::<Posters>();
        for round in 0..SCATTERED_EACH {
            for (tablet, paths) in tablets.iter().enumerate() {
                posters.put(&paths[round], &bytes(size, (tablet * SCATTERED_EACH + round) as u64)).await?;
            }
        }
        // every row archived by a restart, then read from the map on disk, then none resident
        drop(client);
        stop(pool).await?;
        let (pool, client, _) = start(conf.clone()).await?;
        drop(client);
        stop(pool).await?;
        let (jobs, rows_a_job, jobs_a_tablet) = jobs_of(&chains_on_disk(temp_dir.path()));
        println!(
            "{} KiB: {objects} objects in {jobs} merge jobs, {rows_a_job:.1} rows of a tablet a job, a tablet's rows in {jobs_a_tablet:.1} jobs",
            size >> 10
        );
        let (pool, client, _) = start(conf).await?;
        // the first listing reads the map from its device, which every later one takes from the scans' cache
        let first = measure_scattered(&pool, &client).await?;
        assert_eq!(first.entries, objects, "every object listed");
        // then reading on held and on alternating, the first of each pair alternating too (O191)
        let mut sides: BTreeMap<&'static str, Vec<ScatteredRun>> = BTreeMap::new();
        for round in 0..runs {
            let order = if round % 2 == 0 { [true, false] } else { [false, true] };
            for held in order {
                faults::hold_read_on(held);
                let run = measure_scattered(&pool, &client).await;
                faults::hold_read_on(false);
                let run = run?;
                assert_eq!(run.entries, objects, "every object listed");
                sides.entry(if held { "held" } else { "read on" }).or_default().push(run);
            }
        }
        let after = figures(&pool);
        assert_eq!(after.scan.resident, 0, "a row was resident after the restarts");
        println!("| Inline | Read on | Runs | Entries a second | Archived entries a read | Device bytes an entry | Map bytes an entry | Record bytes an archived entry | Walks | Pages | Read on a listing | Kept a listing |");
        println!("| ---: | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |");
        for (side, measured) in &sides {
            let each = |of: &dyn Fn(&ScatteredRun) -> f64| spread(measured.iter().map(of).collect());
            println!(
                "| {} KiB | {side} | {} | {} | {} | {} | {} | {} | {} | {} | {} | {} |",
                size >> 10,
                measured.len(),
                each(&|run| run.entries as f64 / run.took.as_secs_f64()),
                spread_tenths(measured.iter().map(|run| run.archived as f64 / run.reads.max(1) as f64).collect()),
                each(&|run| run.device as f64 / run.entries as f64),
                each(&|run| run.map_bytes as f64 / run.entries as f64),
                each(&|run| run.device.saturating_sub(run.map_bytes) as f64 / run.archived.max(1) as f64),
                each(&|run| run.walks as f64),
                each(&|run| run.pages as f64),
                each(&|run| run.read_on as f64),
                each(&|run| run.kept as f64),
            );
        }
        // every run a JSON line, for the record (O191)
        for (side, measured) in &sides {
            for run in measured {
                println!(
                    "{}",
                    serde_json::json!({
                        "inline": size,
                        "side": side,
                        "entries": run.entries,
                        "took_us": run.took.as_micros() as u64,
                        "device": run.device,
                        "map_bytes": run.map_bytes,
                        "archived": run.archived,
                        "reads": run.reads,
                        "walks": run.walks,
                        "pages": run.pages,
                        "read_on": run.read_on,
                        "kept": run.kept,
                    })
                );
            }
        }
        drop(client);
        stop(pool).await?;
    }
    Ok(())
}

/// The median of some figures and their range to a tenth, as `median (low..high)`
///
/// # Arguments
///
/// * `figures` - The figures
fn spread_tenths(mut figures: Vec<f64>) -> String {
    figures.sort_by(f64::total_cmp);
    let median = figures[figures.len() / 2];
    format!("{median:.1} ({:.1}..{:.1})", figures[0], figures[figures.len() - 1])
}
