//! Every figure a bench run and the stats view should show, read off a real node
//!
//! A cluster of one node serving the catalog is started in this process and initialized the way
//! a deployment initializes one. A bench run against it by `--addr` has to record the node's own
//! answers beside the driver's, and a short read and insert workload has to move every metric of
//! the stats view's catalog that says it moves under one.

use bench_dataset::{Catalog, CatalogClient};
use clap::Parser;
use shoal::server::conf::{
    Cluster as ClusterConf, Conf, DefaultStorageSettings, Networking, Resources, Storage,
};
use shoal::server::{AdminKind, AdminRequest};
use shoal::shared::protocol::admin::AdminOutcome;
use shoal::storage::fs::conf::{
    FileSystemLatencyWriterConf, FileSystemTableConf, FileSystemThroughputWriterConf,
};
use shoal::{Shoal, ShoalPool};
use shoal_loadgen::results::Capture;
use shoaladm::cli::{Cli, Command};
use std::sync::Arc;
use std::time::{Duration, Instant};

/// The data and control ports of the one node's cluster block: fixed, and under 32768 so no
/// client's ephemeral port can hold them
const PEER_PORTS: (u16, u16) = (23_711, 23_712);

/// A two shard cluster node's config, bootstrapping a cluster of itself, storing under cargo's
/// target directory
///
/// # Arguments
///
/// * `dir` - Where the node stores its tables and logs
/// * `ports` - The cluster block's data and control ports
fn conf(dir: &tempfile::TempDir, ports: (u16, u16)) -> Conf {
    // the cluster of one: its control thread shares cpu 0 rather than taking a core of its own
    let cluster = ClusterConf::default()
        .bootstrap(true)
        .control_core(0)
        .control_core_shared(true)
        .replication_factor(1)
        .port(ports.0)
        .control_port(ports.1);
    Conf::default()
        .resources(Resources::default().cores(2).memory("256MiB").expect("a size"))
        .networking(Networking::default().port(0))
        .storage(
            Storage::default()
                .pool("local", bench_dataset::images_pool())
                .bind("Images", "local")
                .default_settings(
                DefaultStorageSettings::default().filesystem(
                    FileSystemTableConf::default()
                        .latency_sensitive(FileSystemLatencyWriterConf::default().path(dir.path()))
                        .throughput_sensitive(
                            FileSystemThroughputWriterConf::default().path(dir.path()),
                        ),
                ),
            ),
        )
        .cluster(cluster)
}

/// Wait for the node to be a voting member, place the tablets on it, and wait for writes
///
/// The placement is asked for as the process, the way the cluster fixture asks: a connection
/// with no credentials may read the cluster but never change it.
///
/// # Arguments
///
/// * `pool` - The node
/// * `addr` - The node's client address
async fn initialize(pool: &ShoalPool<Catalog>, addr: &str) {
    let node = pool.identity().node;
    let shoal = Arc::new(Shoal::<CatalogClient>::new(addr).await.expect("a connection"));
    // the member up and voting, as a deployment waits for it
    let deadline = Instant::now() + Duration::from_secs(60);
    loop {
        let model = shoaladm::cluster::poll(&shoal).await.expect("a poll");
        if shoaladm::deploy::ops::members_ready(&model, &[node], 1) {
            break;
        }
        assert!(Instant::now() < deadline, "the node never came up: {model:?}");
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
    // the tablets placed on the one node, against the version the node holds now
    let response = tokio::task::block_in_place(|| {
        let version = pool.topology().expect("a topology").version;
        pool.admin(AdminRequest {
            op: shoal::uuid::Uuid::new_v4(),
            expected_version: version,
            kind: AdminKind::Initialize { nodes: vec![node] },
        })
    })
    .expect("an admin answer");
    assert!(
        matches!(response.outcome, Ok(AdminOutcome::Applied { .. })),
        "{:?}",
        response.outcome
    );
    // and writes admitted afterwards
    loop {
        let model = shoaladm::cluster::poll(&shoal).await.expect("a poll");
        if model.default_writes == "admitted" {
            break;
        }
        assert!(
            Instant::now() < deadline,
            "writes were never admitted: {}",
            model.default_writes
        );
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
}

/// Run `shoaladm bench` with these arguments, as the schema's admin program would
///
/// # Arguments
///
/// * `args` - The arguments after `bench`
async fn bench(args: &[&str]) -> color_eyre::Result<()> {
    let project = env!("CARGO_MANIFEST_DIR");
    let line = ["shoaladm", "--project", project, "bench"]
        .into_iter()
        .chain(args.iter().copied());
    let cli = Cli::try_parse_from(line)?;
    let Command::Bench(command) = cli.command else {
        panic!("not a bench command");
    };
    shoaladm::bench::run::<CatalogClient>(&cli.project, command).await
}

/// A bench run against a cluster node by `--addr` records the node's answers beside its own
///
/// The node's figures are what the stats view's ops/s by kind chart draws; a run that never
/// reads them leaves that chart and the capture's server series empty.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_run_by_addr_records_the_nodes_answers() {
    // a cluster of one node serving the catalog, in this process
    let storage = tempfile::TempDir::new_in(env!("CARGO_TARGET_TMPDIR")).unwrap();
    let mut pool = ShoalPool::<Catalog>::start(conf(&storage, PEER_PORTS)).expect("the node starts");
    let addr = pool.ready(Duration::from_secs(60)).expect("the node is ready").to_string();
    initialize(&pool, &addr).await;
    let out = tempfile::TempDir::new_in(env!("CARGO_TARGET_TMPDIR")).unwrap();
    let dataset = format!("{}/dataset", env!("CARGO_MANIFEST_DIR"));
    let dir = out.path().join("figures").display().to_string();
    // an arm that reads and inserts, long enough for the node's figures to be sampled
    bench(&[
        "run", "--addr", &addr, "--dataset", &dataset, "--workloads", "rw50", "--bundles", "4",
        "--duration", "6", "--warmup", "0", "--runs", "1", "--workers", "2", "--on-exhaust",
        "wrap", "--yes-write", "--allow-dirty", "--basic", "--out", &dir,
    ])
    .await
    .expect("the run finishes");
    let capture = Capture::read(&out.path().join("figures")).expect("a capture");
    assert!(capture.complete, "{:?}", capture.error);
    let run = &capture.arms[0].runs[0];
    // the node answered gets and inserts, and said how long its slowest took
    let answered = |kind: &str| {
        run.server_series
            .iter()
            .map(|sample| sample.answers_per_sec.get(kind).copied().unwrap_or_default())
            .fold(0.0, f64::max)
    };
    assert!(
        answered("get") > 0.0 && answered("insert") > 0.0,
        "the node's answers were never recorded: {:?}",
        run.server_series
    );
    assert!(
        run.server_series.iter().any(|sample| sample.p99_ms.is_some()),
        "the node's p99 was never recorded: {:?}",
        run.server_series
    );
    // and the node is on a build with figures, so nothing was left out or unread
    assert!(run.unfigured.is_empty(), "{:?}", run.unfigured);
    assert_eq!(run.figures_unread, None);
    // and its memory was sampled with them: a resident set, and an index for the rows it holds
    // (F71)
    let peaks = run.peak_resident();
    assert_eq!(peaks.len(), 1, "one member's memory, by its name: {:?}", run.server_series);
    assert!(peaks.values().all(|resident| *resident > 0), "{peaks:?}");
    let last = run.last_memory().expect("a sample with memory in it");
    assert!(last.values().all(|memory| memory.index_bytes() > 0), "{last:?}");
    drop(pool);
}

/// Every metric the stats view says a run of reads and inserts moves is moved by one
///
/// The figures are read the way the view reads them while a bench run drives the node, every
/// answer is sampled into the view's history, and each metric is judged on the largest value
/// it read: a metric whose figure never reaches the view reads zero throughout.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn every_metric_that_should_move_does() {
    use shoaladm::cluster::stats::history::History;
    use shoaladm::cluster::stats::metrics::{values, Expect, Reader, METRICS};
    use shoaladm::cluster::stats::{read_stats, StatsModel};
    use std::collections::BTreeMap;
    // a cluster of one node serving the catalog, in this process, on ports of its own
    let storage = tempfile::TempDir::new_in(env!("CARGO_TARGET_TMPDIR")).unwrap();
    let ports = (PEER_PORTS.0 + 10, PEER_PORTS.1 + 10);
    let mut pool = ShoalPool::<Catalog>::start(conf(&storage, ports)).expect("the node starts");
    let addr = pool.ready(Duration::from_secs(60)).expect("the node is ready").to_string();
    initialize(&pool, &addr).await;
    let out = tempfile::TempDir::new_in(env!("CARGO_TARGET_TMPDIR")).unwrap();
    let dataset = format!("{}/dataset", env!("CARGO_MANIFEST_DIR"));
    let dir = out.path().join("moves").display().to_string();
    // a run of reads and inserts, read from beside it as the stats view reads it
    let run = {
        let addr = addr.clone();
        tokio::spawn(async move {
            bench(&[
                "run", "--addr", &addr, "--dataset", &dataset, "--workloads", "rw50", "--bundles",
                "4", "--duration", "12", "--warmup", "0", "--runs", "1", "--workers", "2",
                "--on-exhaust", "wrap", "--yes-write", "--allow-dirty", "--basic", "--out", &dir,
            ])
            .await
        })
    };
    let shoal = Arc::new(Shoal::<CatalogClient>::new(addr.as_str()).await.expect("a connection"));
    let mut history = History::default();
    let mut largest: BTreeMap<(&str, String), f64> = BTreeMap::new();
    while !run.is_finished() {
        if let Ok(view) = read_stats(&shoal, None).await {
            for metric in METRICS {
                for (series, value) in values(metric, &view) {
                    let entry = largest.entry((metric.key, series)).or_default();
                    *entry = entry.max(value);
                }
            }
            history.record(&StatsModel::new(view, None), Instant::now());
        }
        tokio::time::sleep(Duration::from_millis(500)).await;
    }
    run.await.unwrap().expect("the run finishes");
    // every metric that should move read above zero at least once: for a per kind metric,
    // each kind the run sends
    let mut flat = Vec::new();
    for (index, metric) in METRICS.iter().enumerate() {
        if metric.under_load != Expect::Moves {
            continue;
        }
        let wanted: Vec<String> = match metric.read {
            Reader::Kinds(_) => vec!["get".to_string(), "insert".to_string()],
            Reader::Member(_) | Reader::Cluster(_) => largest
                .keys()
                .filter(|(key, _)| *key == metric.key)
                .map(|(_, series)| series.clone())
                .collect(),
        };
        if wanted.is_empty() {
            flat.push(format!("{}: never read", metric.key));
        }
        for series in wanted {
            let seen = largest.get(&(metric.key, series.clone())).copied().unwrap_or_default();
            if !(seen > 0.0) {
                flat.push(format!("{} ({series}): {seen}", metric.key));
            }
        }
        // and the view's history holds a line of it to draw
        if history.series(index, Duration::from_secs(300), Instant::now()).is_empty() {
            flat.push(format!("{}: no line in the history", metric.key));
        }
    }
    // a metric let off that moved anyway is said, so its reason can be revisited
    let moved: Vec<&str> = METRICS
        .iter()
        .filter(|metric| matches!(metric.under_load, Expect::Quiet(_)))
        .filter(|metric| largest.iter().any(|((key, _), value)| key == &metric.key && *value > 0.0))
        .map(|metric| metric.key)
        .collect();
    eprintln!("let off and moved anyway: {moved:?}");
    assert!(flat.is_empty(), "metrics that should move read zero throughout: {flat:#?}");
    drop(pool);
}

/// A cluster's table scanned through client pages, as the bench scans one by default since
/// [F154](../../../docs/src/features/bench-client-scans.md): every item once, through a client routed by
/// topology, and every page recorded under the member that answered it
///
/// The cluster of one, its scans' wire version activated as a deployment's bootstrap activates it.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_clusters_scan_is_read_through_client_pages() {
    use shoal::shared::protocol::PROTOCOL_VERSION;
    use shoal_loadgen::dataset::Dataset;
    use shoal_loadgen::driver::{send_options, ArmClock, Driver};
    use shoal_loadgen::feed::{prepare, ScanOptions};
    use shoal_loadgen::progress::Progress;
    use shoal_loadgen::scans::{ScanDriver, ScanMember, ScanPath};
    use shoal_loadgen::spec::ReadLevel;
    use shoal_loadgen::window::Window;
    use std::sync::Mutex;
    let storage = tempfile::TempDir::new_in(env!("CARGO_TARGET_TMPDIR")).unwrap();
    let ports = (PEER_PORTS.0 + 20, PEER_PORTS.1 + 20);
    let mut pool = ShoalPool::<Catalog>::start(conf(&storage, ports)).expect("the node starts");
    let addr = pool.ready(Duration::from_secs(60)).expect("the node is ready").to_string();
    initialize(&pool, &addr).await;
    // the scans' wire version activated, as a bootstrap activates the newest
    let response = tokio::task::block_in_place(|| {
        let version = pool.topology().expect("a topology").version;
        pool.admin(AdminRequest {
            op: shoal::uuid::Uuid::new_v4(),
            expected_version: version,
            kind: AdminKind::Activate { wire: PROTOCOL_VERSION },
        })
    })
    .expect("an admin answer");
    assert!(matches!(response.outcome, Ok(AdminOutcome::Applied { .. })), "{:?}", response.outcome);
    // the catalog's preload, through the driver
    let client = Arc::new(Shoal::<CatalogClient>::new(&addr).await.expect("the client connects"));
    let root = std::path::PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("dataset");
    let dataset = Dataset::open::<CatalogClient>(&root).expect("the dataset is usable");
    let tables: Vec<_> = dataset
        .files
        .iter()
        .map(|file| prepare::<CatalogClient>(file, &ScanOptions::default()).expect("the file scans"))
        .collect();
    let driver = Driver::new(vec![client.clone()], tables, send_options(ReadLevel::Default), 4);
    let (preloaded, _) = driver.preload(64, 256, &Progress::none()).await;
    assert_eq!(Window::sum(&preloaded).insert.failed(), 0);
    // a scan through a client routed by topology, under the one member's name
    let routed = Arc::new(
        Shoal::<CatalogClient>::builder()
            .endpoint(&addr)
            .routing(shoal::client::Routing::Topology)
            .build()
            .await
            .expect("a routed client"),
    );
    let scans = ScanDriver::new(vec![ScanMember {
        name: "one".to_string(),
        node: Some(pool.identity().node),
        client: client.clone(),
    }])
    .with_path(ScanPath::Pages, Some(routed));
    // asked until the activation reaches the node's map, which a page below it is refused by name
    let deadline = Instant::now() + Duration::from_secs(30);
    let (end, seconds) = loop {
        let seconds = Arc::new(Mutex::new(Vec::new()));
        let clock = ArmClock::start(Duration::from_secs(120));
        let end = scans.scan_whole("Item", 4, 7, &clock, &seconds).await;
        if end.finished || Instant::now() > deadline {
            break (end, seconds);
        }
        assert!(
            end.failure.as_deref().is_some_and(|why| why.contains("WireVersion")),
            "a cluster's scan failed otherwise: {end:?}"
        );
        tokio::time::sleep(Duration::from_millis(200)).await;
    };
    assert!(end.finished, "{end:?}");
    assert_eq!(end.partitions, 1000, "{end:?}");
    let total = Window::sum(seconds.lock().expect("the seconds").iter());
    let summary = total.summary(end.took);
    let scan = summary.scan.as_ref().expect("the windows saw the scan's pages");
    assert_eq!(scan.members.get("one").map(|member| member.pages), Some(scan.pages), "{:?}", scan.members);
    // the one member leads every group, so every page is a leading copy's
    assert_eq!(scan.members["one"].led, scan.pages);
    // and no page is given a hold, a read, a queue or a pace, which a client's answer does not carry (item 451)
    let timed = [&scan.held, &scan.read, &scan.queued, &scan.paced].map(|times| times.count);
    assert_eq!(timed, [0; 4], "a client's page recorded a time it never measured: {scan:?}");
    pool.exit().expect("the node stops");
}

/// A cluster's ordered scan through the bench is recorded by the pages its tablets read: each under the
/// member that answered it and counted as a leading copy's where that member led, with no hold or read
/// time, which a client's answer does not carry, rather than every page a time of nothing under the
/// driver's first member ([item 451](../../../docs/src/appendix/resolved/ordered-pages-recorded-by-tablet.md))
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_clusters_ordered_scan_is_recorded_by_its_tablets_pages() {
    use shoal::shared::identity::NodeId;
    use shoal::shared::protocol::PROTOCOL_VERSION;
    use shoal_loadgen::dataset::Dataset;
    use shoal_loadgen::driver::{send_options, ArmClock, Driver};
    use shoal_loadgen::feed::{prepare, Preload, ScanOptions};
    use shoal_loadgen::progress::Progress;
    use shoal_loadgen::scans::{ScanDriver, ScanMember, ScanPath, SCAN_KIND};
    use shoal_loadgen::spec::ReadLevel;
    use shoal_loadgen::window::Window;
    use std::sync::Mutex;
    let storage = tempfile::TempDir::new_in(env!("CARGO_TARGET_TMPDIR")).unwrap();
    let ports = (PEER_PORTS.0 + 30, PEER_PORTS.1 + 30);
    let mut pool = ShoalPool::<Catalog>::start(conf(&storage, ports)).expect("the node starts");
    let addr = pool.ready(Duration::from_secs(60)).expect("the node is ready").to_string();
    initialize(&pool, &addr).await;
    // the ordered pages' wire version activated, as a bootstrap activates the newest
    let response = tokio::task::block_in_place(|| {
        let version = pool.topology().expect("a topology").version;
        pool.admin(AdminRequest {
            op: shoal::uuid::Uuid::new_v4(),
            expected_version: version,
            kind: AdminKind::Activate { wire: PROTOCOL_VERSION },
        })
    })
    .expect("an admin answer");
    assert!(matches!(response.outcome, Ok(AdminOutcome::Applied { .. })), "{:?}", response.outcome);
    // the readings preloaded whole, every sensor's placement value kept
    let client = Arc::new(Shoal::<CatalogClient>::new(&addr).await.expect("the client connects"));
    let root = std::path::PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("dataset-ordered");
    let dataset = Dataset::open::<CatalogClient>(&root).expect("the dataset is usable");
    let options = ScanOptions {
        preload: Preload::Percent(100.0),
        ..ScanOptions::default()
    };
    let tables: Vec<_> = dataset
        .files
        .iter()
        .map(|file| prepare::<CatalogClient>(file, &options).expect("the file scans"))
        .collect();
    let placements = tables[0].placements();
    let driver = Driver::new(vec![client.clone()], tables, send_options(ReadLevel::Default), 4);
    let (preloaded, _) = driver.preload(64, 256, &Progress::none()).await;
    assert_eq!(Window::sum(&preloaded).insert.failed(), 0);
    // the scans through a client routed by topology, the driver's first member one that answers nothing
    let routed = Arc::new(
        Shoal::<CatalogClient>::builder()
            .endpoint(&addr)
            .routing(shoal::client::Routing::Topology)
            .build()
            .await
            .expect("a routed client"),
    );
    let members = vec![
        ScanMember {
            name: "first".to_string(),
            node: Some(NodeId(shoal::uuid::Uuid::from_u128(1))),
            client: client.clone(),
        },
        ScanMember {
            name: "one".to_string(),
            node: Some(pool.identity().node),
            client: client.clone(),
        },
    ];
    let scans = ScanDriver::new(members)
        .with_path(ScanPath::Pages, Some(routed))
        .with_placements([("Reading".to_string(), Arc::new(placements))].into_iter().collect());
    // every sensor's days in turn, entries and whole rows, each asked until the activation reaches the node's
    // map, which a page below it is refused by name
    for rows in [false, true] {
        let deadline = Instant::now() + Duration::from_secs(30);
        let (end, seconds) = loop {
            let seconds = Arc::new(Mutex::new(Vec::new()));
            let clock = ArmClock::start(Duration::from_secs(120));
            let end = scans.order_every_client("Reading", rows, 3, &clock, &seconds).await;
            if end.finished || Instant::now() > deadline {
                break (end, seconds);
            }
            assert!(
                end.failure.as_deref().is_some_and(|why| why.contains("WireVersion")),
                "a cluster's ordered scan failed otherwise: {end:?}"
            );
            tokio::time::sleep(Duration::from_millis(200)).await;
        };
        assert!(end.finished, "rows {rows}: {end:?}");
        assert_eq!(end.partitions, 600, "rows {rows}: {end:?}");
        let total = Window::sum(seconds.lock().expect("the seconds").iter());
        let summary = total.summary(end.took);
        let scan = summary.scan.as_ref().expect("the windows saw the scans' pages");
        // every page its tablets read, each under the member that answered it, none under the first member's name
        assert_eq!(scan.pages, end.pages, "rows {rows}: {scan:?}");
        assert_eq!(scan.rows, 600, "rows {rows}: {scan:?}");
        assert_eq!(
            scan.members.keys().map(String::as_str).collect::<Vec<_>>(),
            ["one"],
            "rows {rows}: a page was recorded under a member that did not answer it"
        );
        // the one member leads every group, so every page is a leading copy's
        assert_eq!((scan.members["one"].pages, scan.members["one"].led), (scan.pages, scan.pages), "rows {rows}");
        // and no page is given a time its answer does not carry
        let timed = [&scan.held, &scan.read, &scan.queued, &scan.paced].map(|times| times.count);
        assert_eq!(timed, [0; 4], "rows {rows}: an ordered page recorded a time it never measured: {scan:?}");
        // while each take of the merge's entries or rows is timed as one of the scan's operations
        assert!(summary.kinds[SCAN_KIND].ok >= 6, "rows {rows}: {:?}", summary.kinds[SCAN_KIND]);
    }
    pool.exit().expect("the node stops");
}

/// Activate a cluster of one's newest wire, as a deployment's bootstrap activates it
///
/// # Arguments
///
/// * `pool` - The node
fn activate_newest(pool: &ShoalPool<Catalog>) {
    use shoal::shared::protocol::PROTOCOL_VERSION;
    // the newest wire, against the version the node holds now
    let response = tokio::task::block_in_place(|| {
        let version = pool.topology().expect("a topology").version;
        pool.admin(AdminRequest {
            op: shoal::uuid::Uuid::new_v4(),
            expected_version: version,
            kind: AdminKind::Activate { wire: PROTOCOL_VERSION },
        })
    })
    .expect("an admin answer");
    assert!(matches!(response.outcome, Ok(AdminOutcome::Applied { .. })), "{:?}", response.outcome);
}

/// A capture's arm at each latency level records its requests and its waits under its level
/// ([F180](../../../docs/src/features/bench-latency-levels.md))
///
/// A cluster of one with no authentication, which allows Critical, its newest wire activated: three arms of gets,
/// one a level, each named and marked by its level. In each arm's server series its own level's answers grow and are
/// timed; a level no arm has asked for yet reads nothing, and the first arm's level grows no further in the last
/// arm, whose window opens a whole arm after the first arm's last answer.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_captures_arm_at_each_level_records_its_requests_and_waits_under_its_level() {
    use shoal::shared::levels::LatencyLevel;
    use shoal::shared::protocol::stats::LevelsFigures;
    use shoal_loadgen::results::ServerSample;
    let storage = tempfile::TempDir::new_in(env!("CARGO_TARGET_TMPDIR")).unwrap();
    let ports = (PEER_PORTS.0 + 40, PEER_PORTS.1 + 40);
    let mut pool = ShoalPool::<Catalog>::start(conf(&storage, ports)).expect("the node starts");
    let addr = pool.ready(Duration::from_secs(60)).expect("the node is ready").to_string();
    initialize(&pool, &addr).await;
    activate_newest(&pool);
    let out = tempfile::TempDir::new_in(env!("CARGO_TARGET_TMPDIR")).unwrap();
    let dataset = format!("{}/dataset", env!("CARGO_MANIFEST_DIR"));
    let dir = out.path().join("levels").display().to_string();
    // gets at each level, an arm a level, each long enough for the node's figures to be sampled
    bench(&[
        "run", "--addr", &addr, "--dataset", &dataset, "--workloads", "read100", "--levels",
        "critical,standard,bulk", "--bundles", "1", "--duration", "6", "--warmup", "0", "--runs", "1",
        "--workers", "2", "--on-exhaust", "wrap", "--yes-write", "--allow-dirty", "--basic", "--out", &dir,
    ])
    .await
    .expect("the run finishes");
    let capture = Capture::read(&out.path().join("levels")).expect("a capture");
    assert!(capture.complete, "{:?}", capture.error);
    assert_eq!(capture.spec.levels, LatencyLevel::ALL.to_vec());
    assert_eq!(capture.arms.len(), 3, "{:?}", capture.arms.iter().map(|arm| &arm.id).collect::<Vec<_>>());
    // the one member's figures by level in a sample, none before it counted any
    let figures = |sample: &ServerSample| -> LevelsFigures { sample.levels.values().next().copied().unwrap_or_default() };
    // the index each level's arm ran at, the arms kept in the order they ran
    let ran_at = |level: LatencyLevel| {
        capture.arms.iter().position(|arm| arm.level == Some(level)).unwrap_or_else(|| panic!("no arm at {level:?}"))
    };
    for (index, arm) in capture.arms.iter().enumerate() {
        // each arm named and marked by its level
        let level = arm.level.unwrap_or_else(|| panic!("{} names no level", arm.id.0));
        assert_eq!(arm.id.0, format!("read100/b1/at-{}/none", level.name()));
        let series = &arm.runs[0].server_series;
        let (first, last) = match (series.first(), series.last()) {
            (Some(first), Some(last)) => (figures(first), figures(last)),
            _ => panic!("{} has no server series", arm.id.0),
        };
        let grown = |level: LatencyLevel| last.of(level).answers.saturating_sub(first.of(level).answers);
        // its requests counted at its level as it ran, and timed there
        assert!(grown(level) > 0, "{}'s answers never grew at its level: {series:?}", arm.id.0);
        assert!(
            series.iter().any(|sample| figures(sample).of(level).p99_us.is_some()),
            "{}'s waits were never timed at its level: {series:?}",
            arm.id.0
        );
        // and Critical and Bulk, which nothing but their arm asks for, counted nowhere else
        for other in [LatencyLevel::Critical, LatencyLevel::Bulk] {
            if other == level {
                continue;
            }
            let other_at = ran_at(other);
            if other_at > index {
                // a level whose arm has not run yet reads nothing at all
                assert!(
                    series.iter().all(|sample| figures(sample).of(other).answers == 0),
                    "{} counted {other:?} answers before any were asked for: {series:?}",
                    arm.id.0
                );
            } else if other_at + 1 < index {
                // and one whose arm ended a whole arm ago grows no further
                assert_eq!(grown(other), 0, "{} counted {other:?} answers after its arm: {series:?}", arm.id.0);
            }
        }
    }
    pool.exit().expect("the node stops");
}

/// A client's scan at a latency level is counted at that level, apart from a scan at another, and the levels' pages
/// add up to every page the node answered ([F180](../../../docs/src/features/bench-latency-levels.md))
///
/// The scan driver a bench's scan arm reads through, its level set as a scan arm at a level sets it.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_scan_arm_at_a_level_records_its_pages_under_it() {
    use shoal::shared::levels::LatencyLevel;
    use shoal_loadgen::dataset::Dataset;
    use shoal_loadgen::driver::{send_options, ArmClock, Driver};
    use shoal_loadgen::feed::{prepare, ScanOptions};
    use shoal_loadgen::progress::Progress;
    use shoal_loadgen::scans::{ScanDriver, ScanMember, ScanPath};
    use shoal_loadgen::spec::ReadLevel;
    use shoal_loadgen::window::Window;
    use std::sync::Mutex;
    let storage = tempfile::TempDir::new_in(env!("CARGO_TARGET_TMPDIR")).unwrap();
    let ports = (PEER_PORTS.0 + 50, PEER_PORTS.1 + 50);
    let mut pool = ShoalPool::<Catalog>::start(conf(&storage, ports)).expect("the node starts");
    let addr = pool.ready(Duration::from_secs(60)).expect("the node is ready").to_string();
    initialize(&pool, &addr).await;
    activate_newest(&pool);
    // the catalog's preload, through the driver
    let client = Arc::new(Shoal::<CatalogClient>::new(&addr).await.expect("the client connects"));
    let root = std::path::PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("dataset");
    let dataset = Dataset::open::<CatalogClient>(&root).expect("the dataset is usable");
    let tables: Vec<_> = dataset
        .files
        .iter()
        .map(|file| prepare::<CatalogClient>(file, &ScanOptions::default()).expect("the file scans"))
        .collect();
    let driver = Driver::new(vec![client.clone()], tables, send_options(ReadLevel::Default), 4);
    let (preloaded, _) = driver.preload(64, 256, &Progress::none()).await;
    assert_eq!(Window::sum(&preloaded).insert.failed(), 0);
    // a scan driver through a client routed by topology, at Standard and at Bulk
    let routed = Arc::new(
        Shoal::<CatalogClient>::builder()
            .endpoint(&addr)
            .routing(shoal::client::Routing::Topology)
            .build()
            .await
            .expect("a routed client"),
    );
    let scans = ScanDriver::new(vec![ScanMember {
        name: "one".to_string(),
        node: Some(pool.identity().node),
        client: client.clone(),
    }])
    .with_path(ScanPath::Pages, Some(routed));
    let (standard, bulk) = (scans.at_level(Some(LatencyLevel::Standard)), scans.at_level(Some(LatencyLevel::Bulk)));
    assert_eq!(standard.level(), Some(LatencyLevel::Standard));
    // a whole scan at Standard, asked until the activation reaches the node's map
    let deadline = Instant::now() + Duration::from_secs(30);
    let at_standard = loop {
        let clock = ArmClock::start(Duration::from_secs(120));
        let end = standard.scan_whole("Item", 4, 7, &clock, &Arc::new(Mutex::new(Vec::new()))).await;
        if end.finished || Instant::now() > deadline {
            break end;
        }
        assert!(
            end.failure.as_deref().is_some_and(|why| why.contains("WireVersion")),
            "a scan failed otherwise: {end:?}"
        );
        tokio::time::sleep(Duration::from_millis(200)).await;
    };
    assert!(at_standard.finished, "{at_standard:?}");
    // then twice at Bulk
    for _ in 0..2 {
        let clock = ArmClock::start(Duration::from_secs(120));
        let end = bulk.scan_whole("Item", 4, 7, &clock, &Arc::new(Mutex::new(Vec::new()))).await;
        assert!(end.finished, "{end:?}");
    }
    // the node's figures, read until a report holds every page of all three scans
    let deadline = Instant::now() + Duration::from_secs(30);
    let (levels, answered) = loop {
        let view = shoaladm::cluster::stats::read_stats(&client, None).await.expect("the node's figures");
        let stats = view.members.iter().find_map(shoaladm::cluster::stats::live).cloned();
        if let Some(stats) = &stats {
            let levels = stats.levels;
            if levels.bulk.pages >= 2 * at_standard.pages && levels.standard.pages >= at_standard.pages {
                break (levels, stats.scans.client.answered);
            }
        }
        assert!(Instant::now() < deadline, "the scans' pages were never counted at their levels: {stats:?}");
        tokio::time::sleep(Duration::from_millis(250)).await;
    };
    // each scan's pages at its own level, none at Critical, and every page the node answered at some level
    assert_eq!(levels.critical.pages, 0, "{levels:?}");
    assert_eq!(levels.critical.pages + levels.standard.pages + levels.bulk.pages, answered, "{levels:?}");
    pool.exit().expect("the node stops");
}
