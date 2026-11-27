//! A table arm offered at a rate, against a node started in process ([F170](../../../docs/src/features/bench-offered-rate.md))
//!
//! An arm whose workload `--rate` names sends on a schedule, as the paced stream does, rather than
//! as fast as answers come back. This test holds `shoaladm bench run` to a capture whose offered arm
//! sent its rate and says so, beside a closed loop arm that ran as it always did.

use bench_dataset::{Catalog, CatalogClient};
use clap::Parser;
use shoal::server::conf::{Conf, DefaultStorageSettings, Networking, Resources, Storage};
use shoal::storage::fs::conf::{
    FileSystemLatencyWriterConf, FileSystemTableConf, FileSystemThroughputWriterConf,
};
use shoal::ShoalPool;
use shoal_loadgen::results::Capture;
use shoaladm::cli::{Cli, Command};
use std::time::Duration;

/// A two shard server's config, storing under cargo's target directory
///
/// # Arguments
///
/// * `dir` - Where the server stores its tables
fn conf(dir: &tempfile::TempDir) -> Conf {
    // any port, two shards, and a real filesystem for direct I/O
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
                            .throughput_sensitive(FileSystemThroughputWriterConf::default().path(dir.path())),
                    ),
                ),
        )
}

/// `shoaladm bench run --rate` offers the workload it names at its rate, a second of each worker's
/// share in flight, writes the rate into the capture's arm, and leaves the other workload a closed
/// loop at its own depth
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_arm_offered_at_a_rate_sends_at_it() {
    // a node serving the catalog, in this process
    let storage = tempfile::TempDir::new_in(env!("CARGO_TARGET_TMPDIR")).unwrap();
    let mut pool = ShoalPool::<Catalog>::start(conf(&storage)).expect("the node starts");
    let addr = pool.ready(Duration::from_secs(30)).expect("the node is ready").to_string();
    let out = tempfile::TempDir::new_in(env!("CARGO_TARGET_TMPDIR")).unwrap();
    let dataset = format!("{}/dataset", env!("CARGO_MANIFEST_DIR"));
    let dir = out.path().join("offered").display().to_string();
    // rw50 offered at sixty a second over two workers, read100 as fast as answers come
    let cli = Cli::try_parse_from([
        "shoaladm", "--project", env!("CARGO_MANIFEST_DIR"), "bench", "run", "--addr", &addr,
        "--dataset", &dataset, "--workloads", "read100,rw50", "--bundles", "1", "--rate", "rw50=60",
        "--duration", "3", "--warmup", "1", "--runs", "1", "--workers", "2", "--on-exhaust", "wrap",
        "--yes-write", "--allow-dirty", "--basic", "--out", &dir,
    ])
    .unwrap();
    let Command::Bench(command) = cli.command else {
        panic!("not a bench command");
    };
    shoaladm::bench::run::<CatalogClient>(&cli.project, command).await.expect("the run finishes");
    let capture = Capture::read(&out.path().join("offered")).expect("a capture");
    assert!(capture.complete, "{:?}", capture.error);
    assert_eq!(capture.spec.rates.get("rw50"), Some(&60.0));
    // the offered arm says its rate, keeps a second of each worker's thirty in flight, and sent the
    // rate over its measured time, within a fifth, losing nothing
    let offered = capture.arms.iter().find(|arm| arm.workload == "rw50").expect("the rw50 arm");
    assert_eq!((offered.rate, offered.in_flight), (Some(60.0), 30));
    for run in &offered.runs {
        let measured = &run.measured;
        let sent = measured.read.per_sec + measured.insert.per_sec;
        assert!((sent - 60.0).abs() <= 12.0, "{}: sent {sent} a second: {measured:?}", offered.id);
        assert_eq!(measured.read.failed() + measured.insert.failed(), 0, "{}: {measured:?}", offered.id);
        assert!(measured.insert.per_sec > 0.0, "{}: {measured:?}", offered.id);
    }
    // the closed loop beside it ran at its own depth, with no rate, and far faster than the offered arm
    let closed = capture.arms.iter().find(|arm| arm.workload == "read100").expect("the read100 arm");
    assert_eq!((closed.rate, closed.in_flight), (None, 4));
    for run in &closed.runs {
        assert!(run.measured.read.per_sec > 600.0, "{}: {:?}", closed.id, run.measured);
    }
    // and show prints the offered arm's rate beside its id
    let shown = shoaladm::bench::store::show_lines(&capture).join("\n");
    assert!(shown.contains("rw50/b1/none offered at 60/s"), "{shown}");
    drop(pool);
}
