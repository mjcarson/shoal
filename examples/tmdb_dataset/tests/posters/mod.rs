//! A standalone node with a bucket of 10,000 posters in 100 directories, which a test walks and
//! `examples/bucket_browser.rs` opens the UI on

use shoal::client::{PutOptions, Shoal};
use shoal::server::conf::{Conf, DefaultStorageSettings, Networking, Resources, Storage, TraceLevel, Tracing};
use shoal::shared::objects::Attributes;
use shoal::shared::pools::{PoolSpec, Redundancy};
use shoal::storage::fs::conf::{
    FileSystemLatencyWriterConf, FileSystemTableConf, FileSystemThroughputWriterConf,
};
use std::sync::Arc;
use tempfile::TempDir;
use tmdb_dataset::{Posters, TmdbClient};

/// How many posters there are
pub const POSTERS: u64 = 10_000;

/// How many genres they are of, a directory each
pub const GENRES: u64 = 10;

/// How many shelves each genre has, a directory each
pub const SHELVES: u64 = 10;

/// How many posters are put at once
const PUTS: u64 = 64;

/// The config of a standalone node of one shard on whatever port is free, which logs nothing over a UI
///
/// # Arguments
///
/// * `dir` - Where it keeps its files
pub fn conf(dir: &TempDir) -> Conf {
    // both of the table storage's paths under the one directory
    let filesystem = FileSystemTableConf::default()
        .latency_sensitive(FileSystemLatencyWriterConf::default().path(dir.path()))
        .throughput_sensitive(FileSystemThroughputWriterConf::default().path(dir.path()));
    // the posters in a pool that keeps each in its row, so the node needs no device
    let storage = Storage::default()
        .default_settings(DefaultStorageSettings::default().filesystem(filesystem))
        .pool("local", PoolSpec::new("ssd", Redundancy::Replicas(1)).inline(16 << 10))
        .bind("Posters", "local");
    let resources = Resources::default().cores(1).memory("512MiB").expect("a memory limit");
    Conf::default()
        .resources(resources)
        .networking(Networking::default().port(0))
        .storage(storage)
        .tracing(Tracing::default().level(TraceLevel::Off))
}

/// The path of a poster, each genre's shelves taking one in turn
///
/// # Arguments
///
/// * `at` - The poster's number
pub fn path(at: u64) -> String {
    format!("genre-{}/shelf-{}/film-{at:05}.png", at % GENRES, at / GENRES % SHELVES)
}

/// How many bytes a poster is, no two of one shelf the same
///
/// # Arguments
///
/// * `at` - The poster's number
pub fn size(at: u64) -> u64 {
    // seven has no factor in common with a hundred, so the hundred posters of a shelf get a hundred sizes
    100 + at / (GENRES * SHELVES) * 7 % 100 * 20 + at % GENRES
}

/// Put every poster, several at once
///
/// # Arguments
///
/// * `shoal` - The client to put them through
pub async fn fill(shoal: &Arc<Shoal<TmdbClient>>) {
    let putting: Vec<_> = (0..PUTS)
        .map(|first| {
            let shoal = shoal.clone();
            tokio::spawn(async move {
                let attributes = Attributes { content_type: "image/png".to_owned(), ..Attributes::default() };
                let options = PutOptions::default().attributes(attributes);
                // every one of these takes its turn at the posters
                for at in (first..POSTERS).step_by(PUTS as usize) {
                    let bytes = vec![0x5a; size(at) as usize];
                    let put = shoal.bucket::<Posters>().put_with(&path(at), &bytes, &options).await;
                    put.expect("the node took the poster");
                }
            })
        })
        .collect();
    for puts in putting {
        puts.await.expect("a task putting posters panicked");
    }
}
