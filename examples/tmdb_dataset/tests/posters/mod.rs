//! A standalone node with a bucket of 10,000 posters in 100 directories, which a test walks, and of samples of each kind
//! of object a preview tells apart, which another opens. `examples/bucket_browser.rs` opens the UI on both

// each of the programs that share this uses a part of it
#![allow(dead_code)]

use image::{DynamicImage, ImageFormat, Rgb, RgbImage};
use shoal::client::{PutOptions, Shoal};
use shoal::server::conf::{Conf, DefaultStorageSettings, Networking, Resources, Storage, TraceLevel, Tracing};
use shoal::server::devices::probe::{self, ProbeOverride};
use shoal::shared::devices::DeviceSpec;
use shoal::shared::objects::Attributes;
use shoal::shared::pools::{PoolSpec, Redundancy};
use shoal::storage::fs::conf::{
    FileSystemLatencyWriterConf, FileSystemTableConf, FileSystemThroughputWriterConf,
};
use std::io::Cursor;
use std::path::Path;
use std::sync::Arc;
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
pub fn conf(dir: &Path) -> Conf {
    // both of the table storage's paths under the one directory
    let filesystem = FileSystemTableConf::default()
        .latency_sensitive(FileSystemLatencyWriterConf::default().path(dir))
        .throughput_sensitive(FileSystemThroughputWriterConf::default().path(dir));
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

/// The same node with a device, which an object too long to be kept in its row is written to
///
/// The device is a directory beside the tables', where a deployment's is a disk's own, so what the node would measure of its
/// filesystem is told to it.
///
/// # Arguments
///
/// * `dir` - Where it keeps its files
pub fn conf_with_a_device(dir: &Path) -> Conf {
    probe::set_override(Some(ProbeOverride {
        filesystem: Some("xfs".to_owned()),
        rotational: Vec::new(),
        shared_filesystem: true,
        write_cache: None,
        write_cache_unknown: false,
        every_device_rotational: false,
    }));
    // apart, since a node claims a directory for its tables only if it holds nothing
    let (tables, device) = (dir.join("tables"), dir.join("device"));
    std::fs::create_dir_all(&tables).expect("the tables' directory");
    std::fs::create_dir_all(&device).expect("the device's directory");
    let mut conf = conf(&tables);
    conf.storage = conf.storage.device(DeviceSpec::new(device, "ssd"));
    conf.resources = conf.resources.object_cpus(vec![2]).memory("2GiB").expect("a memory limit");
    conf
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

/// A still, as an image in a format: a corner of each of four colours, and a white disc in the middle
///
/// It has no noise, so it is small enough to be kept in its row.
///
/// # Arguments
///
/// * `format` - What to write it as
pub fn still(format: ImageFormat) -> Vec<u8> {
    let (width, height) = (640u32, 360u32);
    let image = RgbImage::from_fn(width, height, |x, y| {
        let (left, right) = (x < height / 4, x >= width - height / 4);
        let (top, bottom) = (y < height / 4, y >= height - height / 4);
        let (across, down) = (x.abs_diff(width / 2), y.abs_diff(height / 2));
        match (left, right, top, bottom) {
            (true, _, true, _) => Rgb([220, 30, 30]),
            (_, true, true, _) => Rgb([30, 200, 30]),
            (true, _, _, true) => Rgb([30, 60, 220]),
            (_, true, _, true) => Rgb([230, 210, 30]),
            _ if across * across + down * down < (height / 4).pow(2) => Rgb([255, 255, 255]),
            // a sky that darkens downwards
            _ => Rgb([40, 60, 160 - (y / 4) as u8]),
        }
    });
    let mut bytes = Cursor::new(Vec::new());
    DynamicImage::from(image).write_to(&mut bytes, format).expect("an image in memory");
    bytes.into_inner()
}

/// An object of each kind a preview tells apart, by its path: a JSON with everything an object can say of itself, a text,
/// bytes that are neither, and an image in each format
pub fn samples() -> Vec<(&'static str, Attributes, Vec<u8>)> {
    let of = |content_type: &str| Attributes { content_type: content_type.to_owned(), ..Attributes::default() };
    let said = Attributes {
        content_encoding: "identity".to_owned(),
        cache_control: "max-age=3600".to_owned(),
        user: vec![("source".to_owned(), "tmdb".to_owned()), ("reviewed".to_owned(), "2026-12-23".to_owned())],
        tags: vec![("genre".to_owned(), "crime".to_owned())],
        ..of("application/json")
    };
    let film = br#"{"title":"Heat","year":1995,"score":7.90,"cast":["Al Pacino","Robert De Niro"],"sequel":null}"#;
    let notes: String = (1..=200).map(|scene| format!("scene {scene}: notes on what is shot\n")).collect();
    vec![
        ("samples/film.json", said, film.to_vec()),
        ("samples/notes.txt", of("text/plain"), notes.into_bytes()),
        ("samples/reel.bin", of("application/octet-stream"), (0..4_096u32).map(|at| (at % 256) as u8).collect()),
        ("samples/still.jpg", of("image/jpeg"), still(ImageFormat::Jpeg)),
        ("samples/still.png", of("image/png"), still(ImageFormat::Png)),
    ]
}

/// Put every sample
///
/// # Arguments
///
/// * `shoal` - The client to put them through
pub async fn fill_samples(shoal: &Arc<Shoal<TmdbClient>>) {
    for (path, attributes, bytes) in samples() {
        let options = PutOptions::default().attributes(attributes);
        let put = shoal.bucket::<Posters>().put_with(path, &bytes, &options).await;
        put.expect("the node took the sample");
    }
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
