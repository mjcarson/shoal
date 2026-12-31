//! X25's listing: what a rebuild, a backfill or a light scrub reads of a slice's lane stripes, timed
//!
//! [W20](../../docs/src/future-work/volumes/placement-under-a-writer.md) lists a group's stripes at a
//! position before it copies or compares them: every stripe's block labels and checksums, which a
//! lane chunk keeps in its header and entry blocks ([`crate::holder::chunk`]).
//! [X25](../../docs/src/future-work/volumes/spikes.md#x25-a-volume-pools-geometry) asks whether 1 MiB
//! stripes' listings, four times the files of 4 MiB stripes' with fewer entry blocks each, make that
//! too slow. This lists a holder's chunks directory as such a task would:
//!
//! 1. the directory is read, every chunk named (a `.new` one is not yet made);
//! 2. each chunk is opened for direct I/O, its header and entry blocks read in one read from its
//!    start, its header checked against the geometry and its entries decoded, and it is closed,
//!    `depth` chunks at a time on one glommio executor.
//!
//! Only those two steps are timed. After them each chunk's length and the space its filesystem gave
//! it are read, for what a TiB of stripes costs beside its data.

use std::os::unix::fs::MetadataExt;
use std::path::{Path, PathBuf};
use std::time::Instant;

use color_eyre::eyre::eyre;
use futures::stream::{self, StreamExt};
use glommio::io::{DmaFile, OpenOptions};
use glommio::{LocalExecutorBuilder, Placement};
use serde::Serialize;

use crate::holder::chunk::{decode_entry_block, ChunkHeader, Entry};
use crate::wire::{Geometry, Label, BLOCK};

/// How many refusals a report spells out; the rest are only counted
const SPELLED: usize = 10;

/// The bytes of a TiB, which a listing's time is projected to
const TIB: f64 = (1u64 << 40) as f64;

/// How a listing is run
#[derive(Debug, Clone)]
pub struct ListConf {
    /// The chunks directory: a holder's `<dir>/chunks`
    pub dir: PathBuf,
    /// The geometry its chunks were made at
    pub geometry: Geometry,
    /// How many chunks are read at once
    pub depth: usize,
    /// The cpu the executor is pinned to, or none to leave it unbound
    pub cpu: Option<usize>,
    /// The memory its executor's ring registers for I/O buffers
    pub io_memory: usize,
}

/// What a listing found and what it took
#[derive(Debug, Clone, Serialize)]
pub struct ListReport {
    /// The directory listed
    pub dir: String,
    /// The geometry its chunks were read at
    pub geometry: &'static str,
    /// Chunks read at once
    pub depth: usize,
    /// Chunks listed: their headers matched the geometry
    pub stripes: u64,
    /// Chunks refused: a header of another geometry, or a read that failed
    pub refused: u64,
    /// Blocks the listed chunks hold an entry for
    pub blocks: u64,
    /// Of them, those holding a label: written at least once
    pub labelled_blocks: u64,
    /// The highest label any listed chunk holds
    pub highest_label: String,
    /// The bytes read from the chunks: a header and its entry blocks each
    pub bytes_read: u64,
    /// The seconds the directory and every chunk's read took
    pub secs: f64,
    /// Microseconds a stripe
    pub us_a_stripe: f64,
    /// The seconds a TiB of stripes would take at this pace
    pub secs_a_tib: f64,
    /// A chunk's header and entry blocks: every byte of it that is not data
    pub header_bytes_a_chunk: u64,
    /// A chunk file's length
    pub chunk_len: u64,
    /// Every listed chunk's length
    pub file_bytes: u64,
    /// The space the filesystem gave them, from their allocated blocks
    pub allocated_bytes: u64,
    /// That space a chunk
    pub allocated_a_chunk: f64,
    /// The first few refusals, as they were found
    pub errors: Vec<String>,
}

/// What one chunk's listing read
struct Listed {
    /// Blocks holding a label
    labelled: u64,
    /// The highest label among them
    highest: Label,
}

/// List a chunks directory on an executor of its own, pinned if asked
///
/// # Arguments
///
/// * `conf` - How the listing is run
///
/// # Errors
///
/// When the executor cannot be built, or the directory cannot be read.
pub fn run(conf: &ListConf) -> color_eyre::Result<ListReport> {
    // the executor, on its cpu when one is given, as a slice's executor would run
    let placement = conf.cpu.map_or(Placement::Unbound, Placement::Fixed);
    let (dir, geometry, depth) = (conf.dir.clone(), conf.geometry, conf.depth.max(1));
    let handle = LocalExecutorBuilder::new(placement)
        .name("x25-list")
        .io_memory(conf.io_memory)
        .ring_depth(256)
        .spawn(move || async move { list(&dir, geometry, depth).await })
        .map_err(|error| eyre!("the listing's executor: {error}"))?;
    handle
        .join()
        .map_err(|error| eyre!("the listing's executor ended: {error}"))?
}

/// List a chunks directory: read it, read every chunk's header and entry blocks `depth` at a time,
/// then read each chunk's allocation untimed
///
/// # Arguments
///
/// * `dir` - The chunks directory
/// * `geometry` - The geometry its chunks were made at
/// * `depth` - How many chunks are read at once
///
/// # Errors
///
/// When the directory cannot be read.
pub async fn list(dir: &Path, geometry: Geometry, depth: usize) -> color_eyre::Result<ListReport> {
    // the clock starts before the directory is read, as a listing task's would
    let started = Instant::now();
    let mut paths = Vec::new();
    for entry in std::fs::read_dir(dir).map_err(|error| eyre!("reading {}: {error}", dir.display()))? {
        let entry = entry.map_err(|error| eyre!("reading {}: {error}", dir.display()))?;
        // a chunk is named once made whole; a `.new` one is still being made
        let name = entry.file_name();
        let name = name.to_string_lossy();
        if name.starts_with('v') && !name.ends_with(".new") {
            paths.push(entry.path());
        }
    }
    // every chunk's header and entry blocks, depth at a time
    let outcomes: Vec<(PathBuf, Result<Listed, String>)> = stream::iter(paths)
        .map(|path| async move {
            let listed = list_one(&path, geometry).await;
            (path, listed)
        })
        .buffer_unordered(depth.max(1))
        .collect()
        .await;
    let secs = started.elapsed().as_secs_f64();
    // what was found, then each listed chunk's length and allocation, untimed
    let mut stripes = 0u64;
    let mut labelled = 0u64;
    let mut highest = Label::NONE;
    let mut file_bytes = 0u64;
    let mut allocated = 0u64;
    let mut errors = Vec::new();
    for (path, outcome) in &outcomes {
        match outcome {
            Ok(listed) => {
                stripes += 1;
                labelled += listed.labelled;
                highest = highest.max(listed.highest);
                if let Ok(meta) = std::fs::metadata(path) {
                    file_bytes += meta.len();
                    allocated += meta.blocks() * 512;
                }
            }
            Err(why) if errors.len() < SPELLED => errors.push(format!("{}: {why}", path.display())),
            Err(_) => (),
        }
    }
    let refused = outcomes.len() as u64 - stripes;
    let header = geometry.units_at();
    let data = stripes as f64 * geometry.stripe_bytes() as f64;
    Ok(ListReport {
        dir: dir.display().to_string(),
        geometry: geometry.name(),
        depth,
        stripes,
        refused,
        blocks: stripes * u64::from(geometry.stripe_blocks()),
        labelled_blocks: labelled,
        highest_label: highest.to_string(),
        bytes_read: stripes * header,
        secs,
        us_a_stripe: if stripes == 0 { 0.0 } else { secs * 1e6 / stripes as f64 },
        secs_a_tib: if data > 0.0 { secs * TIB / data } else { 0.0 },
        header_bytes_a_chunk: header,
        chunk_len: geometry.chunk_len(),
        file_bytes,
        allocated_bytes: allocated,
        allocated_a_chunk: if stripes == 0 {
            0.0
        } else {
            allocated as f64 / stripes as f64
        },
        errors,
    })
}

/// Open a chunk for direct I/O without touching its access time where the filesystem lets us
///
/// # Arguments
///
/// * `path` - The chunk
///
/// # Errors
///
/// When it cannot be opened at all.
async fn open(path: &Path) -> Result<DmaFile, String> {
    // no access time first, which only the file's owner may ask for, then as anyone may
    let quiet = OpenOptions::new()
        .read(true)
        .custom_flags(libc::O_NOATIME)
        .dma_open(path)
        .await;
    match quiet {
        Ok(file) => Ok(file),
        Err(_) => OpenOptions::new()
            .read(true)
            .dma_open(path)
            .await
            .map_err(|error| format!("opening it: {error}")),
    }
}

/// List one chunk: its header and entry blocks in one read, the header checked and the entries
/// decoded, then closed
///
/// # Arguments
///
/// * `path` - The chunk
/// * `geometry` - The geometry it must have
///
/// # Errors
///
/// When it cannot be opened or read, or its header is not a chunk of this geometry.
async fn list_one(path: &Path, geometry: Geometry) -> Result<Listed, String> {
    // the header and every entry block, from the chunk's start, in one read
    let file = open(path).await?;
    let len = geometry.units_at() as usize;
    let read = file.read_at_aligned(0, len).await;
    let _ = file.close().await;
    let read = read.map_err(|error| format!("reading its header: {error}"))?;
    if read.len() < len {
        return Err(format!("{} bytes of a {len} byte header", read.len()));
    }
    // the header against the geometry, then every block's entry
    ChunkHeader::decode(&read[..BLOCK as usize], geometry)?;
    let mut entries = vec![Entry::default(); geometry.stripe_blocks() as usize];
    for index in 0..geometry.entry_blocks() as usize {
        let at = (1 + index) * BLOCK as usize;
        decode_entry_block(geometry, &read[at..at + BLOCK as usize], index, &mut entries);
    }
    let labelled = entries.iter().filter(|entry| !entry.label.is_none()).count() as u64;
    let highest = entries.iter().map(|entry| entry.label).max().unwrap_or(Label::NONE);
    Ok(Listed { labelled, highest })
}
