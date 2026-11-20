//! An order index's manifest: which runs make it up, its commit point
//! ([F162](../../../../../../../docs/src/features/order-index-storage.md))
//!
//! A run is part of an index only once a durable manifest names it, and a run file no manifest names
//! is one a crash left, removed when the index is next opened. The manifest is one page, written to a
//! temp file, synced, renamed over the last and the directory synced, all through the ring; it never
//! names a generation, since the standalone path numbers its logs from one at every start.
//!
//! ```text
//! manifest [head][magic u64][format u8][reserved 7][next run u64][run id u64, level u8]...
//! ```

use futures::AsyncWriteExt;
use glommio::io::{DmaStreamWriterBuilder, OpenOptions};
use std::collections::HashSet;
use std::path::Path;
use tracing::instrument;

use super::page::{check_head, seal, HEAD, KIND_MANIFEST, PAGE};
use super::run::{corrupt, is_not_found};
use crate::server::ServerError;

/// The magic a manifest carries after its head
const MANIFEST_MAGIC: u64 = u64::from_le_bytes(*b"SHOALOMF");

/// The format this build writes and reads
const MANIFEST_FORMAT: u8 = 1;

/// The fields before the runs
const FIXED: usize = 8 + 8 + 8;

/// One run's bytes in a manifest: its id and its level
const RUN_BYTES: usize = 9;

/// The most runs a manifest names, far past the three a level tiering keeps: 24 at 100,000 commits
pub const MOST_RUNS: usize = 256;

// a manifest naming the most runs fits its page
const _: () = assert!(HEAD + FIXED + MOST_RUNS * RUN_BYTES <= PAGE);

/// The runs an index holds, newest first, and the id the next run takes
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Manifest {
    /// Each run's id and level, newest first
    pub runs: Vec<(u64, u8)>,
    /// The id the next run takes, above every one named
    pub next_run: u64,
}

impl Manifest {
    /// Read an index's manifest, or none if it was never saved, every run named once and below the
    /// next id
    ///
    /// # Arguments
    ///
    /// * `path` - The manifest's file
    #[instrument(name = "OrderManifest::load", skip_all, err(Debug))]
    pub async fn load(path: &Path) -> Result<Option<Self>, ServerError> {
        // an index never committed has no manifest yet
        let file = match OpenOptions::new().read(true).dma_open(path).await {
            Ok(file) => file,
            Err(error) if is_not_found(&error) => return Ok(None),
            Err(error) => return Err(error.into()),
        };
        // one page, read whole and checked before anything is read of it
        let size = file.file_size().await;
        let read = match size {
            Ok(size) if size == PAGE as u64 => file.read_at_aligned(0, PAGE).await,
            Ok(_) => {
                file.close().await?;
                return Err(corrupt(path, "a manifest that is not one page"));
            }
            Err(error) => Err(error),
        };
        file.close().await?;
        let page = read?;
        Self::read(&page).map(Some).map_err(|why| corrupt(path, why))
    }

    /// Read a manifest's page
    ///
    /// # Arguments
    ///
    /// * `page` - The page
    fn read(page: &[u8]) -> Result<Self, &'static str> {
        // its head, its magic and format, and a count of runs it holds whole
        let (count, used) = check_head(page, KIND_MANIFEST)?;
        let word = |at: usize| {
            let mut bytes = [0u8; 8];
            bytes.copy_from_slice(&page[at..at + 8]);
            u64::from_le_bytes(bytes)
        };
        if word(HEAD) != MANIFEST_MAGIC || page[HEAD + 8] != MANIFEST_FORMAT || page[HEAD + 9..HEAD + 16] != [0; 7] {
            return Err("a page that is not an order index's manifest");
        }
        if count > MOST_RUNS || used != HEAD + FIXED + count * RUN_BYTES {
            return Err("a manifest whose runs do not fit what it uses");
        }
        let next_run = word(HEAD + 16);
        // every run named once, below the next id
        let mut runs = Vec::with_capacity(count);
        let mut seen = HashSet::with_capacity(count);
        for index in 0..count {
            let at = HEAD + FIXED + index * RUN_BYTES;
            let id = word(at);
            if id >= next_run || !seen.insert(id) {
                return Err("a manifest naming a run twice or past its next id");
            }
            runs.push((id, page[at + 8]));
        }
        Ok(Manifest { runs, next_run })
    }

    /// This manifest's page: its fixed fields, then each run's id and level, sealed
    fn to_page(&self) -> Vec<u8> {
        // the fixed fields after the head
        let mut page = vec![0u8; PAGE];
        page[HEAD..HEAD + 8].copy_from_slice(&MANIFEST_MAGIC.to_le_bytes());
        page[HEAD + 8] = MANIFEST_FORMAT;
        page[HEAD + 16..HEAD + 24].copy_from_slice(&self.next_run.to_le_bytes());
        // each run's id and level, as many as a page names
        let runs = self.runs.len().min(MOST_RUNS);
        for (index, (id, level)) in self.runs.iter().take(runs).enumerate() {
            let at = HEAD + FIXED + index * RUN_BYTES;
            page[at..at + 8].copy_from_slice(&id.to_le_bytes());
            page[at + 8] = *level;
        }
        // truncation cannot happen: the runs are bounded by MOST_RUNS, within a page
        #[allow(clippy::cast_possible_truncation)]
        seal(&mut page, runs as u16, (HEAD + FIXED + runs * RUN_BYTES) as u16, KIND_MANIFEST);
        page
    }

    /// Write this manifest over the last one, durably: written beside, synced, renamed over, and the
    /// directory synced
    ///
    /// # Arguments
    ///
    /// * `dir` - The directory it lies in
    /// * `path` - The manifest's file
    /// * `temp` - Where it is written before it is renamed over the last
    #[instrument(name = "OrderManifest::save", skip_all, err(Debug))]
    pub async fn save(&self, dir: &Path, path: &Path, temp: &Path) -> Result<(), ServerError> {
        // more runs than a page names is a merge that fell behind, refused rather than written torn
        if self.runs.len() > MOST_RUNS {
            return Err(ServerError::GlommioGeneric(format!(
                "an order index of {} runs cannot be named by one manifest",
                self.runs.len()
            )));
        }
        // the page, then a temp file a save never renamed removed: it holds nothing the manifest needs
        let page = self.to_page();
        if let Err(error) = glommio::io::remove(temp).await {
            if !is_not_found(&error) {
                return Err(error.into());
            }
        }
        let file = OpenOptions::new().create_new(true).write(true).dma_open(temp).await?;
        let mut writer = DmaStreamWriterBuilder::new(file).build();
        let written: Result<(), ServerError> = match writer.write_all(&page).await {
            Ok(()) => writer.sync().await.map(|_| ()).map_err(ServerError::from),
            Err(error) => Err(error.into()),
        };
        writer.close().await?;
        written?;
        // renamed over the last, and the rename made durable with its directory
        glommio::io::rename(temp, path).await?;
        let directory = glommio::io::Directory::open(dir).await?;
        let synced = directory.sync().await;
        directory.close().await?;
        synced?;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::Manifest;
    use crate::server::tables::storage::fs::order_index::page::PAGE;

    /// A manifest reads back what was saved, and refuses a page that names a run twice or past its id
    #[test]
    fn a_manifest_reads_back_and_refuses_what_no_save_wrote() {
        // a manifest's page, built as a save builds it
        let manifest = Manifest {
            runs: vec![(9, 0), (7, 1), (3, 2)],
            next_run: 10,
        };
        let page = manifest.to_page();
        assert_eq!(Manifest::read(&page), Ok(manifest));
        // a run past the next id, and a run named twice
        assert!(Manifest::read(&Manifest { runs: vec![(10, 0)], next_run: 10 }.to_page()).is_err());
        assert!(Manifest::read(&Manifest { runs: vec![(4, 0), (4, 1)], next_run: 10 }.to_page()).is_err());
        // every flipped byte refused
        for at in 0..PAGE {
            let mut flipped = page.clone();
            flipped[at] ^= 0x21;
            assert!(Manifest::read(&flipped).is_err(), "a manifest flipped at {at} was read");
        }
    }
}
