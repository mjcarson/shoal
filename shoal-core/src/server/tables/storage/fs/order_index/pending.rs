//! The tablets of an order index whose entries are being made again from their archives
//! ([F165](../../../../../../../docs/src/features/order-index-carried.md))
//!
//! Every path that changes a tablet's archives without applying its writes, an install, a drop, a
//! scrub's repair, marks the tablet here before it changes anything and clears the mark once the
//! tablet's entries are made again from what its archives hold and committed. An index opened with a
//! tablet marked makes it again before its shard serves, so a crash anywhere between leaves no
//! tablet's entries naming partitions its archives do not hold.
//!
//! One page, written beside, synced, renamed over and its directory synced, as the manifest is:
//!
//! ```text
//! pending [head][magic u64][format u8][reserved 7][a bit a tablet, 512 bytes]
//! ```

use futures::AsyncWriteExt;
use glommio::io::{DmaStreamWriterBuilder, OpenOptions};
use std::collections::BTreeSet;
use std::path::Path;
use tracing::instrument;

use super::page::{check_head, seal, HEAD, KIND_PENDING, PAGE};
use super::run::{corrupt, is_not_found};
use crate::server::ServerError;
use crate::shared::placement::TABLET_COUNT;

/// The magic the file carries after its head
const PENDING_MAGIC: u64 = u64::from_le_bytes(*b"SHOALOPD");

/// The format this build writes and reads
const PENDING_FORMAT: u8 = 1;

/// The bytes of the tablets' bitmap
const BITMAP: usize = TABLET_COUNT / 8;

/// The bytes the page uses after its head
const USED: usize = 8 + 8 + BITMAP;

// the bitmap fits its page
const _: () = assert!(HEAD + USED <= PAGE);

/// Read the tablets an index left marked, none if no mark was ever saved
///
/// # Arguments
///
/// * `path` - The file
///
/// # Errors
///
/// A file that is not one page, or whose page does not check, by name.
#[instrument(name = "OrderPending::load", skip_all, err(Debug))]
pub async fn load(path: &Path) -> Result<BTreeSet<u16>, ServerError> {
    // an index that never marked a tablet has no file
    let file = match OpenOptions::new().read(true).dma_open(path).await {
        Ok(file) => file,
        Err(error) if is_not_found(&error) => return Ok(BTreeSet::new()),
        Err(error) => return Err(error.into()),
    };
    // one page, read whole and checked before anything is read of it
    let size = file.file_size().await;
    let read = match size {
        Ok(size) if size == PAGE as u64 => file.read_at_aligned(0, PAGE).await,
        Ok(_) => {
            file.close().await?;
            return Err(corrupt(path, "a pending file that is not one page"));
        }
        Err(error) => Err(error),
    };
    file.close().await?;
    let page = read?;
    read_page(&page).map_err(|why| corrupt(path, why))
}

/// Read a pending page's tablets
///
/// # Arguments
///
/// * `page` - The page
fn read_page(page: &[u8]) -> Result<BTreeSet<u16>, &'static str> {
    // its head, its magic and format, and the bytes it uses
    let (_, used) = check_head(page, KIND_PENDING)?;
    let mut magic = [0u8; 8];
    magic.copy_from_slice(&page[HEAD..HEAD + 8]);
    if u64::from_le_bytes(magic) != PENDING_MAGIC || page[HEAD + 8] != PENDING_FORMAT || page[HEAD + 9..HEAD + 16] != [0; 7] {
        return Err("a page that is not an order index's pending tablets");
    }
    if used != HEAD + USED {
        return Err("a pending page that does not use its bitmap whole");
    }
    // every tablet whose bit is set
    let bitmap = &page[HEAD + 16..HEAD + USED];
    let mut tablets = BTreeSet::new();
    for (byte, bits) in bitmap.iter().enumerate() {
        for bit in 0..8 {
            if bits & (1 << bit) != 0 {
                // a bitmap of TABLET_COUNT bits names only tablets below it
                #[allow(clippy::cast_possible_truncation)]
                tablets.insert((byte * 8 + bit) as u16);
            }
        }
    }
    Ok(tablets)
}

/// A pending page of some tablets
///
/// # Arguments
///
/// * `tablets` - The tablets marked
fn to_page(tablets: &BTreeSet<u16>) -> Vec<u8> {
    // the magic and format, then a bit a tablet
    let mut page = vec![0u8; PAGE];
    page[HEAD..HEAD + 8].copy_from_slice(&PENDING_MAGIC.to_le_bytes());
    page[HEAD + 8] = PENDING_FORMAT;
    for tablet in tablets.iter().filter(|tablet| usize::from(**tablet) < TABLET_COUNT) {
        let at = HEAD + 16 + usize::from(*tablet) / 8;
        page[at] |= 1 << (tablet % 8);
    }
    // the count and the bytes used fit their fields: at most TABLET_COUNT, and within a page
    #[allow(clippy::cast_possible_truncation)]
    seal(&mut page, tablets.len() as u16, (HEAD + USED) as u16, KIND_PENDING);
    page
}

/// Save the tablets marked over the last file, durably: written beside, synced, renamed over, and
/// the directory synced; an empty set removes the file
///
/// # Arguments
///
/// * `dir` - The directory it lies in
/// * `path` - The file
/// * `temp` - Where it is written before it is renamed over the last
/// * `tablets` - The tablets marked
#[instrument(name = "OrderPending::save", skip_all, err(Debug))]
pub async fn save(dir: &Path, path: &Path, temp: &Path, tablets: &BTreeSet<u16>) -> Result<(), ServerError> {
    // a temp file a save never renamed holds nothing the index needs
    if let Err(error) = glommio::io::remove(temp).await {
        if !is_not_found(&error) {
            return Err(error.into());
        }
    }
    if tablets.is_empty() {
        // nothing marked is no file at all
        if let Err(error) = glommio::io::remove(path).await {
            if !is_not_found(&error) {
                return Err(error.into());
            }
        }
    } else {
        let page = to_page(tablets);
        let file = OpenOptions::new().create_new(true).write(true).dma_open(temp).await?;
        let mut writer = DmaStreamWriterBuilder::new(file).build();
        let written: Result<(), ServerError> = match writer.write_all(&page).await {
            Ok(()) => writer.sync().await.map(|_| ()).map_err(ServerError::from),
            Err(error) => Err(error.into()),
        };
        writer.close().await?;
        written?;
        glommio::io::rename(temp, path).await?;
    }
    // the rename or the removal made durable with its directory
    let directory = glommio::io::Directory::open(dir).await?;
    let synced = directory.sync().await;
    directory.close().await?;
    synced?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::{read_page, to_page};
    use crate::server::tables::storage::fs::order_index::page::PAGE;
    use std::collections::BTreeSet;

    /// A pending page reads back the tablets it was saved with, and every flipped byte is refused
    #[test]
    fn a_pending_page_reads_back_its_tablets_and_refuses_a_flipped_byte() {
        let tablets: BTreeSet<u16> = [0u16, 7, 8, 1000, 4095].into_iter().collect();
        let page = to_page(&tablets);
        assert_eq!(read_page(&page), Ok(tablets));
        for at in 0..PAGE {
            let mut flipped = page.clone();
            flipped[at] ^= 0x10;
            assert!(read_page(&flipped).is_err(), "a pending page flipped at {at} was read");
        }
    }
}
