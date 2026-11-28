//! The canonical digest of a tablet group at a committed boundary
//!
//! A scrub is a log entry ([F44](../../../../docs/src/features/repair.md)): the group's leader
//! proposes [`Command::scrub`](crate::shared::protocol::peer::Command::scrub), every replica
//! applies it in committed order at some index `B`, and at that moment each replica's state is
//! exactly the effect of the entries at or below `B` - the one point at which replicas can be
//! compared with no clock and no pause coordination. What each replica hashes there is its
//! *logical* content, never its archive bytes: per partition the key, the row count and every
//! live row re-serialized in canonical order, folded in key order under the schema fingerprint
//! and the tablet list. Two replicas holding the same rows hash the same however their archives
//! are laid out, however often they were compacted, and whether a partition is resident or on
//! disk.
//!
//! Applying the scrub takes a **cut, not a walk**: on the shard loop the table hashes every
//! resident partition of the group's tablets and collects, for every non-resident archived
//! key, where its record is plus an open handle per distinct archive. The applied position
//! moves past `B` at once. A spawned task then reads, verifies and hashes every collected record
//! and posts the report to the loop. The pause on the loop is the resident pass alone; an open
//! handle survives the archive's later unlink, and a record's bytes are never rewritten in place
//! - the map only repoints - so the task reads exactly the state at `B` however long it takes.

use std::collections::{BTreeMap, HashMap};
use std::hash::Hasher as _;
use std::sync::Arc;

use rkyv::util::AlignedVec;
use serde::{Deserialize, Serialize};
use tracing::{event, Level};
use uuid::Uuid;

use crate::server::ServerError;
use crate::server::ShoalError;
use crate::server::tables::PartitionBytes;
use crate::storage::fs::map::{ArchiveEntry, ChainEntry};
use crate::storage::fs::{ArchiveMap, OpenArchive};

/// The seed every canonical hash is taken under, frozen like every other persisted hash
const CANONICAL_SEED: i64 = 0;

/// How many reports a group keeps, by operation, for the leader to poll
pub const KEPT_REPORTS: usize = 8;

/// One partition's contribution to a canonical digest
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PartitionDigest {
    /// The hash over the key, the row count and every live row in canonical order
    pub hash: u64,
    /// How many live rows the partition holds
    pub rows: u64,
}

/// Hash one partition canonically
///
/// The key, then the row count, then every row's re-serialized bytes in the order given, which
/// the caller makes canonical - a sorted partition iterates in sort-key order, an unsorted one
/// holds one row. A partition with no live row contributes nothing, so a tombstone-only
/// partition on one replica and no partition on another agree.
///
/// # Arguments
///
/// * `key` - The partition key
/// * `rows` - Every live row's serialized bytes, in canonical order
pub fn hash_partition<'a, I: IntoIterator<Item = &'a [u8]>>(
    key: u64,
    rows: I,
) -> Option<PartitionDigest> {
    // fold the key first, then every row as it comes, counting them
    let mut hasher = gxhash::GxHasher::with_seed(CANONICAL_SEED);
    hasher.write_u64(key);
    let mut count = 0u64;
    let mut body = gxhash::GxHasher::with_seed(CANONICAL_SEED);
    for row in rows {
        count += 1;
        // a row is hashed as its length and its bytes, so two rows cannot run together
        body.write_u64(row.len() as u64);
        body.write(row);
    }
    // nothing live is nothing to report
    if count == 0 {
        return None;
    }
    hasher.write_u64(count);
    hasher.write_u64(body.finish());
    Some(PartitionDigest {
        hash: hasher.finish(),
        rows: count,
    })
}

/// Fold every partition's digest into the group's, in key order
///
/// Prefixed by the table's own fingerprint and the tablet list, so a digest of another table's
/// shape or of a different placement never agrees by accident, while copies of one table on two
/// builds whose schemas only append to each other agree
/// ([F93](../../../../docs/src/features/operations-and-the-real-cluster.md)). The map is ordered, so the fold is
/// independent of the order the partitions were found in. Returns the digest, how many
/// partitions it covers and how many rows they hold.
///
/// # Arguments
///
/// * `table_fingerprint` - The table's own fingerprint, so its copies on two builds agree
/// * `tablets` - The tablets the group serves
/// * `partitions` - Every live partition's digest, by key
#[must_use]
pub fn fold_group(
    table_fingerprint: u64,
    tablets: &[u16],
    partitions: &BTreeMap<u64, PartitionDigest>,
) -> (u64, u64, u64) {
    // the prefix: what the digest is of
    let mut hasher = gxhash::GxHasher::with_seed(CANONICAL_SEED);
    hasher.write_u64(table_fingerprint);
    hasher.write_u64(tablets.len() as u64);
    for tablet in tablets {
        hasher.write_u16(*tablet);
    }
    // then every partition in key order
    let mut rows = 0u64;
    for (key, digest) in partitions {
        hasher.write_u64(*key);
        hasher.write_u64(digest.hash);
        rows += digest.rows;
    }
    (hasher.finish(), partitions.len() as u64, rows)
}

/// Whether a replica's copy was whole when it was hashed
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum DigestIntegrity {
    /// Every record read hashed to its checksum, or was resident
    Verified,
    /// Some records did not: the copy is corrupt, and its digest describes what could be read
    Invalid {
        /// How many records could not be read verified: those that failed their checksum, and
        /// since [Resolved #363](../../../../docs/src/appendix/resolved/lost-archive-repaired.md)
        /// those whose archive is lost, a resident partition's among them
        checksum_failures: u64,
    },
}

/// What one replica reports of its copy at a scrub
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct DigestReport {
    /// The log index the scrub was applied at
    pub boundary: u64,
    /// How many live partitions the copy holds
    pub partitions: u64,
    /// How many live rows they hold
    pub rows: u64,
    /// The canonical digest
    pub digest: u64,
    /// Whether every record read was whole
    pub integrity: DigestIntegrity,
    /// How many records came from an archive with no checksums
    pub unverified: u64,
    /// How many bytes were read from the archives
    pub bytes: u64,
}

/// The operation a scrub that only moves the log along is proposed under
///
/// A driver that needs an entry past an index - to move a checkpoint, to cut past a target's -
/// proposes a scrub nobody polls. Under this operation no replica takes a cut of it: on the lab
/// a copy restarted from a repair snapshot replayed forty of them, each reading a group of
/// 320,000 archived partitions, and the one digest its repair waited for came after them
/// ([Resolved #164](../../../../docs/src/appendix/resolved/replayed-scrub-cuts.md)).
pub const NUDGE: Uuid = Uuid::nil();

/// What a member answers a digest request with
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum DigestAnswer {
    /// The scrub was applied and its task has not posted yet
    Pending,
    /// The report
    Report(DigestReport),
    /// The member never applied a scrub under this operation, or forgot it
    Unknown,
    /// The member's copy stopped applying on a partition it could not read, and never will
    /// apply the scrub ([Resolved #160](../../../../docs/src/appendix/resolved/unreadable-partition-stalls-one-copy.md))
    Stalled,
}

/// The archived records a canonical cut still has to read, with the handles to read them by
///
/// Collected on the shard loop while the map is what it is at the boundary; the handles are
/// shares of the archives the map holds open, so they outlive the archives' later unlink, and
/// each carries its archive's format, so a read through it is verified after a pass removed the
/// archive ([Resolved #341](../../../../docs/src/appendix/resolved/held-handle-reads-verified.md)).
pub struct ArchivedCut {
    /// Where every non-resident partition's records are, in key order: its base, its pieces and any
    /// fragments over them ([F61](../../../docs/src/features/fragmented-partitions.md),
    /// [F133](../../../docs/src/features/bounded-records.md))
    entries: Vec<ChainEntry>,
    /// An open handle per distinct archive
    handles: HashMap<Uuid, OpenArchive>,
    /// Every archive the map names whose file was gone on the cut's last try, which no handle could
    /// be opened for: a record of one is lost to this copy, a resident partition's too
    /// ([Resolved #363](../../../../docs/src/appendix/resolved/lost-archive-repaired.md))
    lost: HashMap<Uuid, LostArchive>,
    /// The map the records belong to, which verifies and counts the reads
    map: Option<Arc<ArchiveMap>>,
}

/// An archive a cut found lost: where its file was looked for, and how many of the partitions the
/// cut hashed from memory have a record in it
#[derive(Debug, Clone)]
pub struct LostArchive {
    /// Where its file was looked for
    pub path: std::path::PathBuf,
    /// How many resident partitions at the cut have a record in it, each lost once it is evicted
    pub resident: u64,
}

impl ArchivedCut {
    /// A cut with nothing to read, which is what an engine with no archives collects
    #[must_use]
    pub fn empty() -> Self {
        ArchivedCut {
            entries: Vec::new(),
            handles: HashMap::new(),
            lost: HashMap::new(),
            map: None,
        }
    }

    /// A cut of some records of a map, with a handle per archive they are in
    ///
    /// # Arguments
    ///
    /// * `map` - The archive map
    /// * `entries` - The records, in key order
    /// * `handles` - An open handle per distinct archive the records are in
    /// * `lost` - Every archive the records or the resident partitions name whose file is gone
    #[must_use]
    pub fn new(
        map: Arc<ArchiveMap>,
        entries: Vec<ChainEntry>,
        handles: HashMap<Uuid, OpenArchive>,
        lost: HashMap<Uuid, LostArchive>,
    ) -> Self {
        ArchivedCut {
            entries,
            handles,
            lost,
            map: Some(map),
        }
    }

    /// Every archive the cut found lost
    #[must_use]
    pub fn lost(&self) -> &HashMap<Uuid, LostArchive> {
        &self.lost
    }

    /// How many records the cut still has to read
    #[must_use]
    pub fn len(&self) -> usize {
        self.entries.len()
    }

    /// Whether there is nothing to read
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.entries.is_empty()
    }

    /// Read every record of the cut and make each live partition's order index entry, for an index
    /// made again from its archives ([F165](../../../../docs/src/features/order-index-carried.md))
    ///
    /// A record that fails its checksum is left out, counted and said: its partition is quarantined
    /// and repaired as any is, and the install that repairs it makes its entry again. Returns the
    /// entries, their encoding, identity and cover, and how many records were left out.
    ///
    /// # Arguments
    ///
    /// * `encoder` - How the table makes a record into its entry
    ///
    /// # Errors
    ///
    /// A record that cannot be read for any reason but its checksum.
    pub async fn order_entries(
        self,
        encoder: crate::server::tables::storage::fs::map::OrderEncodeFn,
    ) -> Result<(Vec<(Vec<u8>, u64, Vec<u8>)>, u64), ServerError> {
        let ArchivedCut {
            entries,
            handles,
            lost,
            map,
        } = self;
        let mut expected = Vec::with_capacity(entries.len());
        let mut skipped = 0u64;
        let mut failed = None;
        if let Some(map) = map.as_ref() {
            for chain in &entries {
                // a record of a lost archive fails it, as it always did: no entry is made from a row
                // nobody can read (item 363)
                match read_cut_chain(map, &handles, &lost, chain).await {
                    Ok(read) => {
                        // a live row makes its entry, and one past its bound none, as its write would have been refused
                        let (mut encoding, mut cover) = (Vec::new(), Vec::new());
                        if let Ok(true) = encoder(&read, chain.base.key, &mut encoding, &mut cover) {
                            expected.push((encoding, chain.base.key, cover));
                        }
                    }
                    Err(ServerError::Shoal(ShoalError::CorruptArchive { archive, partition_id, .. })) => {
                        skipped += 1;
                        event!(Level::WARN, msg = "an order index made again left out a corrupt record", archive = %archive, partition = format!("{partition_id:016x}"));
                    }
                    Err(error) => {
                        failed = Some(error);
                        break;
                    }
                }
            }
        }
        // the cut's shares go with it whether it was read whole or not
        for (_, handle) in handles {
            let _ = handle.release().await;
        }
        match failed {
            Some(error) => Err(error),
            None => Ok((expected, skipped)),
        }
    }
}

/// Read one partition of a cut through the handles it holds, its chain folded
///
/// A partition is hashed as the rows it holds, so a copy that wrote it as a chain and a copy
/// that wrote it whole digest the same ([F61](../../../docs/src/features/fragmented-partitions.md)).
///
/// # Arguments
///
/// * `map` - The map the records belong to
/// * `handles` - The cut's handle per archive
/// * `lost` - The archives the cut found lost
/// * `chain` - The partition's base, pieces and fragments
async fn read_cut_chain(
    map: &ArchiveMap,
    handles: &HashMap<Uuid, OpenArchive>,
    lost: &HashMap<Uuid, LostArchive>,
    chain: &ChainEntry,
) -> Result<PartitionBytes, ServerError> {
    // one record through the handle of its archive, or missing by name where its archive is lost
    // ([Resolved #363](../../../../docs/src/appendix/resolved/lost-archive-repaired.md))
    let handle_of = |entry: &ArchiveEntry| {
        handles.get(&entry.archive).ok_or_else(|| match lost.get(&entry.archive) {
            Some(gone) => ServerError::Shoal(ShoalError::ArchiveMissing {
                archive: entry.archive,
                path: gone.path.clone(),
            }),
            None => ServerError::GlommioGeneric(format!(
                "the cut holds no handle for archive {}",
                entry.archive
            )),
        })
    };
    let base = map.read_record_from(handle_of(&chain.base)?, &chain.base).await?;
    if chain.is_single() {
        return Ok(PartitionBytes::Record(base));
    }
    // its pieces in sort order, then its fragments oldest first, folded over its base: a
    // partition digests the same whichever records it was written in (F133)
    let mut later = Vec::with_capacity(chain.pieces.len() + chain.fragments.len());
    for record in chain.pieces.iter().chain(chain.fragments.iter()) {
        later.push(map.read_record_from(handle_of(record)?, record).await?);
    }
    map.fold_records(chain.base.key, &base, &later)
}

/// How a table hashes one partition a cut read: its archived record, a resident overlay laid over
/// it, or both
///
/// The overlay is a partition a write started before its archived rows were read, serialized on
/// the loop, which holds only its new rows and is the newer wherever both hold a row
/// ([item 241](../../../../docs/src/appendix/resolved/sorted-overlay-digested-whole.md)): the
/// shape a walk's fold has. A plain function rather than a closure, since the partition's type is
/// known per table and the cut crosses no boundary that could not carry a pointer.
///
/// * `key` - The partition key
/// * `archived` - The record its archive holds, verified, if it has one
/// * `overlay` - The resident overlay, if the cut took one
pub type CutHasher =
    fn(u64, Option<&[u8]>, Option<&[u8]>) -> Result<Option<PartitionDigest>, ServerError>;

/// A canonical cut taken on the loop, with what is left to read off it
pub struct PendingDigest {
    /// Every resident partition's digest, by key
    pub resident: BTreeMap<u64, PartitionDigest>,
    /// Every resident partition written before its archived rows were read, as the table
    /// serialized it on the loop, by key: each is folded over its archived record before it is
    /// hashed, never taken as the whole partition
    /// ([item 241](../../../../docs/src/appendix/resolved/sorted-overlay-digested-whole.md))
    pub overlays: BTreeMap<u64, AlignedVec>,
    /// The archived records still to read, an overlay's among them
    pub archived: ArchivedCut,
    /// How the table hashes a partition from its archived record and its overlay
    pub hasher: CutHasher,
    /// A declared table's order index as it stood at the cut, and the entries its resident partitions
    /// make, which the read holds to what its archived ones make
    /// ([F165](../../../../docs/src/features/order-index-carried.md))
    pub order: Option<OrderCut>,
}

/// A scrub's check of a declared table's order index at its cut: the index's entries of the group's
/// tablets copied and pinned there, and every live partition's entry made from its row, resident at the
/// cut and archived in the read, held to each other off the loop (F165)
pub struct OrderCut {
    /// The table's index on this shard
    pub index: std::rc::Rc<crate::server::tables::storage::fs::order_index::OrderIndex>,
    /// How an archived record of the table is made into its entry
    pub encoder: crate::server::tables::storage::fs::map::OrderEncodeFn,
    /// The group's tablets
    pub tablets: Vec<u16>,
    /// Each tablet's index entries as they stood at the cut: copied and pinned, to be read
    pub snapshots: Vec<(
        u16,
        crate::server::tables::storage::fs::order_index::PinnedRuns,
        crate::server::tables::storage::fs::order_index::RangeRead,
    )>,
    /// Every live partition's entry, its encoding, identity and cover: the resident ones at the cut
    pub expected: Vec<(Vec<u8>, u64, Vec<u8>)>,
}

impl OrderCut {
    /// Read every tablet's pinned entries and hold them to the entries the partitions make; a
    /// disagreement is counted, said, and its tablets marked so their next start makes them again
    ///
    /// Returns how many entries disagreed.
    ///
    /// # Errors
    ///
    /// An index page that cannot be read, or the marks that cannot be saved.
    pub async fn check(self) -> Result<u64, ServerError> {
        let OrderCut {
            index,
            tablets,
            snapshots,
            mut expected,
            ..
        } = self;
        expected.sort_unstable_by(|left, right| left.0.cmp(&right.0));
        let mut wrong = 0u64;
        for (tablet, pinned, mut read) in snapshots {
            let lower = tablet.to_be_bytes();
            let upper = tablet.saturating_add(1).to_be_bytes();
            index.read_snapshot(pinned, &lower, &upper, &mut read).await?;
            // the tablet's entries the partitions make, a slice of the sorted whole
            let start = expected.partition_point(|entry| entry.0.as_slice() < lower.as_slice());
            let end = expected.partition_point(|entry| entry.0.as_slice() < upper.as_slice());
            let wanted = &expected[start..end];
            // both in key order: anything one holds and the other does not, or holds otherwise
            let held: Vec<(&[u8], u64, &[u8])> = (0..read.len()).map(|at| (read.key(at), read.id(at), read.cover(at))).collect();
            let (mut want, mut have) = (wanted.iter().peekable(), held.iter().peekable());
            loop {
                match (want.peek(), have.peek()) {
                    (Some(w), Some(h)) if w.0.as_slice() == h.0 => {
                        if w.1 != h.1 || w.2.as_slice() != h.2 {
                            wrong += 1;
                        }
                        want.next();
                        have.next();
                    }
                    (Some(w), Some(h)) if w.0.as_slice() < h.0 => {
                        wrong += 1;
                        want.next();
                    }
                    (_, Some(_)) => {
                        wrong += 1;
                        have.next();
                    }
                    (Some(_), None) => {
                        wrong += 1;
                        want.next();
                    }
                    (None, None) => break,
                }
            }
        }
        if wrong > 0 {
            event!(Level::WARN, msg = "a scrub found an order index that disagrees with its rows; its tablets are made again at the next start", wrong, tablets = ?tablets);
            index.note_mismatches(wrong);
            index.mark_pending(&tablets).await?;
        }
        Ok(wrong)
    }
}

impl PendingDigest {
    /// Read, verify and hash every archived record, and fold the report
    ///
    /// Runs off the loop. A record that fails its checksum is counted and skipped, so the
    /// digest describes what could be read and the report says the copy is invalid; so is a record
    /// whose archive the cut found lost, and every resident partition with a record in one, which
    /// is lost to the copy once it is evicted
    /// ([Resolved #363](../../../../docs/src/appendix/resolved/lost-archive-repaired.md)). A record
    /// that cannot be read for any other reason fails the whole cut, since a report over a
    /// copy nobody could read would be evidence of nothing. A resident overlay is hashed over
    /// its archived record, and alone where its archive held none or its record was skipped
    /// ([item 241](../../../../docs/src/appendix/resolved/sorted-overlay-digested-whole.md)).
    ///
    /// # Arguments
    ///
    /// * `table_fingerprint` - The table's own fingerprint, so its copies on two builds agree
    /// * `tablets` - The tablets the group serves
    /// * `boundary` - The index the scrub was applied at
    pub async fn finish(
        self,
        table_fingerprint: u64,
        tablets: &[u16],
        boundary: u64,
    ) -> Result<DigestReport, ServerError> {
        let PendingDigest {
            mut resident,
            mut overlays,
            archived,
            hasher,
            mut order,
        } = self;
        let mut checksum_failures = 0u64;
        let mut bytes = 0u64;
        let unverified_before = archived
            .map
            .as_ref()
            .map_or(0, |map| map.integrity.unverified_reads.get());
        // every archived partition, each record through the handle collected for its archive
        for chain in &archived.entries {
            let Some(map) = archived.map.as_ref() else {
                break;
            };
            match read_cut_chain(map, &archived.handles, &archived.lost, chain).await {
                Ok(read) => {
                    bytes += read.len() as u64;
                    // a declared table's archived partition makes its entry, which its index is held to
                    if let Some(order) = order.as_mut() {
                        let (mut encoding, mut cover) = (Vec::new(), Vec::new());
                        if let Ok(true) = (order.encoder)(&read, chain.base.key, &mut encoding, &mut cover) {
                            order.expected.push((encoding, chain.base.key, cover));
                        }
                    }
                    // a resident overlay's rows lie over its archived ones, the newer of the two
                    let overlay = overlays.remove(&chain.base.key);
                    if let Some(digest) = hasher(chain.base.key, Some(&read), overlay.as_deref())? {
                        resident.insert(chain.base.key, digest);
                    }
                }
                // a corrupt record is what the scrub exists to find: counted, and the
                // digest goes on over what could be read
                Err(ServerError::Shoal(ShoalError::CorruptArchive {
                    archive,
                    partition_id,
                    ..
                })) => {
                    checksum_failures += 1;
                    event!(Level::ERROR, msg = "a scrub found a corrupt record", archive = %archive, partition = format!("{partition_id:016x}"));
                }
                // a record lost with its archive is as unreadable as a corrupt one, and the copy is
                // repaired from a peer the same way (item 363)
                Err(ServerError::Shoal(ShoalError::ArchiveMissing { archive, .. })) => {
                    checksum_failures += 1;
                    event!(Level::ERROR, msg = "a scrub found a record whose archive is lost", archive = %archive, partition = format!("{:016x}", chain.base.key));
                }
                Err(error) => return Err(error),
            }
        }
        // and every resident partition with a record in a lost archive, which this copy holds only
        // until it is evicted (item 363)
        for (archive, gone) in &archived.lost {
            if gone.resident > 0 {
                checksum_failures += gone.resident;
                event!(Level::ERROR, msg = "a scrub found resident partitions whose archive is lost", archive = %archive, resident = gone.resident);
            }
        }
        // an overlay whose archive held no record of it, or whose record failed its checksum, is
        // what could be read of it: its own rows
        for (key, overlay) in overlays {
            if let Some(digest) = hasher(key, None, Some(&overlay))? {
                resident.insert(key, digest);
            }
        }
        let unverified = archived
            .map
            .as_ref()
            .map_or(0, |map| map.integrity.unverified_reads.get())
            .saturating_sub(unverified_before);
        // the cut's shares go with it, the last holder of an archive closing its file
        for (_, handle) in archived.handles {
            let _ = handle.release().await;
        }
        // and a declared table's index held to the entries its partitions make (F165)
        if let Some(order) = order {
            if checksum_failures == 0 {
                order.check().await?;
            }
        }
        let (digest, partitions, rows) = fold_group(table_fingerprint, tablets, &resident);
        Ok(DigestReport {
            boundary,
            partitions,
            rows,
            digest,
            integrity: if checksum_failures == 0 {
                DigestIntegrity::Verified
            } else {
                DigestIntegrity::Invalid { checksum_failures }
            },
            unverified,
            bytes,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::{fold_group, hash_partition, ArchivedCut, PartitionDigest, PendingDigest};
    use crate::server::ServerError;
    use rkyv::util::AlignedVec;
    use std::collections::BTreeMap;

    /// A table's hasher for the test below: an overlay's bytes are its rows, one a byte, and it
    /// insists it is handed no archived record, which the cut it is given has none of
    ///
    /// # Arguments
    ///
    /// * `key` - The partition key
    /// * `archived` - The archived record, which must be none
    /// * `overlay` - The overlay, which must be there
    fn overlay_alone(
        key: u64,
        archived: Option<&[u8]>,
        overlay: Option<&[u8]>,
    ) -> Result<Option<PartitionDigest>, ServerError> {
        // a cut with no records hands an overlay over alone
        assert!(archived.is_none(), "an overlay was handed a record its cut never held");
        let overlay = overlay.expect("the leftover pass hands every overlay over");
        // each byte a row of its own
        Ok(hash_partition(key, overlay.chunks(1)))
    }

    /// An overlay whose archive held no record of it is hashed alone, never left out
    ///
    /// The probe a cut asks may not rule out a partition its archive does not hold, and a record
    /// that failed its checksum is skipped; either way the overlay's own rows are what could be
    /// read of it, and the report counts them
    /// ([item 241](../../../../docs/src/appendix/resolved/sorted-overlay-digested-whole.md)).
    #[test]
    fn an_overlay_without_an_archived_record_is_hashed_alone() {
        // one resident partition hashed on the loop, and one overlay whose archive holds nothing
        let mut resident = BTreeMap::new();
        resident.insert(1, hash_partition(1, [b"a".as_slice()]).expect("a live row"));
        let mut overlay = AlignedVec::new();
        overlay.extend_from_slice(b"xyz");
        let mut overlays = BTreeMap::new();
        overlays.insert(2, overlay);
        let pending = PendingDigest {
            order: None,
            resident,
            overlays,
            archived: ArchivedCut::empty(),
            hasher: overlay_alone,
        };
        // the cut read, with nothing archived to read
        let report = futures::executor::block_on(pending.finish(0xfeed, &[0], 7)).expect("the cut reads");
        // both partitions, the overlay's three rows among the four
        assert_eq!((report.partitions, report.rows, report.boundary), (2, 4, 7));
        // and the digest is the one its rows make whatever held them
        let mut expected = BTreeMap::new();
        expected.insert(1, hash_partition(1, [b"a".as_slice()]).expect("a live row"));
        expected.insert(2, hash_partition(2, [b"x".as_slice(), b"y", b"z"]).expect("live rows"));
        assert_eq!(report.digest, fold_group(0xfeed, &[0], &expected).0);
    }

    /// The canonical fold depends on the rows and nothing else
    ///
    /// The same rows found resident or archived, in a map built in any order, with or without
    /// a tombstone-only partition beside them, fold to one digest; a changed row, a missing
    /// partition, a different schema or a different tablet list do not.
    #[test]
    fn canonical_fold_is_layout_and_order_independent() {
        let rows_a: Vec<&[u8]> = vec![b"alpha", b"beta"];
        let rows_b: Vec<&[u8]> = vec![b"gamma"];
        // a partition hashed twice from the same rows is one digest, whatever held them
        let a = hash_partition(1, rows_a.iter().copied()).expect("live rows");
        assert_eq!(
            a,
            hash_partition(1, rows_a.iter().copied()).expect("live rows")
        );
        let b = hash_partition(2, rows_b.iter().copied()).expect("live rows");
        // the rows in another order are a different partition: order is the caller's to make canonical
        let reversed: Vec<&[u8]> = rows_a.iter().rev().copied().collect();
        assert_ne!(a, hash_partition(1, reversed).expect("live rows"));
        // two rows that would run together as bytes do not
        let joined: Vec<&[u8]> = vec![b"alphabeta"];
        assert_ne!(a, hash_partition(1, joined).expect("live rows"));
        // a partition with no live row contributes nothing
        assert_eq!(hash_partition(3, std::iter::empty()), None);
        // the fold over a map built in either order is one digest
        let mut forward = BTreeMap::new();
        forward.insert(1, a);
        forward.insert(2, b);
        let mut backward = BTreeMap::new();
        backward.insert(2, b);
        backward.insert(1, a);
        let tablets = [0u16, 1, 2];
        let folded = fold_group(0xfeed, &tablets, &forward);
        assert_eq!(folded, fold_group(0xfeed, &tablets, &backward));
        assert_eq!(folded.1, 2, "two partitions");
        assert_eq!(folded.2, 3, "three rows");
        // a changed row is a different digest
        let changed: Vec<&[u8]> = vec![b"alpha", b"BETA"];
        let mut altered = forward.clone();
        altered.insert(1, hash_partition(1, changed).expect("live rows"));
        assert_ne!(folded.0, fold_group(0xfeed, &tablets, &altered).0);
        // a missing partition is a different digest
        let mut missing = forward.clone();
        missing.remove(&2);
        assert_ne!(folded.0, fold_group(0xfeed, &tablets, &missing).0);
        // an erased partition - every row deleted - is the missing one: a tombstone contributes nothing
        let mut erased = forward.clone();
        if let Some(digest) = hash_partition(2, std::iter::empty()) {
            erased.insert(2, digest);
        } else {
            erased.remove(&2);
        }
        assert_eq!(
            fold_group(0xfeed, &tablets, &erased).0,
            fold_group(0xfeed, &tablets, &missing).0
        );
        // another schema or another placement never agrees by accident
        assert_ne!(folded.0, fold_group(0xbeef, &tablets, &forward).0);
        assert_ne!(folded.0, fold_group(0xfeed, &[0u16, 1], &forward).0);
        let _ = PartitionDigest { hash: 0, rows: 0 };
    }
}
