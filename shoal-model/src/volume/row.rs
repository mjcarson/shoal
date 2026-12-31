//! The volume row's tablet group: a register every change to which is one conditional commit
//!
//! A volume's row holds its writer number, its attachment, its tract bitmap, its durability and its
//! snapshots ([W16](../../../docs/src/future-work/volumes/volumes-and-rows.md#the-volume-row)). Every
//! change is conditioned on the row's version or on the writer number of the writer asking, F68's
//! idiom, which is what bars an old writer from its own row
//! ([W18](../../../docs/src/future-work/volumes/attach-and-takeover.md#the-three-bars)). A tract's
//! clear is conditioned on both, so a late copy of one never clears a tract marked since
//! (`x23-resent-clear`). The group is an atomic object that applies commands in one order and
//! answers every read with its latest state: P1-P6 are what it is held to, by the tablet model, and
//! they are not modelled again.

use std::collections::BTreeSet;

use serde::{Deserialize, Serialize};

use crate::volume::ids::{Label, SnapshotIx, Tract, WriterId, WriterNo};

/// What a write is durable at when a holder answers it
/// ([W17](../../../docs/src/future-work/volumes/writer-lane.md#durability))
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Durability {
    /// A holder answers once its record is synced: the default
    WriteThrough,
    /// A holder answers once its record is written, and a FLUSH syncs every position written since
    /// the last one
    WriteBack,
}

/// A snapshot the row names: a boundary label, pending until its writer or a takeover completes it
/// ([W21](../../../docs/src/future-work/volumes/snapshots-and-clones.md#a-snapshot-is-a-boundary))
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub struct Snapshot {
    /// Its number, in the order the row committed it
    pub id: SnapshotIx,
    /// Every write at or below this label is in it, and none after
    pub boundary: Label,
    /// Whether every write at or below its boundary is known held everywhere or marked
    pub complete: bool,
}

/// A volume row, as far as the lane's safety needs it
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub struct RowState {
    /// How many changes the row has committed; a takeover is conditioned on it
    pub version: u32,
    /// The writer number: raised by every attach and takeover
    pub writer: WriterNo,
    /// Who holds the volume, if anyone
    pub attachment: Option<WriterId>,
    /// The dirty tracts: where the writer may have writes in flight
    pub dirty: BTreeSet<Tract>,
    /// What a write is durable at
    pub durability: Durability,
    /// The snapshots, in the order committed
    pub snapshots: Vec<Snapshot>,
}

impl RowState {
    /// A freshly created volume: no writer yet, every tract clean
    ///
    /// # Arguments
    ///
    /// * `durability` - What a write is durable at
    pub fn new(durability: Durability) -> Self {
        Self {
            version: 0,
            writer: WriterNo(0),
            attachment: None,
            dirty: BTreeSet::new(),
            durability,
            snapshots: Vec::new(),
        }
    }

    /// The snapshot with a boundary, if the row names one
    ///
    /// # Arguments
    ///
    /// * `boundary` - The boundary
    pub fn snapshot_at(&self, boundary: Label) -> Option<&Snapshot> {
        self.snapshots.iter().find(|snap| snap.boundary == boundary)
    }
}

/// What a volume row's group is asked to commit
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum RowCommand {
    /// Attach a free volume: the writer number raised and the attachment named
    Attach {
        /// The writer process attaching
        writer: WriterId,
        /// The row's version it read
        version: u32,
    },
    /// Supersede an attachment that did not detach: the writer number raised, the new one named
    Takeover {
        /// The writer process taking over
        writer: WriterId,
        /// The attachment it supersedes
        from: WriterId,
        /// The row's version it read
        version: u32,
    },
    /// Mark a tract dirty before the first write into it
    MarkTract {
        /// The tract
        tract: Tract,
        /// The writer number of the writer asking
        writer: WriterNo,
    },
    /// Clear tracts whose every write is held everywhere or marked
    ///
    /// Conditioned on the row's version as well as the writer number: a writer marks a tract only
    /// once its clear is answered, so a copy of a clear that lands after a later mark finds the row
    /// moved and is refused, never leaving a tract clean while a write into it is in flight.
    ClearTracts {
        /// The tracts
        tracts: Vec<Tract>,
        /// The writer number of the writer asking
        writer: WriterNo,
        /// The row's version the writer last read
        version: u32,
    },
    /// Name a pending snapshot at a boundary
    Snapshot {
        /// The boundary: the writer's newest numbered write
        boundary: Label,
        /// The writer number of the writer asking
        writer: WriterNo,
    },
    /// Complete a pending snapshot
    CompleteSnapshot {
        /// The snapshot
        id: SnapshotIx,
        /// The writer number of the writer asking
        writer: WriterNo,
    },
    /// Clear the attachment once every tract is clean
    Detach {
        /// The writer number of the writer asking
        writer: WriterNo,
    },
}

/// A volume row's tablet group: every state it has committed, in order
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RowGroup {
    /// Each committed state, the first the row as created
    pub history: Vec<RowState>,
}

impl RowGroup {
    /// A group holding a freshly created volume's row
    ///
    /// # Arguments
    ///
    /// * `durability` - What the volume's writes are durable at
    pub fn new(durability: Durability) -> Self {
        Self {
            history: vec![RowState::new(durability)],
        }
    }

    /// The latest committed state, which a strong read answers with
    pub fn latest(&self) -> &RowState {
        self.history.last().expect("a row always has its first state")
    }

    /// Decide a command against the latest state, committing it if its condition holds
    ///
    /// A command whose effect the row already has is committed again without a change, so a
    /// proposal delivered twice is answered alike both times.
    ///
    /// # Arguments
    ///
    /// * `cmd` - The command
    pub fn propose(&mut self, cmd: &RowCommand) -> (bool, RowState) {
        let latest = self.latest().clone();
        // what the command makes of the latest state, if its condition holds
        let next = match cmd {
            RowCommand::Attach { writer, version } => {
                if latest.attachment == Some(*writer) {
                    // already attached by this very writer: the same commit, answered again
                    return (true, latest);
                }
                (latest.attachment.is_none() && latest.version == *version).then(|| RowState {
                    writer: latest.writer.next(),
                    attachment: Some(*writer),
                    ..latest.clone()
                })
            }
            RowCommand::Takeover {
                writer,
                from,
                version,
            } => {
                if latest.attachment == Some(*writer) {
                    // already taken over by this very writer
                    return (true, latest);
                }
                (latest.attachment == Some(*from) && latest.version == *version).then(|| {
                    RowState {
                        writer: latest.writer.next(),
                        attachment: Some(*writer),
                        ..latest.clone()
                    }
                })
            }
            RowCommand::MarkTract { tract, writer } => {
                // only the writer the row names may dirty a tract
                if *writer != latest.writer || latest.attachment.is_none() {
                    None
                } else if latest.dirty.contains(tract) {
                    return (true, latest);
                } else {
                    let mut next = latest.clone();
                    next.dirty.insert(*tract);
                    Some(next)
                }
            }
            RowCommand::ClearTracts { tracts, writer, version } => {
                if *writer != latest.writer || latest.attachment.is_none() {
                    None
                } else if tracts.iter().all(|tract| !latest.dirty.contains(tract)) {
                    // every tract clean already: a copy of a clear that committed, answered again
                    return (true, latest);
                } else if latest.version != *version {
                    // the row moved since the writer read it, perhaps by a later mark of a tract this
                    // clear names: a late copy of a clear never clears it
                    None
                } else {
                    let mut next = latest.clone();
                    for tract in tracts {
                        next.dirty.remove(tract);
                    }
                    Some(next)
                }
            }
            RowCommand::Snapshot { boundary, writer } => {
                if *writer != latest.writer || latest.attachment.is_none() {
                    None
                } else if latest.snapshot_at(*boundary).is_some() {
                    // a snapshot at this boundary is this one, proposed again
                    return (true, latest);
                } else {
                    let mut next = latest.clone();
                    next.snapshots.push(Snapshot {
                        id: SnapshotIx(latest.snapshots.len() as u8),
                        boundary: *boundary,
                        complete: false,
                    });
                    Some(next)
                }
            }
            RowCommand::CompleteSnapshot { id, writer } => {
                let known = latest.snapshots.iter().position(|snap| snap.id == *id);
                match known {
                    Some(index) if *writer == latest.writer && latest.attachment.is_some() => {
                        if latest.snapshots[index].complete {
                            return (true, latest);
                        }
                        let mut next = latest.clone();
                        next.snapshots[index].complete = true;
                        Some(next)
                    }
                    _ => None,
                }
            }
            RowCommand::Detach { writer } => {
                if *writer == latest.writer && latest.attachment.is_none() {
                    // detached already by this writer
                    return (true, latest);
                }
                // a detach drains first: no tract may still be dirty
                (*writer == latest.writer && latest.attachment.is_some() && latest.dirty.is_empty())
                    .then(|| RowState {
                        attachment: None,
                        ..latest.clone()
                    })
            }
        };
        match next {
            Some(mut next) => {
                // every commit moves the version
                next.version = latest.version + 1;
                self.history.push(next.clone());
                (true, next)
            }
            None => (false, latest),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A row attached by writer 0, numbered 1
    fn attached() -> RowGroup {
        let mut row = RowGroup::new(Durability::WriteThrough);
        let (ok, state) = row.propose(&RowCommand::Attach {
            writer: WriterId(0),
            version: 0,
        });
        assert!(ok);
        assert_eq!(state.writer, WriterNo(1));
        row
    }

    /// A takeover raises the writer number, and the old writer's row changes are refused after it
    #[test]
    fn the_row_refuses_a_change_below_its_writer_number() {
        let mut row = attached();
        // writer 1 dirties tract 0
        assert!(row.propose(&RowCommand::MarkTract { tract: Tract(0), writer: WriterNo(1) }).0);
        // a takeover from writer 0's attachment at the version it read
        let version = row.latest().version;
        let (ok, state) = row.propose(&RowCommand::Takeover {
            writer: WriterId(1),
            from: WriterId(0),
            version,
        });
        assert!(ok);
        assert_eq!(state.writer, WriterNo(2));
        // the old writer can dirty no tract, clear none, snapshot nothing and not detach
        assert!(!row.propose(&RowCommand::MarkTract { tract: Tract(1), writer: WriterNo(1) }).0);
        assert!(!row.propose(&RowCommand::ClearTracts { tracts: vec![Tract(0)], writer: WriterNo(1), version: state.version }).0);
        assert!(!row.propose(&RowCommand::Snapshot { boundary: Label::new(1, 3), writer: WriterNo(1) }).0);
        assert!(!row.propose(&RowCommand::Detach { writer: WriterNo(1) }).0);
        // and the dirty tract is still the new writer's to reconcile
        assert!(row.latest().dirty.contains(&Tract(0)));
    }

    /// A takeover at a stale version is refused, and one delivered twice is answered alike
    #[test]
    fn a_takeover_is_conditioned_on_the_version() {
        let mut row = attached();
        let stale = row.latest().version;
        assert!(row.propose(&RowCommand::MarkTract { tract: Tract(0), writer: WriterNo(1) }).0);
        let take = RowCommand::Takeover { writer: WriterId(1), from: WriterId(0), version: stale };
        assert!(!row.propose(&take).0);
        let fresh = RowCommand::Takeover {
            writer: WriterId(1),
            from: WriterId(0),
            version: row.latest().version,
        };
        let first = row.propose(&fresh);
        let second = row.propose(&fresh);
        assert_eq!(first, second);
        assert_eq!(row.history.len(), 4);
    }

    /// A detach is refused while a tract is dirty
    #[test]
    fn a_detach_waits_for_every_tract_to_clear() {
        let mut row = attached();
        assert!(row.propose(&RowCommand::MarkTract { tract: Tract(1), writer: WriterNo(1) }).0);
        assert!(!row.propose(&RowCommand::Detach { writer: WriterNo(1) }).0);
        let version = row.latest().version;
        assert!(row.propose(&RowCommand::ClearTracts { tracts: vec![Tract(1)], writer: WriterNo(1), version }).0);
        assert!(row.propose(&RowCommand::Detach { writer: WriterNo(1) }).0);
        assert_eq!(row.latest().attachment, None);
    }

    /// A copy of a clear delivered after a later mark of its tract is refused, and the tract stays
    /// dirty, while a copy delivered with every tract still clean is answered again
    #[test]
    fn a_late_copy_of_a_clear_never_clears_a_later_mark() {
        let mut row = attached();
        // writer 1 dirties tract 0 and clears it at the version it read
        assert!(row.propose(&RowCommand::MarkTract { tract: Tract(0), writer: WriterNo(1) }).0);
        let clear = RowCommand::ClearTracts {
            tracts: vec![Tract(0)],
            writer: WriterNo(1),
            version: row.latest().version,
        };
        assert!(row.propose(&clear).0);
        // a copy delivered while the tract is still clean is the same commit, answered again
        let length = row.history.len();
        assert!(row.propose(&clear).0);
        assert_eq!(row.history.len(), length);
        // the writer marks the tract again for its next write
        assert!(row.propose(&RowCommand::MarkTract { tract: Tract(0), writer: WriterNo(1) }).0);
        // and a copy of the old clear delivered after it is refused, leaving the tract dirty
        let (committed, state) = row.propose(&clear);
        assert!(!committed);
        assert!(state.dirty.contains(&Tract(0)));
        // a clear at the version the writer reads now commits
        let fresh = RowCommand::ClearTracts { tracts: vec![Tract(0)], writer: WriterNo(1), version: state.version };
        assert!(row.propose(&fresh).0);
        assert!(row.latest().dirty.is_empty());
    }
}
