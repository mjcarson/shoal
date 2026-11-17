//! A scan's resume token ([F140](../../../../../docs/src/features/scan-frames.md))
//!
//! What a client keeps of a scan and can write down and hand back later: which tablets are not
//! finished, a cursor for each left part way, and its groups' floors, with enough of the scan's
//! identity to refuse a token handed to another scan
//! ([W4](../../../../../docs/src/future-work/scans/cursor-and-pages.md#the-resume-token)).
//!
//! # Invariants
//!
//! **A token names positions, never places**: tablets, keys and group floors, and no node, slot
//! or executor, so a move, a failover or a restart leaves it valid.
//!
//! **A token is checked, not signed.** Its last eight bytes are the CRC-64/NVME of every byte
//! before them, which finds a token damaged where it was kept. Everything in a token is what a
//! page could ask anyway, and a node judges the grant, the table, its fingerprint and every bound
//! on every page, whoever started the scan, so a forged token reaches nothing a page could not.
//!
//! **Nothing is allocated by a count a token declares**: each count has a frame's cap, and the
//! sections must fill the token exactly.

use uuid::Uuid;

use super::super::read::ReadLevel;
use super::frames::{
    le_u64, positions_len, read_sections, write_cursors, write_floors, write_positions, ScanBody,
    ScanCursor, ScanFloor, ScanTarget, TabletSet, SCAN_CURSOR_BYTES, SCAN_FLOOR_BYTES,
    SCAN_TABLETS_BYTES,
};
use crate::shared::aggregates::{write_terms, AggregateTerm};
use crate::shared::checksum::crc64;
use crate::shared::placement::{TABLET_BITS, TABLET_COUNT};

/// The four bytes every resume token begins with
pub const TOKEN_MAGIC: [u8; 4] = *b"SHSC";

/// The token version this build writes and reads
pub const TOKEN_VERSION: u8 = 1;

/// The bytes of a token's fixed head, before its bitmap
pub const TOKEN_HEAD_LEN: usize = 80;

/// The bytes of a token's check, its last
pub const TOKEN_CHECK_LEN: usize = 8;

/// The bytes of a token that left no tablet part way and read no group
pub const TOKEN_MIN_LEN: usize = TOKEN_HEAD_LEN + SCAN_TABLETS_BYTES + TOKEN_CHECK_LEN;

/// The most cursors a token holds: one for every tablet
pub const TOKEN_MAX_CURSORS: usize = TABLET_COUNT;

/// The most floors a token holds: a group for every tablet
pub const TOKEN_MAX_FLOORS: usize = TABLET_COUNT;

/// Why a resume token was refused, before any page was sent
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TokenError {
    /// The bytes are not a token this build can read: too short, another magic, a count its
    /// bytes cannot hold, or a check that fails
    Damaged(&'static str),
    /// The token was written by a build whose version this one does not read
    UnknownVersion(u8),
    /// The token was taken from a scan of another cluster
    WrongCluster,
    /// The token was taken from a scan of another table, or of another build of this one
    WrongFingerprint,
    /// The token was taken from a scan with another filter, projection, level or body
    WrongSpec,
}

impl std::fmt::Display for TokenError {
    /// Write why the token was refused
    ///
    /// # Arguments
    ///
    /// * `f` - The formatter to write too
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            TokenError::Damaged(what) => write!(f, "the resume token is damaged: {what}"),
            TokenError::UnknownVersion(version) => write!(
                f,
                "the resume token is version {version}, and this build reads {TOKEN_VERSION}"
            ),
            TokenError::WrongCluster => {
                write!(f, "the resume token was taken from another cluster's scan")
            }
            TokenError::WrongFingerprint => write!(
                f,
                "the resume token was taken from a scan of another table, or of another build \
                 of this one"
            ),
            TokenError::WrongSpec => write!(
                f,
                "the resume token was taken from a scan with another filter, projection, level \
                 or body"
            ),
        }
    }
}

impl std::error::Error for TokenError {}

/// What a scan is, for a token to be held to: everything a token must match to resume it
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ScanIdentity {
    /// What the scan reads
    pub kind: ScanTarget,
    /// The level its pages are read at, or the table's policy
    pub level: Option<ReadLevel>,
    /// What its answers carry their rows as
    pub body: ScanBody,
    /// The cluster the client's route table names, nil for a standalone node
    pub cluster: Uuid,
    /// The table's id, or the bucket's
    pub target: u64,
    /// The table's fingerprint, or the bucket's
    pub fingerprint: u64,
    /// The CRC-64/NVME of the scan's archived spec, and of an aggregate's terms after it
    /// ([`ScanIdentity::spec_digest_of`])
    pub spec_digest: u64,
    /// The partition layout a scan in partitions reads, and zero otherwise
    pub layout: u64,
}

impl ScanIdentity {
    /// The digest an identity holds of what a scan asks: the CRC-64/NVME of its archived spec, and of an
    /// aggregate's terms after it ([F156](../../../../../docs/src/features/shard-aggregates.md))
    ///
    /// A scan that asks no term is digested as its spec alone, as every token before aggregates was, so an
    /// old token resumes as it did; one whose terms differ from its token's is refused
    /// [`TokenError::WrongSpec`], since its partial was folded over other terms.
    ///
    /// # Arguments
    ///
    /// * `spec` - The scan's archived spec
    /// * `terms` - An aggregate's terms, or none
    #[must_use]
    pub fn spec_digest_of(spec: &[u8], terms: &[AggregateTerm]) -> u64 {
        // no term, the spec alone
        if terms.is_empty() {
            return crc64(spec);
        }
        // the spec, then the terms as a page carries them
        let mut bytes = Vec::with_capacity(spec.len() + terms.len() * 4 + 16);
        bytes.extend_from_slice(spec);
        write_terms(&mut bytes, terms);
        crc64(&bytes)
    }
}

/// A scan's resume token
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ScanToken {
    /// The scan's identity, the same on every page it sent
    pub scan: Uuid,
    /// What the scan is, which a scan resumed from this token must be too
    pub identity: ScanIdentity,
    /// The tablets not finished
    pub unfinished: TabletSet,
    /// A cursor for each tablet left part way, ascending
    pub cursors: Vec<ScanCursor>,
    /// The scan's floors, ascending by group
    pub floors: Vec<ScanFloor>,
}

impl ScanToken {
    /// The token's bytes, which the caller owns and may keep anywhere
    ///
    /// # Panics
    ///
    /// When the token is one no scan can hold: more cursors or floors than tablets, a cursor out
    /// of order or outside the unfinished tablets. A driver builds a token only from its own
    /// state, so this is a defect in it and never a peer's doing.
    #[must_use]
    pub fn encode(&self) -> Vec<u8> {
        assert!(
            self.cursors.len() <= TOKEN_MAX_CURSORS && self.floors.len() <= TOKEN_MAX_FLOORS,
            "a resume token holds more cursors or floors than there are tablets"
        );
        let len = TOKEN_MIN_LEN
            + self.cursors.len() * SCAN_CURSOR_BYTES
            + self.floors.len() * SCAN_FLOOR_BYTES
            + positions_len(&self.cursors);
        let mut bytes = Vec::with_capacity(len);
        // the fixed head
        bytes.extend_from_slice(&TOKEN_MAGIC);
        bytes.push(TOKEN_VERSION);
        bytes.push(self.identity.kind as u8);
        bytes.push(self.identity.level.map_or(0, ReadLevel::as_byte));
        bytes.push(self.identity.body as u8);
        // the tablet bits, which fit a byte, then no flag
        #[allow(clippy::cast_possible_truncation)]
        bytes.push(TABLET_BITS as u8);
        bytes.push(0);
        // the counts are at most the tablets, which fit sixteen bits
        #[allow(clippy::cast_possible_truncation)]
        {
            bytes.extend_from_slice(&(self.cursors.len() as u16).to_le_bytes());
            bytes.extend_from_slice(&(self.floors.len() as u16).to_le_bytes());
        }
        bytes.extend_from_slice(&[0u8; 2]);
        bytes.extend_from_slice(self.scan.as_bytes());
        bytes.extend_from_slice(self.identity.cluster.as_bytes());
        bytes.extend_from_slice(&self.identity.target.to_le_bytes());
        bytes.extend_from_slice(&self.identity.fingerprint.to_le_bytes());
        bytes.extend_from_slice(&self.identity.spec_digest.to_le_bytes());
        bytes.extend_from_slice(&self.identity.layout.to_le_bytes());
        // the tablets left, then where each part read one stands
        self.unfinished.write(&mut bytes);
        write_cursors(&mut bytes, &self.cursors);
        write_floors(&mut bytes, &self.floors);
        write_positions(&mut bytes, &self.cursors);
        // and the check of every byte before it
        let check = crc64(&bytes);
        bytes.extend_from_slice(&check.to_le_bytes());
        bytes
    }

    /// Read a token from bytes a caller kept
    ///
    /// # Arguments
    ///
    /// * `bytes` - The bytes
    ///
    /// # Errors
    ///
    /// Bytes that are not a token this build reads, by name.
    pub fn decode(bytes: &[u8]) -> Result<Self, TokenError> {
        // long enough for its head, its bitmap and its check, and one of ours
        if bytes.len() < TOKEN_MIN_LEN {
            return Err(TokenError::Damaged("it is shorter than any token"));
        }
        if bytes[..4] != TOKEN_MAGIC {
            return Err(TokenError::Damaged("it does not begin as a token does"));
        }
        // the version before the check: a later version may check itself otherwise
        if bytes[4] != TOKEN_VERSION {
            return Err(TokenError::UnknownVersion(bytes[4]));
        }
        // the check covers every byte before it, so nothing after this is read damaged
        let (covered, check) = bytes.split_at(bytes.len() - TOKEN_CHECK_LEN);
        if crc64(covered) != le_u64(check) {
            return Err(TokenError::Damaged("its check does not hold"));
        }
        let kind = ScanTarget::from_byte(covered[5])
            .map_err(|_| TokenError::Damaged("it names a target this build does not read"))?;
        let level = ReadLevel::from_byte(covered[6])
            .map_err(|_| TokenError::Damaged("it names a level this build does not read"))?;
        let body = ScanBody::from_byte(covered[7])
            .map_err(|_| TokenError::Damaged("it names a body this build does not read"))?;
        if u32::from(covered[8]) != TABLET_BITS {
            return Err(TokenError::Damaged(
                "it cuts tablets by another count of bits than this build",
            ));
        }
        if covered[9] != 0 || covered[14] != 0 || covered[15] != 0 {
            return Err(TokenError::Damaged("it sets a flag or a reserved byte"));
        }
        let cursors = usize::from(u16::from_le_bytes([covered[10], covered[11]]));
        let floors = usize::from(u16::from_le_bytes([covered[12], covered[13]]));
        if cursors > TOKEN_MAX_CURSORS || floors > TOKEN_MAX_FLOORS {
            return Err(TokenError::Damaged(
                "it counts more cursors or floors than there are tablets",
            ));
        }
        let identity = ScanIdentity {
            kind,
            level,
            body,
            cluster: Uuid::from_slice(&covered[32..48]).expect("sixteen bytes are an id"),
            target: le_u64(&covered[48..56]),
            fingerprint: le_u64(&covered[56..64]),
            spec_digest: le_u64(&covered[64..72]),
            layout: le_u64(&covered[72..80]),
        };
        let scan = Uuid::from_slice(&covered[16..32]).expect("sixteen bytes are an id");
        let unfinished =
            TabletSet::read(&covered[TOKEN_HEAD_LEN..TOKEN_HEAD_LEN + SCAN_TABLETS_BYTES]);
        // the cursors, floors and positions fill the rest exactly
        let rest = &covered[TOKEN_HEAD_LEN + SCAN_TABLETS_BYTES..];
        let (read_cursors, read_floors, taken) = read_sections(rest, cursors, floors)
            .map_err(|_| TokenError::Damaged("its cursors and floors do not fit it"))?;
        if taken != rest.len() {
            return Err(TokenError::Damaged("its sections do not fill it"));
        }
        let token = ScanToken {
            scan,
            identity,
            unfinished,
            cursors: read_cursors,
            floors: read_floors,
        };
        token.judge()?;
        Ok(token)
    }

    /// Whether this token's cursors and floors are ones a scan can hold
    ///
    /// # Errors
    ///
    /// A token no scan wrote.
    fn judge(&self) -> Result<(), TokenError> {
        // cursors ascend, at most one a tablet, each in a tablet the scan has not finished
        if self
            .cursors
            .windows(2)
            .any(|pair| pair[0].tablet() >= pair[1].tablet())
        {
            return Err(TokenError::Damaged("its cursors are out of order"));
        }
        if self
            .cursors
            .iter()
            .any(|cursor| !self.unfinished.contains(cursor.tablet()))
        {
            return Err(TokenError::Damaged(
                "a cursor is in a tablet it calls finished",
            ));
        }
        // floors ascend by group, each group once
        if self
            .floors
            .windows(2)
            .any(|pair| pair[0].group >= pair[1].group)
        {
            return Err(TokenError::Damaged("its floors are out of order"));
        }
        if self.scan.get_version_num() != 7 {
            return Err(TokenError::Damaged("its scan's identity is not a v7 UUID"));
        }
        Ok(())
    }

    /// Whether this token resumes a scan, which it does only for the scan it was taken from
    ///
    /// # Arguments
    ///
    /// * `scan` - What the scan it was handed to is
    ///
    /// # Errors
    ///
    /// The first way the scan is not the token's, by name.
    pub fn resumes(&self, scan: &ScanIdentity) -> Result<(), TokenError> {
        if self.identity.cluster != scan.cluster {
            return Err(TokenError::WrongCluster);
        }
        if self.identity.kind != scan.kind
            || self.identity.target != scan.target
            || self.identity.fingerprint != scan.fingerprint
        {
            return Err(TokenError::WrongFingerprint);
        }
        if self.identity.spec_digest != scan.spec_digest
            || self.identity.level != scan.level
            || self.identity.body != scan.body
            || self.identity.layout != scan.layout
        {
            return Err(TokenError::WrongSpec);
        }
        Ok(())
    }
}
