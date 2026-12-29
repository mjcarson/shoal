//! The latency level a request names, and the level each kind of request takes when it names none
//!
//! [M40](../../../docs/src/future-work/scans/milestones.md#m40-latency-levels-a-request-names) lets a request say how
//! urgent it is: Critical, Standard or Bulk, with System above them all, which no request names
//! ([W43](../../../docs/src/future-work/scans/latency-levels.md)). A request carries its level in two bits of its
//! frame's header flags, bits 9 and 10, which a build before levels round trips and never reads
//! ([F173](../../../docs/src/features/latency-levels-on-the-wire.md)). The two bits read `00` for a request that names
//! none, which takes its kind's default, so a client built before levels asks exactly what it always asked.
//!
//! # Invariants
//!
//! **A level never widens a grant.** Critical is taken only by a principal granted `critical` on what it asks of,
//! and `all` never holds it ([Q63](../../../docs/src/future-work/scans/contract.md#q63-the-latency-levels-a-request-names-2026-12-25)).
//! ~~Standard and Bulk take none, since a client may always ask for less.~~ A level above its kind's default takes
//! that level's grant, and one at or below it none, since a client may always ask for less
//! ([Q67](../../../docs/src/future-work/scans/contract.md#q67-a-level-above-a-kinds-default-takes-its-grant-2026-12-29)):
//! Standard on a whole scan, a listing or an aggregate, whose default is Bulk, takes `standard` or `critical`
//! ([Resolved #537](../../../docs/src/appendix/resolved/standard-scans-granted.md)), and Bulk on anything, or Standard
//! on a bundle, an object operation or an ordered scan, takes none (`Privileges::needed_for`).
//!
//! **A node that reads no level runs a request at its kind's default**, never refuses it for its level. A bundle's
//! level bits are read by no build before levels; a scan page and an object operation name one only to a node whose
//! hello ack said it reads them, since a build before levels ends the connection on any flag those frames carry.

use std::fmt;

use serde::{Deserialize, Serialize};

use super::protocol::Flags;

/// The latency level a request names: how urgent it is beside every other request
///
/// Ordered by what it means rather than by its bits: Critical is ahead of Standard, and Standard ahead of Bulk.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum LatencyLevel {
    /// Ahead of every other request at every resource, by a grant of `critical` alone
    Critical,
    /// Today's foreground: the default of gets, writes, SHQL's `SELECT`, object operations and ordered scans
    Standard,
    /// Whatever the others leave: the default of whole scans, listings and aggregates
    Bulk,
}

/// The kinds of request a level is defaulted by
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum RequestKind {
    /// A bundle of queries: gets, inserts, updates, deletes, and SHQL's `SELECT`
    Queries,
    /// An operation on one object
    Object,
    /// A page of a whole scan of a table
    Scan,
    /// A page of a bucket's listing
    Listing,
    /// A page of an aggregate
    Aggregate,
    /// A page of an ordered scan
    Ordered,
}

/// The two bits of a frame's header flags a level is written in, as their raw bits
const LEVEL_MASK: u16 = 0b11 << LEVEL_SHIFT;

/// Where the level's two bits start in a frame's header flags
const LEVEL_SHIFT: u16 = 9;

impl LatencyLevel {
    /// Every level a request may name, from the most urgent to the least
    pub const ALL: [LatencyLevel; 3] = [LatencyLevel::Critical, LatencyLevel::Standard, LatencyLevel::Bulk];

    /// Where this level sits in [`LatencyLevel::ALL`], the most urgent first: what a resource kept a level apart
    /// indexes its levels by ([F178](../../../docs/src/features/latency-levels-places-and-budget.md))
    ///
    /// # Examples
    ///
    /// ```
    /// use shoal_proto::shared::levels::LatencyLevel;
    ///
    /// assert_eq!(LatencyLevel::ALL[LatencyLevel::Bulk.index()], LatencyLevel::Bulk);
    /// ```
    #[must_use]
    pub const fn index(self) -> usize {
        // in the order ALL keeps them
        match self {
            LatencyLevel::Critical => 0,
            LatencyLevel::Standard => 1,
            LatencyLevel::Bulk => 2,
        }
    }

    /// The name a file, a command and SHQL spell this level as
    #[must_use]
    pub const fn name(self) -> &'static str {
        match self {
            LatencyLevel::Critical => "critical",
            LatencyLevel::Standard => "standard",
            LatencyLevel::Bulk => "bulk",
        }
    }

    /// Parse a level from its name, in any case
    ///
    /// # Arguments
    ///
    /// * `name` - The name to parse
    ///
    /// # Errors
    ///
    /// A name that is no level's, naming the ones that are.
    ///
    /// # Examples
    ///
    /// ```
    /// use shoal_proto::shared::levels::LatencyLevel;
    ///
    /// assert_eq!(LatencyLevel::parse("Bulk").unwrap(), LatencyLevel::Bulk);
    /// assert!(LatencyLevel::parse("urgent").is_err());
    /// ```
    pub fn parse(name: &str) -> Result<Self, UnknownLevel> {
        // each level by its name, whatever its case
        let trimmed = name.trim();
        LatencyLevel::ALL
            .into_iter()
            .find(|level| level.name().eq_ignore_ascii_case(trimmed))
            .ok_or_else(|| UnknownLevel(trimmed.to_string()))
    }

    /// The level a kind of request takes when it names none
    ///
    /// Settled by Q63: Standard for a bundle, an object operation and an ordered scan, which a client pages through
    /// in its order as a get is a point; Bulk for a whole scan, a listing and an aggregate, each of which reads its
    /// table whole.
    ///
    /// # Arguments
    ///
    /// * `kind` - The kind of request
    #[must_use]
    pub const fn default_of(kind: RequestKind) -> Self {
        match kind {
            RequestKind::Queries | RequestKind::Object | RequestKind::Ordered => LatencyLevel::Standard,
            RequestKind::Scan | RequestKind::Listing | RequestKind::Aggregate => LatencyLevel::Bulk,
        }
    }

    /// The level a request runs at: the one it names, or its kind's default
    ///
    /// # Arguments
    ///
    /// * `named` - The level the request named, if any
    /// * `kind` - The kind of request
    #[must_use]
    pub const fn or_default(named: Option<Self>, kind: RequestKind) -> Self {
        match named {
            Some(level) => level,
            None => Self::default_of(kind),
        }
    }

    /// The two bits this level is written as in a frame's header flags: `01` Critical, `10` Standard, `11` Bulk
    #[must_use]
    pub const fn bits(self) -> u16 {
        // each level's two bits, moved to where the header keeps them
        let raw: u16 = match self {
            LatencyLevel::Critical => 0b01,
            LatencyLevel::Standard => 0b10,
            LatencyLevel::Bulk => 0b11,
        };
        raw << LEVEL_SHIFT
    }

    /// The flags a request naming a level, or none, sets in its frame's header
    ///
    /// # Arguments
    ///
    /// * `level` - The level named, if any
    #[must_use]
    pub const fn flags(level: Option<Self>) -> Flags {
        match level {
            Some(level) => Flags::from_bits(level.bits()),
            None => Flags::NONE,
        }
    }

    /// The level a request frame's header flags name, if any
    ///
    /// Reads the two level bits alone, so every other flag the frame carries is left to its own reader.
    ///
    /// # Arguments
    ///
    /// * `flags` - The frame's header flags
    #[must_use]
    pub const fn of_flags(flags: Flags) -> Option<Self> {
        // the two bits, moved down to be read as a number
        match (flags.bits() & LEVEL_MASK) >> LEVEL_SHIFT {
            0b01 => Some(LatencyLevel::Critical),
            0b10 => Some(LatencyLevel::Standard),
            0b11 => Some(LatencyLevel::Bulk),
            _ => None,
        }
    }

    /// The byte a forward's preamble writes a level, or none, as: zero for none, as a build before levels writes it
    ///
    /// # Arguments
    ///
    /// * `level` - The level, if any
    #[must_use]
    pub const fn as_byte(level: Option<Self>) -> u8 {
        // the same two bits the header carries, as a number of their own
        match level {
            Some(level) => (level.bits() >> LEVEL_SHIFT) as u8,
            None => 0,
        }
    }

    /// The level a forward's preamble byte names, if any
    ///
    /// A byte past the three levels is read as none, since a level is never a reason to refuse a request: the
    /// request runs at its kind's default.
    ///
    /// # Arguments
    ///
    /// * `raw` - The byte the preamble carries
    #[must_use]
    pub const fn from_byte(raw: u8) -> Option<Self> {
        // a byte past the three levels' two bits names no level this build knows, so the request takes its default
        if raw > 0b11 {
            return None;
        }
        // the byte's two bits read as the header's level bits are
        Self::of_flags(Flags::from_bits((raw as u16) << LEVEL_SHIFT))
    }
}

impl fmt::Display for LatencyLevel {
    /// Write this level as its name
    ///
    /// # Arguments
    ///
    /// * `f` - The formatter to write too
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.name())
    }
}

impl std::str::FromStr for LatencyLevel {
    type Err = UnknownLevel;

    /// Parse a level from its name, in any case
    ///
    /// # Arguments
    ///
    /// * `name` - The name to parse
    fn from_str(name: &str) -> Result<Self, Self::Err> {
        LatencyLevel::parse(name)
    }
}

/// A name that is no latency level's
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct UnknownLevel(pub String);

impl fmt::Display for UnknownLevel {
    /// Say which name is no level's, and which names are
    ///
    /// # Arguments
    ///
    /// * `f` - The formatter to write too
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{:?} is no latency level: a request names critical, standard or bulk", self.0)
    }
}

impl std::error::Error for UnknownLevel {}

#[cfg(test)]
mod tests {
    use super::*;

    /// Every level's two bits read back as that level, `00` reads as none, and no other flag is touched
    #[test]
    fn a_levels_bits_read_back_and_leave_every_other_flag() {
        // no level writes no bit
        assert_eq!(LatencyLevel::flags(None), Flags::NONE);
        assert_eq!(LatencyLevel::of_flags(Flags::NONE), None);
        for level in LatencyLevel::ALL {
            // the level alone, and the level beside every other flag a request carries
            let flags = LatencyLevel::flags(Some(level));
            assert_eq!(LatencyLevel::of_flags(flags), Some(level));
            let busy = flags.union(Flags::from_bits(!LEVEL_MASK));
            assert_eq!(LatencyLevel::of_flags(busy), Some(level), "{level} beside every other flag");
            // bits 9 and 10 and no others
            assert_eq!(flags.bits() & !LEVEL_MASK, 0, "{level} wrote a bit past its two");
            // and the preamble's byte the same way
            assert_eq!(LatencyLevel::from_byte(LatencyLevel::as_byte(Some(level))), Some(level));
        }
        // the bits as W43 wrote them: 01 Critical, 10 Standard, 11 Bulk
        assert_eq!(LatencyLevel::Critical.bits(), 1 << 9);
        assert_eq!(LatencyLevel::Standard.bits(), 1 << 10);
        assert_eq!(LatencyLevel::Bulk.bits(), (1 << 9) | (1 << 10));
        assert_eq!(LatencyLevel::as_byte(None), 0);
        assert_eq!(LatencyLevel::from_byte(0), None);
        // a byte past the three levels names none rather than refusing the request
        assert_eq!(LatencyLevel::from_byte(4), None);
    }

    /// Every byte a preamble or a lane head may carry reads as the level whose byte it is, and every other byte, the
    /// ones a later build might give new values, reads as none rather than as one of the three (item 509)
    #[test]
    fn every_byte_past_the_three_levels_reads_as_none() {
        for raw in 0..=u8::MAX {
            // the level that writes this byte, if one does: 1 to 3, and none for 0 and everything past 3
            let expected = LatencyLevel::ALL
                .into_iter()
                .find(|level| LatencyLevel::as_byte(Some(*level)) == raw);
            // the byte reads back as that level, or as none
            assert_eq!(LatencyLevel::from_byte(raw), expected, "byte {raw}");
        }
    }

    /// Each kind of request takes Q63's default, and a named level always wins
    #[test]
    fn each_kind_takes_its_default_and_a_named_level_wins() {
        // the defaults Q63 settled
        let defaults = [
            (RequestKind::Queries, LatencyLevel::Standard),
            (RequestKind::Object, LatencyLevel::Standard),
            (RequestKind::Ordered, LatencyLevel::Standard),
            (RequestKind::Scan, LatencyLevel::Bulk),
            (RequestKind::Listing, LatencyLevel::Bulk),
            (RequestKind::Aggregate, LatencyLevel::Bulk),
        ];
        for (kind, level) in defaults {
            assert_eq!(LatencyLevel::or_default(None, kind), level, "{kind:?}");
            // whatever its default, a level named is the level run
            for named in LatencyLevel::ALL {
                assert_eq!(LatencyLevel::or_default(Some(named), kind), named);
            }
        }
    }

    /// A level parses from its name in any case and writes back as it, and anything else is refused by name
    #[test]
    fn a_level_parses_from_its_name_and_nothing_else_does() {
        for level in LatencyLevel::ALL {
            assert_eq!(LatencyLevel::parse(level.name()).unwrap(), level);
            assert_eq!(LatencyLevel::parse(&level.name().to_ascii_uppercase()).unwrap(), level);
            assert_eq!(level.to_string(), level.name());
        }
        // a name that is no level's says so, naming the ones that are
        let refused = LatencyLevel::parse("system").unwrap_err();
        assert!(refused.to_string().contains("system") && refused.to_string().contains("critical"));
    }
}
