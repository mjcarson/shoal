//! The frames between a writer and a holder: Shoal's eight byte header, and a fixed body a kind
//!
//! Nothing here is the product's wire. The header has Shoal's layout, as X8's frames did
//! (`shoal-spike-small/src/wire.rs`), so a frame costs what a Shoal frame would: a version, a kind,
//! sixteen bits of flags and a 32-bit length counting every byte after it. A lane carries one
//! request at a time and its answer, so a frame needs no id. The kinds are what
//! [W17](../../docs/src/future-work/volumes/writer-lane.md) asks of a holder:
//!
//! - `Write`: a lane record, a [`WriteHead`] and the blocks' new values, answered `Written` once
//!   journalled, or once synced when the head is marked [`FUA`];
//! - `Flush`: the journal synced, answered `Flushed`;
//! - `Read`: blocks of one stripe ([`ReadHead`]), answered `ReadOut`: each block's label, then
//!   each block's bytes;
//! - `Stats` and `Probe`: the holder's counters ([`HolderStats`]), and its device's sync floor;
//! - `Forward`: a write and the peers it goes on to ([`ForwardHead`]), journalled by the holder
//!   that takes it and sent on to each peer as a `Write` frame, answered `Forwarded` once every
//!   position has answered or failed ([`ForwardOut`]), as
//!   [W17's forwarding](../../docs/src/future-work/volumes/writer-lane.md#forwarding-large-writes-optional)
//!   has a holder do it;
//! - `Error`: a request refused, with why.
//!
//! Every head is fixed little endian, never an archive, and every count is capped before anything
//! is sized by it: a frame's length by [`MAX_FRAME`], a write's or a read's blocks by [`BLOCKS`] and
//! [`MAX_STRIPE_BLOCKS`], a probe's count by [`MAX_PROBES`], a forward's peers and its answer's
//! positions by [`MAX_PEERS`].
//!
//! A holder cuts its stripes by one [`Geometry`], W16's three candidates, which
//! [X25](../../docs/src/future-work/volumes/spikes.md#x25-a-volume-pools-geometry) prices: the frames
//! carry no geometry, and a holder refuses a run past its own stripe.

use std::fmt;
use std::net::{IpAddr, Ipv6Addr, SocketAddr};

/// The version byte every frame carries, far past any version Shoal's wire has had (39 today)
pub const VERSION: u8 = 0xA4;

/// The length of a header
pub const HEADER_LEN: usize = 8;

/// A block: the unit a lane writes, labels and checksums, and the filesystems' block
pub const BLOCK: u64 = 4096;

/// The most blocks one write or one read names: a whole stripe at W16's preferred geometry of 1 MiB
/// stripes of 4 KiB units, and a quarter of a 4 MiB stripe
pub const BLOCKS: u32 = 256;

/// The bytes of the largest write or read: a stripe at the preferred geometry
pub const STRIPE_BYTES: u64 = BLOCK * BLOCKS as u64;

/// The most blocks a stripe has at any geometry a holder runs: 4 MiB of 4 KiB blocks
pub const MAX_STRIPE_BLOCKS: u32 = 1024;

/// The largest body either side accepts: the largest run and a block, which is a write of
/// [`BLOCKS`] and its head, or a read of as many and its labels
pub const MAX_FRAME: u32 = (STRIPE_BYTES + BLOCK) as u32;

/// The largest body of a request other than a write
pub const MAX_REQUEST: u32 = 64;

/// The port every holder listens on, past X6's 13400
pub const PORT: u16 = 13_500;

/// The most overwrites and syncs one probe takes
pub const MAX_PROBES: u32 = 10_000;

/// The most peers one forward names: a slice of eight holders, the forwarding one and seven more
///
/// A whole stripe's forward to seven peers is its head (8 bytes and 24 a peer), the write's head and
/// its blocks, 240 bytes past a stripe, so it still fits [`MAX_FRAME`].
pub const MAX_PEERS: u32 = 7;

/// A write's flag: answer only once the journal's sync covers it, write-through for this write
pub const FUA: u32 = 1;

/// Every flag a write's head may carry
const KNOWN_FLAGS: u32 = FUA;

/// What a frame is
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[repr(u8)]
pub enum Kind {
    /// A lane record to journal
    Write = 1,
    /// A write is journalled, or synced when it was marked FUA
    Written = 2,
    /// The journal asked to be synced
    Flush = 3,
    /// Every write journalled before the flush is durable
    Flushed = 4,
    /// Blocks of one stripe asked for
    Read = 5,
    /// Their labels and their bytes
    ReadOut = 6,
    /// The holder's counters asked for
    Stats = 7,
    /// The holder's counters
    StatsOut = 8,
    /// The device's sync floor asked for
    Probe = 9,
    /// The device's sync floor
    ProbeOut = 10,
    /// A request refused, with why
    Error = 11,
    /// A write to journal here and send on to the peers it names
    Forward = 12,
    /// Each position's answer to a forward: this holder's, then each peer's in the order named
    Forwarded = 13,
}

impl Kind {
    /// The kind a byte names
    ///
    /// # Arguments
    ///
    /// * `byte` - The byte
    #[must_use]
    pub fn from_byte(byte: u8) -> Option<Kind> {
        // every kind the spike speaks, and nothing else
        Some(match byte {
            1 => Kind::Write,
            2 => Kind::Written,
            3 => Kind::Flush,
            4 => Kind::Flushed,
            5 => Kind::Read,
            6 => Kind::ReadOut,
            7 => Kind::Stats,
            8 => Kind::StatsOut,
            9 => Kind::Probe,
            10 => Kind::ProbeOut,
            11 => Kind::Error,
            12 => Kind::Forward,
            13 => Kind::Forwarded,
            _ => return None,
        })
    }
}

/// A frame's header
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Header {
    /// What the frame is
    pub kind: Kind,
    /// How many bytes follow the header
    pub len: u32,
}

impl Header {
    /// A header
    ///
    /// # Arguments
    ///
    /// * `kind` - What the frame is
    /// * `len` - How many bytes follow
    #[must_use]
    pub fn new(kind: Kind, len: usize) -> Self {
        Header {
            kind,
            len: u32::try_from(len).expect("a frame fits a u32"),
        }
    }

    /// The header as the eight bytes that go on the wire
    #[must_use]
    pub fn encode(&self) -> [u8; HEADER_LEN] {
        // version, kind, no flags, and the length, little endian as Shoal's are
        let len = self.len.to_le_bytes();
        [VERSION, self.kind as u8, 0, 0, len[0], len[1], len[2], len[3]]
    }

    /// Read a header, refusing a version, a kind or a length the spike does not speak
    ///
    /// # Arguments
    ///
    /// * `bytes` - The eight bytes
    ///
    /// # Errors
    ///
    /// When the version, the kind or the length is one no frame has.
    pub fn decode(bytes: &[u8; HEADER_LEN]) -> Result<Header, String> {
        // the version first, since nothing else means anything under another one
        if bytes[0] != VERSION {
            return Err(format!("version {:#x}", bytes[0]));
        }
        let kind = Kind::from_byte(bytes[1]).ok_or_else(|| format!("kind {}", bytes[1]))?;
        let len = u32::from_le_bytes([bytes[4], bytes[5], bytes[6], bytes[7]]);
        // a length is an allocation, so it is bounded before anything uses it
        if len > MAX_FRAME {
            return Err(format!("length {len} is past {MAX_FRAME}"));
        }
        Ok(Header { kind, len })
    }
}

/// A block's label: the writer number and its write number, compared writer first
///
/// `(0, 0)` is a block never written. Within one writer number the higher write number wins, and
/// across writer numbers the higher writer, which the derived order gives since `writer` is the
/// first field ([W17](../../docs/src/future-work/volumes/writer-lane.md#overlapping-writes)).
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Default)]
pub struct Label {
    /// The writer number, raised at every attach and takeover
    pub writer: u64,
    /// The write number, counted from one under each writer number
    pub write: u64,
}

impl Label {
    /// A block never written
    pub const NONE: Label = Label { writer: 0, write: 0 };

    /// A label's length on the wire and in a chunk's entry
    pub const LEN: usize = 16;

    /// A label
    ///
    /// # Arguments
    ///
    /// * `writer` - The writer number
    /// * `write` - The write number
    #[must_use]
    pub fn new(writer: u64, write: u64) -> Self {
        Label { writer, write }
    }

    /// Whether this is a block never written
    #[must_use]
    pub fn is_none(&self) -> bool {
        *self == Label::NONE
    }

    /// The label as its bytes: the writer number, then the write number
    #[must_use]
    pub fn encode(&self) -> [u8; Self::LEN] {
        let mut out = [0u8; Self::LEN];
        // two little endian words, writer first as the order compares them
        out[..8].copy_from_slice(&self.writer.to_le_bytes());
        out[8..].copy_from_slice(&self.write.to_le_bytes());
        out
    }

    /// A label from its bytes
    ///
    /// # Arguments
    ///
    /// * `bytes` - The sixteen bytes
    #[must_use]
    pub fn decode(bytes: &[u8; Self::LEN]) -> Self {
        // the writer number, then the write number
        Label {
            writer: u64::from_le_bytes(bytes[..8].try_into().expect("eight bytes")),
            write: u64::from_le_bytes(bytes[8..].try_into().expect("eight bytes")),
        }
    }
}

impl fmt::Display for Label {
    /// The label as W17 writes it: `7.1042`
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}.{}", self.writer, self.write)
    }
}

/// A little endian reader over a body, which fails rather than panics on a short one
struct Cursor<'a> {
    /// The body
    bytes: &'a [u8],
    /// Where the next field starts
    at: usize,
}

impl<'a> Cursor<'a> {
    /// A reader at the start of a body
    ///
    /// # Arguments
    ///
    /// * `bytes` - The body
    fn new(bytes: &'a [u8]) -> Self {
        Cursor { bytes, at: 0 }
    }

    /// The next `N` bytes
    fn take<const N: usize>(&mut self) -> Result<[u8; N], String> {
        let end = self.at + N;
        let field = self
            .bytes
            .get(self.at..end)
            .ok_or_else(|| format!("a body of {} bytes is short", self.bytes.len()))?;
        self.at = end;
        Ok(field.try_into().expect("the slice is N long"))
    }

    /// The next u32
    fn u32(&mut self) -> Result<u32, String> {
        Ok(u32::from_le_bytes(self.take::<4>()?))
    }

    /// The next u64
    fn u64(&mut self) -> Result<u64, String> {
        Ok(u64::from_le_bytes(self.take::<8>()?))
    }

    /// The next label
    fn label(&mut self) -> Result<Label, String> {
        Ok(Label::decode(&self.take::<{ Label::LEN }>()?))
    }
}

/// Refuse a run of blocks that is empty, longer than [`BLOCKS`], or past the largest stripe
///
/// A holder refuses a run past its own geometry's stripe besides ([`Geometry::check_run`]).
///
/// # Arguments
///
/// * `first` - The run's first block in its stripe
/// * `blocks` - How many blocks it has
fn check_run(first: u32, blocks: u32) -> Result<(), String> {
    // a count is capped by the largest run and the largest stripe before anything is sized by it
    if blocks == 0 || blocks > BLOCKS || first >= MAX_STRIPE_BLOCKS || first + blocks > MAX_STRIPE_BLOCKS {
        return Err(format!(
            "{blocks} blocks from block {first} are not a run of 1 to {BLOCKS} within a stripe of {MAX_STRIPE_BLOCKS}"
        ));
    }
    Ok(())
}

/// How a holder cuts a stripe: W16's three candidates, which X25 prices
///
/// A block is always 4 KiB, the unit a write names, a label covers and a host's filesystem writes;
/// a unit is the span one checksum covers. A geometry is a holder's for its whole life, as it is a
/// volume's ([W16](../../docs/src/future-work/volumes/volumes-and-rows.md#geometry)).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum Geometry {
    /// 1 MiB stripes of 4 KiB units, W16's preferred and X24's only: no read before a write
    #[default]
    OneMib4k,
    /// 4 MiB stripes of 64 KiB units with a label a block, buckets' default geometry: an apply reads
    /// the rest of a unit to checksum it, and a read reads the whole unit to verify it
    FourMib64k,
    /// 4 MiB stripes of 4 KiB units with a header of several blocks: the fewest stripes
    FourMib4k,
}

impl Geometry {
    /// Every geometry a holder runs, in the order X25 names them
    pub const ALL: [Geometry; 3] = [Geometry::OneMib4k, Geometry::FourMib64k, Geometry::FourMib4k];

    /// The geometry a name means
    ///
    /// # Arguments
    ///
    /// * `name` - `1m4k`, `4m64k` or `4m4k`
    #[must_use]
    pub fn from_name(name: &str) -> Option<Self> {
        Self::ALL.into_iter().find(|geometry| geometry.name() == name)
    }

    /// The geometry a holder's counters report, if it is one a holder runs
    ///
    /// # Arguments
    ///
    /// * `stripe_blocks` - The blocks of a stripe
    /// * `unit_blocks` - The blocks of a unit
    #[must_use]
    pub fn from_blocks(stripe_blocks: u64, unit_blocks: u64) -> Option<Self> {
        Self::ALL.into_iter().find(|geometry| {
            u64::from(geometry.stripe_blocks()) == stripe_blocks && u64::from(geometry.unit_blocks()) == unit_blocks
        })
    }

    /// The geometry's name
    #[must_use]
    pub fn name(&self) -> &'static str {
        match self {
            Geometry::OneMib4k => "1m4k",
            Geometry::FourMib64k => "4m64k",
            Geometry::FourMib4k => "4m4k",
        }
    }

    /// The blocks of a stripe
    #[must_use]
    pub fn stripe_blocks(&self) -> u32 {
        match self {
            Geometry::OneMib4k => 256,
            Geometry::FourMib64k | Geometry::FourMib4k => MAX_STRIPE_BLOCKS,
        }
    }

    /// The blocks of a unit
    #[must_use]
    pub fn unit_blocks(&self) -> u32 {
        match self {
            Geometry::OneMib4k | Geometry::FourMib4k => 1,
            Geometry::FourMib64k => 16,
        }
    }

    /// The bytes of a stripe
    #[must_use]
    pub fn stripe_bytes(&self) -> u64 {
        u64::from(self.stripe_blocks()) * BLOCK
    }

    /// The bytes of a unit
    #[must_use]
    pub fn unit_bytes(&self) -> u64 {
        u64::from(self.unit_blocks()) * BLOCK
    }

    /// The units of a stripe
    #[must_use]
    pub fn units(&self) -> u32 {
        self.stripe_blocks() / self.unit_blocks()
    }

    /// The unit a block of a stripe is in
    ///
    /// # Arguments
    ///
    /// * `block` - The block in the stripe
    #[must_use]
    pub fn unit_of(&self, block: u32) -> u32 {
        block / self.unit_blocks()
    }

    /// Refuse a run of blocks past this geometry's stripe
    ///
    /// # Arguments
    ///
    /// * `first` - The run's first block in its stripe
    /// * `blocks` - How many blocks it has
    ///
    /// # Errors
    ///
    /// When the run ends past the stripe.
    pub fn check_run(&self, first: u32, blocks: u32) -> Result<(), String> {
        // the wire's caps first, then this stripe's end
        check_run(first, blocks)?;
        if first + blocks > self.stripe_blocks() {
            return Err(format!(
                "{blocks} blocks from block {first} run past a {} stripe of {} blocks",
                self.name(),
                self.stripe_blocks()
            ));
        }
        Ok(())
    }
}

impl fmt::Display for Geometry {
    /// The geometry's name
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.name())
    }
}

/// What a lane record names before its blocks: W17's write, fixed little endian, 64 bytes
///
/// | Bytes | Field |
/// | --- | --- |
/// | 0..8 | volume |
/// | 8..16 | stripe |
/// | 16..20 | first block in the stripe |
/// | 20..24 | blocks |
/// | 24..40 | label: writer number, write number |
/// | 40..48 | placement epoch the writer last read |
/// | 48..52 | the stripe's allocation count |
/// | 52..56 | flags ([`FUA`]) |
/// | 56..64 | reserved for X26's bars, zero |
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct WriteHead {
    /// The volume
    pub volume: u64,
    /// The stripe in the volume
    pub stripe: u64,
    /// The first block the write covers, in its stripe
    pub first: u32,
    /// How many blocks it covers
    pub blocks: u32,
    /// The label every block it carries takes
    pub label: Label,
    /// The placement epoch the writer last read, carried and not checked
    pub epoch: u64,
    /// The stripe's allocation count, carried and not checked
    pub allocation: u32,
    /// Its flags
    pub flags: u32,
    /// Bytes kept for X26's bars
    pub reserved: [u8; 8],
}

impl WriteHead {
    /// The head's length on the wire
    pub const LEN: usize = 64;

    /// A write-back head with no epoch, allocation count or reserved bytes
    ///
    /// # Arguments
    ///
    /// * `volume` - The volume
    /// * `stripe` - The stripe in it
    /// * `first` - The first block in the stripe
    /// * `blocks` - How many blocks
    /// * `label` - The label they take
    #[must_use]
    pub fn new(volume: u64, stripe: u64, first: u32, blocks: u32, label: Label) -> Self {
        WriteHead {
            volume,
            stripe,
            first,
            blocks,
            label,
            epoch: 0,
            allocation: 0,
            flags: 0,
            reserved: [0; 8],
        }
    }

    /// Whether the write is answered only once synced
    #[must_use]
    pub fn fua(&self) -> bool {
        self.flags & FUA != 0
    }

    /// The bytes of blocks behind the head
    #[must_use]
    pub fn payload_len(&self) -> usize {
        self.blocks as usize * BLOCK as usize
    }

    /// Whether the write covers a block of its stripe
    ///
    /// # Arguments
    ///
    /// * `block` - The block in the stripe
    #[must_use]
    pub fn covers(&self, block: u32) -> bool {
        block >= self.first && block < self.first + self.blocks
    }

    /// The head as its bytes
    #[must_use]
    pub fn encode(&self) -> [u8; Self::LEN] {
        let mut out = [0u8; Self::LEN];
        // the stripe's identity, the run, the label, then what is carried unchecked
        out[0..8].copy_from_slice(&self.volume.to_le_bytes());
        out[8..16].copy_from_slice(&self.stripe.to_le_bytes());
        out[16..20].copy_from_slice(&self.first.to_le_bytes());
        out[20..24].copy_from_slice(&self.blocks.to_le_bytes());
        out[24..40].copy_from_slice(&self.label.encode());
        out[40..48].copy_from_slice(&self.epoch.to_le_bytes());
        out[48..52].copy_from_slice(&self.allocation.to_le_bytes());
        out[52..56].copy_from_slice(&self.flags.to_le_bytes());
        out[56..64].copy_from_slice(&self.reserved);
        out
    }

    /// A head from its bytes, refusing one that cannot be right
    ///
    /// # Arguments
    ///
    /// * `bytes` - The head's bytes
    ///
    /// # Errors
    ///
    /// When the head is short, its blocks are empty or run past the stripe, it carries a flag the
    /// spike does not speak, or its label is `(0, 0)`, which means a block never written.
    pub fn decode(bytes: &[u8]) -> Result<Self, String> {
        let mut cursor = Cursor::new(bytes);
        let head = WriteHead {
            volume: cursor.u64()?,
            stripe: cursor.u64()?,
            first: cursor.u32()?,
            blocks: cursor.u32()?,
            label: cursor.label()?,
            epoch: cursor.u64()?,
            allocation: cursor.u32()?,
            flags: cursor.u32()?,
            reserved: cursor.take::<8>()?,
        };
        // the run is within one stripe, capped before the payload is sized by it
        check_run(head.first, head.blocks)?;
        if head.flags & !KNOWN_FLAGS != 0 {
            return Err(format!("flags {:#x} are not all known", head.flags));
        }
        if head.label.is_none() {
            return Err("a write's label is never 0.0, which is a block never written".to_string());
        }
        Ok(head)
    }

    /// Refuse a frame whose length is not this head and its blocks
    ///
    /// # Arguments
    ///
    /// * `len` - The frame's body length
    ///
    /// # Errors
    ///
    /// When the length does not match the blocks the head names.
    pub fn check_body(&self, len: u32) -> Result<(), String> {
        // the head and exactly the blocks it names, nothing before or after
        let expected = Self::LEN + self.payload_len();
        if len as usize != expected {
            return Err(format!("a write frame of {len} bytes names {} blocks, {expected} bytes", self.blocks));
        }
        Ok(())
    }
}

/// What a read names: blocks of one stripe, fixed little endian, 32 bytes
///
/// | Bytes | Field |
/// | --- | --- |
/// | 0..8 | volume |
/// | 8..16 | stripe |
/// | 16..20 | first block in the stripe |
/// | 20..24 | blocks |
/// | 24..28 | the allocation count the reader expects, carried and not checked |
/// | 28..32 | reserved, zero |
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ReadHead {
    /// The volume
    pub volume: u64,
    /// The stripe in the volume
    pub stripe: u64,
    /// The first block, in its stripe
    pub first: u32,
    /// How many blocks
    pub blocks: u32,
    /// The allocation count the reader expects
    pub allocation: u32,
}

impl ReadHead {
    /// The head's length on the wire
    pub const LEN: usize = 32;

    /// A read of blocks of one stripe at allocation count zero
    ///
    /// # Arguments
    ///
    /// * `volume` - The volume
    /// * `stripe` - The stripe in it
    /// * `first` - The first block in the stripe
    /// * `blocks` - How many blocks
    #[must_use]
    pub fn new(volume: u64, stripe: u64, first: u32, blocks: u32) -> Self {
        ReadHead {
            volume,
            stripe,
            first,
            blocks,
            allocation: 0,
        }
    }

    /// The head as its bytes
    #[must_use]
    pub fn encode(&self) -> [u8; Self::LEN] {
        let mut out = [0u8; Self::LEN];
        // the stripe's identity, the run, and the count the reader expects
        out[0..8].copy_from_slice(&self.volume.to_le_bytes());
        out[8..16].copy_from_slice(&self.stripe.to_le_bytes());
        out[16..20].copy_from_slice(&self.first.to_le_bytes());
        out[20..24].copy_from_slice(&self.blocks.to_le_bytes());
        out[24..28].copy_from_slice(&self.allocation.to_le_bytes());
        out
    }

    /// A head from its bytes
    ///
    /// # Arguments
    ///
    /// * `bytes` - The head's bytes
    ///
    /// # Errors
    ///
    /// When the head is short or its blocks are empty or run past the stripe.
    pub fn decode(bytes: &[u8]) -> Result<Self, String> {
        let mut cursor = Cursor::new(bytes);
        let head = ReadHead {
            volume: cursor.u64()?,
            stripe: cursor.u64()?,
            first: cursor.u32()?,
            blocks: cursor.u32()?,
            allocation: cursor.u32()?,
        };
        let _reserved = cursor.u32()?;
        // the run is within one stripe, capped before the answer is sized by it
        check_run(head.first, head.blocks)?;
        Ok(head)
    }
}

/// A request a writer sends a holder other than a write, whose blocks are read apart
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Request {
    /// Sync the journal
    Flush,
    /// Read blocks of one stripe
    Read(ReadHead),
    /// The holder's counters
    Stats,
    /// The device's sync floor, from this many 4 KiB overwrites each synced
    Probe {
        /// How many
        count: u32,
    },
}

impl Request {
    /// The request as one whole frame
    #[must_use]
    pub fn frame(&self) -> Vec<u8> {
        match self {
            Request::Flush => frame(Kind::Flush, &[]),
            Request::Read(head) => frame(Kind::Read, &head.encode()),
            Request::Stats => frame(Kind::Stats, &[]),
            Request::Probe { count } => frame(Kind::Probe, &count.to_le_bytes()),
        }
    }

    /// A request from its kind and body
    ///
    /// # Arguments
    ///
    /// * `kind` - The frame's kind
    /// * `body` - Its body
    ///
    /// # Errors
    ///
    /// When the kind is not a request, the body is short or too long, or a count is past its cap.
    pub fn decode(kind: Kind, body: &[u8]) -> Result<Self, String> {
        // a request's body is small, so a longer one is refused whole
        if body.len() > MAX_REQUEST as usize {
            return Err(format!("a {kind:?} body of {} bytes is past {MAX_REQUEST}", body.len()));
        }
        let mut cursor = Cursor::new(body);
        match kind {
            Kind::Flush => Ok(Request::Flush),
            Kind::Read => Ok(Request::Read(ReadHead::decode(body)?)),
            Kind::Stats => Ok(Request::Stats),
            Kind::Probe => {
                let count = cursor.u32()?;
                // a probe's count sizes its samples, so it is capped first
                if count > MAX_PROBES {
                    return Err(format!("a probe of {count} is past {MAX_PROBES}"));
                }
                Ok(Request::Probe { count })
            }
            other => Err(format!("{other:?} is not a request")),
        }
    }
}

/// One peer's entry in a forward's head: its address as IPv6, an IPv4 address mapped into it, its
/// port, then reserved bytes
///
/// # Arguments
///
/// * `addr` - The peer's address
fn encode_peer(addr: &SocketAddr) -> [u8; ForwardHead::PEER_LEN] {
    let mut out = [0u8; ForwardHead::PEER_LEN];
    // every address as sixteen bytes, so an entry has one length whatever its family
    let ip = match addr.ip() {
        IpAddr::V4(v4) => v4.to_ipv6_mapped(),
        IpAddr::V6(v6) => v6,
    };
    out[..16].copy_from_slice(&ip.octets());
    out[16..18].copy_from_slice(&addr.port().to_le_bytes());
    out
}

/// A peer's address from its entry, refusing port zero, which nothing can be dialled at
///
/// # Arguments
///
/// * `bytes` - The entry's bytes
fn decode_peer(bytes: &[u8]) -> Result<SocketAddr, String> {
    let mut cursor = Cursor::new(bytes);
    let ip = Ipv6Addr::from(cursor.take::<16>()?);
    let port = u16::from_le_bytes(cursor.take::<2>()?);
    // a peer is dialled, so its port is never zero
    if port == 0 {
        return Err(format!("a peer at {ip} names port 0"));
    }
    // an IPv4 address mapped into IPv6 is dialled as IPv4, as the writer named it
    let ip = ip.to_ipv4_mapped().map_or(IpAddr::V6(ip), IpAddr::V4);
    Ok(SocketAddr::new(ip, port))
}

/// What a forward names before its write: the peers the holder that takes it sends the write on to
///
/// | Bytes | Field |
/// | --- | --- |
/// | 0..4 | peers, at most [`MAX_PEERS`] |
/// | 4..8 | reserved, zero |
/// | 8.. | an entry a peer, 24 bytes: its address (16, IPv6 or IPv4 mapped), its port (2), reserved (6) |
///
/// The frame's body is this head, then the write's [`WriteHead`] and its blocks, exactly as a
/// `Write` frame's body ([`ForwardHead::check_body`]).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ForwardHead {
    /// The peers the write goes on to, in the order their positions are answered
    pub peers: Vec<SocketAddr>,
}

impl ForwardHead {
    /// The length of the head before its entries
    pub const FIXED_LEN: usize = 8;

    /// The length of one peer's entry
    pub const PEER_LEN: usize = 24;

    /// A forward's head naming peers
    ///
    /// # Arguments
    ///
    /// * `peers` - The peers, in the order their positions are answered
    #[must_use]
    pub fn new(peers: Vec<SocketAddr>) -> Self {
        ForwardHead { peers }
    }

    /// The head's length on the wire, its entries included
    #[must_use]
    pub fn encoded_len(&self) -> usize {
        Self::FIXED_LEN + Self::PEER_LEN * self.peers.len()
    }

    /// The head as its bytes
    #[must_use]
    pub fn encode(&self) -> Vec<u8> {
        let mut out = Vec::with_capacity(self.encoded_len());
        // the count and the reserved word, then an entry a peer
        let count = u32::try_from(self.peers.len()).expect("a forward's peers fit a u32");
        out.extend_from_slice(&count.to_le_bytes());
        out.extend_from_slice(&[0u8; 4]);
        for peer in &self.peers {
            out.extend_from_slice(&encode_peer(peer));
        }
        out
    }

    /// How many entries a head's fixed bytes say follow, capped before anything is sized by it
    ///
    /// # Arguments
    ///
    /// * `fixed` - The head's first eight bytes
    ///
    /// # Errors
    ///
    /// When the count is past [`MAX_PEERS`].
    pub fn peer_count(fixed: &[u8; Self::FIXED_LEN]) -> Result<usize, String> {
        let count = u32::from_le_bytes([fixed[0], fixed[1], fixed[2], fixed[3]]);
        // the count sizes the entries read next, so it is capped first
        if count > MAX_PEERS {
            return Err(format!("a forward to {count} peers is past {MAX_PEERS}"));
        }
        Ok(count as usize)
    }

    /// A head from its bytes, its fixed part and exactly the entries it counts
    ///
    /// # Arguments
    ///
    /// * `bytes` - The head's bytes
    ///
    /// # Errors
    ///
    /// When the head is short or longer than its entries, counts past [`MAX_PEERS`], or names
    /// a peer at port zero.
    pub fn decode(bytes: &[u8]) -> Result<Self, String> {
        // the fixed part, and the count it names capped
        let fixed: [u8; Self::FIXED_LEN] = bytes
            .get(..Self::FIXED_LEN)
            .ok_or_else(|| format!("a forward's head of {} bytes is short", bytes.len()))?
            .try_into()
            .expect("eight bytes");
        let count = Self::peer_count(&fixed)?;
        // exactly the entries it counts, nothing short and nothing after
        let expected = Self::FIXED_LEN + count * Self::PEER_LEN;
        if bytes.len() != expected {
            return Err(format!("a forward's head of {} bytes names {count} peers, {expected} bytes", bytes.len()));
        }
        let peers = bytes[Self::FIXED_LEN..]
            .chunks_exact(Self::PEER_LEN)
            .map(decode_peer)
            .collect::<Result<Vec<_>, _>>()?;
        Ok(ForwardHead { peers })
    }

    /// Refuse a forward frame whose length is not this head, a write's head and its blocks
    ///
    /// # Arguments
    ///
    /// * `head` - The write's head
    /// * `len` - The frame's body length
    ///
    /// # Errors
    ///
    /// When the length does not match.
    pub fn check_body(&self, head: &WriteHead, len: u32) -> Result<(), String> {
        // this head, the write's head and exactly the blocks it names
        let expected = self.encoded_len() + WriteHead::LEN + head.payload_len();
        if len as usize != expected {
            return Err(format!(
                "a forward frame of {len} bytes names {} peers and {} blocks, {expected} bytes",
                self.peers.len(),
                head.blocks
            ));
        }
        Ok(())
    }
}

/// What became of a forward at one position
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[repr(u32)]
pub enum PositionStatus {
    /// Journalled, and synced first when the write was marked FUA
    Written = 1,
    /// The position answered with an error, or something other than `Written`
    Refused = 2,
    /// The peer could not be dialled, or its lane failed before it answered
    Unreachable = 3,
}

impl PositionStatus {
    /// The status a word names
    ///
    /// # Arguments
    ///
    /// * `word` - The word
    #[must_use]
    pub fn from_u32(word: u32) -> Option<Self> {
        // every status a forward answers, and nothing else
        Some(match word {
            1 => PositionStatus::Written,
            2 => PositionStatus::Refused,
            3 => PositionStatus::Unreachable,
            _ => return None,
        })
    }

    /// The status's name, as a report writes it
    #[must_use]
    pub fn name(&self) -> &'static str {
        match self {
            PositionStatus::Written => "written",
            PositionStatus::Refused => "refused",
            PositionStatus::Unreachable => "unreachable",
        }
    }
}

/// One position's answer to a forward
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Position {
    /// What became of the write there
    pub status: PositionStatus,
    /// From the forward's last payload byte read to this position's answer, or its failure, in
    /// nanoseconds by the forwarding holder's clock
    pub took_ns: u64,
}

/// A forward's answer: a position for the forwarding holder, then one a peer in the order named
///
/// | Bytes | Field |
/// | --- | --- |
/// | 0..4 | positions, at most [`MAX_PEERS`] and one |
/// | 4..8 | reserved, zero |
/// | 8.. | 16 bytes a position: its status (4, [`PositionStatus`]), reserved (4), `took_ns` (8) |
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ForwardOut {
    /// Position 0 is the forwarding holder, then the peers in the order the forward named them
    pub positions: Vec<Position>,
}

impl ForwardOut {
    /// The length of the answer before its positions
    pub const FIXED_LEN: usize = 8;

    /// The length of one position
    pub const POSITION_LEN: usize = 16;

    /// The answer as its bytes
    #[must_use]
    pub fn encode(&self) -> Vec<u8> {
        let mut out = Vec::with_capacity(Self::FIXED_LEN + Self::POSITION_LEN * self.positions.len());
        // the count and the reserved word, then each position
        let count = u32::try_from(self.positions.len()).expect("a forward's positions fit a u32");
        out.extend_from_slice(&count.to_le_bytes());
        out.extend_from_slice(&[0u8; 4]);
        for position in &self.positions {
            out.extend_from_slice(&(position.status as u32).to_le_bytes());
            out.extend_from_slice(&[0u8; 4]);
            out.extend_from_slice(&position.took_ns.to_le_bytes());
        }
        out
    }

    /// An answer from its bytes, holding as many positions as the forward named
    ///
    /// # Arguments
    ///
    /// * `body` - The answer's body
    /// * `expected` - The positions the forward named: its peers and one
    ///
    /// # Errors
    ///
    /// When the count is past the cap or is not the one expected, the body is not exactly its
    /// positions, or a status is one no forward answers.
    pub fn decode(body: &[u8], expected: usize) -> Result<Self, String> {
        let mut cursor = Cursor::new(body);
        let count = cursor.u32()?;
        let _reserved = cursor.u32()?;
        // the count sizes the positions, so it is capped and matched before anything else
        if count > MAX_PEERS + 1 {
            return Err(format!("a forward's answer of {count} positions is past {}", MAX_PEERS + 1));
        }
        if count as usize != expected {
            return Err(format!("a forward's answer of {count} positions where {expected} were named"));
        }
        let len = Self::FIXED_LEN + Self::POSITION_LEN * count as usize;
        if body.len() != len {
            return Err(format!("a forward's answer of {} bytes holds {count} positions, {len} bytes", body.len()));
        }
        // each position's status, known, and its time
        let mut positions = Vec::with_capacity(count as usize);
        for _ in 0..count {
            let word = cursor.u32()?;
            let status = PositionStatus::from_u32(word).ok_or_else(|| format!("a position's status {word}"))?;
            let _reserved = cursor.u32()?;
            positions.push(Position {
                status,
                took_ns: cursor.u64()?,
            });
        }
        Ok(ForwardOut { positions })
    }
}

/// A forward as one whole frame: its head, then the write's head and its blocks
///
/// # Arguments
///
/// * `forward` - The peers it names
/// * `head` - The write's head
/// * `payload` - Its blocks, exactly as many bytes as the head names
#[must_use]
pub fn forward_frame(forward: &ForwardHead, head: &WriteHead, payload: &[u8]) -> Vec<u8> {
    debug_assert_eq!(payload.len(), head.payload_len(), "the payload is the blocks the head names");
    let body = forward.encoded_len() + WriteHead::LEN + payload.len();
    let mut out = Vec::with_capacity(HEADER_LEN + body);
    // the header, the peers, the write's head, then its blocks
    out.extend_from_slice(&Header::new(Kind::Forward, body).encode());
    out.extend_from_slice(&forward.encode());
    out.extend_from_slice(&head.encode());
    out.extend_from_slice(payload);
    out
}

/// A forward as one whole frame, its blocks made into the frame from its stripe and its label, as
/// [`made_write_frame`] makes a write's
///
/// # Arguments
///
/// * `forward` - The peers it names
/// * `head` - The write's head
#[must_use]
pub fn made_forward_frame(forward: &ForwardHead, head: &WriteHead) -> Vec<u8> {
    let len = head.payload_len();
    let body = forward.encoded_len() + WriteHead::LEN + len;
    let mut out = Vec::with_capacity(HEADER_LEN + body);
    // the header, the peers and the write's head, then the blocks made in place behind them
    out.extend_from_slice(&Header::new(Kind::Forward, body).encode());
    out.extend_from_slice(&forward.encode());
    out.extend_from_slice(&head.encode());
    let start = out.len();
    out.resize(start + len, 0);
    crate::bytes::fill_blocks(head.volume, head.stripe, head.label, head.first, &mut out[start..]);
    out
}

/// A write as one whole frame: its head, then its blocks
///
/// # Arguments
///
/// * `head` - The write's head
/// * `payload` - Its blocks, exactly as many bytes as the head names
#[must_use]
pub fn write_frame(head: &WriteHead, payload: &[u8]) -> Vec<u8> {
    debug_assert_eq!(payload.len(), head.payload_len(), "the payload is the blocks the head names");
    let mut out = Vec::with_capacity(HEADER_LEN + WriteHead::LEN + payload.len());
    // the header, the head, then the blocks
    out.extend_from_slice(&Header::new(Kind::Write, WriteHead::LEN + payload.len()).encode());
    out.extend_from_slice(&head.encode());
    out.extend_from_slice(payload);
    out
}

/// A write as one whole frame, its blocks made into the frame from its stripe and its label
///
/// The blocks are what [`crate::bytes::fill_blocks`] makes, so a reader can check any block it
/// reads back from its label alone, and every copy of a fan-out sends the same frame.
///
/// # Arguments
///
/// * `head` - The write's head
#[must_use]
pub fn made_write_frame(head: &WriteHead) -> Vec<u8> {
    let len = head.payload_len();
    let mut out = Vec::with_capacity(HEADER_LEN + WriteHead::LEN + len);
    // the header and the head, then the blocks made in place behind them
    out.extend_from_slice(&Header::new(Kind::Write, WriteHead::LEN + len).encode());
    out.extend_from_slice(&head.encode());
    let start = out.len();
    out.resize(start + len, 0);
    crate::bytes::fill_blocks(head.volume, head.stripe, head.label, head.first, &mut out[start..]);
    out
}

/// A read's answer as one whole frame: every block's label, then every block's bytes
///
/// # Arguments
///
/// * `labels` - Each block's label, in order
/// * `blocks` - Each block's bytes, in the same order, a block each
#[must_use]
pub fn read_out_frame(labels: &[Label], blocks: &[u8]) -> Vec<u8> {
    debug_assert_eq!(blocks.len(), labels.len() * BLOCK as usize, "a block a label");
    let len = labels.len() * Label::LEN + blocks.len();
    let mut out = Vec::with_capacity(HEADER_LEN + len);
    // the header, the labels, then the blocks
    out.extend_from_slice(&Header::new(Kind::ReadOut, len).encode());
    for label in labels {
        out.extend_from_slice(&label.encode());
    }
    out.extend_from_slice(blocks);
    out
}

/// A read's answer from its body: each block's label and bytes
///
/// # Arguments
///
/// * `body` - The answer's body
/// * `blocks` - How many blocks the read asked for
///
/// # Errors
///
/// When the count is past a stripe or the body is not a label and a block for each.
pub fn decode_read_out(body: &[u8], blocks: u32) -> Result<Vec<(Label, Vec<u8>)>, String> {
    // the count the reader asked for, capped, sizes what the body must be
    if blocks > BLOCKS {
        return Err(format!("{blocks} blocks are past a stripe of {BLOCKS}"));
    }
    let count = blocks as usize;
    let expected = count * (Label::LEN + BLOCK as usize);
    if body.len() != expected {
        return Err(format!("a read of {blocks} blocks answered {} bytes, not {expected}", body.len()));
    }
    // the labels first, then the blocks behind them in the same order
    let (labels, bytes) = body.split_at(count * Label::LEN);
    Ok(labels
        .chunks_exact(Label::LEN)
        .zip(bytes.chunks_exact(BLOCK as usize))
        .map(|(label, block)| (Label::decode(label.try_into().expect("sixteen bytes")), block.to_vec()))
        .collect())
}

/// The holder's counters as one struct, its fields' order its wire order
macro_rules! holder_stats {
    ($( $(#[$doc:meta])* $field:ident, )*) => {
        /// What a holder has done since it started, and what it holds now
        #[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
        pub struct HolderStats {
            $( $(#[$doc])* pub $field: u64, )*
        }

        impl HolderStats {
            /// Every counter's name, in wire order
            pub const NAMES: &'static [&'static str] = &[$(stringify!($field)),*];

            /// The counters in wire order
            #[must_use]
            pub fn fields(&self) -> Vec<u64> {
                vec![$(self.$field),*]
            }

            /// The counters from their values in wire order
            ///
            /// # Arguments
            ///
            /// * `fields` - Every counter's value, in wire order
            fn from_fields(fields: &[u64]) -> Self {
                let mut values = fields.iter().copied();
                HolderStats {
                    $( $field: values.next().unwrap_or(0), )*
                }
            }
        }
    };
}

holder_stats! {
    /// Writes journalled and answered
    writes,
    /// Of them, those marked FUA, answered only once the journal's sync covered them
    fua_writes,
    /// Bytes written to the journal, record blocks included
    journal_bytes,
    /// Syncs of the journal, for FUA writes and flushes together
    journal_syncs,
    /// FUA writes and flushes those syncs covered, together
    journal_synced,
    /// Flushes answered
    flushes,
    /// Records applied into their chunks and made durable there
    records_applied,
    /// Rounds the applier ran, each every record ready
    apply_rounds,
    /// Unit writes into chunks: a block each time one is laid
    blocks_laid,
    /// Blocks of applied records not laid, since the chunk or the round held a higher label
    blocks_skipped,
    /// Bytes written in place in chunks, units and entry blocks
    chunk_bytes,
    /// Chunks made whole at their stripe's first apply
    chunks_made,
    /// Syncs of a chunk by itself, one a chunk an apply round touched, under `each`
    chunk_syncs,
    /// Shared flushes covering every chunk an apply round touched, under `batch`
    in_place_syncs,
    /// Reads answered
    reads,
    /// Blocks answered from a record not yet applied, in memory
    read_memory,
    /// Blocks answered from their chunk
    read_chunk,
    /// Blocks answered as zeros, never written
    read_zeros,
    /// Reads the device was asked for, a run of blocks each
    device_reads,
    /// Blocks resolved again since the unit read failed its entry's checksum, a race with an apply
    read_retries,
    /// Writes that waited for the journal's tail to free room
    ring_waits,
    /// The most journal bytes records not yet applied have held at once
    ring_high_water,
    /// The journal's length
    ring_bytes,
    /// Records journalled and not yet applied and synced
    pending_now,
    /// The cpu time the holder's executor thread has used, in nanoseconds
    exec_cpu_ns,
    /// Whether kTLS holds the lane this was asked on: one or zero
    ktls,
    /// Whether applies share one flush: one or zero
    batched,
    /// Forwards answered: writes this holder journalled and sent on to the peers they named
    forwards,
    /// Copies of forwarded writes sent whole on a lane to a peer
    forward_copies,
    /// Bytes of those copies, frames whole: what forwarding put on this holder's link
    forward_bytes,
    /// Positions of forwards not written: a peer that refused or could not be reached, or this
    /// holder's own journal write failing
    forward_misses,
    /// Lanes this holder opened to its peers, for forwards
    peer_lanes,
    /// The blocks of the holder's stripe, its geometry's (X25)
    stripe_blocks,
    /// The blocks of the holder's unit, its geometry's (X25)
    unit_blocks,
    /// Units an apply read before it wrote, to checksum the unit a block was laid into: none at
    /// 4 KiB units
    apply_reads,
    /// The bytes of those reads
    apply_read_bytes,
    /// The bytes reads asked the device for, whole units each
    device_read_bytes,
}

impl HolderStats {
    /// The counters as their bytes
    #[must_use]
    pub fn encode(&self) -> Vec<u8> {
        self.fields().iter().flat_map(|field| field.to_le_bytes()).collect()
    }

    /// The counters from their bytes
    ///
    /// # Arguments
    ///
    /// * `body` - The bytes
    ///
    /// # Errors
    ///
    /// When the body is not a word for every counter.
    pub fn decode(body: &[u8]) -> Result<Self, String> {
        // exactly a word a counter, so a holder of another build is told apart
        if body.len() != Self::NAMES.len() * 8 {
            return Err(format!("{} bytes of counters, not {}", body.len(), Self::NAMES.len() * 8));
        }
        let fields: Vec<u64> = body
            .chunks_exact(8)
            .map(|word| u64::from_le_bytes(word.try_into().expect("eight bytes")))
            .collect();
        Ok(Self::from_fields(&fields))
    }

    /// What a holder did between two reads of its counters; what it holds now is the later's
    ///
    /// # Arguments
    ///
    /// * `before` - The earlier read
    #[must_use]
    pub fn since(&self, before: &HolderStats) -> HolderStats {
        // every counter's difference, then the gauges as the later read has them
        let fields: Vec<u64> = self
            .fields()
            .iter()
            .zip(before.fields())
            .map(|(after, before)| after.saturating_sub(before))
            .collect();
        HolderStats {
            ring_high_water: self.ring_high_water,
            ring_bytes: self.ring_bytes,
            pending_now: self.pending_now,
            ktls: self.ktls,
            batched: self.batched,
            stripe_blocks: self.stripe_blocks,
            unit_blocks: self.unit_blocks,
            ..Self::from_fields(&fields)
        }
    }
}

/// The device's sync floor as a probe found it
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct ProbeOut {
    /// The median overwrite and sync, in nanoseconds
    pub p50_ns: u64,
    /// The slowest, in nanoseconds
    pub max_ns: u64,
}

impl ProbeOut {
    /// The probe as its bytes
    #[must_use]
    pub fn encode(&self) -> Vec<u8> {
        let mut out = self.p50_ns.to_le_bytes().to_vec();
        out.extend_from_slice(&self.max_ns.to_le_bytes());
        out
    }

    /// The probe from its bytes
    ///
    /// # Arguments
    ///
    /// * `body` - The bytes
    ///
    /// # Errors
    ///
    /// When the body is short.
    pub fn decode(body: &[u8]) -> Result<Self, String> {
        let mut cursor = Cursor::new(body);
        Ok(ProbeOut {
            p50_ns: cursor.u64()?,
            max_ns: cursor.u64()?,
        })
    }
}

/// A whole frame as one buffer
///
/// # Arguments
///
/// * `kind` - What it is
/// * `body` - Its body
#[must_use]
pub fn frame(kind: Kind, body: &[u8]) -> Vec<u8> {
    let mut out = Vec::with_capacity(HEADER_LEN + body.len());
    out.extend_from_slice(&Header::new(kind, body.len()).encode());
    out.extend_from_slice(body);
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A frame's header and body, split
    ///
    /// # Arguments
    ///
    /// * `bytes` - The whole frame
    fn split(bytes: &[u8]) -> (Header, &[u8]) {
        let header = Header::decode(bytes[..HEADER_LEN].try_into().expect("eight")).expect("a header");
        assert_eq!(header.len as usize, bytes.len() - HEADER_LEN, "the length counts every byte after it");
        (header, &bytes[HEADER_LEN..])
    }

    /// Every request, write and answer comes back as it was sent
    #[test]
    fn frames_round_trip() {
        // the requests that are not writes
        for request in [
            Request::Flush,
            Request::Read(ReadHead {
                volume: 3,
                stripe: 1 << 40,
                first: 17,
                blocks: 239,
                allocation: 9,
            }),
            Request::Stats,
            Request::Probe { count: 5 },
        ] {
            let bytes = request.frame();
            let (header, body) = split(&bytes);
            assert_eq!(Request::decode(header.kind, body), Ok(request));
        }
        // a write, its head and its blocks
        let head = WriteHead {
            volume: 2,
            stripe: 77,
            first: 250,
            blocks: 6,
            label: Label::new(7, 1042),
            epoch: 9,
            allocation: 3,
            flags: FUA,
            reserved: [1, 2, 3, 4, 5, 6, 7, 8],
        };
        let bytes = made_write_frame(&head);
        let (header, body) = split(&bytes);
        assert_eq!(header.kind, Kind::Write);
        let decoded = WriteHead::decode(&body[..WriteHead::LEN]).expect("a head");
        assert_eq!(decoded, head);
        assert!(decoded.fua());
        assert_eq!(decoded.check_body(header.len), Ok(()));
        let mut expected = vec![0u8; head.payload_len()];
        crate::bytes::fill_blocks(2, 77, head.label, 250, &mut expected);
        assert_eq!(&body[WriteHead::LEN..], expected.as_slice());
        assert_eq!(write_frame(&head, &expected), bytes, "made in place or copied, the same frame");
        // a read's answer
        let labels = [Label::new(7, 1), Label::NONE, Label::new(8, 2)];
        let mut blocks = vec![0u8; 3 * BLOCK as usize];
        blocks[..BLOCK as usize].fill(1);
        blocks[2 * BLOCK as usize..].fill(3);
        let bytes = read_out_frame(&labels, &blocks);
        let (header, body) = split(&bytes);
        assert_eq!(header.kind, Kind::ReadOut);
        let out = decode_read_out(body, 3).expect("an answer");
        assert_eq!(out.iter().map(|(label, _)| *label).collect::<Vec<_>>(), labels);
        assert!(out[0].1.iter().all(|byte| *byte == 1) && out[1].1.iter().all(|byte| *byte == 0));
        assert!(out[2].1.iter().all(|byte| *byte == 3));
        // the counters, every one in its place
        let fields: Vec<u64> = (1..=HolderStats::NAMES.len() as u64).collect();
        let stats = HolderStats::from_fields(&fields);
        assert_eq!(stats.writes, 1);
        assert_eq!(stats.peer_lanes, 32);
        assert_eq!(stats.device_read_bytes, HolderStats::NAMES.len() as u64);
        assert_eq!(HolderStats::decode(&stats.encode()), Ok(stats));
        let probe = ProbeOut { p50_ns: 81_000, max_ns: 99_000 };
        assert_eq!(ProbeOut::decode(&probe.encode()), Ok(probe));
    }

    /// A short body, a length that does not match the blocks, blocks past the stripe, a cap too
    /// large, or a version, kind or flag the spike does not speak, is refused before anything is
    /// sized by it
    #[test]
    fn bad_frames_are_refused() {
        // a header past the bound, of another version, or of no kind
        let mut header = Header::new(Kind::Stats, 0).encode();
        header[4..8].copy_from_slice(&(MAX_FRAME + 1).to_le_bytes());
        assert!(Header::decode(&header).is_err());
        let mut header = Header::new(Kind::Stats, 0).encode();
        header[0] = 39;
        assert!(Header::decode(&header).is_err());
        let mut header = Header::new(Kind::Stats, 0).encode();
        header[1] = 99;
        assert!(Header::decode(&header).is_err());
        // short bodies
        let head = WriteHead::new(1, 2, 0, 4, Label::new(7, 1));
        assert!(WriteHead::decode(&head.encode()[..WriteHead::LEN - 1]).is_err());
        assert!(Request::decode(Kind::Read, &[0u8; ReadHead::LEN - 1]).is_err());
        assert!(Request::decode(Kind::Probe, &[0u8; 3]).is_err());
        // a length that does not match the blocks
        assert!(head.check_body((WriteHead::LEN + 4 * BLOCK as usize) as u32).is_ok());
        assert!(head.check_body((WriteHead::LEN + 3 * BLOCK as usize) as u32).is_err());
        assert!(head.check_body((WriteHead::LEN + 4 * BLOCK as usize + 1) as u32).is_err());
        assert!(decode_read_out(&vec![0u8; 2 * (Label::LEN + BLOCK as usize)], 3).is_err());
        // blocks past the largest stripe, a run past the largest, or none
        for (first, blocks) in [(0, 0), (0, BLOCKS + 1), (MAX_STRIPE_BLOCKS, 1), (1020, 7), (u32::MAX, 2)] {
            let head = WriteHead::new(1, 2, first, blocks, Label::new(7, 1));
            assert!(WriteHead::decode(&head.encode()).is_err(), "{blocks} from {first}");
            let read = ReadHead::new(1, 2, first, blocks);
            assert!(ReadHead::decode(&read.encode()).is_err(), "{blocks} from {first}");
        }
        assert!(WriteHead::decode(&WriteHead::new(1, 2, 0, BLOCKS, Label::new(7, 1)).encode()).is_ok());
        // a cap too large
        assert!(Request::decode(Kind::Probe, &(MAX_PROBES + 1).to_le_bytes()).is_err());
        assert!(Request::decode(Kind::Probe, &MAX_PROBES.to_le_bytes()).is_ok());
        assert!(decode_read_out(&[], BLOCKS + 1).is_err());
        assert!(Request::decode(Kind::Flush, &[0u8; MAX_REQUEST as usize + 1]).is_err());
        // a flag no one speaks, and the label of a block never written
        let flagged = WriteHead { flags: 2, ..head };
        assert!(WriteHead::decode(&flagged.encode()).is_err());
        let unlabelled = WriteHead { label: Label::NONE, ..head };
        assert!(WriteHead::decode(&unlabelled.encode()).is_err());
        // answers are not requests
        assert!(Request::decode(Kind::Written, &[]).is_err());
        assert!(Request::decode(Kind::Write, &[]).is_err());
        assert!(HolderStats::decode(&[0u8; 8]).is_err());
    }

    /// Each geometry has its name, its blocks and its units, is found from what a holder reports,
    /// and refuses a run past its own stripe that the wire lets through
    #[test]
    fn geometries_are_named_and_hold_runs_to_their_stripe() {
        // the three, by name and by their blocks, and nothing else
        for geometry in Geometry::ALL {
            assert_eq!(Geometry::from_name(geometry.name()), Some(geometry));
            let (stripe, unit) = (u64::from(geometry.stripe_blocks()), u64::from(geometry.unit_blocks()));
            assert_eq!(Geometry::from_blocks(stripe, unit), Some(geometry));
            assert_eq!(geometry.units() * geometry.unit_blocks(), geometry.stripe_blocks());
            assert_eq!(geometry.to_string(), geometry.name());
        }
        assert_eq!(Geometry::default(), Geometry::OneMib4k);
        assert_eq!(Geometry::from_name("2m8k"), None);
        assert_eq!(Geometry::from_blocks(256, 16), None);
        assert_eq!((Geometry::OneMib4k.stripe_bytes(), Geometry::OneMib4k.unit_bytes()), (1 << 20, 4096));
        assert_eq!((Geometry::FourMib64k.stripe_bytes(), Geometry::FourMib64k.unit_bytes()), (4 << 20, 65_536));
        assert_eq!((Geometry::FourMib64k.units(), Geometry::FourMib4k.units()), (64, 1024));
        assert_eq!((Geometry::FourMib64k.unit_of(15), Geometry::FourMib64k.unit_of(16)), (0, 1));
        // a run past a 1 MiB stripe decodes, since a 4 MiB stripe holds it, and a 1 MiB holder refuses it
        let head = WriteHead::new(1, 2, BLOCKS, 1, Label::new(7, 1));
        assert!(WriteHead::decode(&head.encode()).is_ok());
        assert!(Geometry::OneMib4k.check_run(BLOCKS, 1).is_err());
        assert!(Geometry::OneMib4k.check_run(250, 6).is_ok());
        assert!(Geometry::OneMib4k.check_run(250, 7).is_err());
        assert!(Geometry::FourMib4k.check_run(MAX_STRIPE_BLOCKS - BLOCKS, BLOCKS).is_ok());
        assert!(Geometry::FourMib64k.check_run(MAX_STRIPE_BLOCKS - 1, 2).is_err());
        assert!(Geometry::FourMib4k.check_run(0, BLOCKS + 1).is_err());
    }

    /// A forward's head, its frame and its answer come back as they were sent, an IPv4 peer as IPv4
    /// and an IPv6 peer as IPv6
    #[test]
    fn forward_frames_round_trip() {
        // a head naming the most peers, of both families
        let mut peers: Vec<SocketAddr> = (0..MAX_PEERS - 1)
            .map(|index| format!("172.16.2.{}:{}", index + 4, PORT + index as u16).parse().expect("an address"))
            .collect();
        peers.push("[fd00::5]:13507".parse().expect("an address"));
        let forward = ForwardHead::new(peers.clone());
        let bytes = forward.encode();
        assert_eq!(bytes.len(), forward.encoded_len());
        assert_eq!(bytes.len(), ForwardHead::FIXED_LEN + ForwardHead::PEER_LEN * MAX_PEERS as usize);
        assert_eq!(ForwardHead::peer_count(bytes[..8].try_into().expect("eight")), Ok(MAX_PEERS as usize));
        assert_eq!(ForwardHead::decode(&bytes), Ok(forward.clone()));
        assert!(ForwardHead::decode(&bytes).expect("a head").peers[0].is_ipv4());
        // a whole stripe's forward to every peer still fits a frame, made in place or copied
        let head = WriteHead {
            flags: FUA,
            ..WriteHead::new(2, 77, 0, BLOCKS, Label::new(7, 1042))
        };
        let frame = made_forward_frame(&forward, &head);
        let (header, body) = split(&frame);
        assert_eq!(header.kind, Kind::Forward);
        assert!(header.len <= MAX_FRAME, "{} past {MAX_FRAME}", header.len);
        let decoded = ForwardHead::decode(&body[..forward.encoded_len()]).expect("the forward's head");
        assert_eq!(decoded, forward);
        let write = &body[forward.encoded_len()..];
        assert_eq!(WriteHead::decode(&write[..WriteHead::LEN]), Ok(head));
        assert_eq!(decoded.check_body(&head, header.len), Ok(()));
        assert_eq!(forward_frame(&forward, &head, &write[WriteHead::LEN..]), frame, "made in place or copied");
        assert_eq!(&made_write_frame(&head)[HEADER_LEN..], write, "the write a forward carries is a write's body");
        // an answer of every status
        let out = ForwardOut {
            positions: vec![
                Position { status: PositionStatus::Written, took_ns: 41_000 },
                Position { status: PositionStatus::Refused, took_ns: 1 },
                Position { status: PositionStatus::Unreachable, took_ns: u64::MAX },
            ],
        };
        assert_eq!(ForwardOut::decode(&out.encode(), 3), Ok(out));
        let empty = ForwardHead::new(Vec::new());
        assert_eq!(ForwardHead::decode(&empty.encode()), Ok(empty));
    }

    /// A forward naming peers past the cap, a head or answer whose length does not match its count,
    /// a peer at port zero, or an answer of an unknown status or another count, is refused before
    /// anything is sized by it
    #[test]
    fn bad_forwards_are_refused() {
        let peer: SocketAddr = "127.0.0.1:13501".parse().expect("an address");
        let forward = ForwardHead::new(vec![peer; 2]);
        let bytes = forward.encode();
        // a count past the cap, though the bytes behind it would hold it
        let mut past = ForwardHead::new(vec![peer; MAX_PEERS as usize + 1]).encode();
        assert!(ForwardHead::peer_count(past[..8].try_into().expect("eight")).is_err());
        assert!(ForwardHead::decode(&past).is_err());
        past[..4].copy_from_slice(&u32::MAX.to_le_bytes());
        assert!(ForwardHead::decode(&past).is_err());
        // entries short of the count, or bytes past them
        assert!(ForwardHead::decode(&bytes[..bytes.len() - 1]).is_err());
        assert!(ForwardHead::decode(&bytes[..4]).is_err());
        let mut long = bytes.clone();
        long.push(0);
        assert!(ForwardHead::decode(&long).is_err());
        // a peer at port zero
        let zero = ForwardHead::new(vec!["127.0.0.1:0".parse().expect("an address")]);
        assert!(ForwardHead::decode(&zero.encode()).is_err());
        // a frame whose length is not the head, the write's head and its blocks
        let head = WriteHead::new(1, 2, 0, 4, Label::new(7, 1));
        let len = (forward.encoded_len() + WriteHead::LEN + head.payload_len()) as u32;
        assert!(forward.check_body(&head, len).is_ok());
        assert!(forward.check_body(&head, len - 1).is_err());
        assert!(forward.check_body(&head, len + BLOCK as u32).is_err());
        assert!(forward.check_body(&head, (WriteHead::LEN + head.payload_len()) as u32).is_err());
        // an answer past the cap, of another count, of the wrong length or of an unknown status
        let out = ForwardOut {
            positions: vec![Position { status: PositionStatus::Written, took_ns: 5 }; 3],
        };
        let answer = out.encode();
        assert!(ForwardOut::decode(&answer, 2).is_err());
        assert!(ForwardOut::decode(&answer[..answer.len() - 1], 3).is_err());
        let mut past = answer.clone();
        past[..4].copy_from_slice(&(MAX_PEERS + 2).to_le_bytes());
        assert!(ForwardOut::decode(&past, (MAX_PEERS + 2) as usize).is_err());
        let mut unknown = answer.clone();
        unknown[8..12].copy_from_slice(&9u32.to_le_bytes());
        assert!(ForwardOut::decode(&unknown, 3).is_err());
        assert!(ForwardOut::decode(&[], 0).is_err());
        // a forward and its answer are not requests
        assert!(Request::decode(Kind::Forward, &[]).is_err());
        assert!(Request::decode(Kind::Forwarded, &[]).is_err());
    }

    /// Labels order writer number first, then write number, and `(0, 0)` is below every write
    #[test]
    fn labels_order_writer_first() {
        assert!(Label::new(7, 2) > Label::new(7, 1));
        assert!(Label::new(8, 1) > Label::new(7, 1_000_000));
        assert!(Label::new(0, 1) > Label::NONE);
        assert!(Label::NONE.is_none() && !Label::new(0, 1).is_none());
        assert_eq!(Label::new(7, 1042).to_string(), "7.1042");
        let label = Label::new(u64::MAX - 1, 3);
        assert_eq!(Label::decode(&label.encode()), label);
    }
}
