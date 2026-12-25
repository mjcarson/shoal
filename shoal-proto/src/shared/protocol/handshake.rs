//! The two frames a connection opens with
//!
//! # Invariants
//!
//! **The client always speaks first.** It writes a `Hello` and then reads; the server reads a
//! `Hello` and then writes. If both peers waited to read, every connection would deadlock, and
//! nothing in the frame layout would show it.
//!
//! **The bodies are fixed bytes, not rkyv archives.** The whole purpose of this exchange is to
//! detect that the peer's schema — and with it, potentially, its rkyv layout — does not match
//! ours. Decoding it with rkyv would make the detector depend on the thing it detects: a peer
//! built differently would report "corrupt archive" rather than "your schema is different", which
//! is exactly the confusion the fingerprint exists to remove. Fixed bytes also mean the handshake
//! has no alignment requirement and a known size before it is read.
//!
//! **The version is not in the body.** It is in the header of every frame, which is why the
//! version byte is per frame rather than per connection.
//!
//! **A reserved byte may be spent, but never moved.** The authentication mechanism fields were cut
//! out of the reserved tails of both bodies rather than appended to them, which is what let
//! authentication land without touching the version byte: an older peer wrote those bytes as
//! zeroes and read them as nothing, and zero is "no mechanism" in both directions. The capability
//! byte at offset 14 was spent the same way ([F41](../../../../docs/src/features/read-consistency.md)):
//! a client says which optional sections it reads and writes, the server answers with the subset
//! it grants, and a peer built before the byte existed writes and reads zero, which is "none".
//! The last reserved byte, at offset 15, was spent by
//! [F73](../../../../docs/src/features/bodies-across-frames.md): the largest body each side
//! assembles from a stream, as a power of two, zero for none. No reserved byte is left.
//! Anything that needs a field the bodies cannot hold needs a new protocol version, not a longer
//! body.

use super::auth::{AuthMechanism, AuthMechanisms};
use super::{Flags, Header, MessageType, ProtocolError, HEADER_LEN};

/// The size of a handshake body in bytes
pub const HANDSHAKE_BODY_LEN: usize = 16;

/// The size of a whole handshake frame, header included
pub const HANDSHAKE_FRAME_LEN: usize = HEADER_LEN + HANDSHAKE_BODY_LEN;

/// Why a server refused a connection, or that it did not
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[repr(u8)]
pub enum RefusalReason {
    /// The server accepted this connection
    Accepted = 0,
    /// The client speaks a protocol version the server does not
    UnsupportedVersion = 1,
    /// The client was built from a different schema than the server
    SchemaMismatch = 2,
    /// The server requires authentication and the client offered nothing it accepts
    ///
    /// This is a refusal of the *handshake*, not a failed login. A client that offered a mechanism
    /// the server accepts gets an acceptance and then proves itself, and a client that cannot prove
    /// itself is refused on an [`AuthResponse`](super::MessageType::AuthResponse) instead.
    NoCommonAuthMechanism = 3,
}

impl RefusalReason {
    /// Get the byte this reason is written as
    pub const fn as_byte(self) -> u8 {
        self as u8
    }

    /// Parse a refusal reason from the byte it was written as
    ///
    /// An unknown reason is read as a refusal rather than as an acceptance, because a server that
    /// gave a reason this build does not know still refused us.
    ///
    /// # Arguments
    ///
    /// * `raw` - The byte to parse a reason from
    pub const fn from_byte(raw: u8) -> Self {
        match raw {
            0 => RefusalReason::Accepted,
            1 => RefusalReason::UnsupportedVersion,
            3 => RefusalReason::NoCommonAuthMechanism,
            // fail closed on anything we do not recognize
            _ => RefusalReason::SchemaMismatch,
        }
    }

    /// Check whether this reason means the connection was accepted
    pub const fn is_accepted(self) -> bool {
        matches!(self, RefusalReason::Accepted)
    }
}

impl std::fmt::Display for RefusalReason {
    /// Write a legible description of this refusal reason
    ///
    /// # Arguments
    ///
    /// * `f` - The formatter to write too
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            RefusalReason::Accepted => write!(f, "accepted"),
            RefusalReason::UnsupportedVersion => write!(f, "unsupported protocol version"),
            RefusalReason::SchemaMismatch => write!(f, "schema fingerprint mismatch"),
            RefusalReason::NoCommonAuthMechanism => {
                write!(f, "no authentication mechanism in common")
            }
        }
    }
}

/// The frame a client opens a connection with
///
/// ```text
///  ┌──────────────────────┬───────────────────┬────────────┬──────┬──────────────┐
///  │ schema fingerprint   │ max frame bytes   │ mechanisms │ caps │ max body log2│
///  │     (u64 LE, 8 B)    │   (u32 LE, 4 B)   │(u16 LE, 2B)│ (1 B)│    (1 B)     │
///  └──────────────────────┴───────────────────┴────────────┴──────┴──────────────┘
/// ```
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Hello {
    /// The fingerprint of the schema this client was built from
    pub schema_fingerprint: u64,
    /// The largest frame this client will accept
    pub max_frame_bytes: u32,
    /// The authentication mechanisms this client can do
    ///
    /// An empty set is a client with no credentials, which is every client built before there was
    /// authentication and every client that has not been given any. It is not an error — a server
    /// that requires nothing lets it straight in.
    pub mechanisms: AuthMechanisms,
    /// The optional sections this client reads and writes, as [`read::CLIENT_CAP_READ_OPTIONS`] bits
    ///
    /// Zero is a client built before there were any, and asks for nothing.
    ///
    /// [`read::CLIENT_CAP_READ_OPTIONS`]: super::read::CLIENT_CAP_READ_OPTIONS
    pub caps: u8,
    /// The largest answer this client assembles from a stream, as a power of two
    ///
    /// Read through [`stream::body_bound`]: zero is none, which is what a client built before
    /// [F73](../../../../docs/src/features/bodies-across-frames.md) wrote in this reserved byte.
    ///
    /// [`stream::body_bound`]: super::stream::body_bound
    pub max_body_log2: u8,
}

impl Hello {
    /// Write this hello out as the sixteen bytes that go on the wire
    pub const fn encode(&self) -> [u8; HANDSHAKE_BODY_LEN] {
        // split each field into its little endian bytes
        let fingerprint = self.schema_fingerprint.to_le_bytes();
        let max = self.max_frame_bytes.to_le_bytes();
        let mechanisms = self.mechanisms.bits().to_le_bytes();
        // the capability byte, then the largest body this client assembles
        [
            fingerprint[0],
            fingerprint[1],
            fingerprint[2],
            fingerprint[3],
            fingerprint[4],
            fingerprint[5],
            fingerprint[6],
            fingerprint[7],
            max[0],
            max[1],
            max[2],
            max[3],
            mechanisms[0],
            mechanisms[1],
            self.caps,
            self.max_body_log2,
        ]
    }

    /// Read a hello from the sixteen bytes it was written as
    ///
    /// The body bound is read as written, and is worth nothing unless the capability byte also
    /// asked for streams. The mechanism bits are read the same way and are not
    /// masked, for the reason [`AuthMechanisms`] gives: a bit this build cannot name is a mechanism
    /// a newer client can do, and a server only ever asks this set about mechanisms it wants. The
    /// capability bits are not masked either: a server grants the subset it knows.
    ///
    /// # Arguments
    ///
    /// * `raw` - The sixteen body bytes to read
    pub const fn decode(raw: &[u8; HANDSHAKE_BODY_LEN]) -> Self {
        Hello {
            schema_fingerprint: u64::from_le_bytes([
                raw[0], raw[1], raw[2], raw[3], raw[4], raw[5], raw[6], raw[7],
            ]),
            max_frame_bytes: u32::from_le_bytes([raw[8], raw[9], raw[10], raw[11]]),
            mechanisms: AuthMechanisms::from_bits(u16::from_le_bytes([raw[12], raw[13]])),
            caps: raw[14],
            max_body_log2: raw[15],
        }
    }

    /// Build the whole frame, header included, ready for a single write
    ///
    /// # Errors
    ///
    /// This cannot fail in practice — a sixteen byte body fits in any frame bound worth having —
    /// but it goes through the same fallible header constructor as everything else rather than
    /// growing a second way to build a header.
    pub const fn frame(
        &self,
        max_frame_bytes: u32,
    ) -> Result<[u8; HANDSHAKE_FRAME_LEN], ProtocolError> {
        self.frame_flagged(Flags::NONE, max_frame_bytes)
    }

    /// Build the whole frame, header included, with flags in its header
    ///
    /// The hello's body has no byte left to spend, so what a client asks for since then rides its header's flags:
    /// [`Flags::READS_LATENCY_LEVELS`] asks whether the node reads a level on a scan page and an object operation
    /// ([F173](../../../../docs/src/features/latency-levels-on-the-wire.md)). A server built before it reads a
    /// hello's header without judging its flags.
    ///
    /// # Arguments
    ///
    /// * `flags` - The flags to set in the header
    /// * `max_frame_bytes` - The largest frame the server will accept
    ///
    /// # Errors
    ///
    /// This cannot fail in practice, as [`Hello::frame`] cannot.
    pub const fn frame_flagged(
        &self,
        flags: Flags,
        max_frame_bytes: u32,
    ) -> Result<[u8; HANDSHAKE_FRAME_LEN], ProtocolError> {
        // build the header for a body of exactly one handshake
        let header = match Header::new(
            MessageType::Hello,
            flags,
            HANDSHAKE_BODY_LEN,
            max_frame_bytes,
        ) {
            Ok(header) => header,
            Err(error) => return Err(error),
        };
        Ok(join(header.encode(), self.encode()))
    }
}

/// The frame a server answers a [`Hello`] with, whether it accepts or refuses
///
/// ```text
///  ┌──────────────────────┬───────────────────┬─────────┬───────────┬──────┬──────────────┐
///  │ schema fingerprint   │ max frame bytes   │ reason  │ mechanism │ caps │ max body log2│
///  │     (u64 LE, 8 B)    │   (u32 LE, 4 B)   │  (1 B)  │   (1 B)   │ (1 B)│    (1 B)     │
///  └──────────────────────┴───────────────────┴─────────┴───────────┴──────┴──────────────┘
/// ```
///
/// A refusal is a `HelloAck` too. The server always answers before it closes, so that the client
/// learns *why* it was refused instead of seeing a reset, and it can always do so because the
/// header layout is the same in every protocol version.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct HelloAck {
    /// The fingerprint of the schema this server was built from
    pub schema_fingerprint: u64,
    /// The largest frame this server will accept
    pub max_frame_bytes: u32,
    /// Whether this server accepted the connection, and if not why
    pub reason: RefusalReason,
    /// The one mechanism this client has to prove itself with, if it has to prove itself at all
    ///
    /// The server picks, from what the client offered. `None` means this server requires nothing
    /// and the connection is usable as soon as this frame is read, which is what every server
    /// with no `auth` section answers and what every server answered before there was one.
    pub mechanism: Option<AuthMechanism>,
    /// The optional sections this server granted, a subset of what the hello asked for
    ///
    /// A client sends a section only once this says the server reads it, and a server built
    /// before there were any writes zero here, which grants nothing.
    pub caps: u8,
    /// The largest bundle this server assembles from a stream, as a power of two
    ///
    /// Read through [`stream::body_bound`]: zero is none, which is what a server built before
    /// [F73](../../../../docs/src/features/bodies-across-frames.md) wrote in this reserved byte.
    ///
    /// [`stream::body_bound`]: super::stream::body_bound
    pub max_body_log2: u8,
}

impl HelloAck {
    /// Write this ack out as the sixteen bytes that go on the wire
    pub const fn encode(&self) -> [u8; HANDSHAKE_BODY_LEN] {
        // split each field into its little endian bytes
        let fingerprint = self.schema_fingerprint.to_le_bytes();
        let max = self.max_frame_bytes.to_le_bytes();
        // a server that requires nothing writes a zero here, which is what an older one wrote too
        let mechanism = match self.mechanism {
            Some(mechanism) => mechanism.as_byte(),
            None => 0,
        };
        // the capability byte, then the largest body this server assembles
        [
            fingerprint[0],
            fingerprint[1],
            fingerprint[2],
            fingerprint[3],
            fingerprint[4],
            fingerprint[5],
            fingerprint[6],
            fingerprint[7],
            max[0],
            max[1],
            max[2],
            max[3],
            self.reason.as_byte(),
            mechanism,
            self.caps,
            self.max_body_log2,
        ]
    }

    /// Read an ack from the sixteen bytes it was written as
    ///
    /// A mechanism byte this build cannot name is read as `None`, which is safe in exactly one
    /// direction and it is this one: the client is the peer that has to *do* the mechanism, so a
    /// name it does not know leaves it with nothing to send, and it refuses the connection itself
    /// rather than proceeding unauthenticated. A server never reads this field.
    ///
    /// # Arguments
    ///
    /// * `raw` - The sixteen body bytes to read
    pub const fn decode(raw: &[u8; HANDSHAKE_BODY_LEN]) -> Self {
        // a zero here is no mechanism, and anything we cannot name is treated as one we cannot do
        let mechanism = match AuthMechanism::from_byte(raw[13]) {
            Ok(mechanism) => Some(mechanism),
            Err(_) => None,
        };
        HelloAck {
            schema_fingerprint: u64::from_le_bytes([
                raw[0], raw[1], raw[2], raw[3], raw[4], raw[5], raw[6], raw[7],
            ]),
            max_frame_bytes: u32::from_le_bytes([raw[8], raw[9], raw[10], raw[11]]),
            reason: RefusalReason::from_byte(raw[12]),
            mechanism,
            caps: raw[14],
            max_body_log2: raw[15],
        }
    }

    /// Build the whole frame, header included, ready for a single write
    ///
    /// A refusal sets [`Flags::REFUSED`] so that a peer can tell an acceptance from a refusal
    /// without reading the body at all.
    pub const fn frame(
        &self,
        max_frame_bytes: u32,
    ) -> Result<[u8; HANDSHAKE_FRAME_LEN], ProtocolError> {
        self.frame_flagged(Flags::NONE, max_frame_bytes)
    }

    /// Build the whole frame, header included, with flags in its header beside a refusal's
    ///
    /// An acceptance answers what its hello's header asked: [`Flags::READS_LATENCY_LEVELS`] set back says this node
    /// reads a level on a scan page and an object operation
    /// ([F173](../../../../docs/src/features/latency-levels-on-the-wire.md)). A refusal carries
    /// [`Flags::REFUSED`] alone, since nothing it was asked is granted.
    ///
    /// # Arguments
    ///
    /// * `flags` - The flags an acceptance sets in the header
    /// * `max_frame_bytes` - The largest frame the client will accept
    ///
    /// # Errors
    ///
    /// This cannot fail in practice, as [`HelloAck::frame`] cannot.
    pub const fn frame_flagged(
        &self,
        flags: Flags,
        max_frame_bytes: u32,
    ) -> Result<[u8; HANDSHAKE_FRAME_LEN], ProtocolError> {
        // flag a refusal in the header as well as in the body, and an acceptance with what it grants
        let flags = if self.reason.is_accepted() {
            flags
        } else {
            Flags::REFUSED
        };
        // build the header for a body of exactly one handshake
        let header = match Header::new(
            MessageType::HelloAck,
            flags,
            HANDSHAKE_BODY_LEN,
            max_frame_bytes,
        ) {
            Ok(header) => header,
            Err(error) => return Err(error),
        };
        Ok(join(header.encode(), self.encode()))
    }
}

/// Lay a handshake header and body down into one buffer
///
/// # Arguments
///
/// * `header` - The encoded header to write first
/// * `body` - The encoded body to write after it
const fn join(
    header: [u8; HEADER_LEN],
    body: [u8; HANDSHAKE_BODY_LEN],
) -> [u8; HANDSHAKE_FRAME_LEN] {
    // copy each half into place by index, since slices cannot be copied in a const fn
    let mut frame = [0u8; HANDSHAKE_FRAME_LEN];
    let mut i = 0;
    while i < HEADER_LEN {
        frame[i] = header[i];
        i += 1;
    }
    let mut j = 0;
    while j < HANDSHAKE_BODY_LEN {
        frame[HEADER_LEN + j] = body[j];
        j += 1;
    }
    frame
}
