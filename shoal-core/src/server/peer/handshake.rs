//! The peer hello, from both ends
//!
//! The dialler writes its record and reads the acceptor's; the acceptor reads, judges, and
//! writes its own record with the verdict. Every check the acceptor makes, the dialler makes
//! too against the ack - a node that accepted us is still checked to be the node we dialled -
//! so neither end trusts the other's say-so about who it is.
//!
//! Since [F39](../../../../docs/src/features/membership.md) the judge reads the committed
//! membership rather than a static placement, through the [`Admission`] trait: a shard judges
//! against the map its control plane pushed it, the control thread against its applied state.
//! Two things the placement never had to allow are allowed here. A **joiner** dials a seed's
//! control lane with no cluster at all - the nil id - because the cluster it will adopt is
//! what the seed's ack proves; the acceptor lets that hello in on the control lane alone, and
//! marks the connection as one that may only ask to join. And a node that has been **told
//! nothing yet** - a joiner between admission and its first log entry - accepts any member of
//! the cluster it adopted, since refusing the leader that is trying to replicate to it would
//! be refusing the only thing that could ever tell it who its members are.
//!
//! What a hello proves is bounded. The cluster and node identities in it are what the peer
//! *claims*; what makes the claim worth anything is the transport underneath. Under
//! `cluster.tls` the peer holds a certificate the cluster's authority signed, and the claim is a
//! member's claim; in plaintext it is a claim from inside whatever boundary the deployment drew.
//! Since [F50](../../../../docs/src/features/cluster-operations.md) the certificate is bound to
//! the claim: under `cluster.tls.bind_identity` the leaf's `shoal-node://<id>` name has to be
//! the node the hello claims, on both ends of every lane, so a certificate is one node's and
//! a member cannot speak as another with a leaf the authority signed for it.
//!
//! Since [F48](../../../../docs/src/features/rolling-compatibility.md) the hello is a
//! negotiation rather than a match: each end advertises the range of wire versions it reads,
//! the two speak the highest both hold ([`Negotiated`]), and every frame after the hello is
//! written at that version or below it. A peer whose newest version is below the one the
//! cluster has **activated** is refused at this door too, whatever it could otherwise speak,
//! which is what makes an activation the boundary past which no member rolls back.

use futures::{AsyncReadExt, AsyncWriteExt};
use glommio::net::TcpStream;

use crate::server::errors::ShoalError;
use crate::server::meta::Identity;
use crate::server::ServerError;
use crate::shared::devices::SliceId;
use crate::shared::identity::{ClusterId, NodeId};
use crate::shared::lineage;
use crate::shared::protocol::peer::{
    read_lineage, Lane, PeerHello, PeerHelloAck, PeerRefusal, CAPABILITIES, PEER_HELLO_BODY_LEN,
    REQUIRED_CAPABILITIES,
};
use crate::shared::protocol::{self, MessageType, ProtocolError, HEADER_LEN, MIN_PEER_VERSION};
use crate::shared::tls::PeerIdentity;

/// What this node says about itself in every hello
#[derive(Debug, Clone)]
pub struct Local {
    /// This node's identity
    pub node: NodeId,
    /// The cluster it belongs to, or none for a joiner that has not adopted one yet
    pub cluster: Option<ClusterId>,
    /// How many shards it runs
    pub shards: u16,
    /// The structural fingerprint of the schema it serves
    pub schema_id: u64,
    /// The lineage of that schema, its id after each of its fields, ending at `schema_id`
    ///
    /// What a peer is judged by since [F93](../../../../docs/src/features/operations-and-the-real-cluster.md):
    /// one lineage a prefix of the other is an append in either direction, and admitted.
    pub lineage: Vec<u64>,
    /// The schema the cluster committed, as the last map or state this node applied says
    ///
    /// A peer whose lineage does not hold it is refused at both ends of a lane; none before the
    /// cluster has initialized a schema.
    pub committed: Option<u64>,
    /// The largest frame it accepts
    pub max_frame_bytes: u32,
    /// Which start of this node this is, from the marker
    ///
    /// Carried in every hello, so a peer can tell a restart from a duplicate and the control
    /// plane can fence the lower of two runs of one directory.
    pub incarnation: u64,
    /// The newest wire version this node advertises
    ///
    /// The build's `PROTOCOL_VERSION` unless `cluster.transport.wire_version` pins it lower, which is
    /// how a node is held at the version it spoke before an upgrade until the operator
    /// activates the new one ([F48](../../../../docs/src/features/rolling-compatibility.md)).
    pub wire_max: u8,
}

impl Local {
    /// Build this node's record from its identity
    ///
    /// # Arguments
    ///
    /// * `identity` - The identity the marker holds
    /// * `shards` - How many shards this node runs
    /// * `lineage` - The lineage of the schema it serves, whose last element is its id
    /// * `max_frame_bytes` - The largest frame it accepts
    /// * `wire_pin` - The newest wire version to advertise, or none for this build's newest
    #[must_use]
    pub fn new(
        identity: &Identity,
        shards: usize,
        lineage: &[u64],
        max_frame_bytes: u32,
        wire_pin: Option<u8>,
    ) -> Self {
        // the range this node advertises, bounded above by the pin
        let (_, wire_max) = PeerHello::range(wire_pin);
        // a node runs fewer shards than a u16 holds; the ring refuses more
        #[allow(clippy::cast_possible_truncation)]
        Local {
            node: identity.node,
            cluster: identity.cluster,
            shards: shards as u16,
            schema_id: lineage.last().copied().unwrap_or_default(),
            lineage: lineage.to_vec(),
            committed: None,
            max_frame_bytes,
            incarnation: identity.incarnation,
            wire_max,
        }
    }

    /// Judge a peer's lineage against this node's and against the schema the cluster committed
    ///
    /// Both ends of a lane judge by this one rule: the two lineages are an append of each other in
    /// either direction, and the peer's holds the committed schema.
    ///
    /// # Arguments
    ///
    /// * `node` - The peer
    /// * `theirs` - The peer's lineage, as its hello or its ack carried it
    /// * `committed` - The schema the cluster committed, if it has one
    ///
    /// # Errors
    ///
    /// The refusal to write and the error to return, for another schema or one below the
    /// committed schema.
    pub fn judge_schema(
        &self,
        node: NodeId,
        theirs: &[u64],
        committed: Option<u64>,
    ) -> Result<(), (PeerRefusal, ServerError)> {
        // another schema altogether, which no rolling change reaches
        if !lineage::compatible(&self.lineage, theirs) {
            return Err((
                PeerRefusal::SchemaMismatch,
                ServerError::Shoal(ShoalError::PeerSchema {
                    node,
                    ours: self.schema_id,
                    theirs: theirs.last().copied().unwrap_or_default(),
                }),
            ));
        }
        // an append, but of a schema shorter than the one the cluster committed
        if let Some(committed) = committed {
            if !lineage::holds(theirs, committed) {
                return Err((
                    PeerRefusal::BelowCommittedSchema,
                    ServerError::Shoal(ShoalError::BelowCommittedSchema { node, committed }),
                ));
            }
        }
        Ok(())
    }

    /// The hello this node writes on a lane
    ///
    /// # Arguments
    ///
    /// * `lane` - Which lane the connection carries
    /// * `slot` - The acceptor's slot the lane's frames are all for, if they are one slot's
    ///   ([F84](../../../../docs/src/features/replication-lane-handoff.md)); an ack names none
    #[must_use]
    pub fn hello(&self, lane: Lane, slot: Option<u16>) -> PeerHello {
        PeerHello {
            cluster: *self.cluster.unwrap_or_default().0.as_bytes(),
            node: *self.node.0.as_bytes(),
            incarnation: self.incarnation,
            lane,
            wire_min: MIN_PEER_VERSION,
            wire_max: self.wire_max,
            // everything this build acts on, a test's stand-in for a build before item 453 less its bundles
            capabilities: if crate::server::faults::named_bundles_withheld() {
                CAPABILITIES & !crate::shared::protocol::peer::CAP_NAMED_BUNDLES_V1
            } else {
                CAPABILITIES
            },
            schema_id: self.schema_id,
            shards: self.shards,
            slot,
            slice: None,
            max_frame_bytes: self.max_frame_bytes,
        }
    }
}

/// What two ends of a lane agreed at the hello
///
/// Every frame after the hello is written at `version` or below it and decoded at the version
/// its own header names; a frame above `version` is refused by version. `capabilities` is
/// the intersection of the two words, and is what either end may act on
/// ([F48](../../../../docs/src/features/rolling-compatibility.md)).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Negotiated {
    /// The highest wire version both ends read
    pub version: u8,
    /// The capabilities both ends act on
    pub capabilities: u64,
    /// The largest frame the peer accepts
    pub max_frame_bytes: u32,
    /// The newest wire version the peer's own build speaks, whatever was negotiated
    ///
    /// What a node knows of each member's build from its own hellos, which is one of the two
    /// live sources an activation is judged by.
    pub peer_wire_max: u8,
}

impl Negotiated {
    /// What was agreed with a peer, given both hellos
    ///
    /// # Arguments
    ///
    /// * `peer` - The peer's record
    /// * `ours` - This end's record
    /// * `version` - The version [`PeerHello::negotiate`] chose
    #[must_use]
    pub const fn of(peer: &PeerHello, ours: &PeerHello, version: u8) -> Self {
        Negotiated {
            version,
            capabilities: peer.common_capabilities(ours),
            max_frame_bytes: peer.max_frame_bytes,
            peer_wire_max: peer.wire_max,
        }
    }

    /// What a link that is not up yet may safely assume: the floor, and nothing acted on
    ///
    /// # Arguments
    ///
    /// * `max_frame_bytes` - The largest frame to assume the peer accepts
    #[must_use]
    pub const fn floor(max_frame_bytes: u32) -> Self {
        Negotiated {
            version: MIN_PEER_VERSION,
            capabilities: 0,
            max_frame_bytes,
            peer_wire_max: MIN_PEER_VERSION,
        }
    }

    /// Whether the peer acts on a capability
    ///
    /// # Arguments
    ///
    /// * `capability` - The capability bit
    #[must_use]
    pub const fn has(&self, capability: u64) -> bool {
        self.capabilities & capability == capability
    }
}

/// Where to dial a peer, and who to expect there
///
/// Built from a committed member record by whoever dials: the map on a shard, the record
/// openraft hands the control network. A joiner dialling a seed knows only an address, and says
/// so with no node: whoever answers is accepted, and its cluster is learned from the ack.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PeerAddr {
    /// The node expected to answer, or none to accept whoever does
    pub node: Option<NodeId>,
    /// Where its data and bulk lanes are dialled
    pub data: String,
    /// Where its control lane is dialled
    pub control: String,
    /// How many shards it runs, checked against its hello when the node is expected
    pub shards: u16,
}

impl PeerAddr {
    /// A seed to discover a cluster through: a control address and nothing else
    ///
    /// # Arguments
    ///
    /// * `control` - The seed's control address
    #[must_use]
    pub fn seed(control: &str) -> Self {
        PeerAddr {
            node: None,
            data: String::new(),
            control: control.to_string(),
            shards: 0,
        }
    }

    /// The node this addresses, or the nil id for a seed
    #[must_use]
    pub fn node_or_nil(&self) -> NodeId {
        self.node.unwrap_or_default()
    }
}

/// What an acceptor decides about a peer's identity
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Verdict {
    /// A member, at an incarnation the cluster has not superseded
    Member,
    /// Not a member this node knows
    Unknown,
    /// A member at an incarnation below the committed one
    Fenced {
        /// The incarnation the cluster holds for it
        committed: u64,
    },
    /// A member running a different number of shards than the cluster recorded
    ShardCount {
        /// The count the cluster recorded
        expected: u16,
    },
    /// An identity removed from the cluster, which never returns
    /// ([F49](../../../../docs/src/features/backup-and-recovery.md))
    Removed,
}

/// What a listener judges a peer's identity against
///
/// A shard implements it over the map its control plane pushed; the control thread over its
/// applied state. Neither is a static file.
pub trait Admission {
    /// Judge a peer by its identity, incarnation and shard count
    ///
    /// # Arguments
    ///
    /// * `node` - The peer's identity
    /// * `incarnation` - Which start of it this is
    /// * `shards` - How many shards it says it runs
    fn judge(&self, node: NodeId, incarnation: u64, shards: u16) -> Verdict;

    /// The cluster this listener serves, or none for a joiner that has not adopted one
    fn cluster(&self) -> Option<ClusterId>;

    /// The wire version the cluster has activated, which every member has to speak
    ///
    /// [`MIN_PEER_VERSION`] until an operator activates a newer one
    /// ([F48](../../../../docs/src/features/rolling-compatibility.md)).
    fn activated_wire(&self) -> u8;

    /// The cluster this one was restored from, if any, whose members are refused by name
    /// ([F49](../../../../docs/src/features/backup-and-recovery.md))
    fn restored_from(&self) -> Option<ClusterId>;

    /// The schema the cluster committed, which every member's build has to hold
    ///
    /// None until a schema is initialized
    /// ([F93](../../../../docs/src/features/operations-and-the-real-cluster.md)).
    fn committed_schema(&self) -> Option<u64>;
}

/// What the acceptor learned about a peer it let in
#[derive(Debug, Clone)]
pub struct Accepted {
    /// The peer's identity
    pub node: NodeId,
    /// Which run of it this is
    pub incarnation: u64,
    /// Which lane this connection carries
    pub lane: Lane,
    /// The largest frame the peer accepts
    pub max_frame_bytes: u32,
    /// Whether the peer is a joiner with no cluster, let in to ask for one
    ///
    /// Such a connection may ask to join and ping, and nothing else.
    pub joining: bool,
    /// What the two ends agreed to speak
    pub negotiated: Negotiated,
    /// The slot on this node the lane's frames are all for, if its hello named one
    ///
    /// A replication lane names its member's slot, which the listener hands the connection to
    /// the host of ([F84](../../../../docs/src/features/replication-lane-handoff.md)).
    pub slot: Option<u16>,
    /// The slice on this node an object lane's frames are all for, if its hello named one
    ///
    /// The listener hands the connection to the object executor that owns it
    /// ([F86](../../../../docs/src/features/replicated-pools.md)).
    pub slice: Option<SliceId>,
}

/// The most bytes a hello may carry past the ones this build reads
///
/// A hello from a build that grew the record is read for the fields this build knows and the
/// rest drained, so a longer hello is a negotiation rather than a `BodyTooShort`; one longer
/// than this is not a hello at all.
const HELLO_GROWTH: usize = 4096;

/// Read one hello or ack frame off a stream that has not been split
///
/// # Arguments
///
/// * `stream` - The connection
/// * `expected` - Which of the two frames has to be here
async fn read_body(
    stream: &mut TcpStream,
    expected: MessageType,
) -> Result<([u8; PEER_HELLO_BODY_LEN], Vec<u8>), ServerError> {
    // the header first, judged before its length sizes anything
    let mut raw = [0u8; HEADER_LEN];
    stream.read_exact(&mut raw).await?;
    let header = protocol::RawHeader::decode(&raw);
    // a hello of a version we do not read is refused by version, which the header always
    // says; the range is the floor up to this build's newest, since nothing is negotiated yet
    let header =
        header.validate(u32::try_from(PEER_HELLO_BODY_LEN + HELLO_GROWTH).unwrap_or(u32::MAX))?;
    let header = header.expect(expected)?;
    // a hello is at least the record this build reads; a longer one is read for that record
    // and the rest drained, a shorter one is not a hello
    if header.body_len() < PEER_HELLO_BODY_LEN {
        return Err(ProtocolError::BodyTooShort {
            need: PEER_HELLO_BODY_LEN,
            got: header.len,
        }
        .into());
    }
    let mut body = [0u8; PEER_HELLO_BODY_LEN];
    stream.read_exact(&mut body).await?;
    // what follows the record is read whole, so nothing past the hello is ever read: an object
    // lane's slice, or growth a later build added (F86)
    let extra = header.body_len() - PEER_HELLO_BODY_LEN;
    let mut rest = vec![0u8; extra];
    if extra > 0 {
        stream.read_exact(&mut rest).await?;
    }
    Ok((body, rest))
}

/// Open a lane to a peer: write our hello, read its ack, and check the ack is the peer we meant
///
/// # Arguments
///
/// * `stream` - The freshly connected socket, after TLS if there is any
/// * `local` - What this node says about itself
/// * `lane` - Which lane this connection carries
/// * `slot` - The peer's slot every frame on this lane is for, if they are all one slot's
/// * `slice` - The peer's slice every frame on this lane is for, on an object lane
/// * `expected` - Who this connection was dialled for
#[allow(clippy::too_many_arguments)]
pub async fn dial(
    stream: &mut TcpStream,
    local: &Local,
    lane: Lane,
    slot: Option<u16>,
    slice: Option<SliceId>,
    expected: &PeerAddr,
    certified: &PeerIdentity,
    bind: bool,
) -> Result<(PeerHello, Negotiated), ServerError> {
    // the acceptor's certificate has to name the node dialled, before a word is said to it
    if let Some(node) = expected.node {
        bound_identity(node, certified, bind)?;
    }
    // the dialler speaks first, naming the slot or the slice its frames are for
    let mut hello = local.hello(lane, slot);
    hello.slice = slice.map(|slice| *slice.0.as_bytes());
    stream
        .write_all(&hello.frame(&local.lineage, local.max_frame_bytes)?)
        .await?;
    stream.flush().await?;
    // and reads the verdict, which carries the acceptor's own record and its lineage
    let (body, rest) = read_body(stream, MessageType::PeerHelloAck).await?;
    let ack = PeerHelloAck::decode(&body)?;
    if !ack.reason.is_accepted() {
        return Err(ServerError::Shoal(ShoalError::PeerRefused {
            node: expected.node_or_nil(),
            reason: ack.reason,
        }));
    }
    let theirs = read_lineage(&rest, ack.hello.schema_id);
    // an acceptance from the wrong node is still the wrong node
    let negotiated = check_peer(&ack.hello, &theirs, &hello, local, expected)?;
    // and a dial that named no node takes whoever answered, as its certificate names it
    if expected.node.is_none() {
        bound_identity(
            NodeId(uuid::Uuid::from_bytes(ack.hello.node)),
            certified,
            bind,
        )?;
    }
    Ok((ack.hello, negotiated))
}

/// Judge a certificate's name against the node a hello claims, when the lanes bind them
///
/// A plaintext lane has no certificate and binds nothing; an encrypted lane with the binding
/// off trusts the chain alone, as every build before F50 did; with it on, a leaf naming
/// another node is an identity mismatch and one naming none is unauthorized
/// ([F50](../../../../docs/src/features/cluster-operations.md)).
///
/// # Arguments
///
/// * `claimed` - The node the hello names
/// * `certified` - What the peer's certificate said
/// * `bind` - Whether the lanes bind certificates to identities
fn bound_identity(
    claimed: NodeId,
    certified: &PeerIdentity,
    bind: bool,
) -> Result<(), ServerError> {
    match certified {
        // no certificate, or a chain the deployment does not bind
        PeerIdentity::Plaintext => Ok(()),
        _ if !bind => Ok(()),
        PeerIdentity::Node(node) if *node == claimed => Ok(()),
        PeerIdentity::Node(node) => Err(ServerError::Shoal(ShoalError::CertificateIdentity {
            claimed,
            certified: Some(*node),
        })),
        PeerIdentity::Unnamed => Err(ServerError::Shoal(ShoalError::CertificateIdentity {
            claimed,
            certified: None,
        })),
    }
}

/// Check a peer's record against ours and against who we dialled
///
/// Shared by both ends, so the dialler judges an ack by exactly the rules the acceptor judged
/// its hello by. A dialler with no cluster yet - a joiner at its seed - learns the cluster from
/// the ack rather than checking it; a dial that named no node accepts whoever answered.
///
/// # Arguments
///
/// * `peer` - The record the peer sent
/// * `theirs` - The lineage it carried after its record
/// * `ours` - The hello this end wrote
/// * `local` - What this node says about itself
/// * `expected` - Who was dialled
fn check_peer(
    peer: &PeerHello,
    theirs: &[u64],
    ours: &PeerHello,
    local: &Local,
    expected: &PeerAddr,
) -> Result<Negotiated, ServerError> {
    let found = NodeId(uuid::Uuid::from_bytes(peer.node));
    let cluster = ClusterId(uuid::Uuid::from_bytes(peer.cluster));
    // the same cluster, before anything else about the peer is believed
    if let Some(ours) = local.cluster {
        if cluster != ours {
            return Err(ServerError::Shoal(ShoalError::WrongCluster {
                found: cluster,
                expected: Some(ours),
            }));
        }
    }
    // the node we dialled, and the shards the cluster recorded for it
    if let Some(node) = expected.node {
        if found != node {
            return Err(ServerError::Shoal(ShoalError::PeerIdentity {
                expected: node,
                found,
            }));
        }
        if peer.shards != expected.shards {
            return Err(ServerError::Shoal(ShoalError::PeerShardCount {
                node: found,
                placed: expected.shards,
                claimed: peer.shards,
            }));
        }
    }
    // built from a schema one of the two only appends to, which holds what the cluster committed
    local
        .judge_schema(found, theirs, local.committed)
        .map_err(|(_, error)| error)?;
    // and sharing a wire version, which every frame after this is written at or below
    let Some(version) = peer.negotiate(ours) else {
        return Err(ProtocolError::UnsupportedVersion {
            got: peer.wire_max,
            ours: ours.wire_max,
        }
        .into());
    };
    let negotiated = Negotiated::of(peer, ours, version);
    // and acting on everything a member has to
    if !negotiated.has(REQUIRED_CAPABILITIES) {
        return Err(ServerError::Shoal(ShoalError::PeerRefused {
            node: found,
            reason: PeerRefusal::CapabilityMissing,
        }));
    }
    // and naming the frame this node does, which every member names alike (item 378)
    if peer.max_frame_bytes != ours.max_frame_bytes {
        return Err(ServerError::Shoal(ShoalError::PeerFrame {
            node: found,
            ours: ours.max_frame_bytes,
            theirs: peer.max_frame_bytes,
        }));
    }
    Ok(negotiated)
}

/// Accept a lane from a peer: read its hello, judge it, and answer with our record and a verdict
///
/// A refusal is written before the error is returned, so the peer's log says why.
///
/// # Arguments
///
/// * `stream` - The freshly accepted socket, after TLS if there is any
/// * `local` - What this node says about itself
/// * `served` - The lanes this listener serves
/// * `admission` - What this listener judges a peer's identity against
pub async fn accept(
    stream: &mut TcpStream,
    local: &Local,
    served: &[Lane],
    admission: &dyn Admission,
    certified: &PeerIdentity,
    bind: bool,
) -> Result<Accepted, ServerError> {
    // the peer speaks first
    let (body, rest) = read_body(stream, MessageType::PeerHello).await?;
    let mut hello = PeerHello::decode(&body)?;
    // an object lane names the slice its frames are for after the record (F86), and every
    // hello its sender's lineage after that (F93)
    let theirs = hello.read_extension(&rest);
    // judge it in the order the refusals are documented; our record names no slot, since the
    // dialler acts on nothing an ack could say about its own
    let ours = local.hello(hello.lane, None);
    let (verdict, outcome) = judge(
        &hello, &theirs, &ours, local, served, admission, certified, bind,
    );
    // answer with our record, our lineage and the verdict, on the lane the peer asked for
    let ack = PeerHelloAck {
        hello: ours,
        reason: verdict,
    };
    stream
        .write_all(&ack.frame(&local.lineage, local.max_frame_bytes)?)
        .await?;
    stream.flush().await?;
    // and only then act on it
    let (joining, negotiated) = outcome?;
    Ok(Accepted {
        node: NodeId(uuid::Uuid::from_bytes(hello.node)),
        incarnation: hello.incarnation,
        lane: hello.lane,
        max_frame_bytes: hello.max_frame_bytes,
        joining,
        negotiated,
        slot: hello.slot,
        slice: hello.slice.map(|slice| SliceId(uuid::Uuid::from_bytes(slice))),
    })
}

/// Decide whether a hello is let in, and what to say either way
///
/// Returns the refusal to write and, on the other side, whether the peer is a joiner and what
/// the two ends agreed to speak.
///
/// # Arguments
///
/// * `hello` - The peer's record
/// * `theirs` - The lineage its hello carried
/// * `ours` - The record this end answers with
/// * `local` - What this node says about itself
/// * `served` - The lanes this listener serves
/// * `admission` - What this listener judges a peer's identity against
/// * `certified` - What the peer's certificate said about who it is
/// * `bind` - Whether the lanes bind certificates to identities
#[allow(clippy::too_many_arguments)]
fn judge(
    hello: &PeerHello,
    theirs: &[u64],
    ours: &PeerHello,
    local: &Local,
    served: &[Lane],
    admission: &dyn Admission,
    certified: &PeerIdentity,
    bind: bool,
) -> (PeerRefusal, Result<(bool, Negotiated), ServerError>) {
    let found = NodeId(uuid::Uuid::from_bytes(hello.node));
    let cluster = ClusterId(uuid::Uuid::from_bytes(hello.cluster));
    // the wire version, since nothing after the hello can be read otherwise
    let Some(version) = hello.negotiate(ours) else {
        return (
            PeerRefusal::NoCommonVersion,
            Err(ProtocolError::UnsupportedVersion {
                got: hello.wire_max,
                ours: ours.wire_max,
            }
            .into()),
        );
    };
    let negotiated = Negotiated::of(hello, ours, version);
    // the capabilities every member acts on, which a peer in the range is never without
    if !negotiated.has(REQUIRED_CAPABILITIES) {
        return (
            PeerRefusal::CapabilityMissing,
            Err(ServerError::Shoal(ShoalError::PeerRefused {
                node: found,
                reason: PeerRefusal::CapabilityMissing,
            })),
        );
    }
    // the certificate, which under the binding has to name the node the hello claims: a leaf
    // naming another node is a mismatch, one naming none is unauthorized
    // ([F50](../../../../docs/src/features/cluster-operations.md))
    if let Err(error) = bound_identity(found, certified, bind) {
        let refusal = match certified {
            PeerIdentity::Unnamed => PeerRefusal::Unauthorized,
            _ => PeerRefusal::IdentityMismatch,
        };
        return (refusal, Err(error));
    }
    // the version the cluster activated, which a member has to speak whatever it could
    // negotiate with this one node: an activation is the boundary no member rolls back past
    let activated = admission.activated_wire();
    if hello.wire_max < activated {
        return (
            PeerRefusal::BelowActivatedWire,
            Err(ServerError::Shoal(ShoalError::BelowActivatedWire {
                node: found,
                activated,
                offered: hello.wire_max,
            })),
        );
    }
    // the lane, which this listener may not serve at all
    if !served.contains(&hello.lane) {
        return (
            PeerRefusal::LaneRefused,
            Err(ServerError::Shoal(ShoalError::PeerLane {
                node: found,
                lane: hello.lane,
            })),
        );
    }
    // a joiner has no cluster, and may ask for one on the control lane alone
    if cluster == ClusterId::default() {
        if hello.lane != Lane::Control {
            return (
                PeerRefusal::NotJoinable,
                Err(ServerError::Shoal(ShoalError::PeerRefused {
                    node: found,
                    reason: PeerRefusal::NotJoinable,
                })),
            );
        }
        // built from a schema one of the two only appends to, even before it belongs to
        // anything, and holding what this cluster committed
        if let Err((refusal, error)) =
            local.judge_schema(found, theirs, admission.committed_schema())
        {
            return (refusal, Err(error));
        }
        // and naming the frame every member names
        if let Err(refused) = judge_frame(hello, ours, found) {
            return refused;
        }
        return (PeerRefusal::Accepted, Ok((true, negotiated)));
    }
    // the cluster, which is what `Identity::verify_cluster` was written to check; a listener
    // with no cluster yet refuses every member's hello, since it cannot know whose. A hello
    // from the cluster this one was restored from is refused as removed rather than as wrong,
    // since its identities are what a restore retires by name
    // ([F49](../../../../docs/src/features/backup-and-recovery.md))
    if admission.restored_from() == Some(cluster) {
        return (
            PeerRefusal::Removed,
            Err(ServerError::Shoal(ShoalError::RestoredFrom {
                found: cluster,
                node: found,
            })),
        );
    }
    let our_cluster = admission.cluster().or(local.cluster);
    if our_cluster != Some(cluster) {
        return (
            PeerRefusal::WrongCluster,
            Err(ServerError::Shoal(ShoalError::WrongCluster {
                found: cluster,
                expected: our_cluster,
            })),
        );
    }
    // the node, judged against the committed membership
    match admission.judge(found, hello.incarnation, hello.shards) {
        Verdict::Member => {}
        Verdict::Unknown => {
            return (
                PeerRefusal::UnknownNode,
                Err(ServerError::Shoal(ShoalError::PeerIdentity {
                    expected: local.node,
                    found,
                })),
            );
        }
        Verdict::Fenced { committed } => {
            return (
                PeerRefusal::Fenced,
                Err(ServerError::Shoal(ShoalError::PeerFenced {
                    node: found,
                    committed,
                    offered: hello.incarnation,
                })),
            );
        }
        Verdict::ShardCount { expected } => {
            return (
                PeerRefusal::ShardCountMismatch,
                Err(ServerError::Shoal(ShoalError::PeerShardCount {
                    node: found,
                    placed: expected,
                    claimed: hello.shards,
                })),
            );
        }
        Verdict::Removed => {
            return (
                PeerRefusal::Removed,
                Err(ServerError::Shoal(ShoalError::Removed { node: found })),
            );
        }
    }
    // built from a schema one of the two only appends to, which holds what the cluster
    // committed (F93)
    if let Err((refusal, error)) = local.judge_schema(found, theirs, admission.committed_schema()) {
        return (refusal, Err(error));
    }
    // and naming the frame every member names
    if let Err(refused) = judge_frame(hello, ours, found) {
        return refused;
    }
    (PeerRefusal::Accepted, Ok((false, negotiated)))
}

/// Judge a peer's frame against this node's: every member of a cluster names one, a joiner's included,
/// since a row a peer admits has to fit every copy's scan budget, and replication frames its appends at
/// its own bound ([item 378](../../../../docs/src/appendix/resolved/update-row-bound.md))
///
/// # Arguments
///
/// * `hello` - The hello the peer sent
/// * `ours` - The hello this end wrote
/// * `found` - The node the peer says it is
#[allow(clippy::result_large_err)]
fn judge_frame(
    hello: &PeerHello,
    ours: &PeerHello,
    found: NodeId,
) -> Result<(), (PeerRefusal, Result<(bool, Negotiated), ServerError>)> {
    // the same frame, or a refusal naming both
    if hello.max_frame_bytes == ours.max_frame_bytes {
        return Ok(());
    }
    Err((
        PeerRefusal::FrameMismatch,
        Err(ServerError::Shoal(ShoalError::PeerFrame {
            node: found,
            ours: ours.max_frame_bytes,
            theirs: hello.max_frame_bytes,
        })),
    ))
}
