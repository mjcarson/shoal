//! A stub node that answers the `Stats` read, says what it runs and stops it, and counts how often it was asked

use shoal::serde_json::{self, Value, json};
use shoal::shared::identity::NodeId;
use shoal::shared::protocol::admin::{self, AdminError, AdminKind, AdminOutcome, AdminRequest, AdminResponse, TopologyFrame};
use shoal::shared::protocol::handshake::{self, HelloAck, RefusalReason};
use shoal::shared::protocol::error::ErrorCode;
use shoal::shared::protocol::running::{RunningAnswer, RunningId, StopAnswer};
use shoal::shared::protocol::{self, Flags, Header, MessageType};
use shoal::traits::QuerySupport;
use std::sync::{Arc, Mutex};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use uuid::Uuid;

/// A stub node: what it answers, and what it was asked
#[derive(Default)]
pub struct Node {
    /// The topology it pushes
    pub topology: Option<TopologyFrame>,
    /// Its answer to a `Stats` read, or none to say nothing
    pub stats: Option<Value>,
    /// How many `Stats` reads it was sent
    pub asked: usize,
    /// The wire its cluster has activated, or none for a node in no cluster
    pub activated: Option<u8>,
    /// What it says it is running
    pub running: RunningAnswer,
    /// How often it was asked that
    pub listed: usize,
    /// What it was told to stop
    pub stops: Vec<RunningId>,
}

impl Node {
    /// What it answers an admin request with, or none to say nothing
    ///
    /// # Arguments
    ///
    /// * `kind` - What it was asked
    fn outcome(&mut self, kind: &AdminKind) -> Option<Result<AdminOutcome, AdminError>> {
        let read = match kind {
            AdminKind::Stats { table: None } => {
                self.asked += 1;
                self.stats.clone()?
            }
            // whether it is a cluster's, and what that has activated
            AdminKind::Members => match self.activated {
                Some(wire) => json!({ "wire": { "activated": wire } }),
                None => {
                    let msg = "this node has no cluster to administer".to_owned();
                    return Some(Err(AdminError { code: ErrorCode::Unavailable as u16, msg }));
                }
            },
            AdminKind::Running => {
                self.listed += 1;
                serde_json::to_value(&self.running).expect("a list encodes")
            }
            // one it is running is off its list from then on
            AdminKind::Stop { target } => {
                self.stops.push(*target);
                let before = self.running.operations.len();
                self.running.operations.retain(|op| op.id != *target);
                let found = self.running.operations.len() < before;
                serde_json::to_value(StopAnswer { found, ended: u32::from(found) }).expect("an answer encodes")
            }
            other => panic!("{other:?}"),
        };
        Some(Ok(AdminOutcome::Read(read)))
    }
}

/// The id of a stub node
///
/// # Arguments
///
/// * `at` - Which
pub fn id(at: u128) -> NodeId {
    NodeId(Uuid::from_u128(at))
}

/// Accept one connection's handshake, then answer each `Stats` read sent on it
///
/// # Arguments
///
/// * `sock` - The connection a client opened
/// * `node` - The node
async fn serve<S: QuerySupport>(mut sock: TcpStream, node: Arc<Mutex<Node>>) -> std::io::Result<()> {
    let max = protocol::DEFAULT_MAX_FRAME_BYTES;
    // read the client's hello and accept it, asking nothing of it
    let mut hello = [0u8; handshake::HANDSHAKE_FRAME_LEN];
    sock.read_exact(&mut hello).await?;
    let ack = HelloAck {
        schema_fingerprint: S::SCHEMA_FINGERPRINT,
        max_frame_bytes: max,
        reason: RefusalReason::Accepted,
        mechanism: None,
        caps: 0,
        max_body_log2: 0,
    };
    sock.write_all(&ack.frame(max).expect("an ack frame")).await?;
    let mut head = [0u8; protocol::HEADER_LEN];
    loop {
        sock.read_exact(&mut head).await?;
        let header = Header::decode(&head, max).expect("a frame's header");
        let mut body = vec![0u8; header.body_len()];
        sock.read_exact(&mut body).await?;
        // what it answers is decided under the lock, and written outside it
        let answer = match header.kind {
            MessageType::Topology => node.lock().unwrap().topology.as_ref().map(|topology| {
                (MessageType::Topology, admin::encode_body(&Uuid::nil(), topology).expect("a topology's body"))
            }),
            MessageType::Admin => {
                let (id_bytes, rest) = body.split_at(protocol::QUERY_ID_LEN);
                let request: AdminRequest = admin::decode_rest(rest).expect("an admin request");
                let mut node = node.lock().unwrap();
                let outcome = node.outcome(&request.kind);
                outcome.map(|outcome| {
                    let response = AdminResponse { node: id(1), topology_version: 1, outcome };
                    let asked = Uuid::from_slice(id_bytes).expect("a request's id");
                    (MessageType::AdminResponse, admin::encode_body(&asked, &response).expect("an answer's body"))
                })
            }
            _ => None,
        };
        if let Some((kind, body)) = answer {
            let header = Header::new(kind, Flags::NONE, body.len(), max).expect("an answer's header");
            sock.write_all(&[header.encode().as_slice(), &body].concat()).await?;
        }
    }
}

/// Start a stub node, returning it and where it listens
///
/// # Arguments
///
/// * `node` - The node
pub async fn start<S: QuerySupport + 'static>(node: Node) -> (Arc<Mutex<Node>>, String) {
    // listen on whatever port the kernel hands out
    let listener = TcpListener::bind("127.0.0.1:0").await.expect("failed to bind a listener");
    let addr = listener.local_addr().expect("a bound listener has an address").to_string();
    let node = Arc::new(Mutex::new(node));
    let serving = node.clone();
    tokio::spawn(async move {
        while let Ok((sock, _)) = listener.accept().await {
            tokio::spawn(serve::<S>(sock, serving.clone()));
        }
    });
    (node, addr)
}
