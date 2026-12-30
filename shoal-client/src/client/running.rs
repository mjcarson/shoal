//! What a cluster is running for its clients, listed and stopped by any one of them
//! ([F192](../../../docs/src/features/running-operations.md))
//!
//! A node answers for itself alone, so every member is asked at once and what they say of one operation is
//! folded into one: a scan reads several members and carries the same id to each. A client that sends
//! through its endpoints alone ([`Routing::Endpoints`](super::Routing::Endpoints)) asks the node it
//! reaches and no other.
//!
//! # Invariants
//!
//! **Neither kind is sent to a cluster below [`RUNNING_WIRE_VERSION`].** A node of an older build cannot
//! read them and ends the connection, and every query on it, so the activated wire is read first.
//!
//! **A stop goes to every member, whichever listed the operation.** A scan's next page may go to another
//! copy, so a member not reached may go on serving it, and is named.
//!
//! **A member that does not answer is named, never left out in silence.**

use std::collections::BTreeMap;
use std::time::Duration;

use shoal_proto::client::Errors;
use shoal_proto::shared::identity::NodeId;
use shoal_proto::shared::protocol::admin::{AdminError, AdminKind, AdminOutcome, AdminRequest, AdminResponse};
use shoal_proto::shared::protocol::error::ErrorCode;
use shoal_proto::shared::protocol::running::{RunningAnswer, RunningId, RunningOp, RunningProgress, StopAnswer};
use shoal_proto::shared::protocol::RUNNING_WIRE_VERSION;
use shoal_proto::shared::traits::QuerySupport;
use shoal_proto::serde_json::{self, Value};
use tracing::instrument;
use uuid::Uuid;

use super::Shoal;

/// What reads an answer's JSON as what was asked for
type Decode<T> = fn(Value) -> Result<T, serde_json::Error>;

/// How long a member is waited for, past the two seconds it waits for its own shards
const MEMBER_WAIT: Duration = Duration::from_secs(5);

/// What a cluster is not asked until it has activated a wire
#[derive(Debug, Clone, Copy)]
pub(super) struct Gate {
    /// The wire version
    pub(super) wire: u8,
    /// What it gates, as the start of a sentence that says from when
    pub(super) what: &'static str,
}

/// The gate of what is running (F192)
const RUNNING: Gate = Gate {
    wire: RUNNING_WIRE_VERSION,
    what: "what is running is listed and stopped",
};

/// One operation, as every member that is running it says
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ClusterOp {
    /// The operation, its progress summed over the members
    ///
    /// A tablet a scan asked of a second copy is counted on both.
    pub op: RunningOp,
    /// The members running it
    pub nodes: Vec<NodeId>,
}

/// What a cluster is running
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct ClusterRunning {
    /// The operations this client may see, the longest running first
    pub operations: Vec<ClusterOp>,
    /// How many more there are than the members answered with
    pub left_out: u64,
    /// The shards whose split reads are missing, since they did not answer their node in time
    pub silent_shards: Vec<(NodeId, usize)>,
    /// The members that did not answer, and why
    pub unreached: Vec<(NodeId, String)>,
}

/// What stopping an operation came to
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct ClusterStop {
    /// Whether any member was running it, for this client to see
    pub found: bool,
    /// The pages or reads ended part way
    pub ended: u32,
    /// The members that did not answer, and why: a scan may go on there
    pub unreached: Vec<(NodeId, String)>,
}

/// Fold what a member says of an operation into what the others did
///
/// # Arguments
///
/// * `seen` - What the others said
/// * `node` - The member
/// * `op` - What it says
fn fold_op(seen: &mut ClusterOp, node: NodeId, op: &RunningOp) {
    seen.nodes.push(node);
    // it has run as long as the first member asked says, and is idle only where every one is
    seen.op.age_ms = seen.op.age_ms.max(op.age_ms);
    seen.op.idle_ms = seen.op.idle_ms.min(op.idle_ms);
    if let (
        RunningProgress::Pages {
            answered,
            reading,
            rows,
            bytes,
            tablets_left,
            tablets_asked,
        },
        RunningProgress::Pages {
            answered: more_answered,
            reading: more_reading,
            rows: more_rows,
            bytes: more_bytes,
            tablets_left: more_left,
            tablets_asked: more_asked,
        },
    ) = (&mut seen.op.progress, op.progress)
    {
        *answered = answered.saturating_add(more_answered);
        *reading = reading.saturating_add(more_reading);
        *rows = rows.saturating_add(more_rows);
        *bytes = bytes.saturating_add(more_bytes);
        *tablets_left = tablets_left.saturating_add(more_left);
        *tablets_asked = tablets_asked.saturating_add(more_asked);
    }
}

/// Fold every member's answer into what the cluster is running
///
/// # Arguments
///
/// * `answers` - What each member answered
/// * `unreached` - The members that did not
fn fold(answers: Vec<(NodeId, RunningAnswer)>, unreached: Vec<(NodeId, String)>) -> ClusterRunning {
    let mut running = ClusterRunning {
        unreached,
        ..ClusterRunning::default()
    };
    // two principals' scans of one id are two scans
    let mut seen: BTreeMap<(RunningId, Option<String>), ClusterOp> = BTreeMap::new();
    for (node, answer) in answers {
        running.left_out = running.left_out.saturating_add(answer.left_out);
        running
            .silent_shards
            .extend(answer.silent_shards.into_iter().map(|shard| (node, shard)));
        for op in answer.operations {
            match seen.entry((op.id, op.principal.clone())) {
                std::collections::btree_map::Entry::Occupied(mut held) => fold_op(held.get_mut(), node, &op),
                std::collections::btree_map::Entry::Vacant(free) => {
                    free.insert(ClusterOp { op, nodes: vec![node] });
                }
            }
        }
    }
    running.operations = seen.into_values().collect();
    running
        .operations
        .sort_by_key(|seen| (std::cmp::Reverse(seen.op.age_ms), seen.op.id));
    running
}

/// A refusal of an admin read, as this client's error
///
/// # Arguments
///
/// * `error` - The refusal
fn refused(error: AdminError) -> Errors {
    Errors::Server {
        query_id: None,
        index: None,
        code: ErrorCode::from_u16(error.code),
        msg: error.msg,
    }
}

/// Read an admin read's answer as what it was asked for
///
/// # Arguments
///
/// * `response` - The answer
/// * `decode` - What reads it
fn read_as<T>(response: AdminResponse, decode: Decode<T>) -> Result<T, Errors> {
    match response.outcome {
        Ok(AdminOutcome::Read(value)) => decode(value)
            .map_err(|error| Errors::Config(format!("decoding what a node is running: {error}"))),
        Ok(_) => Err(Errors::Config("a node answered an admin read with a change".to_owned())),
        Err(error) => Err(refused(error)),
    }
}

/// An admin read of a kind
///
/// # Arguments
///
/// * `kind` - What is asked
fn asking(kind: AdminKind) -> AdminRequest {
    AdminRequest {
        op: Uuid::new_v4(),
        expected_version: 0,
        kind,
    }
}

impl<S: QuerySupport> Shoal<S> {
    /// List what the cluster is running for its clients: their scans, and the reads split over several
    /// shards that are still owed an answer
    ///
    /// An admin sees everyone's, any other principal its own, and everyone all where nobody is
    /// authenticated. A member the cluster holds down is not asked, and named as unreached.
    ///
    /// # Errors
    ///
    /// Fails if the cluster has not activated [`RUNNING_WIRE_VERSION`], and if no member answered.
    #[instrument(name = "Shoal::running", skip_all, err(Debug))]
    pub async fn running(&self) -> Result<ClusterRunning, Errors> {
        let (answers, unreached) = self.ask_members(AdminKind::Running, false, RUNNING, MEMBER_WAIT, serde_json::from_value::<RunningAnswer>).await?;
        Ok(fold(answers, unreached))
    }

    /// Stop an operation the cluster is running, its client told `Stopped` by name
    ///
    /// A scan's later pages are refused for ten minutes, on any connection and from its resume token. One
    /// this client may not see is answered as not found.
    ///
    /// # Arguments
    ///
    /// * `target` - The operation, as [`Shoal::running`] names it
    ///
    /// # Errors
    ///
    /// As [`Shoal::running`] does. A member not reached is in the answer, since a scan may go on there.
    #[instrument(name = "Shoal::stop", skip_all, err(Debug))]
    pub async fn stop(&self, target: RunningId) -> Result<ClusterStop, Errors> {
        // a member held down may still be serving, so every one is asked
        let (answers, unreached) = self
            .ask_members(AdminKind::Stop { target }, true, RUNNING, MEMBER_WAIT, serde_json::from_value::<StopAnswer>)
            .await?;
        Ok(ClusterStop {
            found: answers.iter().any(|(_, answer)| answer.found),
            ended: answers.iter().map(|(_, answer)| answer.ended).sum(),
            unreached,
        })
    }

    /// Ask every member the same thing at once, returning what each answered and which did not
    ///
    /// # Arguments
    ///
    /// * `kind` - What is asked
    /// * `down` - Whether a member the cluster holds down is asked too
    /// * `gate` - The wire a cluster has to have activated to be asked it
    /// * `wait` - How long each member is waited for
    /// * `decode` - What reads an answer
    ///
    /// # Errors
    ///
    /// Fails if the wire is not activated, and with the first member's error if none answered.
    pub(super) async fn ask_members<T>(
        &self,
        kind: AdminKind,
        down: bool,
        gate: Gate,
        wait: Duration,
        decode: Decode<T>,
    ) -> Result<(Vec<(NodeId, T)>, Vec<(NodeId, String)>), Errors> {
        let clustered = self.is_served(gate).await?;
        let request = asking(kind);
        // a standalone node, or the one node this client's endpoints reach, is asked over its own pool
        let members = match (clustered && self.router.is_some()).then(|| self.topology()).flatten() {
            Some(topology) if !topology.members.is_empty() => topology.members,
            _ => {
                let response = self.admin_within(None, &request, wait).await?;
                return Ok((vec![(response.node, read_as(response, decode)?)], Vec::new()));
            }
        };
        let (mut asks, mut unreached) = (Vec::new(), Vec::new());
        for member in members.into_iter().filter(|member| member.phase != "removed") {
            if !down && member.health == "down" {
                unreached.push((member.node, "the cluster holds it down".to_owned()));
                continue;
            }
            let request = &request;
            asks.push(async move {
                let answer = self.admin_within(Some(member.node), request, wait).await.and_then(|answer| read_as(answer, decode));
                (member.node, answer)
            });
        }
        let (mut answers, mut failure) = (Vec::new(), None);
        for (node, answer) in futures::future::join_all(asks).await {
            match answer {
                Ok(answer) => answers.push((node, answer)),
                Err(error) => {
                    unreached.push((node, error.to_string()));
                    failure.get_or_insert(error);
                }
            }
        }
        // nobody's answer is no answer
        match failure {
            Some(error) if answers.is_empty() => Err(error),
            _ => Ok((answers, unreached)),
        }
    }

    /// Send an admin request and wait for its answer for a while
    ///
    /// # Arguments
    ///
    /// * `node` - The member to ask, or none for whichever node the endpoints reach
    /// * `request` - What is asked
    /// * `wait` - How long to wait
    async fn admin_within(&self, node: Option<NodeId>, request: &AdminRequest, wait: Duration) -> Result<AdminResponse, Errors> {
        let answer = async {
            match node {
                Some(node) => self.admin_on(node, request).await,
                None => self.admin(request).await,
            }
        };
        tokio::time::timeout(wait, answer).await.unwrap_or_else(|_| {
            Err(Errors::Server {
                query_id: None,
                index: None,
                code: ErrorCode::Timeout,
                msg: format!("no answer in {}s", wait.as_secs()),
            })
        })
    }

    /// Whether the node reached is a cluster's, refusing by name a cluster that is not to be asked yet
    ///
    /// # Arguments
    ///
    /// * `gate` - The wire it has to have activated
    ///
    /// # Errors
    ///
    /// Fails with `WireVersion` where the cluster has activated less than the gate's.
    pub(super) async fn is_served(&self, gate: Gate) -> Result<bool, Errors> {
        let response = self.admin_within(None, &asking(AdminKind::Members), MEMBER_WAIT).await?;
        let members = match response.outcome {
            // a node in no cluster has nothing to activate, and refuses to say who its members are
            Err(error) if error.code == ErrorCode::Unavailable as u16 => return Ok(false),
            outcome => read_as(AdminResponse { outcome, ..response }, Ok)?,
        };
        let activated = members["wire"]["activated"].as_u64().unwrap_or(0);
        if activated >= u64::from(gate.wire) {
            return Ok(true);
        }
        Err(Errors::Server {
            query_id: None,
            index: None,
            code: ErrorCode::WireVersion,
            msg: format!("{} from wire version {}, and this cluster has activated {activated}", gate.what, gate.wire),
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use shoal_proto::shared::protocol::running::RunningKind;

    /// A scan as one member says it, of a principal's
    ///
    /// # Arguments
    ///
    /// * `scan` - The scan's id
    /// * `principal` - Whose it is
    /// * `age_ms` - How long the member has known it
    /// * `idle_ms` - How long it has waited there
    /// * `rows` - The rows it handed out there
    fn op(scan: u128, principal: &str, age_ms: u64, idle_ms: u64, rows: u64) -> RunningOp {
        RunningOp {
            id: RunningId::Scan(Uuid::from_u128(scan)),
            kind: RunningKind::Scan,
            on: "Film".to_owned(),
            principal: Some(principal.to_owned()),
            client: Uuid::nil(),
            age_ms,
            idle_ms,
            progress: RunningProgress::Pages {
                answered: 1,
                reading: 0,
                rows,
                bytes: rows * 10,
                tablets_left: 2,
                tablets_asked: 4,
            },
        }
    }

    /// A scan three members read is one operation, its progress summed, and another's of its id is another
    #[test]
    fn a_scan_over_several_members_is_one() {
        let nodes: Vec<NodeId> = (1..=3).map(|at| NodeId(Uuid::from_u128(at))).collect();
        let said = |operations, left_out| RunningAnswer {
            operations,
            left_out,
            silent_shards: vec![7],
        };
        let answers = vec![
            (nodes[0], said(vec![op(1, "alice", 50, 9, 10)], 1)),
            (nodes[1], said(vec![op(1, "alice", 80, 0, 5), op(1, "bob", 90, 3, 1)], 2)),
        ];
        let running = fold(answers, vec![(nodes[2], "gone".to_owned())]);
        // the longest running first
        assert_eq!(running.operations[0].op, op(1, "bob", 90, 3, 1));
        let alice = &running.operations[1];
        assert_eq!((alice.op.age_ms, alice.op.idle_ms, &alice.nodes[..]), (80, 0, &nodes[..2]));
        let summed = RunningProgress::Pages {
            answered: 2,
            reading: 0,
            rows: 15,
            bytes: 150,
            tablets_left: 4,
            tablets_asked: 8,
        };
        assert_eq!(alice.op.progress, summed);
        assert_eq!((running.operations.len(), running.left_out), (2, 3));
        assert_eq!(running.silent_shards, [(nodes[0], 7), (nodes[1], 7)]);
        assert_eq!(running.unreached, [(nodes[2], "gone".to_owned())]);
    }
}
