//! What a node is running for its clients, listed and stopped by the shard an admin request reached
//! ([F192](../../../../docs/src/features/running-operations.md))
//!
//! The scans are on the node's [`RunningBoard`](crate::server::running::RunningBoard), which any shard
//! reads. The reads split over several shards are not: the shard that split one holds what it is owed, so
//! each shard is asked by a message, and a query pays nothing for being listed. A read or a write one
//! shard answers alone is held by nobody but that shard's queue and is not listed.
//!
//! # Invariants
//!
//! **A write is never stopped.** Only a query split over several shards is gathered, and a write names one
//! partition, so nothing here ever takes one.
//!
//! **A shard's loop never waits for another's answer.** The shards are waited for by a task, for
//! [`SHARDS_WAIT`] at most, and one that did not answer is named rather than left out in silence.

use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::{Duration, Instant};

use kanal::AsyncSender;
use rkyv::Archive;
use shoal_channel::KeptReceiver;
use tracing::{event, instrument, Level};
use uuid::Uuid;

use super::{control_reply, Shard};
use crate::server::database::ShoalDatabase;
use crate::server::messages::{Reply, ReplyKind};
use crate::server::running::Viewer;
use crate::server::stage_profile::Stamp;
use crate::server::ServerError;
use crate::shared::identity::NodeId;
use crate::shared::protocol::admin::{AdminError, AdminKind, AdminOutcome, AdminRequest, AdminResponse};
use crate::shared::protocol::error::ErrorCode;
use crate::shared::protocol::running::{
    RunningAnswer, RunningId, RunningKind, RunningOp, RunningProgress, StopAnswer, RUNNING_MAX_ANSWERED,
};
use crate::shared::responses::ResponseError;
use crate::shared::traits::{QuerySupport, TableNameSupport};

/// How long the shards are waited for before the answer goes without those that said nothing
const SHARDS_WAIT: Duration = Duration::from_secs(2);

/// What a shard is asked of its split reads
#[derive(Debug, Clone)]
pub enum RunningAsk {
    /// What they are
    List,
    /// To end one bundle's
    Stop {
        /// The connection it arrived on
        client: Uuid,
        /// The bundle
        bundle: Uuid,
        /// Who stops it, if they authenticated
        by: Option<Arc<str>>,
    },
}

/// What a shard is asked, for whom, and where its share of the answer goes
#[derive(Debug)]
pub struct RunningCall {
    /// What is asked
    pub ask: RunningAsk,
    /// Whose reads may be answered or ended
    pub viewer: Viewer,
    /// Where the share goes
    pub reply: kanal::Sender<RunningShare>,
}

/// One shard's share of an answer
#[derive(Debug, Default)]
pub struct RunningShare {
    /// The shard
    pub shard: usize,
    /// Its split reads, a bundle each
    pub operations: Vec<RunningOp>,
    /// How many it ended
    pub ended: u32,
}

/// Put what each shard said into the answer to whoever asked
///
/// # Arguments
///
/// * `ask` - What was asked
/// * `scans` - The scans on the node's board, and how many pages it does not list
/// * `shares` - What each shard said
/// * `silent` - The shards that said nothing
fn fold(
    ask: &RunningAsk,
    scans: (Vec<RunningOp>, u64),
    shares: Vec<RunningShare>,
    silent: Vec<usize>,
) -> Result<serde_json::Value, serde_json::Error> {
    if let RunningAsk::Stop { .. } = ask {
        let ended = shares.iter().map(|share| share.ended).sum();
        return serde_json::to_value(StopAnswer { found: ended > 0, ended });
    }
    let (mut operations, mut left_out) = scans;
    operations.extend(shares.into_iter().flat_map(|share| share.operations));
    // the longest running first, and as many as an answer holds
    operations.sort_by_key(|op| (std::cmp::Reverse(op.age_ms), op.id));
    left_out += operations.len().saturating_sub(RUNNING_MAX_ANSWERED) as u64;
    operations.truncate(RUNNING_MAX_ANSWERED);
    serde_json::to_value(RunningAnswer {
        operations,
        left_out,
        silent_shards: silent,
    })
}

impl<D: ShoalDatabase> Shard<D>
where
    [<<<D as ShoalDatabase>::ClientType as QuerySupport>::QueryKinds as Archive>::Archived]:
        rkyv::DeserializeUnsized<
            [<<D as ShoalDatabase>::ClientType as QuerySupport>::QueryKinds],
            rkyv::rancor::Strategy<rkyv::de::Pool, rkyv::rancor::Error>,
        >,
{
    /// Whose operations a connection may list and stop
    ///
    /// Everyone's for a cluster's admin, and where nobody is authenticated; its own alone for any other
    /// principal, as its grants are answered it ([F77](../../../../docs/src/features/authorization.md)). A
    /// standalone node names no admins, so a principal of one has its own.
    ///
    /// # Arguments
    ///
    /// * `principal` - Who the connection authenticated as, if it did
    fn viewer_of(&self, principal: Option<&str>) -> Viewer {
        match principal {
            None => Viewer::All,
            Some(name) if self.control.is_some() && self.map.get().admins.iter().any(|admin| admin == name) => Viewer::All,
            Some(name) => Viewer::Only(Arc::from(name)),
        }
    }

    /// Answer what this node is running, or stop one operation of it (F192)
    ///
    /// # Arguments
    ///
    /// * `tx` - The client's relay
    /// * `id` - The id the request was sent under
    /// * `principal` - Who the connection authenticated as, if it did
    /// * `request` - The request, a `Running` or a `Stop`
    #[instrument(name = "Shard::admin_running", skip_all, fields(kind = request.kind.name()))]
    pub(super) fn admin_running(
        &mut self,
        tx: AsyncSender<Reply>,
        id: Uuid,
        principal: Option<String>,
        request: &AdminRequest,
    ) {
        let viewer = self.viewer_of(principal.as_deref());
        let by: Option<Arc<str>> = principal.as_deref().map(Arc::from);
        let node = self
            .local
            .as_ref()
            .map_or(NodeId(Uuid::nil()), |local| local.borrow().node);
        let topology_version = self.map.get().version;
        let answer = move |outcome: Result<serde_json::Value, serde_json::Error>| AdminResponse {
            node,
            topology_version,
            outcome: outcome
                .map(AdminOutcome::Read)
                .map_err(|error| AdminError::new(ErrorCode::Internal, format!("what is running did not encode: {error}"))),
        };
        // a stop is audited as an operation that changes the cluster is, whatever it finds (F93)
        if let AdminKind::Stop { target } = &request.kind {
            event!(
                Level::INFO,
                msg = "admin operation",
                principal = principal.as_deref().unwrap_or("unauthenticated"),
                op = %request.op,
                kind = request.kind.name(),
                target = ?target,
            );
        }
        let ask = match &request.kind {
            // a scan is on the node's board, so no shard is asked
            AdminKind::Stop { target: RunningId::Scan(scan) } => {
                let stopped = self.comms.running().stop(*scan, &viewer, by, Instant::now());
                self.answer_admin(&tx, id, &answer(serde_json::to_value(stopped)));
                return;
            }
            AdminKind::Stop { target: RunningId::Read { client, bundle } } => RunningAsk::Stop {
                client: *client,
                bundle: *bundle,
                by,
            },
            _ => RunningAsk::List,
        };
        // the scans now, and each shard's split reads as it answers
        let scans = match &ask {
            RunningAsk::List => self.comms.running().list(&viewer, Instant::now()),
            RunningAsk::Stop { .. } => (Vec::new(), 0),
        };
        let shards = self.comms.shard_count();
        let (reply, answers) = kanal::bounded(shards.max(1));
        for shard in 0..shards {
            let call = RunningCall {
                ask: ask.clone(),
                viewer: viewer.clone(),
                reply: reply.clone(),
            };
            // a shard whose loop is gone answers nothing, and is named as silent
            if let Ok((shard_tx, _)) = self.comms.get_shards_channels(shard) {
                let _ = shard_tx.try_send(crate::server::messages::ServerMsg::Running(Box::new(call)));
            }
        }
        drop(reply);
        glommio::spawn_local(async move {
            let mut silent: Vec<usize> = (0..shards).collect();
            let mut shares = Vec::with_capacity(shards);
            let until = Instant::now() + SHARDS_WAIT;
            // the receive is kept, never raced bare (Resolved #152)
            let mut answers = KeptReceiver::new(answers.to_async());
            while !silent.is_empty() {
                let left = until.saturating_duration_since(Instant::now());
                let Ok(Ok(share)) = glommio::timer::timeout(left, async { Ok(answers.next().await) }).await else {
                    break;
                };
                silent.retain(|shard| *shard != share.shard);
                shares.push(share);
            }
            match serde_json::to_vec(&answer(fold(&ask, scans, shares, silent))) {
                Ok(json) => {
                    let _ = tx.send(control_reply(id, ReplyKind::Admin, &json)).await;
                }
                Err(error) => event!(Level::ERROR, msg = "an admin answer did not encode", ?error),
            }
        })
        .detach();
    }

    /// Answer what this shard's split reads are, or end one bundle's (F192)
    ///
    /// # Arguments
    ///
    /// * `call` - What is asked, for whom, and where the share goes
    #[instrument(name = "Shard::handle_running", skip_all, err(Debug))]
    pub(super) async fn handle_running(&mut self, call: RunningCall) -> Result<(), ServerError> {
        let RunningCall { ask, viewer, reply } = call;
        let mut share = RunningShare {
            shard: self.shard_id,
            ..RunningShare::default()
        };
        match ask {
            RunningAsk::List => share.operations = self.split_reads(&viewer),
            RunningAsk::Stop { client, bundle, by } => {
                share.ended = self.stop_reads(&viewer, client, bundle, by.as_deref()).await?;
            }
        }
        // whoever asked may have stopped waiting, which is nobody to tell
        let _ = reply.try_send(share);
        Ok(())
    }

    /// The reads this shard split that are still owed an answer, a bundle each, that somebody may see
    ///
    /// # Arguments
    ///
    /// * `viewer` - Who asks
    fn split_reads(&self, viewer: &Viewer) -> Vec<RunningOp> {
        let now = Stamp::now();
        // a bundle's queries are one operation, since they are stopped as one
        let mut bundles: BTreeMap<(Uuid, Uuid), (RunningOp, u32, u32)> = BTreeMap::new();
        for ((bundle, _), gather) in self.gathering.iter() {
            let principal = self.principals.get(&gather.client);
            // the object layer's own reads are of a bucket's generated tables, which no client asked
            if gather.table.bucket().is_some() || !viewer.sees(principal.map(String::as_str)) {
                continue;
            }
            let (_, arrived, owed) = bundles.entry((gather.client, *bundle)).or_insert_with(|| {
                let op = RunningOp {
                    id: RunningId::Read {
                        client: gather.client,
                        bundle: *bundle,
                    },
                    kind: RunningKind::Read,
                    on: <D::ClientType as QuerySupport>::table_names()
                        .get(gather.table.position())
                        .map_or_else(String::new, |name| (*name).to_owned()),
                    principal: principal.cloned(),
                    client: gather.client,
                    age_ms: now.since(gather.began) / 1_000_000,
                    idle_ms: 0,
                    progress: RunningProgress::Shares { arrived: 0, owed: 0 },
                };
                (op, 0, 0)
            });
            // a bundle's shares are at most its frame's queries, which fit
            *arrived += u32::try_from(gather.arrived()).unwrap_or(u32::MAX);
            *owed += u32::try_from(gather.slots.len()).unwrap_or(u32::MAX);
        }
        bundles
            .into_values()
            .map(|(op, arrived, owed)| RunningOp {
                progress: RunningProgress::Shares { arrived, owed },
                ..op
            })
            .collect()
    }

    /// End a bundle's split reads: each answered `Stopped` now, and what of it has not run never run
    ///
    /// Returns how many were ended, none where this shard did not split the bundle or whoever asked may
    /// not see it.
    ///
    /// # Arguments
    ///
    /// * `viewer` - Whose reads may be ended
    /// * `client` - The connection the bundle arrived on
    /// * `bundle` - The bundle
    /// * `by` - Who stops it, if they authenticated
    async fn stop_reads(
        &mut self,
        viewer: &Viewer,
        client: Uuid,
        bundle: Uuid,
        by: Option<&str>,
    ) -> Result<u32, ServerError> {
        if !viewer.sees(self.principals.get(&client).map(String::as_str)) {
            return Ok(0);
        }
        let taken = self.gathering.take_bundle(client, bundle);
        // every attempt of it so far is covered, and a retry sent after this is not
        let Some(before) = taken.iter().map(|(_, gather)| gather.attempt + 1).max() else {
            return Ok(0);
        };
        // the shares not yet run are refused by every shard here, and by every peer they went to
        let lifetime = self.conf.networking.query_deadline.duration().saturating_mul(2).as_nanos();
        let until = Stamp::now().plus_nanos(u64::try_from(lifetime).unwrap_or(u64::MAX));
        self.comms.cancels().record_stop(client, bundle, before, until);
        self.forward_cancel(client, bundle, before);
        let why = match by {
            Some(by) => format!("this read was stopped by {by}"),
            None => "this read was stopped by another client".to_owned(),
        };
        let mut ended = 0;
        for ((bundle, index), gather) in taken {
            // nothing owed for it is waited on any more, and a share that comes is late
            if let Some(peers) = self.peers.as_mut() {
                peers.forget(bundle, index as u64);
            }
            let error = ResponseError::new(ErrorCode::Stopped, why.clone());
            let response = <D::ClientType as QuerySupport>::failed(gather.table, bundle, index, gather.end, error);
            let mut stamps = gather.stamps;
            stamps.mark_exec_done();
            self.reply(gather.client, bundle, gather.attempt, gather.span, stamps, response)
                .await?;
            ended += 1;
        }
        Ok(ended)
    }
}
