//! Handles communication between shoal shards and nodes

use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

use kanal::{AsyncReceiver, AsyncSender};

use crate::server::cancel::CancelBoard;
use crate::server::control::stats::NodeStatsTracker;
use crate::server::database::ShoalDatabase;
use crate::server::errors::ShoalError;
use crate::server::messages::ServerMsg;
use crate::server::running::RunningBoard;
use crate::server::shard::ShardContact;
use crate::server::ServerError;

/// Handles communication between shoal shards
pub(super) struct Comms<S: ShoalDatabase> {
    /// A vec of channels to each shard
    shards: Vec<(AsyncSender<ServerMsg<S>>, AsyncReceiver<ServerMsg<S>>)>,
    /// How many messages each shard's loop has drained from its channel into its inbox and not yet handled, which
    /// its queue's length counts beside its channel's ([F174](../../../docs/src/features/latency-levels-in-the-shard.md))
    held: Vec<Arc<AtomicUsize>>,
    /// The bundles this node's clients cancelled, which every shard reads rather than is told
    /// ([F75](../../../docs/src/features/client-cancel.md))
    cancels: Arc<CancelBoard>,
    /// The scans this node is reading pages of, which any shard lists and stops
    /// ([F192](../../../docs/src/features/running-operations.md))
    running: Arc<RunningBoard>,
    /// What a standalone node's rates are taken from, whichever shard a read of them reaches
    /// ([F182](../../../docs/src/features/standalone-stats.md))
    figures: Arc<Mutex<NodeStatsTracker>>,
}

/// # Safety
///
/// This is done to allow kanal mesh to be setup. This is only used internally
/// to Shoal and every variant is Send other then the partition variant which
/// is never sent across threads and that must be upheld by shoal developers
/// by ensuring that loaders only have a channel to their current shard. Loaders
/// should only load data for their shard and no others.
unsafe impl<D: ShoalDatabase> Send for Comms<D> where D::TableNames: Send {}

impl<S: ShoalDatabase> Comms<S> {
    /// Create a new comms object for this node
    ///
    /// # Arguments
    ///
    /// * `shard_count` - The number of shards on this node
    pub fn with_capacity(shard_count: usize) -> Self {
        // create all of the channels for the shards on this nodes
        let shards = (0..shard_count).map(|_| kanal::unbounded_async()).collect();
        // and what each shard's loop holds of them, none yet
        let held = (0..shard_count).map(|_| Arc::new(AtomicUsize::new(0))).collect();
        // and the one board of cancels they all read
        let cancels = Arc::new(CancelBoard::default());
        // and of the scans they read pages of
        let running = Arc::new(RunningBoard::default());
        // and the readings a standalone node's rates are taken from
        let figures = Arc::new(Mutex::new(NodeStatsTracker::default()));
        Comms { shards, held, cancels, running, figures }
    }

    /// What a standalone node's rates are taken from, shared by every shard of the node (F182)
    ///
    /// Ticked only by a read of the node's figures. A cluster node's are its control thread's, and
    /// this one stays empty there.
    #[must_use]
    pub fn figures(&self) -> &Arc<Mutex<NodeStatsTracker>> {
        &self.figures
    }

    /// The scans this node is reading pages of, shared by every shard of the node (F192)
    #[must_use]
    pub fn running(&self) -> &Arc<RunningBoard> {
        &self.running
    }

    /// How many shards this node has
    #[must_use]
    pub fn shard_count(&self) -> usize {
        self.shards.len()
    }

    /// The bundles this node's clients cancelled, shared by every shard of the node
    #[must_use]
    pub fn cancels(&self) -> &Arc<CancelBoard> {
        &self.cancels
    }

    /// Send a message to a shard on this node
    ///
    /// The mesh reaches this node's shards and nothing else. A remote contact is refused rather
    /// than reached: it goes through the shard's peer links, and a caller that handed one here
    /// has a routing bug ([F38](../../../docs/src/features/inter-node-transport.md)).
    ///
    /// * `shard` - The shard to send this message too
    pub async fn send(
        &mut self,
        contact: &ShardContact,
        msg: ServerMsg<S>,
    ) -> Result<(), ServerError> {
        // if this shard is on our node then send it directly over that shards channel
        match contact {
            ShardContact::Local(shard) => {
                // try to get this servers sender
                match self.shards.get(*shard) {
                    // send this message to the correct shard
                    Some((sender, _)) => sender.send(msg).await?,
                    // this is not a known shard, which fails this message rather than the shard
                    None => {
                        return Err(ServerError::Shoal(ShoalError::UnknownShard {
                            shard: *shard,
                        }))
                    }
                }
            }
            // a remote shard is not on the mesh
            ShardContact::Remote { node, shard } => {
                return Err(ServerError::Shoal(ShoalError::NotLocal {
                    node: *node,
                    shard: *shard,
                }));
            }
        }
        Ok(())
    }

    /// How many messages wait on one shard's queue right now
    ///
    /// What the admission bound is judged against
    /// ([Resolved #15](../../../docs/src/appendix/resolved/shard-mesh-admission.md)); zero for
    /// a shard this mesh does not know. A shard's loop drains its channel into its inbox by level at each turn, so
    /// what waits is what its channel holds and what its inbox holds together
    /// ([F174](../../../docs/src/features/latency-levels-in-the-shard.md)).
    ///
    /// # Arguments
    ///
    /// * `shard` - The shard
    #[must_use]
    pub fn queued(&self, shard: usize) -> usize {
        // the channel's length, and what the loop drained from it and has not yet handled
        let channel = self.shards.get(shard).map_or(0, |(sender, _)| sender.len());
        let held = self.held.get(shard).map_or(0, |held| held.load(Ordering::Relaxed));
        channel + held
    }

    /// The count a shard's inbox keeps of what it holds, which [`Comms::queued`] reads beside its channel's length
    ///
    /// # Arguments
    ///
    /// * `shard` - The shard
    ///
    /// # Errors
    ///
    /// A shard this mesh does not know.
    pub fn held(&self, shard: usize) -> Result<Arc<AtomicUsize>, ServerError> {
        // the shard's own count
        match self.held.get(shard) {
            Some(held) => Ok(held.clone()),
            None => Err(ServerError::Shoal(ShoalError::UnknownShard { shard })),
        }
    }

    /// Get a shards channels
    ///
    /// # Arguments
    ///
    /// * `shard` - The index of the shard to get our channels for
    pub fn get_shards_channels(
        &self,
        shard: usize,
    ) -> Result<(AsyncSender<ServerMsg<S>>, AsyncReceiver<ServerMsg<S>>), ServerError> {
        // get this shards channel
        match self.shards.get(shard) {
            Some((tx, rx)) => Ok((tx.clone(), rx.clone())),
            None => Err(ServerError::Shoal(ShoalError::UnknownShard { shard })),
        }
    }

    /// Broadcast a message to all shards
    ///
    /// A message that is only ever sent to one shard is refused before any shard is sent
    /// anything, rather than panicking part way through the broadcast.
    ///
    /// # Arguments
    ///
    /// * `msg` - The message to send every shard a copy of
    pub async fn broadcast(&self, msg: &ServerMsg<S>) -> Result<(), ServerError> {
        // broadcast our message to every shard that we have a channel for
        for (tx, _) in &self.shards {
            // copy this message for this shard, if it is a message every shard may be sent
            let copy = msg
                .try_clone()
                .map_err(|why| ServerError::Shoal(ShoalError::NotBroadcast { why }))?;
            tx.send(copy).await?;
        }
        Ok(())
    }
}

impl<S: ShoalDatabase> Clone for Comms<S> {
    /// Clone the channels to every shard on this node
    fn clone(&self) -> Self {
        Comms {
            shards: self.shards.clone(),
            held: self.held.clone(),
            cancels: self.cancels.clone(),
            running: self.running.clone(),
            figures: self.figures.clone(),
        }
    }
}
