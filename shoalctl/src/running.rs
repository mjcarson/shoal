//! What the cluster is running, read again while a tab shows it, and a stop of one operation
//! ([F176](../../docs/src/features/running-operations.md))

use kanal::AsyncSender;
use shoal::client::running::ClusterStop;
use shoal::client::{Errors, Shoal};
use shoal::shared::protocol::error::ErrorCode;
use shoal::shared::protocol::running::RunningId;
use shoal::traits::QuerySupport;
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::watch;
use uuid::Uuid;

use crate::AppEvent;
use crate::figures::read_while_shown;

/// How long is left between two reads of what is running
pub const EVERY: Duration = Duration::from_secs(2);

/// Say why the members could not be asked, and what to do where their cluster is too old to be
///
/// # Arguments
///
/// * `error` - What the client was told
fn told(error: &Errors) -> String {
    match error {
        Errors::Server { code: ErrorCode::WireVersion, msg, .. } => {
            format!("{msg}; `shoaladm upgrade --activate` activates it once every node is upgraded")
        }
        Errors::Server { msg, .. } => msg.clone(),
        other => other.to_string(),
    }
}

/// Read what the cluster is running every other second while a tab shows it, until it is closed
///
/// # Arguments
///
/// * `shoal` - The client to read through
/// * `tab_id` - The tab
/// * `shown` - Whether the tab is shown
/// * `app_tx` - Where each answer goes
pub async fn poll<S>(shoal: Arc<Shoal<S>>, tab_id: Uuid, shown: watch::Receiver<bool>, app_tx: AsyncSender<AppEvent<S>>)
where
    S: QuerySupport + Send + Sync + 'static,
{
    let ask = || async { shoal.running().await.map_err(|error| told(&error)) };
    read_while_shown(ask, shown, EVERY, app_tx, |answer| AppEvent::Running { tab_id, answer }).await;
}

/// Stop an operation on every member
///
/// # Arguments
///
/// * `shoal` - The client to ask through
/// * `id` - The operation
///
/// # Errors
///
/// Why no member could be asked, as it is said.
pub async fn stop<S: QuerySupport>(shoal: &Shoal<S>, id: RunningId) -> Result<ClusterStop, String> {
    shoal.stop(id).await.map_err(|error| told(&error))
}
