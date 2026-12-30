//! The cluster tab: what a cluster looks like to an operator, and the operations they run on it
//!
//! A cluster tab polls the node its client reached for the admin frames every second -
//! `Members`, `Readiness`, `Replication`, `Plans`, `Backups`, `Recoveries` - and draws one
//! model built from them ([`model::ClusterModel`]): every member with its phase, health,
//! grace, weight, bytes and wire version; the desired and active factor; the under-replicated
//! sets; the groups this node hosts and leads and its widest lag; what is installing and
//! quarantined; every open plan with its blocked reason; the recoveries; the activated wire.
//! Its command line takes an operation ([`actions::ClusterAction`]), renders a preview naming
//! the identity it touches, what will move and the boundary that cannot be undone, submits it
//! on a second `Enter`, and follows the record by operation id until it is done
//! ([F50](../../docs/src/features/cluster-operations.md)).
//!
//! Since [F52](../../docs/src/features/cluster-stats.md) a node that advertises `stats` in its
//! `Members` frame is also asked for every member's figures, from the leader, and the tab draws
//! them under the model ([`stats::StatsModel`]).
//!
//! Nothing here draws: the model renders itself to lines and the app puts them in the tab's
//! content, so every decision can be tested without a terminal.

pub mod actions;
pub mod catchup;
pub mod model;
pub mod stats;

pub use actions::{ClusterAction, Follow};
pub use model::{ClusterModel, MemberRow};
pub use stats::StatsModel;

use shoal::Shoal;
use shoal::shared::traits::QuerySupport;
use std::sync::Arc;
use uuid::Uuid;

/// Poll the frames a cluster tab draws, and build the model from them
///
/// Shared by the tab's poller and `shoaladm`, which waits on the same model
/// ([F51](../../docs/src/features/cluster-deployment.md)).
///
/// # Arguments
///
/// * `shoal` - The client to poll through
pub async fn poll<S>(shoal: &Arc<Shoal<S>>) -> Result<ClusterModel, String>
where
    S: QuerySupport + Send + Sync + 'static,
{
    use shoal::shared::protocol::admin::{AdminKind, AdminOutcome, AdminRequest};
    // one read per frame, each answered as the json the node built for it
    let mut frames = Vec::with_capacity(6);
    for kind in [
        AdminKind::Members,
        AdminKind::Readiness,
        AdminKind::Replication,
        AdminKind::Plans,
        AdminKind::Backups,
        AdminKind::Recoveries,
    ] {
        let name = kind.name();
        let response = shoal
            .admin(&AdminRequest {
                op: Uuid::new_v4(),
                expected_version: 0,
                kind,
            })
            .await
            .map_err(|error| format!("{name}: {error:?}"))?;
        match response.outcome {
            Ok(AdminOutcome::Read(value)) => frames.push(value),
            Ok(other) => return Err(format!("{name} answered {other:?}")),
            Err(error) => return Err(format!("{name}: {} ({:?})", error.msg, error.code())),
        }
    }
    let mut model = ClusterModel::from_frames(
        &frames[0], &frames[1], &frames[2], &frames[3], &frames[4], &frames[5],
    );
    // and the pools, from a node that says it answers them, which never fails the poll (F93)
    if model.answers("pool_status") {
        let response = shoal
            .admin(&AdminRequest {
                op: Uuid::new_v4(),
                expected_version: 0,
                kind: AdminKind::PoolStatus,
            })
            .await;
        if let Ok(response) = response {
            if let Ok(AdminOutcome::Read(value)) = response.outcome {
                model.pools = actions::pool_summary(&value);
            }
        }
    }
    Ok(model)
}

/// Read one of the cluster's admin views
///
/// Shared by the bench's events and the catch-up's [`catchup::Judge`], so one read means the same
/// to both.
///
/// # Arguments
///
/// * `admin` - A client of a member
/// * `kind` - The read
///
/// # Errors
///
/// When the read was not sent, was refused, or was answered with something other than a read.
pub async fn read<S>(admin: &Arc<Shoal<S>>, kind: shoal::shared::protocol::admin::AdminKind) -> color_eyre::Result<shoal::serde_json::Value>
where
    S: QuerySupport + Send + Sync + 'static,
{
    use color_eyre::eyre::eyre;
    use shoal::shared::protocol::admin::{AdminOutcome, AdminRequest};
    // the read's name, for every error it can end in
    let name = kind.name();
    let response = admin
        .admin(&AdminRequest {
            op: Uuid::new_v4(),
            expected_version: 0,
            kind,
        })
        .await
        .map_err(|error| eyre!("{name}: {error:?}"))?;
    // only a read's answer is the view
    match response.outcome {
        Ok(AdminOutcome::Read(value)) => Ok(value),
        Ok(other) => Err(eyre!("{name} answered {other:?}")),
        Err(error) => Err(eyre!("{name}: {} ({:?})", error.msg, error.code())),
    }
}

/// Poll the frames a cluster tab draws, and the leader's figures under them when the node
/// answers them
///
/// A failed figures read never fails the poll: its reason is drawn where the figures would be.
///
/// # Arguments
///
/// * `shoal` - The client to poll through
pub async fn poll_with_stats<S>(shoal: &Arc<Shoal<S>>) -> Result<ClusterModel, String>
where
    S: QuerySupport + Send + Sync + 'static,
{
    // the model as every build draws it
    let mut model = poll(shoal).await?;
    // and the figures, only from a node that says it answers them
    if model.answers("stats") {
        model.stats = match stats::routed_stats(shoal).await {
            Ok(figures) => figures.compact_lines(),
            Err(error) => vec![String::new(), format!("stats could not be read: {error}")],
        };
    }
    Ok(model)
}

/// What a followed operation's record said when it was read
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct FollowedRecord {
    /// The lines it is drawn as
    pub lines: Vec<String>,
    /// Whether nothing more will happen
    pub done: bool,
    /// What it says went wrong, if anything did
    pub trouble: Option<String>,
}

/// Read a followed operation's record once, as its lines and whether it is done
///
/// # Arguments
///
/// * `shoal` - The client to read through
/// * `op` - The operation
/// * `follow` - How its record is read
pub async fn follow_once<S>(
    shoal: &Arc<Shoal<S>>,
    op: Uuid,
    follow: Follow,
) -> Result<(Vec<String>, bool), String>
where
    S: QuerySupport + Send + Sync + 'static,
{
    follow_record(shoal, op, follow).await.map(|record| (record.lines, record.done))
}

/// Read a followed operation's record once, with what it says went wrong
///
/// # Arguments
///
/// * `shoal` - The client to read through
/// * `op` - The operation
/// * `follow` - How its record is read
pub async fn follow_record<S>(
    shoal: &Arc<Shoal<S>>,
    op: Uuid,
    follow: Follow,
) -> Result<FollowedRecord, String>
where
    S: QuerySupport + Send + Sync + 'static,
{
    use shoal::shared::protocol::admin::{AdminOutcome, AdminRequest};
    let Some(kind) = follow.status(op) else {
        return Ok(FollowedRecord { done: true, ..FollowedRecord::default() });
    };
    let response = shoal
        .admin(&AdminRequest {
            op: Uuid::new_v4(),
            expected_version: 0,
            kind,
        })
        .await
        .map_err(|error| format!("{error:?}"))?;
    match response.outcome {
        Ok(AdminOutcome::Read(record)) => Ok(FollowedRecord {
            lines: follow.render(op, &record),
            done: follow.is_done(&record),
            trouble: follow.trouble(&record),
        }),
        Ok(other) => Err(format!("the record read answered {other:?}")),
        Err(error) => Err(format!("{} ({:?})", error.msg, error.code())),
    }
}
