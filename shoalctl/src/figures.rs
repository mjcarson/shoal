//! What each table and bucket holds, as the cluster's own figures say it
//!
//! A `Stats` read ([F52](../../docs/src/features/cluster-stats.md)) answers every member's partitions and bytes a table,
//! and its objects and bytes a bucket, with no scan. [`Read`] sums them over the members, [`Figures`] keeps the last
//! sum that is of them all, and [`poll`] reads them again while the schema's sidebar is shown. A stats tab is given each
//! answer whole, by [`poll_stats`].

use kanal::AsyncSender;
use shoal::client::Shoal;
use shoal::shared::identity::NodeId;
use shoal::traits::QuerySupport;
use shoaladm::cluster::StatsModel;
use shoaladm::cluster::stats::{duration, live, routed_stats};
use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::{Duration, Instant};
use tokio::sync::watch;
use uuid::Uuid;

use crate::AppEvent;

/// How long is left between two reads of the figures
const EVERY: Duration = Duration::from_secs(5);

/// How long is left between two reads of a stats tab's figures, as `shoaladm stats` leaves
pub const STATS_EVERY: Duration = Duration::from_secs(2);

/// How long a read goes unanswered before the figures it is to replace are said to be stale
const SILENT: Duration = Duration::from_secs(10);

/// What one table or bucket holds, as far as it has been counted
///
/// A table's partitions are counted once they are compacted, and a bucket's objects at its next reclamation pass, so a zero
/// is one that holds nothing or one not counted yet, and nothing says which.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct Holding {
    /// Its partitions, or a bucket's objects
    pub count: u64,
    /// Its bytes
    pub bytes: u64,
}

impl Holding {
    /// Whether anything of it was counted
    #[must_use]
    pub fn is_counted(&self) -> bool {
        self.count > 0
    }

    /// Add what one member leads of it
    ///
    /// # Arguments
    ///
    /// * `count` - The partitions or the objects
    /// * `bytes` - Their bytes
    fn add(&mut self, count: u64, bytes: u64) {
        self.count += count;
        self.bytes += bytes;
    }
}

/// One read of the figures, summed over the members
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Read {
    /// What each table holds, by its name; one no member spoke of is not here
    pub tables: BTreeMap<String, Holding>,
    /// What each bucket holds, by its name; one no member spoke of is not here
    pub buckets: BTreeMap<String, Holding>,
    /// Whose figures are missing from the sums, if anyone's are
    pub missing: Option<String>,
}

impl Read {
    /// Sum a `Stats` answer over its members
    ///
    /// Only what each member leads is counted, so that a row is counted once and not once a replica. A member whose
    /// figures are old is left out: whoever leads its groups by now counts them.
    ///
    /// # Arguments
    ///
    /// * `model` - The answer
    #[must_use]
    pub fn of(model: &StatsModel) -> Self {
        let mut read = Read::default();
        let mut unread = Vec::new();
        for member in &model.view.members {
            let Some(stats) = live(member) else {
                unread.push(model.label(&member.node));
                continue;
            };
            for table in &stats.tables {
                read.tables.entry(table.table.clone()).or_default().add(table.partitions_led, table.bytes_led);
            }
            // an object is counted by the one member that leads its entry already
            for (bucket, figures) in &stats.buckets {
                read.buckets.entry(bucket.clone()).or_default().add(figures.objects, figures.bytes);
            }
        }
        read.missing = match (model.view.is_leader_view(), &model.note, unread.as_slice()) {
            // any other node holds its own figures alone
            (false, Some(note), _) => Some(note.clone()),
            (false, None, _) => Some("the node reached does not lead".to_owned()),
            (true, _, []) => None,
            (true, _, [one]) => Some(format!("{one} cannot be read")),
            (true, _, many) => Some(format!("{} of {} members cannot be read", many.len(), model.view.members.len())),
        };
        read
    }
}

/// The figures shown, and how far they can be believed
#[derive(Debug, Clone, Default)]
pub struct Figures {
    /// The read shown and when it was answered, once there is one
    shown: Option<(Read, Instant)>,
    /// Why the reads since could not replace it, if they could not
    trouble: Option<String>,
}

impl Figures {
    /// Take what a read came to
    ///
    /// A sum over every member replaces whatever is shown. One that is missing a member replaces only another such, so
    /// that a member that cannot be read never makes a table look smaller than it is, and a failed read replaces nothing.
    ///
    /// # Arguments
    ///
    /// * `read` - The read, or why there is none
    pub fn settle(&mut self, read: Result<Read, String>) {
        let whole = matches!(&self.shown, Some((shown, _)) if shown.missing.is_none());
        match read {
            Ok(Read { missing: Some(missing), .. }) if whole => self.trouble = Some(missing),
            Ok(read) => {
                self.shown = Some((read, Instant::now()));
                self.trouble = None;
            }
            Err(error) => self.trouble = Some(error),
        }
    }

    /// Whether what is shown is of every member, as of the last read
    #[must_use]
    pub fn current(&self) -> bool {
        self.trouble.is_none() && matches!(&self.shown, Some((read, _)) if read.missing.is_none())
    }

    /// What a table holds, if that is known
    ///
    /// # Arguments
    ///
    /// * `name` - The table
    #[must_use]
    pub fn table(&self, name: &str) -> Option<Holding> {
        self.shown.as_ref().and_then(|(read, _)| read.tables.get(name)).copied()
    }

    /// What a bucket holds, if that is known
    ///
    /// # Arguments
    ///
    /// * `name` - The bucket
    #[must_use]
    pub fn bucket(&self, name: &str) -> Option<Holding> {
        self.shown.as_ref().and_then(|(read, _)| read.buckets.get(name)).copied()
    }

    /// When the figures were read, and what is wrong with them if anything is
    #[must_use]
    pub fn standing(&self) -> String {
        let ago = |at: &Instant| match at.elapsed().as_secs() {
            secs @ 0..60 => format!("{secs}s ago"),
            secs => format!("{} ago", duration(secs * 1000)),
        };
        match (&self.shown, &self.trouble) {
            (None, None) => "reading figures…".to_owned(),
            (None, Some(why)) => format!("no figures: {why}"),
            (Some((_, at)), Some(why)) => format!("stale, read {}: {why}", ago(at)),
            (Some((Read { missing: Some(why), .. }, at)), None) => format!("partial, read {}: {why}", ago(at)),
            (Some((_, at)), None) => format!("read {}", ago(at)),
        }
    }
}

/// Read the figures every few seconds while the schema's sidebar is shown, until the UI is gone
///
/// # Arguments
///
/// * `shoal` - The client to read through
/// * `shown` - Whether the figures are shown
/// * `app_tx` - Where each read goes
pub async fn poll<S>(shoal: Arc<Shoal<S>>, shown: watch::Receiver<bool>, app_tx: AsyncSender<AppEvent<S>>)
where
    S: QuerySupport + Send + Sync + 'static,
{
    let post = |answer: Result<StatsModel, String>| AppEvent::Figures { read: answer.map(|model| Read::of(&model)) };
    read_while_shown(|| ask(&shoal), shown, EVERY, app_tx, post).await;
}

/// Read the figures every other second while a stats tab is shown, until it is closed
///
/// # Arguments
///
/// * `shoal` - The client to read through
/// * `names` - What the deployment called each node, for a member whose figures carry no hostname
/// * `tab_id` - The tab
/// * `shown` - Whether the tab is shown
/// * `app_tx` - Where each answer goes
pub async fn poll_stats<S>(
    shoal: Arc<Shoal<S>>,
    names: BTreeMap<NodeId, String>,
    tab_id: Uuid,
    shown: watch::Receiver<bool>,
    app_tx: AsyncSender<AppEvent<S>>,
) where
    S: QuerySupport + Send + Sync + 'static,
{
    let post = |answer: Result<StatsModel, String>| AppEvent::Stats {
        tab_id,
        answer: answer.map(|model| model.with_names(&names)),
    };
    read_while_shown(|| ask(&shoal), shown, STATS_EVERY, app_tx, post).await;
}

/// Ask the control leader for every member's figures
///
/// # Arguments
///
/// * `shoal` - The client to read through
async fn ask<S>(shoal: &Arc<Shoal<S>>) -> Result<StatsModel, String>
where
    S: QuerySupport + Send + Sync + 'static,
{
    // the read is named by where it is shown
    routed_stats(shoal).await.map_err(|error| error.strip_prefix("stats: ").unwrap_or(&error).to_owned())
}

/// Ask for something again and again while it is shown, until whoever shows it is gone
///
/// A read has no deadline of its own, and one dropped would leave the client waiting on its answer for good. So one that
/// goes unanswered is said to, and waited for still, and no other is sent meanwhile.
///
/// # Arguments
///
/// * `ask` - Asks for it, saying why where there is no answer
/// * `shown` - Whether it is shown
/// * `every` - How long is left between an answer and the next read
/// * `app_tx` - Where each answer goes
/// * `post` - The event an answer, or why there is none, is posted as
pub(crate) async fn read_while_shown<S, T, A, F, P>(
    ask: A,
    mut shown: watch::Receiver<bool>,
    every: Duration,
    app_tx: AsyncSender<AppEvent<S>>,
    post: P,
) where
    S: QuerySupport + Send + Sync + 'static,
    A: Fn() -> F,
    F: Future<Output = Result<T, String>>,
    P: Fn(Result<T, String>) -> AppEvent<S>,
{
    // nothing is read that nobody sees
    while shown.wait_for(|shown| *shown).await.is_ok() {
        let mut answer = std::pin::pin!(ask());
        let read = match tokio::time::timeout(SILENT, answer.as_mut()).await {
            Ok(read) => read,
            Err(_) => {
                let silent = Err(format!("no answer in {}s", SILENT.as_secs()));
                if app_tx.send(post(silent)).await.is_err() {
                    return;
                }
                answer.await
            }
        };
        if app_tx.send(post(read)).await.is_err() {
            return;
        }
        tokio::time::sleep(every).await;
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use shoal::serde_json::{self, json};

    /// The answer of a leader of three members, each leading a third of a table it holds whole, one of them the bucket's
    fn frame() -> serde_json::Value {
        let member = |at: u8, led: u64| {
            let id = format!("{at}{at}{at}{at}{at}{at}{at}{at}-0000-0000-0000-000000000000");
            json!({
                "node": id, "state": "up", "report_age_ms": 400,
                "stats": {
                    "node": id, "hostname": format!("node{at}"),
                    "tables": [
                        { "table": "Film", "partitions": 60, "bytes": 6000, "partitions_led": led, "bytes_led": led * 100 },
                        { "table": "Credit", "groups": 3 }
                    ],
                    "buckets": { "Posters": { "objects": led / 10, "bytes": led } }
                }
            })
        };
        json!({
            "source": "leader", "answered_by": "11111111-0000-0000-0000-000000000000",
            "members": [member(1, 10), member(2, 20), member(3, 30)]
        })
    }

    /// The figures of an answer
    ///
    /// # Arguments
    ///
    /// * `frame` - The answer
    fn read(frame: serde_json::Value) -> Read {
        Read::of(&StatsModel::new(serde_json::from_value(frame).expect("a view"), None))
    }

    /// Each table's and bucket's figures are its members' summed, every row counted once and not once a replica
    #[test]
    fn a_tables_figures_are_summed_over_the_members() {
        let read = read(frame());
        assert_eq!(read.missing, None);
        assert_eq!(read.tables["Film"], Holding { count: 60, bytes: 6000 });
        assert_eq!(read.buckets["Posters"], Holding { count: 6, bytes: 60 });
        // a table nothing was counted of may hold what is not compacted yet
        assert!(!read.tables["Credit"].is_counted());
        let mut figures = Figures::default();
        assert_eq!(figures.standing(), "reading figures…");
        figures.settle(Ok(read));
        assert!(figures.current());
        assert_eq!((figures.table("Reading"), figures.bucket("Film")), (None, None));
        assert_eq!(figures.standing(), "read 0s ago");
    }

    /// A standalone node's answer is every member's, though its one member is in no cluster and has no id
    #[test]
    fn a_standalone_nodes_figures_are_whole() {
        let nil = "00000000-0000-0000-0000-000000000000";
        let read = read(json!({
            "source": "leader", "answered_by": nil, "leader": nil,
            "members": [{
                "node": nil, "role": "standalone", "health": "up", "state": "up", "report_age_ms": 0,
                "stats": {
                    "node": nil, "hostname": "jove",
                    "tables": [{ "table": "Film", "tablets": 4096, "tablets_led": 4096, "partitions": 60, "bytes": 6000, "partitions_led": 60, "bytes_led": 6000 }]
                }
            }]
        }));
        assert_eq!(read.missing, None);
        assert_eq!(read.tables["Film"], Holding { count: 60, bytes: 6000 });
    }

    /// A member that cannot be read, however that shows, leaves the last figures of them all and marks them stale
    #[test]
    fn a_member_that_cannot_be_read_leaves_the_figures_stale() {
        // held no figures of, held old ones of, and a leader that is not the one answering
        let mut unheard = frame();
        unheard["members"][1]["stats"] = json!(null);
        let mut old = frame();
        old["members"][1]["stale"] = json!(true);
        let mut local = frame();
        local["source"] = json!("local");
        let troubles = [
            (Ok(read(unheard)), "22222222 cannot be read"),
            (Ok(read(old)), "node2 cannot be read"),
            (Ok(read(local)), "the node reached does not lead"),
            (Err("the connection is lost".to_owned()), "the connection is lost"),
        ];
        for (trouble, why) in troubles {
            let mut figures = Figures::default();
            figures.settle(Ok(read(frame())));
            figures.settle(trouble);
            assert_eq!(figures.table("Film"), Some(Holding { count: 60, bytes: 6000 }), "{why}");
            assert_eq!(figures.bucket("Posters"), Some(Holding { count: 6, bytes: 60 }), "{why}");
            assert!(!figures.current());
            assert_eq!(figures.standing(), format!("stale, read 0s ago: {why}"));
            // until every member is read again
            figures.settle(Ok(read(frame())));
            assert!(figures.current());
        }
    }

    /// With no figures of every member yet, those of the ones that can be read are shown for what they are
    #[test]
    fn figures_that_lack_a_member_are_marked_partial() {
        let mut frame = frame();
        frame["members"][2]["stale"] = json!(true);
        let mut figures = Figures::default();
        figures.settle(Err("no answer".to_owned()));
        assert_eq!((figures.table("Film"), figures.standing()), (None, "no figures: no answer".to_owned()));
        figures.settle(Ok(read(frame.clone())));
        assert_eq!(figures.table("Film"), Some(Holding { count: 30, bytes: 3000 }));
        assert!(!figures.current());
        assert_eq!(figures.standing(), "partial, read 0s ago: node3 cannot be read");
        // two of them are counted, and a newer read of some replaces an older one
        frame["members"][1]["stale"] = json!(true);
        figures.settle(Ok(read(frame)));
        assert_eq!(figures.table("Film"), Some(Holding { count: 10, bytes: 1000 }));
        assert!(figures.standing().ends_with("2 of 3 members cannot be read"));
    }
}
