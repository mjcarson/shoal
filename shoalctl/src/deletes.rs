//! Objects deleted from a bucket
//!
//! A delete is one task that has its objects deleted several at once, each by its path. It carries no bytes, so more of them are
//! sent at once than of a transfer that does.
//!
//! # Invariants
//!
//! **Nothing is deleted that was not asked for.** What is sent is what was previewed: each object by its path, and with a tree
//! that was not read whole, every object of the directories the preview named ([`crate::source`]).
//!
//! **An object that is gone already is no failure.** What was asked for is so, whoever did it. It is also what a delete made
//! again says, once its first answer was lost.
//!
//! **A delete that was sent is waited for when the rest are cancelled**, since only its answer says whether the object is there.

use futures::StreamExt;
use futures::stream::FuturesUnordered;
use kanal::AsyncSender;
use shoal::client::Shoal;
use shoal::shared::identity::BucketId;
use shoal::traits::QuerySupport;
use std::sync::Arc;
use std::sync::atomic::Ordering;
use tokio::sync::{Semaphore, watch};
use uuid::Uuid;

use crate::AppEvent;
use crate::components::{Picked, PickedObject, refusal};
use crate::source::{Wanted, source};
use crate::tasks;
use crate::transfers::{Change, Origin, Progress, Started, Stop, Transfers, Way};
use crate::uploads::ends_all;

/// How many objects are deleted at once, of every delete together, as decided with the user (2026-12-23)
pub const AT_ONCE: usize = 64;

/// Why an object was not deleted
#[derive(Debug)]
enum Refused {
    /// This one was not, and the others may be
    Object(String),
    /// Nothing more can be
    Delete(String),
    /// The delete was asked to stop before this was sent
    Stopped,
}

impl Transfers {
    /// Start a delete, those transfers that have ended cleared away
    ///
    /// This sends it. What was asked for is held to the write guard before this is called ([`crate::guard`]).
    ///
    /// # Arguments
    ///
    /// * `shoal` - The client to write through
    /// * `app_tx` - Where its end goes
    /// * `from` - The tab it is started from
    /// * `picked` - What to delete
    /// * `target` - What that is, as it is shown
    pub(crate) fn delete<S>(
        &mut self,
        shoal: &Arc<Shoal<S>>,
        app_tx: &AsyncSender<AppEvent<S>>,
        from: Origin,
        picked: Picked,
        target: String,
    ) where
        S: QuerySupport + Send + Sync + 'static,
        S::QueryKinds: Send,
        S::ResponseKinds: Send,
        <S::ResponseKinds as rkyv::Archive>::Archived: Send,
    {
        let (id, bucket) = (Uuid::new_v4(), picked.bucket);
        let wanted = picked.wanted();
        let progress = Arc::new(Progress::new(Way::Delete, &wanted.objects, wanted.directories.is_empty()));
        let ask = Arc::new(watch::Sender::new(false));
        let app_tx = app_tx.clone();
        let post = move |outcome| async move {
            // with the UI gone there is nobody to tell
            let _ = app_tx.send(AppEvent::Transferred { id, outcome }).await;
        };
        let client = shoal.clone();
        let (counted, turns, asked) = (progress.clone(), self.deletes.clone(), ask.clone());
        let answered = post.clone();
        let work = async move {
            let outcome = run(&client, bucket, wanted, &counted, &turns, &asked).await;
            answered(outcome).await;
        };
        let task = tasks::spawn(work, move |said| post(Err(said)));
        self.begin(Started { id, from, bucket: Some(bucket), target, progress, stop: Stop::Ask(ask, task) });
    }
}

/// Delete each object, several at once, counting what came of each
///
/// # Arguments
///
/// * `shoal` - The client to write through
/// * `bucket` - The bucket they are in
/// * `wanted` - What to delete
/// * `progress` - Where what came of each is counted
/// * `turns` - A turn for each object that may be deleted at once
/// * `ask` - Says that it is to stop, which this does itself once nothing more can be deleted
async fn run<S>(
    shoal: &Shoal<S>,
    bucket: BucketId,
    wanted: Wanted,
    progress: &Progress,
    turns: &Semaphore,
    ask: &watch::Sender<bool>,
) -> Result<(), String>
where
    S: QuerySupport + Send + Sync + 'static,
    S::QueryKinds: Send,
    S::ResponseKinds: Send,
    <S::ResponseKinds as rkyv::Archive>::Archived: Send,
{
    let objects = shoal.objects(bucket);
    // delete one, handing it back with whether it was there
    let one = |object: PickedObject| async move {
        let mut asked = ask.subscribe();
        // a turn may be another delete's for a long time, and a cancel is not kept waiting for it
        let turn = tokio::select! {
            biased;
            _ = asked.wait_for(|asked| *asked) => return (object, Err(Refused::Stopped)),
            turn = turns.acquire() => turn,
        };
        let Ok(_turn) = turn else { return (object, Err(Refused::Stopped)) };
        let deleted = objects.delete(&object.path).await.map_err(|error| match ends_all(&error) {
            true => Refused::Delete(refusal(&error)),
            false => Refused::Object(refusal(&error)),
        });
        (object, deleted)
    };
    let mut found = std::pin::pin!(source(objects, wanted, progress));
    let mut asked = ask.subscribe();
    let mut running = FuturesUnordered::new();
    let (mut found_all, mut ended) = (false, Ok(()));
    loop {
        // none is begun once it is to stop
        let stopping = *ask.borrow();
        tokio::select! {
            biased;
            Some::<(PickedObject, Result<bool, Refused>)>((object, deleted)) = running.next(), if !running.is_empty() => match deleted {
                Ok(there) => {
                    let count = if there { &progress.landed } else { &progress.same };
                    count.fetch_add(1, Ordering::Relaxed);
                    if there {
                        progress.freed(object.size);
                    }
                    // the trees let go of it either way
                    progress.changed(Change::Gone(object.path));
                }
                Err(Refused::Object(why)) => progress.refuse(&object.path, why),
                Err(Refused::Stopped) => {}
                // those that were sent are waited for before this says so
                Err(Refused::Delete(why)) => {
                    ask.send_replace(true);
                    if ended.is_ok() {
                        ended = Err(why);
                    }
                }
            },
            // a page may be long in coming, and a cancel is not kept waiting for it
            _ = asked.wait_for(|asked| *asked), if !stopping && !found_all => {}
            // no more are begun than could all have a turn
            next = found.next(), if !stopping && !found_all && running.len() < AT_ONCE => match next {
                Some(Ok(object)) => running.push(one(object)),
                Some(Err(why)) => {
                    found_all = true;
                    ended = Err(why);
                }
                None => found_all = true,
            },
            else => return ended,
        }
    }
}
