//! A table's largest partitions and those its queries name most, said by the shard an admin request reached
//! ([F177](../../../../docs/src/features/hot-partitions.md))
//!
//! Each shard is asked for its own by a message. For the largest it runs a pass over what it holds of the table; for
//! the busiest it counts the queries it serves until the time asked for is up. What they say is put together by a
//! task, and only the partitions the answer names are then asked for their keys.
//!
//! # Invariants
//!
//! **Nothing is counted unless somebody asked.** A query costs one look at an empty list, and the list is empty
//! again as soon as the last count's time is up, or whoever asked for it is gone.
//!
//! **A query is counted once, where it runs.** Only [`Shard::handle_query`] counts, after the query is narrowed to
//! this shard's own partitions. One parked for its partition or a read barrier runs again past it.
//!
//! **A shard's loop never waits for a pass, a count or another shard.** The loop sizes one resident tablet, or reads
//! [`KEYS_A_STEP`] resident keys, a message; tasks do the rest.

use std::cell::Cell;
use std::collections::{BTreeMap, HashMap};
use std::rc::Rc;
use std::sync::Arc;
use std::time::{Duration, Instant};

use kanal::AsyncSender;
use rkyv::Archive;
use shoal_channel::KeptReceiver;
use tracing::{event, instrument, Level};
use uuid::Uuid;

use super::{control_reply, Shard};
use crate::server::database::ShoalDatabase;
use crate::server::messages::{Reply, ReplyKind, ServerMsg};
use crate::server::partitions::{Counts, Top, COUNTERS};
use crate::server::tables::sizes::{offer_resident, ResidentKey, ResidentSize, SizeReads};
use crate::server::tables::storage::fs::ArchiveMap;
use crate::server::ServerError;
use crate::shared::identity::{NodeId, TableId};
use crate::shared::placement::TABLET_COUNT;
use crate::shared::protocol::admin::{AdminError, AdminOutcome, AdminResponse};
use crate::shared::protocol::error::ErrorCode;
use crate::shared::protocol::partitions::{PartitionRow, PartitionWeight, PartitionsAnswer, PartitionsAsk, PartitionsBy};
use crate::shared::traits::{QuerySupport, ShoalQuerySupport};

/// How much longer than it was asked to take a shard is waited for
const SHARDS_WAIT: Duration = Duration::from_secs(2);

/// How long the shards are waited for to say the keys of the partitions an answer names
const KEYS_WAIT: Duration = Duration::from_secs(10);

/// How often a task that waits looks whether whoever asked is still there
const LOOK_EVERY: Duration = Duration::from_millis(500);

/// The most counts a shard keeps at once, each of about a hundred kilobytes
const MAX_COUNTS: usize = 4;

/// The most resident partitions one step of the loop reads the keys of
const KEYS_A_STEP: usize = 16;

/// A refusal or a failure, by its code and what is said of it
type Refused = (ErrorCode, String);

/// The keys of some partitions, none for one no row was found of
type Keys = Vec<(u64, Option<Vec<String>>)>;

/// What a shard is asked of a table's partitions, and where the answer goes
#[derive(Debug)]
pub enum PartitionsCall {
    /// Its largest partitions, or its busiest
    Ask {
        /// What is asked
        ask: PartitionsAsk,
        /// Where its share goes
        reply: kanal::Sender<PartitionsShare>,
    },
    /// Its own timer: a count's time is up, or nobody waits for it any more
    Counted {
        /// The count
        count: u64,
    },
    /// Its own pass: what a tablet holds in memory
    Resident {
        /// The table
        table: TableId,
        /// The tablet
        tablet: u16,
        /// Where the sizes go
        reply: kanal::Sender<HashMap<u64, ResidentSize>>,
    },
    /// The keys of partitions it named
    Keys {
        /// The table
        table: TableId,
        /// The partitions
        ids: Vec<u64>,
        /// Where they go
        reply: kanal::Sender<(usize, Keys)>,
    },
    /// Its own task: the keys of a few partitions, as its memory has them
    ResidentKeys {
        /// The table
        table: TableId,
        /// The partitions, [`KEYS_A_STEP`] at most
        ids: Vec<u64>,
        /// Where they go
        reply: kanal::Sender<Vec<(u64, ResidentKey)>>,
    },
}

/// One shard's share of an answer
#[derive(Debug)]
pub struct PartitionsShare {
    /// The shard
    pub shard: usize,
    /// What it found, or why it did not look
    pub found: Result<Found, Refused>,
}

/// What one shard found of a table's partitions
#[derive(Debug, Default)]
pub struct Found {
    /// The most of its partitions, the most first
    pub rows: Vec<(u64, PartitionWeight)>,
    /// The most any partition it left out has
    pub left_out: u64,
    /// The tablets its pass ran out of time for
    pub tablets_left: u32,
    /// The most any count may be short by
    pub undercount: u64,
    /// How long it counted for, in milliseconds
    pub window_ms: u32,
}

/// The queries of one table being counted for somebody
#[derive(Debug)]
struct Counting<N> {
    /// The count, among this shard's
    count: u64,
    /// The table
    table: N,
    /// The most partitions to say
    limit: usize,
    /// When it began
    began: Instant,
    /// The queries so far
    counts: Counts,
    /// Where they go
    reply: kanal::Sender<PartitionsShare>,
}

/// What a shard has under way for those who asked after its partitions
#[derive(Debug)]
pub(super) struct PartitionsAsked<N> {
    /// The counts whose time is not up
    counting: Vec<Counting<N>>,
    /// The next count
    next: u64,
    /// Whether a pass is running, which one at a time does
    passing: Rc<Cell<bool>>,
}

impl<N> Default for PartitionsAsked<N> {
    /// Nothing asked yet
    fn default() -> Self {
        PartitionsAsked {
            counting: Vec::new(),
            next: 0,
            passing: Rc::new(Cell::new(false)),
        }
    }
}

impl<N> PartitionsAsked<N> {
    /// Whether any query is being counted
    #[inline]
    pub(super) fn is_counting(&self) -> bool {
        !self.counting.is_empty()
    }
}

/// A pass that is running, which lets another begin once it is dropped
struct Passing(Rc<Cell<bool>>);

impl Drop for Passing {
    /// Let another pass begin
    fn drop(&mut self) {
        self.0.set(false);
    }
}

/// Wait for some answers until a time, or until whoever they are for is gone
///
/// Returns those that came.
///
/// # Arguments
///
/// * `answers` - Where they come
/// * `owed` - How many are owed
/// * `until` - When to give up
/// * `tx` - The relay of whoever they are for
async fn gather<T: Send + 'static>(answers: kanal::Receiver<T>, owed: usize, until: Instant, tx: &AsyncSender<Reply>) -> Vec<T> {
    // the receive is kept, never raced bare (Resolved #152)
    let mut answers = KeptReceiver::new(answers.to_async());
    let mut came = Vec::with_capacity(owed);
    while came.len() < owed && !tx.is_disconnected() {
        let left = until.saturating_duration_since(Instant::now());
        if left.is_zero() {
            break;
        }
        // a look at whether anybody still waits, however long is left
        match glommio::timer::timeout(left.min(LOOK_EVERY), async { Ok(answers.next().await) }).await {
            Ok(Ok(answer)) => came.push(answer),
            // every sender is gone, so nothing more comes
            Ok(Err(_)) => break,
            Err(_) => {}
        }
    }
    came
}

/// Put what the shards found together: the most of them all, and the shard each is on
///
/// # Arguments
///
/// * `shares` - What each shard said
/// * `limit` - The most partitions to name
/// * `silent` - The shards that said nothing
///
/// # Errors
///
/// The first shard's reason, if one did not look.
fn fold(shares: Vec<PartitionsShare>, limit: usize, silent: Vec<usize>) -> Result<(PartitionsAnswer, HashMap<u64, usize>), Refused> {
    let mut answer = PartitionsAnswer {
        silent_shards: silent,
        ..PartitionsAnswer::default()
    };
    // a partition is one shard's, so what two say of one is a move between them, put together
    let mut all: HashMap<u64, (usize, PartitionWeight)> = HashMap::new();
    for PartitionsShare { shard, found } in shares {
        let found = found?;
        for (id, weight) in found.rows {
            all.entry(id)
                .and_modify(|(_, held)| held.absorb(weight))
                .or_insert((shard, weight));
        }
        answer.tablets_left = answer.tablets_left.saturating_add(found.tablets_left);
        answer.undercount = answer.undercount.max(found.undercount);
        answer.window_ms = answer.window_ms.max(found.window_ms);
        answer.left_out = answer.left_out.max(found.left_out);
    }
    let mut top = Top::new(limit);
    for (id, (_, weight)) in &all {
        top.offer(*id, *weight);
    }
    answer.left_out = answer.left_out.max(top.left_out());
    answer.rows = top
        .into_rows()
        .into_iter()
        .map(|(id, weight)| PartitionRow { id, key: None, weight })
        .collect();
    let shards = answer.rows.iter().map(|row| (row.id, all[&row.id].0)).collect();
    Ok((answer, shards))
}

/// Size every partition a shard holds of a table, a tablet at a time, and say the largest
///
/// # Arguments
///
/// * `loop_tx` - The shard's own loop, which has what is in memory
/// * `map` - The table's archive map, none for a table that stores nothing
/// * `tablets` - The tablets that hold anything
/// * `ask` - What is asked
/// * `within` - How long the pass may take
/// * `reply` - Whoever asked, whose going ends the pass
async fn pass<D: ShoalDatabase>(
    loop_tx: &kanal::Sender<ServerMsg<D>>,
    map: Option<Arc<ArchiveMap>>,
    tablets: &[u16],
    ask: PartitionsAsk,
    within: Duration,
    reply: &kanal::Sender<PartitionsShare>,
) -> Result<Found, Refused>
where
    <D::ClientType as QuerySupport>::QueryKinds: Clone,
{
    let until = Instant::now() + within;
    let stop = || Instant::now() >= until || reply.is_disconnected();
    let mut top = Top::new(ask.limit as usize);
    let mut reads = map.map(SizeReads::new);
    let mut done = 0usize;
    for tablet in tablets {
        if stop() {
            break;
        }
        // what is in memory first, as the loop holds it now
        let (sizes_tx, sizes) = kanal::bounded(1);
        let call = PartitionsCall::Resident { table: ask.table, tablet: *tablet, reply: sizes_tx };
        let gone = || (ErrorCode::GoingAway, "this shard is stopping".to_owned());
        loop_tx.try_send(ServerMsg::Partitions(Box::new(call))).map_err(|_| gone())?;
        let resident = sizes.to_async().recv().await.map_err(|_| gone())?;
        // then the map, with that laid over it
        match reads.as_mut() {
            Some(reads) => {
                let whole = reads.size_tablet(*tablet, resident, &mut top, &stop).await;
                if !whole.map_err(|error| (ErrorCode::StorageRead, format!("the table's archive map could not be read: {error}")))? {
                    break;
                }
            }
            None => offer_resident(resident, &mut top),
        }
        done += 1;
    }
    Ok(Found {
        left_out: top.left_out(),
        rows: top.into_rows(),
        // truncation cannot happen: a table has a few thousand tablets
        #[allow(clippy::cast_possible_truncation)]
        tablets_left: (tablets.len() - done) as u32,
        ..Found::default()
    })
}

/// Read the keys of some of a shard's partitions: from its memory, and then from its archives
///
/// A partition whose record cannot be read is said without its key, since what was asked is its size.
///
/// # Arguments
///
/// * `loop_tx` - The shard's own loop, which has what is in memory
/// * `map` - The table's archive map, none for a table that stores nothing
/// * `table` - The table
/// * `name` - The table, as the schema names it
/// * `ids` - The partitions
/// * `reply` - Whoever asked, whose going ends this
async fn read_keys<D: ShoalDatabase>(
    loop_tx: &kanal::Sender<ServerMsg<D>>,
    map: Option<Arc<ArchiveMap>>,
    table: TableId,
    name: D::TableNames,
    ids: &[u64],
    reply: &kanal::Sender<(usize, Keys)>,
) -> Keys
where
    <D::ClientType as QuerySupport>::QueryKinds: Clone,
{
    let mut reads = map.map(SizeReads::new);
    let mut keys = Vec::with_capacity(ids.len());
    for ids in ids.chunks(KEYS_A_STEP) {
        let (held_tx, held) = kanal::bounded(1);
        let call = PartitionsCall::ResidentKeys { table, ids: ids.to_vec(), reply: held_tx };
        if reply.is_disconnected() || loop_tx.try_send(ServerMsg::Partitions(Box::new(call))).is_err() {
            break;
        }
        let Ok(held) = held.to_async().recv().await else {
            break;
        };
        for (id, held) in held {
            let key = match (held, reads.as_mut()) {
                (ResidentKey::Named(key), _) => Some(key),
                (ResidentKey::Archived, Some(reads)) => reads
                    .key(id, |bytes| D::record_key(name, bytes))
                    .await
                    .unwrap_or_else(|error| {
                        event!(Level::WARN, msg = "a partition's key could not be read", table = %name, partition = format!("{id:016x}"), ?error);
                        None
                    }),
                (ResidentKey::Deleted | ResidentKey::Archived, _) => None,
            };
            keys.push((id, key));
        }
    }
    keys
}

impl<D: ShoalDatabase> Shard<D>
where
    [<<<D as ShoalDatabase>::ClientType as QuerySupport>::QueryKinds as Archive>::Archived]:
        rkyv::DeserializeUnsized<
            [<<D as ShoalDatabase>::ClientType as QuerySupport>::QueryKinds],
            rkyv::rancor::Strategy<rkyv::de::Pool, rkyv::rancor::Error>,
        >,
{
    /// Answer a table's largest partitions on this node, or those its queries name most (F177)
    ///
    /// Whoever may scan the table may ask, since the answer names keys of it.
    ///
    /// # Arguments
    ///
    /// * `tx` - The client's relay
    /// * `client` - The connection the request came on
    /// * `id` - The id the request was sent under
    /// * `ask` - What is asked
    #[instrument(name = "Shard::admin_partitions", skip_all, fields(table = %ask.table))]
    pub(super) fn admin_partitions(&mut self, tx: AsyncSender<Reply>, client: Uuid, id: Uuid, ask: PartitionsAsk) {
        let node = self
            .local
            .as_ref()
            .map_or(NodeId(Uuid::nil()), |local| local.borrow().node);
        let topology_version = self.map.get().version;
        let answer = move |outcome: Result<PartitionsAnswer, Refused>| AdminResponse {
            node,
            topology_version,
            outcome: outcome.map_err(|(code, why)| AdminError::new(code, why)).and_then(|answer| {
                serde_json::to_value(answer)
                    .map(AdminOutcome::Read)
                    .map_err(|error| AdminError::new(ErrorCode::Internal, format!("a table's partitions did not encode: {error}")))
            }),
        };
        // a table this connection may scan, and an ask within its bounds
        let judged = self.judge_table(client, ask.table).and_then(|_| match ask.refusal() {
            Some(why) => Err((ErrorCode::InvalidRequest, why)),
            None => Ok(()),
        });
        if let Err(refused) = judged {
            self.answer_admin(&tx, id, &answer(Err(refused)));
            return;
        }
        // every shard at once, each through its own loop
        let shards = self.comms.shard_count();
        let mut loops = Vec::with_capacity(shards);
        let (reply, shares) = kanal::bounded(shards.max(1));
        for shard in 0..shards {
            // a shard whose loop is gone answers nothing, and is named as silent
            if let Ok((shard_tx, _)) = self.comms.get_shards_channels(shard) {
                let shard_tx = shard_tx.to_sync();
                let _ = shard_tx.try_send(ServerMsg::Partitions(Box::new(PartitionsCall::Ask { ask, reply: reply.clone() })));
                loops.push((shard, shard_tx));
            }
        }
        drop(reply);
        let takes = match ask.by {
            PartitionsBy::Bytes { within_ms: ms } | PartitionsBy::Queries { window_ms: ms } => Duration::from_millis(u64::from(ms)),
        };
        glommio::spawn_local(async move {
            let shares = gather(shares, shards, Instant::now() + takes + SHARDS_WAIT, &tx).await;
            let silent = (0..shards).filter(|shard| shares.iter().all(|share| share.shard != *shard)).collect();
            let answered = match fold(shares, ask.limit as usize, silent) {
                Ok((mut found, on)) => {
                    // the keys of those the answer names, each from the shard that has it
                    let mut asked: BTreeMap<usize, Vec<u64>> = BTreeMap::new();
                    for row in &found.rows {
                        asked.entry(on[&row.id]).or_default().push(row.id);
                    }
                    let (reply, keys) = kanal::bounded(shards.max(1));
                    let owed = asked.len();
                    let mut unsaid: Vec<usize> = asked.keys().copied().collect();
                    for (shard, shard_tx) in &loops {
                        if let Some(ids) = asked.remove(shard) {
                            let call = PartitionsCall::Keys { table: ask.table, ids, reply: reply.clone() };
                            let _ = shard_tx.try_send(ServerMsg::Partitions(Box::new(call)));
                        }
                    }
                    drop(reply);
                    let mut named: HashMap<u64, Option<Vec<String>>> = HashMap::new();
                    for (shard, keys) in gather(keys, owed, Instant::now() + KEYS_WAIT, &tx).await {
                        unsaid.retain(|unsaid| *unsaid != shard);
                        named.extend(keys);
                    }
                    for row in &mut found.rows {
                        row.key = named.remove(&row.id).flatten();
                    }
                    // a shard that sized its partitions and never said their keys is silent too
                    found.silent_shards.extend(unsaid);
                    found.silent_shards.sort_unstable();
                    found.silent_shards.dedup();
                    Ok(found)
                }
                Err(refused) => Err(refused),
            };
            match serde_json::to_vec(&answer(answered)) {
                Ok(json) => {
                    let _ = tx.send(control_reply(id, ReplyKind::Admin, &json)).await;
                }
                Err(error) => event!(Level::ERROR, msg = "an admin answer did not encode", ?error),
            }
        })
        .detach();
    }

    /// Do what this shard is asked of a table's partitions, a step of its loop at most (F177)
    ///
    /// # Arguments
    ///
    /// * `call` - What is asked, and where the answer goes
    #[instrument(name = "Shard::handle_partitions", skip_all, err(Debug))]
    pub(super) fn handle_partitions(&mut self, call: PartitionsCall) -> Result<(), ServerError> {
        // whoever is answered may have stopped waiting, which is nobody to tell
        match call {
            PartitionsCall::Ask { ask, reply } => {
                // the shard the request reached judged the table, from the same schema
                let Some(table) = D::table_of_id(ask.table) else {
                    return Ok(());
                };
                match ask.by {
                    PartitionsBy::Bytes { within_ms } => self.begin_pass(table, ask, Duration::from_millis(u64::from(within_ms)), reply),
                    PartitionsBy::Queries { window_ms } => self.begin_count(table, ask, Duration::from_millis(u64::from(window_ms)), reply),
                }
            }
            PartitionsCall::Counted { count } => self.end_count(count),
            PartitionsCall::Resident { table, tablet, reply } => {
                if let Some(table) = D::table_of_id(table) {
                    let _ = reply.try_send(self.tables.resident_sizes(table, tablet));
                }
            }
            PartitionsCall::Keys { table, ids, reply } => {
                let Some(name) = D::table_of_id(table) else {
                    return Ok(());
                };
                let (shard, loop_tx, map) = (self.shard_id, self.shard_local_tx.clone_sync(), self.table_map.archive_map(name));
                glommio::spawn_local(async move {
                    let keys = read_keys::<D>(&loop_tx, map, table, name, &ids, &reply).await;
                    let _ = reply.try_send((shard, keys));
                })
                .detach();
            }
            PartitionsCall::ResidentKeys { table, ids, reply } => {
                if let Some(table) = D::table_of_id(table) {
                    let mut keys = Vec::with_capacity(ids.len());
                    for id in ids {
                        keys.push((id, self.tables.resident_key(table, id)?));
                    }
                    let _ = reply.try_send(keys);
                }
            }
        }
        Ok(())
    }

    /// Begin a pass over what this shard holds of a table, unless one is running
    ///
    /// # Arguments
    ///
    /// * `table` - The table
    /// * `ask` - What is asked
    /// * `within` - How long it may take
    /// * `reply` - Where its share goes
    fn begin_pass(&mut self, table: D::TableNames, ask: PartitionsAsk, within: Duration, reply: kanal::Sender<PartitionsShare>) {
        let shard = self.shard_id;
        if self.partitions.passing.replace(true) {
            let why = "this node is sizing a table's partitions already, and sizes one table at a time".to_owned();
            let _ = reply.try_send(PartitionsShare { shard, found: Err((ErrorCode::Shedding, why)) });
            return;
        }
        let passing = Passing(self.partitions.passing.clone());
        // the tablets that hold anything, from the counts the table keeps
        let tablets: Vec<u16> = (0..=u16::MAX)
            .take(TABLET_COUNT as usize)
            .filter(|tablet| self.tables.tablet_counts(table, *tablet).partitions() > 0)
            .collect();
        let (loop_tx, map) = (self.shard_local_tx.clone_sync(), self.table_map.archive_map(table));
        glommio::spawn_local(async move {
            let found = pass::<D>(&loop_tx, map, &tablets, ask, within, &reply).await;
            // another may begin as soon as this one's share is said
            drop(passing);
            let _ = reply.try_send(PartitionsShare { shard, found });
        })
        .detach();
    }

    /// Begin counting the queries this shard serves of a table, unless it counts as many as it may
    ///
    /// # Arguments
    ///
    /// * `table` - The table
    /// * `ask` - What is asked
    /// * `window` - How long to count for
    /// * `reply` - Where its share goes
    fn begin_count(&mut self, table: D::TableNames, ask: PartitionsAsk, window: Duration, reply: kanal::Sender<PartitionsShare>) {
        let shard = self.shard_id;
        if self.partitions.counting.len() >= MAX_COUNTS {
            let why = format!("this node is counting queries for {MAX_COUNTS} others already");
            let _ = reply.try_send(PartitionsShare { shard, found: Err((ErrorCode::Shedding, why)) });
            return;
        }
        let count = self.partitions.next;
        self.partitions.next += 1;
        let began = Instant::now();
        self.partitions.counting.push(Counting {
            count,
            table,
            limit: ask.limit as usize,
            began,
            counts: Counts::new(COUNTERS),
            reply: reply.clone(),
        });
        // its time is a task's to wait out, which ends it early once nobody waits for it
        let loop_tx = self.shard_local_tx.clone_sync();
        glommio::spawn_local(async move {
            while !reply.is_disconnected() {
                let left = (began + window).saturating_duration_since(Instant::now());
                if left.is_zero() {
                    break;
                }
                glommio::timer::sleep(left.min(LOOK_EVERY)).await;
            }
            // a loop that is gone counts nothing more
            let _ = loop_tx.try_send(ServerMsg::Partitions(Box::new(PartitionsCall::Counted { count })));
        })
        .detach();
    }

    /// Stop a count and say what it came to
    ///
    /// # Arguments
    ///
    /// * `count` - The count
    fn end_count(&mut self, count: u64) {
        let Some(at) = self.partitions.counting.iter().position(|counting| counting.count == count) else {
            return;
        };
        let counting = self.partitions.counting.swap_remove(at);
        let mut top = Top::new(counting.limit);
        for (id, weight) in counting.counts.iter() {
            top.offer(id, weight);
        }
        let found = Found {
            left_out: top.left_out(),
            rows: top.into_rows(),
            undercount: counting.counts.lost(),
            window_ms: u32::try_from(counting.began.elapsed().as_millis()).unwrap_or(u32::MAX),
            tablets_left: 0,
        };
        let _ = counting.reply.try_send(PartitionsShare { shard: self.shard_id, found: Ok(found) });
    }

    /// Count a query this shard is about to run, for whoever counts its table's (F177)
    ///
    /// # Arguments
    ///
    /// * `query` - The query, narrowed to this shard's partitions
    #[cold]
    pub(super) fn count_partitions(&mut self, query: &<D::ClientType as QuerySupport>::QueryKinds) {
        let position = crate::shared::traits::TableNameSupport::position(&<D::ClientType as QuerySupport>::query_table_name(query));
        let write = query.is_write();
        for counting in &mut self.partitions.counting {
            if crate::shared::traits::TableNameSupport::position(&counting.table) == position {
                for id in query.route_keys() {
                    counting.counts.count(*id, write);
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A share of some partitions' bytes
    ///
    /// # Arguments
    ///
    /// * `shard` - The shard
    /// * `rows` - Its partitions and their bytes
    /// * `left_out` - The most of one it left out
    fn share(shard: usize, rows: &[(u64, u64)], left_out: u64) -> PartitionsShare {
        let rows = rows.iter().map(|(id, bytes)| (*id, PartitionWeight::Bytes(*bytes))).collect();
        PartitionsShare { shard, found: Ok(Found { rows, left_out, tablets_left: 1, ..Found::default() }) }
    }

    /// Several shards' shares come to what one pass over all of their partitions would, each known by its shard
    #[test]
    fn the_shards_shares_are_one_answer() {
        let shares = vec![share(0, &[(1, 50), (2, 10)], 9), share(2, &[(3, 40), (4, 30)], 0)];
        let (answer, on) = fold(shares, 3, vec![1]).expect("the shares fold");
        let ids: Vec<u64> = answer.rows.iter().map(|row| row.id).collect();
        assert_eq!(ids, [1, 3, 4]);
        assert_eq!((on[&1], on[&3], on[&4]), (0, 2, 2));
        // the most of what was left out, here or by a shard
        assert_eq!((answer.left_out, answer.tablets_left), (10, 2));
        assert_eq!(answer.silent_shards, [1]);
    }

    /// One shard's refusal is the answer, since the rest would be taken for all of the table
    #[test]
    fn a_shard_that_did_not_look_refuses_the_answer() {
        let refused = PartitionsShare { shard: 1, found: Err((ErrorCode::Shedding, "busy".to_owned())) };
        let (code, why) = fold(vec![share(0, &[(1, 50)], 0), refused], 3, Vec::new()).expect_err("it folded");
        assert_eq!((code, why.as_str()), (ErrorCode::Shedding, "busy"));
    }
}
