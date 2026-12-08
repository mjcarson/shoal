//! Keys a caller names, stepped through as pipelined gets ([F149](../../../docs/src/features/key-steps.md))
//!
//! `client.step_keys::<Movie>(ids, |keys| MovieGet::new(keys).into())` hands each key back in the
//! order it was named, with the rows a get found for it. The keys are cut into steps of
//! [`KEY_STEP_CHUNK`], each one get naming them, and [`KEY_STEP_WINDOW`] steps are in flight at
//! once, so a long list of keys costs a few round trips' worth of waiting rather than one a key
//! ([W2](../../../docs/src/future-work/scans/ordering.md#alternatives-rejected)). Nothing on a node
//! knows a step from any other get.
//!
//! # Invariants
//!
//! **Every key is handed back once, in the order it was named, with the rows its step's answer
//! holds for its partition and no other's.** A key named twice is handed back twice, its partition
//! asked for once a step; a key with no rows is handed back with none.
//!
//! **A step asks each identity under one key's name.** Two keys may share an identity, so a step ends
//! before the first key whose identity it already asks for under another key's name, and that key
//! starts the next step: an answer's rows of an identity are then its one key's
//! ([item 453](../../../docs/src/appendix/resolved/key-named-for-every-table.md)).
//!
//! **An answer is divided between its keys only once its index describes it**: every row covered
//! once, by a partition the step asked for, each named once. An answer that is not is refused whole,
//! never handed out in part.
//!
//! **A step that fails ends the helper**: its error is handed out once, after every key of the steps
//! before it, and nothing after it. The steps still in flight are dropped, which cancels them.
//!
//! **What it holds is bounded by its window**: at most `window` steps' keys and answers, and the keys
//! of the one step being handed out, however long the caller's list.

use std::collections::{HashMap, HashSet, VecDeque};
use std::marker::PhantomData;
use std::ops::Range;
use std::sync::Arc;

use futures::future::BoxFuture;
use futures::stream::{FuturesOrdered, StreamExt};
use rkyv::de::Pool;
use rkyv::rancor::Strategy;
use rkyv::Archive;
use shoal_proto::client::{Errors, FromShoal};
use shoal_proto::shared::protocol::ProtocolError;
use shoal_proto::shared::key_names::KeyNaming;
use shoal_proto::shared::traits::{PartitionKeySupport, QuerySupport};

use super::{SendOptions, Shoal, ShoalResponse};

/// How many keys one step's get names unless set
///
/// A get naming 64 partitions is split by the node over the shards that own them and answered
/// once, so a step costs one round trip and a node's work for 64 keys; more keys a step means
/// fewer round trips and a longer wait for the first key's rows.
pub const KEY_STEP_CHUNK: usize = 64;

/// How many steps are in flight at once unless set
///
/// Four steps keep a node's shards busy across a round trip while holding a few hundred keys'
/// answers at the defaults.
pub const KEY_STEP_WINDOW: usize = 4;

/// One key a caller named, and the rows its step's get found for it
pub struct KeyRows<S: QuerySupport, K, R> {
    /// The key as the caller named it
    key: K,
    /// The answer to the get its step sent, shared by every key of the step
    response: Arc<ShoalResponse<S>>,
    /// Where this key's rows are among that answer's rows, empty when it found none
    rows: Range<usize>,
    /// The type the answer's rows are read as
    phantom: PhantomData<fn() -> R>,
}

impl<S: QuerySupport, K, R: FromShoal<S>> KeyRows<S, K, R> {
    /// The key as the caller named it
    pub fn key(&self) -> &K {
        &self.key
    }

    /// The key as the caller named it, taken
    pub fn into_key(self) -> K {
        self.key
    }

    /// How many rows its step's get found for this key
    #[must_use]
    pub fn len(&self) -> usize {
        self.rows.len()
    }

    /// Whether its step's get found no row for this key
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.rows.is_empty()
    }

    /// The rows its step's get found for this key, read in place from the answer
    ///
    /// The answer's rows and index were read and judged when its step was divided between its keys,
    /// so this cannot meet another kind of answer; it answers no rows if it ever did.
    pub fn rows(&self) -> &[<R as Archive>::Archived] {
        // the answer was read as these rows when its step was divided, so this is the same read
        match self.response.access::<R>() {
            // the range was judged against these rows' length before this key was handed out
            Ok(Some(rows)) => rows.as_slice().get(self.rows.clone()).unwrap_or(&[]),
            // unreachable once the step was divided, and no rows is the honest answer if it were not
            _ => &[],
        }
    }

    /// The answer this key's rows are part of, shared with every key of its step
    pub fn response(&self) -> &ShoalResponse<S> {
        &self.response
    }
}

/// A step in flight: the keys it was asked for in the caller's order, each with its partition, and
/// the answer to its get
type Step<'c, S, K> = BoxFuture<'c, (Vec<(K, u64)>, Result<ShoalResponse<S>, Errors>)>;

/// Keys a caller names, stepped through as pipelined gets
///
/// Made by [`Shoal::step_keys`] or [`Shoal::step_keys_as`]; nothing is sent until the first call of
/// [`KeySteps::next`], so its settings are set before that.
pub struct KeySteps<'c, S: QuerySupport, T: PartitionKeySupport, R> {
    /// The client every step's get is sent on
    client: &'c Shoal<S>,
    /// The keys not yet asked for, in the caller's order
    keys: Box<dyn Iterator<Item = T::PartitionKey> + Send + 'c>,
    /// A key that collided with another of the step before it, which starts the next step (item 453)
    carry: Option<T::PartitionKey>,
    /// Whether the caller's keys have run out
    keys_done: bool,
    /// What makes a step's get of the keys it names
    get: Box<dyn FnMut(Vec<T::PartitionKey>) -> S::QueryKinds + Send + 'c>,
    /// How many keys a step names
    chunk: usize,
    /// How many steps are in flight at once
    window: usize,
    /// How every step's get is served, and how long it is tried again while told to
    options: SendOptions,
    /// The steps in flight, answered in the order they were asked
    flight: FuturesOrdered<Step<'c, S, T::PartitionKey>>,
    /// The keys of the step being handed out, with their rows
    ready: VecDeque<KeyRows<S, T::PartitionKey, R>>,
    /// Whether a step failed, after which nothing more is handed out
    failed: bool,
}

impl<'c, S, T, R> KeySteps<'c, S, T, R>
where
    S: QuerySupport + Send + Sync,
    S::QueryKinds: Send,
    <S::ResponseKinds as Archive>::Archived: Send + Sync,
    T: PartitionKeySupport + KeyNaming,
    T::PartitionKey: Clone + Send + 'c,
    R: FromShoal<S>,
    <S::ResponseKinds as Archive>::Archived:
        rkyv::Deserialize<S::ResponseKinds, Strategy<Pool, rkyv::rancor::Error>>,
    for<'a> <<S as QuerySupport>::ResponseKinds as Archive>::Archived: rkyv::bytecheck::CheckBytes<
        Strategy<
            rkyv::validation::Validator<
                rkyv::validation::archive::ArchiveValidator<'a>,
                rkyv::validation::shared::SharedValidator,
            >,
            rkyv::rancor::Error,
        >,
    >,
{
    /// Set how many keys a step's get names, at least one
    ///
    /// # Arguments
    ///
    /// * `keys` - The keys a step names
    #[must_use]
    pub fn chunk(mut self, keys: usize) -> Self {
        // a step of no keys would ask nothing and never move
        self.chunk = keys.max(1);
        self
    }

    /// Set how many steps are in flight at once, at least one
    ///
    /// # Arguments
    ///
    /// * `steps` - The steps in flight at once
    #[must_use]
    pub fn window(mut self, steps: usize) -> Self {
        // with none in flight nothing would ever be asked
        self.window = steps.max(1);
        self
    }

    /// Set how every step's get is served, and how long a step is tried again while told to
    ///
    /// The client's own options unless set. A step is one bundle: `retry` tries it again under its
    /// identity as [`Shoal::exec_with`] does, and `identity` is never kept, since every step is a
    /// bundle of its own.
    ///
    /// # Arguments
    ///
    /// * `options` - The options every step is sent with
    #[must_use]
    pub fn options(mut self, mut options: SendOptions) -> Self {
        // a pinned identity would make every step after the first the same bundle as the first
        options.identity = None;
        self.options = options;
        self
    }

    /// The next key the caller named, with the rows its step's get found for it
    ///
    /// None once every key has been handed back. A step's failure is handed out once, after every key
    /// of the steps before it, and ends the helper.
    pub async fn next(&mut self) -> Option<Result<KeyRows<S, T::PartitionKey, R>, Errors>> {
        loop {
            // the step being handed out goes first, in the order its keys were named
            if let Some(found) = self.ready.pop_front() {
                return Some(Ok(found));
            }
            // a helper whose step failed hands out nothing more
            if self.failed {
                return None;
            }
            // keep as many steps in flight as the window holds while keys are left
            self.fill();
            // the oldest step is the next to hand out; with none in flight every key is handed back
            let (keys, answered) = self.flight.next().await?;
            // a step that failed, or whose answer cannot be divided between its keys, ends the helper
            if let Err(error) = answered.and_then(|response| self.divide(keys, response)) {
                self.end();
                return Some(Err(error));
            }
        }
    }

    /// Ask as many steps as the window holds while keys are left
    fn fill(&mut self) {
        // every step past the window would hold its answer before the caller can take it
        while !self.keys_done && self.flight.len() < self.window {
            // the next step's keys in the caller's order, each with the partition it hashes to, cut before a
            // key that collides with another of the step, and each partition named once
            let cut = cut_step(
                &mut self.keys,
                &mut self.carry,
                self.chunk,
                |key| T::get_partition_key_from_values(key),
                |key, partition, name| T::encode_key(key, partition, name),
            );
            // the keys ran out
            if cut.done {
                self.keys_done = true;
            }
            // no keys at all leaves nothing to ask
            if cut.keys.is_empty() {
                break;
            }
            let Cut { keys, named, .. } = cut;
            // the caller's get of them, filters, projection and all
            let query = (self.get)(named);
            let client = self.client;
            let options = self.options.clone();
            // one bundle of one get, collected so a failure the node answered is this step's
            let step = async move {
                let queries = client.query().add(query);
                let answered = client.exec_with(queries, &options).await.and_then(|mut responses| {
                    // a bundle of one query is answered once
                    match (responses.pop(), responses.is_empty()) {
                        (Some(response), true) => Ok(response),
                        _ => Err(Errors::Protocol(ProtocolError::MalformedGet(
                            "a step's bundle of one get was not answered once",
                        ))),
                    }
                });
                (keys, answered)
            };
            self.flight.push_back(Box::pin(step));
        }
    }

    /// Divide a step's answer between the keys it was asked for, in the order they were named
    ///
    /// # Arguments
    ///
    /// * `keys` - The step's keys in the caller's order, each with its partition
    /// * `response` - The answer to the step's get
    fn divide(
        &mut self,
        keys: Vec<(T::PartitionKey, u64)>,
        response: ShoalResponse<S>,
    ) -> Result<(), Errors> {
        // how many rows the answer holds, read as the caller's rows
        let total = response.access::<R>()?.map_or(0, |rows| rows.len());
        // the partitions the step asked for, which are the only ones its answer may name
        let asked: HashSet<u64> = keys.iter().map(|(_, partition)| *partition).collect();
        // where each partition's rows are among the answer's, the index judged against them
        let groups = response.groups::<R>()?;
        let runs = groups
            .into_iter()
            .flat_map(|groups| groups.iter())
            .map(|group| (group.partition.to_native(), group.len.to_native()));
        let found = runs_of(runs, total, &asked).map_err(Errors::Protocol)?;
        // every key of the step shares its answer
        let response = Arc::new(response);
        for (key, partition) in keys {
            // a key whose partition the answer did not name found no rows
            let rows = found.get(&partition).cloned().unwrap_or(0..0);
            self.ready.push_back(KeyRows {
                key,
                response: Arc::clone(&response),
                rows,
                phantom: PhantomData,
            });
        }
        Ok(())
    }

    /// End the helper after a step's failure
    fn end(&mut self) {
        // nothing after the failure is handed out
        self.failed = true;
        self.keys_done = true;
        // the steps still in flight are dropped, which cancels what each is still owed
        self.flight = FuturesOrdered::new();
    }
}

/// One step's keys, cut from the caller's
struct Cut<K> {
    /// The step's keys in the caller's order, each with the partition it hashes to
    keys: Vec<(K, u64)>,
    /// The keys its get names, each partition once
    named: Vec<K>,
    /// Whether the caller's keys ran out
    done: bool,
}

/// Cut the next step's keys from the caller's: up to a chunk of them, ending before the first key whose
/// partition the step already asks for under another key's name, which is carried to start the next step
/// ([item 453](../../../docs/src/appendix/resolved/key-named-for-every-table.md))
///
/// A key named again, by the same name, shares its partition with the first, as it always has.
///
/// # Arguments
///
/// * `source` - The caller's keys not yet asked for
/// * `carry` - A key carried from the step before, which starts this one, and where one is carried to the next
/// * `chunk` - The most keys a step names
/// * `identity` - A key's partition
/// * `name` - Write a key's name beside its partition
fn cut_step<K: Clone>(
    source: &mut dyn Iterator<Item = K>,
    carry: &mut Option<K>,
    chunk: usize,
    identity: impl Fn(&K) -> u64,
    name: impl Fn(&K, u64, &mut Vec<u8>),
) -> Cut<K> {
    let mut cut = Cut {
        keys: Vec::with_capacity(chunk),
        named: Vec::with_capacity(chunk),
        done: false,
    };
    // each partition this step asks for, and the name of the key it asks for it
    let mut asked: HashMap<u64, Vec<u8>> = HashMap::with_capacity(chunk);
    let mut written = Vec::new();
    while cut.keys.len() < chunk {
        // a key carried from the step before first, then the caller's
        let Some(key) = carry.take().or_else(|| source.next()) else {
            cut.done = true;
            break;
        };
        let partition = identity(&key);
        name(&key, partition, &mut written);
        match asked.get(&partition) {
            // a partition new to this step is named for this key
            None => {
                asked.insert(partition, written.clone());
                cut.named.push(key.clone());
                cut.keys.push((key, partition));
            }
            // the same key again shares it
            Some(named) if *named == written => cut.keys.push((key, partition)),
            // another key of its partition starts the next step
            Some(_) => {
                *carry = Some(key);
                break;
            }
        }
    }
    cut
}

/// Where each partition's rows are among a get's answer, judged against what the answer holds
///
/// Every row is covered once, by a partition the get asked for, each named once, or the answer is
/// not one its keys can be handed: a run past the rows would read rows that are not there, and a
/// partition named twice or never asked for would hand a key another's rows.
///
/// # Arguments
///
/// * `runs` - The answer's index in its order: each run's partition and how many rows it covers
/// * `total` - How many rows the answer holds
/// * `asked` - The partitions the get asked for
fn runs_of(
    runs: impl Iterator<Item = (u64, u64)>,
    total: usize,
    asked: &HashSet<u64>,
) -> Result<HashMap<u64, Range<usize>>, ProtocolError> {
    let mut found: HashMap<u64, Range<usize>> = HashMap::with_capacity(asked.len());
    // the rows each run covers start where the one before it ended
    let mut start = 0usize;
    for (partition, len) in runs {
        // a partition the step did not ask for belongs to no key of it
        if !asked.contains(&partition) {
            return Err(ProtocolError::MalformedGet(
                "a get's answer named a partition its get did not ask for",
            ));
        }
        // a run past the rows the answer holds describes rows that are not there
        let end = usize::try_from(len)
            .ok()
            .and_then(|len| start.checked_add(len))
            .filter(|end| *end <= total)
            .ok_or(ProtocolError::MalformedGet(
                "a get's index covers more rows than its answer holds",
            ))?;
        // a partition named twice could hand one key another run's rows
        if found.insert(partition, start..end).is_some() {
            return Err(ProtocolError::MalformedGet("a get's answer named one partition twice"));
        }
        start = end;
    }
    // rows no run covers belong to no key
    if start != total {
        return Err(ProtocolError::MalformedGet(
            "a get's index covers fewer rows than its answer holds",
        ));
    }
    Ok(found)
}

impl<S: QuerySupport + Sync> Shoal<S> {
    /// Step through keys the caller names, each handed back with the rows a get found for it
    ///
    /// The keys are cut into steps of [`KEY_STEP_CHUNK`], each one get the caller's closure makes of
    /// them, and [`KEY_STEP_WINDOW`] steps are in flight at once; [`KeySteps::chunk`],
    /// [`KeySteps::window`] and [`KeySteps::options`] set them otherwise. Each key comes back in the
    /// order it was named, a key named twice twice, and a key that found nothing with no rows.
    ///
    /// A get's filter is kept, so a key whose rows it drops comes back with none; a get's limit holds
    /// each step's get, never the whole list. A table's projection is read with
    /// [`Shoal::step_keys_as`].
    ///
    /// # Arguments
    ///
    /// * `keys` - The keys to step through, in the order they are handed back
    /// * `get` - What makes one step's get of the keys it names
    ///
    /// # Examples
    ///
    /// ```ignore
    /// let mut steps = client.step_keys::<Movie>(ids, |keys| MovieGet::new(keys).into());
    /// while let Some(found) = steps.next().await {
    ///     let found = found?;
    ///     println!("{:?} has {} rows", found.key(), found.len());
    /// }
    /// ```
    pub fn step_keys<'c, T>(
        &'c self,
        keys: impl IntoIterator<Item = T::PartitionKey, IntoIter: Send + 'c>,
        get: impl FnMut(Vec<T::PartitionKey>) -> S::QueryKinds + Send + 'c,
    ) -> KeySteps<'c, S, T, T>
    where
        T: PartitionKeySupport + KeyNaming + FromShoal<S>,
    {
        self.step_keys_as::<T, T>(keys, get)
    }

    /// Step through keys the caller names, their rows read as a projection or another row type
    ///
    /// [`Shoal::step_keys`], with the rows each step's get answers with read as `R`: a projection of
    /// `T` its get asks for, `MovieGet::new(keys).projection::<MovieTitle>()`.
    ///
    /// # Arguments
    ///
    /// * `keys` - The keys to step through, in the order they are handed back
    /// * `get` - What makes one step's get of the keys it names
    pub fn step_keys_as<'c, T, R>(
        &'c self,
        keys: impl IntoIterator<Item = T::PartitionKey, IntoIter: Send + 'c>,
        get: impl FnMut(Vec<T::PartitionKey>) -> S::QueryKinds + Send + 'c,
    ) -> KeySteps<'c, S, T, R>
    where
        T: PartitionKeySupport + KeyNaming,
        R: FromShoal<S>,
    {
        KeySteps {
            client: self,
            keys: Box::new(keys.into_iter()),
            carry: None,
            keys_done: false,
            get: Box::new(get),
            chunk: KEY_STEP_CHUNK,
            window: KEY_STEP_WINDOW,
            options: SendOptions {
                // every step is a bundle of its own
                identity: None,
                ..self.read_options.clone()
            },
            flight: FuturesOrdered::new(),
            ready: VecDeque::new(),
            failed: false,
        }
    }
}

#[cfg(test)]
mod tests {
    use std::collections::HashSet;

    use shoal_proto::shared::protocol::ProtocolError;

    use super::{cut_step, runs_of};

    /// The partitions a get asked for
    ///
    /// # Arguments
    ///
    /// * `partitions` - The partitions
    fn asked(partitions: &[u64]) -> HashSet<u64> {
        partitions.iter().copied().collect()
    }

    /// An index that covers every row once, by partitions the get asked for, is divided by it
    #[test]
    fn an_answers_runs_are_where_its_index_says() {
        // three partitions asked, two found, one of them with no rows, one never named
        let found = runs_of([(7, 2), (9, 0), (11, 3)].into_iter(), 5, &asked(&[7, 9, 11, 13]))
            .expect("a well formed index is divided");
        assert_eq!(found.get(&7), Some(&(0..2)));
        assert_eq!(found.get(&9), Some(&(2..2)));
        assert_eq!(found.get(&11), Some(&(2..5)));
        assert_eq!(found.get(&13), None, "a partition the answer never named found nothing");
        // an answer of no rows and no runs is an answer too
        let none = runs_of(std::iter::empty(), 0, &asked(&[7])).expect("an empty answer is divided");
        assert!(none.is_empty());
    }

    /// A step ends before a key whose partition it already asks for under another key's name, which starts the
    /// next step; the same key again shares its partition, and every key is cut once in the caller's order
    /// (item 453)
    #[test]
    fn a_colliding_key_starts_a_step_of_its_own() {
        // keys "a", "b" and "c" share partition 7, "z" is 9; a key's name is its bytes
        let identity = |key: &&str| if *key == "z" { 9 } else { 7 };
        let name = |key: &&str, _: u64, out: &mut Vec<u8>| {
            out.clear();
            out.extend_from_slice(key.as_bytes());
        };
        let mut source = ["a", "z", "a", "b", "a", "c"].into_iter();
        let mut carry = None;
        let mut steps = Vec::new();
        loop {
            let cut = cut_step(&mut source, &mut carry, 4, identity, name);
            let keys: Vec<&str> = cut.keys.iter().map(|(key, _)| *key).collect();
            steps.push((keys, cut.named));
            if cut.done {
                break;
            }
        }
        assert_eq!(
            steps,
            vec![
                // "a" twice shares its partition, and "b" collides with it
                (vec!["a", "z", "a"], vec!["a", "z"]),
                // "b" starts the next step, and "a" collides with it
                (vec!["b"], vec!["b"]),
                (vec!["a"], vec!["a"]),
                // "c" is the last key, and the keys run out after it
                (vec!["c"], vec!["c"]),
            ]
        );
    }

    /// An index that does not describe its answer, or names what the get did not ask for, is refused
    #[test]
    fn an_index_that_does_not_describe_its_answer_is_refused() {
        let refused = |runs: &[(u64, u64)], total: usize| {
            matches!(
                runs_of(runs.iter().copied(), total, &asked(&[1, 2])),
                Err(ProtocolError::MalformedGet(_))
            )
        };
        assert!(refused(&[(3, 1)], 1), "a partition the get did not ask for");
        assert!(refused(&[(1, 2), (2, 2)], 3), "runs past the rows the answer holds");
        assert!(refused(&[(1, u64::MAX)], 3), "a run no row count can hold");
        assert!(refused(&[(1, 1)], 3), "rows no run covers");
        assert!(refused(&[(1, 1), (1, 1)], 2), "a partition named twice");
    }
}
