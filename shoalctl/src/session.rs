//! What a session reads by: the level, a scan's pages and copies, a deadline and the node it is pinned to
//!
//! Each is changed by a `SET`, which is shoalctl's own statement and never reaches a node, and begins as the
//! [settings](crate::settings) say. A statement takes a [`Session`] as it starts and keeps it to its end, so a `SET`
//! changes what runs after it and nothing that is running.
//!
//! # Invariants
//!
//! **What was not set is not sent.** A session with nothing set sends each statement as the client alone would, so the
//! table's own policy and the node's own deadline hold.
//!
//! **A scan is never read by another node than the one asked.** A cluster's scan reads every member's copies, so a session
//! pinned to one refuses it by name, rather than reading round the pin.
//!
//! **A write is never given up on here.** Its deadline is the node's to hold, since one dropped may be applied all the same.

use rkyv::Archive;
use shoal::client::partitions::ClusterPartitions;
use shoal::client::scans::ScanBuilder;
use shoal::client::scans::ordered::OrderedBuilder;
use shoal::client::{Errors, ReadLevel, SendOptions, Shoal, ShoalResponse, ShqlParseError};
use shoal::shared::levels::LatencyLevel;
use shoal::shared::identity::NodeId;
use shoal::shared::protocol::error::ErrorCode;
use shoal::shared::protocol::partitions::PARTITIONS_DEFAULT_WITHIN_MS;
pub(crate) use shoal::shared::queries::parser::read_time;
use shoal::shared::aggregates::Partial;
use shoal::shared::queries::{ShqlShow, ShqlTotal};
use shoal::shared::protocol::scan::SCAN_MAX_ROWS;
use shoal::shared::scan_lanes::Prefer;
use shoal::traits::QuerySupport;
use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::{Duration, Instant};

/// How long a node is waited for to say what cluster it is of, before it is taken to be of none
const TOPOLOGY_WAIT: Duration = Duration::from_secs(2);

/// How often it is looked at meanwhile
const TOPOLOGY_POLL: Duration = Duration::from_millis(10);

/// The word a statement that changes the session begins with
const SET: &str = "SET";

/// How a session's statements are read, each part none where the client's own default holds
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct Reads {
    /// The level reads are served at
    pub level: Option<ReadLevel>,
    /// The most rows a scan's page has
    pub page: Option<u32>,
    /// The copies a scan of a cluster reads first
    pub copies: Option<Prefer>,
    /// How long a query may take, and each page of a scan
    pub deadline: Option<Duration>,
}

impl Reads {
    /// The options a read is sent with
    #[must_use]
    pub fn options(&self) -> SendOptions {
        SendOptions { read: self.level, ..self.write_options() }
    }

    /// The options a write is sent with, which no level is any of
    #[must_use]
    pub fn write_options(&self) -> SendOptions {
        SendOptions { deadline: self.deadline, ..SendOptions::new() }
    }
}

/// The level a word names
///
/// # Arguments
///
/// * `word` - The word, in any case
///
/// # Errors
///
/// What the levels are, where it names none.
pub fn read_level(word: &str) -> Result<ReadLevel, String> {
    match word.to_ascii_uppercase().as_str() {
        "ONE" => Ok(ReadLevel::One),
        "QUORUM" => Ok(ReadLevel::Quorum),
        _ => Err(format!("`{word}` is no read level: they are ONE and QUORUM")),
    }
}

/// The rows of a page a number names
///
/// # Arguments
///
/// * `rows` - The number
///
/// # Errors
///
/// What it may be, where it is outside that.
pub fn read_page(rows: &str) -> Result<u32, String> {
    let named = rows.parse().ok().filter(|rows| (1..=SCAN_MAX_ROWS).contains(rows));
    named.ok_or_else(|| format!("`{rows}` is no number of rows a page may have: from 1 to {SCAN_MAX_ROWS}"))
}

/// The copies a word names
///
/// # Arguments
///
/// * `word` - The word, in any case
///
/// # Errors
///
/// What they may be, where it names none.
pub fn read_copies(word: &str) -> Result<Prefer, String> {
    match word.to_ascii_uppercase().as_str() {
        "FOLLOWERS" => Ok(Prefer::Followers),
        "LEADERS" => Ok(Prefer::Leaders),
        "ANY" => Ok(Prefer::Voters),
        _ => Err(format!("`{word}` names no copies: they are FOLLOWERS, LEADERS and ANY")),
    }
}

/// The time a number and its unit name
///
/// # Arguments
///
/// * `text` - The time, such as `500ms`, `5s` or `2m`
///
/// # Errors
///
/// How one is written, where this is not.
pub fn read_deadline(text: &str) -> Result<Duration, String> {
    read_time(text).ok_or_else(|| format!("`{text}` is no deadline: write one such as 500ms, 5s or 2m"))
}

/// The word of a level
///
/// # Arguments
///
/// * `level` - The level
fn level_said(level: ReadLevel) -> &'static str {
    match level {
        ReadLevel::One => "ONE",
        ReadLevel::Quorum => "QUORUM",
    }
}

/// The word of the copies a scan reads first
///
/// # Arguments
///
/// * `copies` - The copies
fn copies_said(copies: Prefer) -> &'static str {
    match copies {
        Prefer::Followers => "FOLLOWERS",
        Prefer::Leaders => "LEADERS",
        Prefer::Voters => "ANY",
    }
}

/// A `SET`, what it leaves to the client's default being none
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Set {
    /// Show what is set
    Show,
    /// The level reads are served at
    Level(Option<ReadLevel>),
    /// The most rows a scan's page has
    Page(Option<u32>),
    /// The copies a scan reads first
    Copies(Option<Prefer>),
    /// How long a query may take, and each page of a scan
    Deadline(Option<Duration>),
    /// The one member everything is sent to, by its id or its address
    Node(Option<String>),
}

impl Set {
    /// Read a `SET`, or nothing where a statement is of another kind
    ///
    /// # Arguments
    ///
    /// * `query` - The statement
    ///
    /// # Errors
    ///
    /// When it names nothing that can be set, or a value that cannot have, pointing at the word.
    #[must_use]
    pub fn parse(query: &str) -> Option<Result<Self, ShqlParseError>> {
        let statement = query.trim().trim_end_matches(';').trim_end();
        let word = statement.get(..SET.len()).filter(|word| word.eq_ignore_ascii_case(SET))?;
        let rest = &statement[word.len()..];
        // a longer word is no keyword of ours
        if !rest.is_empty() && !rest.starts_with(char::is_whitespace) {
            return None;
        }
        let refused = |why: String, part: &str| {
            // every part is a slice of the query, so where it is in it is how far along it begins
            let start = part.as_ptr() as usize - query.as_ptr() as usize;
            Some(Err(ShqlParseError::new(why, start, start + part.len(), query)))
        };
        let mut words = rest.split_whitespace();
        let Some(name) = words.next() else {
            return Some(Ok(Set::Show));
        };
        let known = ["LEVEL", "PAGE", "COPIES", "DEADLINE", "NODE"];
        let Some(name) = known.into_iter().find(|known| known.eq_ignore_ascii_case(name)) else {
            return refused(format!("`{name}` is nothing that can be set: {} are", known.join(", ")), name);
        };
        let Some(value) = words.next() else {
            let such = match name {
                "LEVEL" => "ONE or QUORUM",
                "PAGE" => "a number of rows",
                "COPIES" => "FOLLOWERS, LEADERS or ANY",
                "DEADLINE" => "a time such as 5s",
                _ => "a member's id or address, or ANY",
            };
            return refused(format!("SET {name} takes {such}, or DEFAULT"), statement);
        };
        if let Some(more) = words.next() {
            return refused(format!("SET {name} takes one value"), more);
        }
        let named = (!value.eq_ignore_ascii_case("DEFAULT")).then_some(value);
        let set = match name {
            "LEVEL" => named.map(read_level).transpose().map(Set::Level),
            "PAGE" => named.map(read_page).transpose().map(Set::Page),
            "COPIES" => named.map(read_copies).transpose().map(Set::Copies),
            "DEADLINE" => named.map(read_deadline).transpose().map(Set::Deadline),
            // any node is no node in particular
            _ => Ok(Set::Node(named.filter(|name| !name.eq_ignore_ascii_case("ANY")).map(str::to_owned))),
        };
        match set {
            Ok(set) => Some(Ok(set)),
            Err(why) => refused(why, value),
        }
    }
}

/// A client that sends to one member alone, and the address it is known by
pub struct Pinned<S: QuerySupport> {
    /// The client
    client: Arc<Shoal<S>>,
    /// The member's address
    name: String,
}

impl<S: QuerySupport> Clone for Pinned<S> {
    /// The same client under the same name
    fn clone(&self) -> Self {
        Pinned { client: self.client.clone(), name: self.name.clone() }
    }
}

/// What a session's statements are sent through, and how they are read
pub struct Session<S: QuerySupport> {
    /// The client the session was opened with, which sends each query to the node that serves it
    routed: Arc<Shoal<S>>,
    /// The one everything is sent through in its place, while the session is pinned
    pinned: Option<Pinned<S>>,
    /// How they are read
    pub reads: Reads,
    /// The latency level a statement is asked at, its own `AT <level>` or its tab's, or none for each kind's default
    /// ([F173](../../docs/src/features/latency-levels-on-the-wire.md))
    latency: Option<LatencyLevel>,
    /// The deployed cluster it is a session of, if it was opened by an inventory
    deployed: Option<Arc<Deployed>>,
}

/// What an inventory calls the cluster it deployed, and each of its nodes
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Deployed {
    /// The cluster's name
    pub name: String,
    /// Each node's name, by the id it claimed
    pub nodes: BTreeMap<NodeId, String>,
}

impl<S: QuerySupport> Clone for Session<S> {
    /// The session as it is now
    fn clone(&self) -> Self {
        Session {
            routed: self.routed.clone(),
            pinned: self.pinned.clone(),
            reads: self.reads,
            latency: self.latency,
            deployed: self.deployed.clone(),
        }
    }
}

impl<S: QuerySupport> Session<S> {
    /// A session pinned to no node
    ///
    /// # Arguments
    ///
    /// * `shoal` - The client it sends through
    /// * `reads` - How its statements are read
    #[must_use]
    pub fn new(shoal: Arc<Shoal<S>>, reads: Reads) -> Self {
        Session { routed: shoal, pinned: None, reads, latency: None, deployed: None }
    }

    /// The session as it is now, asking what it sends at a latency level, or at each kind's default for none
    /// ([F173](../../docs/src/features/latency-levels-on-the-wire.md))
    ///
    /// A level is a tab's or a statement's, never the whole session's, so no `SET` changes it.
    ///
    /// # Arguments
    ///
    /// * `latency` - The level, if any
    #[must_use]
    pub fn at(&self, latency: Option<LatencyLevel>) -> Self {
        Session { latency, ..self.clone() }
    }

    /// The latency level what this session sends is asked at, if it names one
    #[must_use]
    pub fn latency(&self) -> Option<LatencyLevel> {
        self.latency
    }

    /// This session, with what an inventory calls the cluster it is of
    ///
    /// # Arguments
    ///
    /// * `deployed` - The names, or none where no inventory was named
    #[must_use]
    pub fn of_deployed(mut self, deployed: Option<Deployed>) -> Self {
        self.deployed = deployed.map(Arc::new);
        self
    }

    /// What an inventory calls the cluster this is a session of, if one opened it
    #[must_use]
    pub fn deployed(&self) -> Option<&Deployed> {
        self.deployed.as_deref()
    }

    /// A session as the settings say it begins, pinned to a member if they name one
    ///
    /// # Arguments
    ///
    /// * `shoal` - The client it sends through
    /// * `reads` - How its statements are read
    /// * `node` - The member, by its id or its address
    ///
    /// # Errors
    ///
    /// As [`Session::connect`].
    pub async fn open(shoal: Arc<Shoal<S>>, reads: Reads, node: Option<&str>) -> Result<Self, String>
    where
        S: Send + Sync + 'static,
        for<'a> <<S as QuerySupport>::ResponseKinds as Archive>::Archived: rkyv::bytecheck::CheckBytes<
                rkyv::rancor::Strategy<
                    rkyv::validation::Validator<
                        rkyv::validation::archive::ArchiveValidator<'a>,
                        rkyv::validation::shared::SharedValidator,
                    >,
                    rkyv::rancor::Error,
                >,
            >,
    {
        let mut session = Self::new(shoal, reads);
        if let Some(name) = node {
            session.pinned = Some(session.connect(name).await?);
        }
        Ok(session)
    }

    /// The client statements are sent through
    #[must_use]
    pub fn client(&self) -> &Arc<Shoal<S>> {
        self.pinned.as_ref().map_or(&self.routed, |pinned| &pinned.client)
    }

    /// The client the session was opened with, wherever it is pinned
    #[must_use]
    pub fn routed(&self) -> &Arc<Shoal<S>> {
        &self.routed
    }

    /// The address of the one member everything is sent to, while the session is pinned
    #[must_use]
    pub fn pinned_to(&self) -> Option<&str> {
        self.pinned.as_ref().map(|pinned| pinned.name.as_str())
    }

    /// Send everything to one member from now on, or to whichever serves it
    ///
    /// # Arguments
    ///
    /// * `pinned` - The member, or none
    pub fn pin(&mut self, pinned: Option<Pinned<S>>) {
        self.pinned = pinned;
    }

    /// Do a `SET` that waits for nothing, handing back the member's name where it is one that does
    ///
    /// # Arguments
    ///
    /// * `set` - What to set
    pub fn set(&mut self, set: Set) -> Option<String> {
        match set {
            Set::Show => {}
            Set::Level(level) => self.reads.level = level,
            Set::Page(page) => self.reads.page = page,
            Set::Copies(copies) => self.reads.copies = copies,
            Set::Deadline(deadline) => self.reads.deadline = deadline,
            Set::Node(None) => self.pinned = None,
            Set::Node(Some(name)) => return Some(name),
        }
        None
    }

    /// Connect to one member, for the session to be pinned to
    ///
    /// # Arguments
    ///
    /// * `name` - The member's id, or the address clients reach it at
    ///
    /// # Errors
    ///
    /// Who the members are where it is none of them, or why it could not be connected to.
    pub async fn connect(&self, name: &str) -> Result<Pinned<S>, String>
    where
        S: Send + Sync + 'static,
        for<'a> <<S as QuerySupport>::ResponseKinds as Archive>::Archived: rkyv::bytecheck::CheckBytes<
                rkyv::rancor::Strategy<
                    rkyv::validation::Validator<
                        rkyv::validation::archive::ArchiveValidator<'a>,
                        rkyv::validation::shared::SharedValidator,
                    >,
                    rkyv::rancor::Error,
                >,
            >,
    {
        // a client that only just connected may not have been told yet
        let since = Instant::now();
        while self.routed.topology().is_none() && since.elapsed() < TOPOLOGY_WAIT {
            tokio::time::sleep(TOPOLOGY_POLL).await;
        }
        let members = self.routed.topology().map(|topology| topology.members).unwrap_or_default();
        if members.is_empty() {
            return Err(format!("there is no node {name} to ask alone: this node is in no cluster"));
        }
        let Some(member) = members
            .iter()
            .find(|member| member.client.eq_ignore_ascii_case(name) || member.node.to_string().eq_ignore_ascii_case(name))
        else {
            let there: Vec<String> = members.iter().map(|member| format!("{} ({})", member.client, member.node)).collect();
            return Err(format!("{name} is no member of this cluster. Its members are {}", there.join(", ")));
        };
        let client = self.routed.pinned(member.node).await;
        let client = client.map_err(|error| format!("{} could not be connected to: {error:?}", member.client))?;
        Ok(Pinned { client: Arc::new(client), name: member.client.clone() })
    }

    /// Start a scan, a listing or an aggregate as this session reads
    ///
    /// # Arguments
    ///
    /// * `make` - What makes it of the client
    ///
    /// # Errors
    ///
    /// That the session is pinned to one member, which a scan cannot be asked of.
    pub fn scan<'a, T>(
        &'a self,
        make: impl FnOnce(&'a Shoal<S>) -> ScanBuilder<'a, S, T>,
    ) -> Result<ScanBuilder<'a, S, T>, Errors> {
        self.scannable()?;
        let mut scan = make(&self.routed);
        if let Some(level) = self.reads.level {
            scan = scan.level(level);
        }
        // the level its pages are answered at, apart from the read level its copies are judged by (F173)
        if let Some(latency) = self.latency {
            scan = scan.latency(latency);
        }
        if let Some(rows) = self.reads.page {
            scan = scan.page(rows, 0, 0);
        }
        if let Some(copies) = self.reads.copies {
            scan = scan.copies(copies);
        }
        if let Some(deadline) = self.reads.deadline {
            scan = scan.deadline(deadline);
        }
        Ok(scan)
    }

    /// Start an ordered scan as this session reads
    ///
    /// # Arguments
    ///
    /// * `make` - What makes it of the client
    ///
    /// # Errors
    ///
    /// As [`Session::scan`].
    pub fn ordered<'a, T>(
        &'a self,
        make: impl FnOnce(&'a Shoal<S>) -> OrderedBuilder<'a, S, T>,
    ) -> Result<OrderedBuilder<'a, S, T>, Errors> {
        self.scannable()?;
        let mut scan = make(&self.routed);
        if let Some(level) = self.reads.level {
            scan = scan.level(level);
        }
        // the level its pages are answered at, apart from the read level its copies are judged by (F173)
        if let Some(latency) = self.latency {
            scan = scan.latency(latency);
        }
        if let Some(rows) = self.reads.page {
            scan = scan.page(rows, 0, 0);
        }
        if let Some(copies) = self.reads.copies {
            scan = scan.copies(copies);
        }
        if let Some(deadline) = self.reads.deadline {
            scan = scan.deadline(deadline);
        }
        Ok(scan)
    }

    /// Ask for a table's largest or busiest partitions, a pass over them given the session's deadline to run in
    /// ([F193](../../docs/src/features/hot-partitions.md))
    ///
    /// # Arguments
    ///
    /// * `show` - The statement
    ///
    /// # Errors
    ///
    /// That the session is pinned to one member, or what the members refused it as.
    pub async fn show(&self, show: &ShqlShow) -> Result<ClusterPartitions, Errors> {
        // what one member says of a partition is its own copy's bytes and its own share of the queries
        if let Some(pinned) = &self.pinned {
            return Err(Errors::Config(format!(
                "a SHOW puts together what every member says, so it cannot be asked of {} alone: SET NODE ANY lifts the pin",
                pinned.name
            )));
        }
        let within = self.reads.deadline.unwrap_or(Duration::from_millis(PARTITIONS_DEFAULT_WITHIN_MS.into()));
        self.routed.show_shql(show, within).await
    }

    /// Say that a scan cannot be asked of the one member the session is pinned to, if it is
    fn scannable(&self) -> Result<(), Errors> {
        // only a member of a cluster is ever pinned to
        match &self.pinned {
            Some(pinned) => Err(Errors::Config(format!(
                "a scan reads every member's copies, so it cannot be asked of {} alone: SET NODE ANY lifts the pin",
                pinned.name
            ))),
            None => Ok(()),
        }
    }

    /// Send a read of one query, given up on at the session's deadline
    ///
    /// The node holds it to the same deadline. It is held here too, since a node that has gone silent refuses nothing.
    ///
    /// # Arguments
    ///
    /// * `query` - The query
    ///
    /// # Errors
    ///
    /// What it was refused as, or that its deadline passed.
    pub async fn read(&self, query: S::QueryKinds) -> Result<ShoalResponse<S>, Errors>
    where
        S: Send + Sync + 'static,
        S::QueryKinds: Send,
        <S::ResponseKinds as Archive>::Archived:
            rkyv::Deserialize<S::ResponseKinds, rkyv::rancor::Strategy<rkyv::de::Pool, rkyv::rancor::Error>>,
        for<'a> <<S as QuerySupport>::ResponseKinds as Archive>::Archived: rkyv::bytecheck::CheckBytes<
                rkyv::rancor::Strategy<
                    rkyv::validation::Validator<
                        rkyv::validation::archive::ArchiveValidator<'a>,
                        rkyv::validation::shared::SharedValidator,
                    >,
                    rkyv::rancor::Error,
                >,
            >,
    {
        self.in_time(self.send(query, self.reads.options())).await
    }

    /// Ask for the total a `SELECT` of aggregates names, given up on at the session's deadline as a read is
    /// ([F195](../../docs/src/features/partition-totals.md))
    ///
    /// # Arguments
    ///
    /// * `total` - The statement
    ///
    /// # Errors
    ///
    /// What it was refused as, or that its deadline passed.
    pub async fn total(&self, total: ShqlTotal<S::QueryKinds>) -> Result<Partial, Errors>
    where
        S: Send + Sync + 'static,
        S::QueryKinds: Send,
        <S::ResponseKinds as Archive>::Archived:
            rkyv::Deserialize<S::ResponseKinds, rkyv::rancor::Strategy<rkyv::de::Pool, rkyv::rancor::Error>>,
        for<'a> <<S as QuerySupport>::ResponseKinds as Archive>::Archived: rkyv::bytecheck::CheckBytes<
                rkyv::rancor::Strategy<
                    rkyv::validation::Validator<
                        rkyv::validation::archive::ArchiveValidator<'a>,
                        rkyv::validation::shared::SharedValidator,
                    >,
                    rkyv::rancor::Error,
                >,
            >,
    {
        // a program's own client may have options of its own, which saying nothing leaves as they are
        let options = self.reads.options();
        self.in_time(async {
            match options.is_empty() {
                true => self.client().total_shql(total).await,
                false => self.client().total_shql_with(total, &options).await,
            }
        })
        .await
    }

    /// Wait for a read's answer until the session's deadline, if it has one
    ///
    /// # Arguments
    ///
    /// * `sent` - The read
    ///
    /// # Errors
    ///
    /// What the read was refused as, or that the deadline passed.
    async fn in_time<T>(&self, sent: impl Future<Output = Result<T, Errors>>) -> Result<T, Errors> {
        let Some(deadline) = self.reads.deadline else {
            return sent.await;
        };
        // dropped at its deadline, it is cancelled on the node
        tokio::time::timeout(deadline, sent).await.unwrap_or_else(|_| {
            Err(Errors::Server {
                query_id: None,
                index: None,
                code: ErrorCode::Timeout,
                msg: format!("it was not answered within its deadline of {deadline:?}, and was cancelled"),
            })
        })
    }

    /// Send a write of one query, waited for until it is answered
    ///
    /// # Arguments
    ///
    /// * `query` - The query
    ///
    /// # Errors
    ///
    /// What it was refused as.
    pub async fn write(&self, query: S::QueryKinds) -> Result<ShoalResponse<S>, Errors>
    where
        S: Send + Sync + 'static,
        S::QueryKinds: Send,
        <S::ResponseKinds as Archive>::Archived:
            rkyv::Deserialize<S::ResponseKinds, rkyv::rancor::Strategy<rkyv::de::Pool, rkyv::rancor::Error>>,
        for<'a> <<S as QuerySupport>::ResponseKinds as Archive>::Archived: rkyv::bytecheck::CheckBytes<
                rkyv::rancor::Strategy<
                    rkyv::validation::Validator<
                        rkyv::validation::archive::ArchiveValidator<'a>,
                        rkyv::validation::shared::SharedValidator,
                    >,
                    rkyv::rancor::Error,
                >,
            >,
    {
        self.send(query, self.reads.write_options()).await
    }

    /// Send one query, with options only where they say something
    ///
    /// # Arguments
    ///
    /// * `query` - The query
    /// * `options` - The options
    ///
    /// # Errors
    ///
    /// What it was refused as.
    async fn send(&self, query: S::QueryKinds, options: SendOptions) -> Result<ShoalResponse<S>, Errors>
    where
        S: Send + Sync + 'static,
        S::QueryKinds: Send,
        <S::ResponseKinds as Archive>::Archived:
            rkyv::Deserialize<S::ResponseKinds, rkyv::rancor::Strategy<rkyv::de::Pool, rkyv::rancor::Error>>,
        for<'a> <<S as QuerySupport>::ResponseKinds as Archive>::Archived: rkyv::bytecheck::CheckBytes<
                rkyv::rancor::Strategy<
                    rkyv::validation::Validator<
                        rkyv::validation::archive::ArchiveValidator<'a>,
                        rkyv::validation::shared::SharedValidator,
                    >,
                    rkyv::rancor::Error,
                >,
            >,
    {
        // a program's own client may have options of its own, which saying nothing leaves as they are, and a latency
        // level rides the frame's header apart from them (F173)
        match (options.is_empty(), self.latency) {
            (true, None) => self.client().send_one(query).await,
            (true, Some(level)) => self.client().at(level).send_one(query).await,
            (false, None) => self.client().send_one_with(query, &options).await,
            (false, Some(level)) => self.client().send_one_with(query, &options.latency(level)).await,
        }
    }

    /// What is set, for the status bar, or nothing where nothing is
    #[must_use]
    pub fn said(&self) -> Option<String> {
        let Reads { level, page, copies, deadline } = self.reads;
        let parts = [
            level.map(|level| level_said(level).to_owned()),
            page.map(|rows| format!("{rows} a page")),
            copies.map(|copies| format!("copies {}", copies_said(copies))),
            deadline.map(|deadline| format!("deadline {deadline:?}")),
            self.pinned.as_ref().map(|pinned| format!("node {}", pinned.name)),
        ];
        let said: Vec<String> = parts.into_iter().flatten().collect();
        (!said.is_empty()).then(|| said.join(", "))
    }

    /// Everything that can be set and what it is, a line each, as a bare `SET` answers
    #[must_use]
    pub fn listed(&self) -> String {
        let Reads { level, page, copies, deadline } = self.reads;
        let line = |name: &str, set: Option<String>, default: &str| {
            format!("{name:<9}{}\n", set.unwrap_or_else(|| format!("DEFAULT, {default}")))
        };
        [
            line("LEVEL", level.map(|level| level_said(level).to_owned()), "each table's own read policy, and QUORUM for a LIST"),
            line("PAGE", page.map(|rows| rows.to_string()), "up to 1,000 rows"),
            line("COPIES", copies.map(|copies| copies_said(copies).to_owned()), "FOLLOWERS"),
            line("DEADLINE", deadline.map(|deadline| format!("{deadline:?}")), "the node's own"),
            line("NODE", self.pinned.as_ref().map(|pinned| pinned.name.clone()), "ANY"),
        ]
        .concat()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Each thing that can be set is read in any case, and `DEFAULT` leaves it to the client
    #[test]
    fn a_set_names_one_thing_and_its_value() {
        for (query, set) in [
            ("SET", Set::Show),
            (" set ; ", Set::Show),
            ("SET LEVEL QUORUM", Set::Level(Some(ReadLevel::Quorum))),
            ("set level one;", Set::Level(Some(ReadLevel::One))),
            ("SET LEVEL DEFAULT", Set::Level(None)),
            ("SET PAGE 10000", Set::Page(Some(10_000))),
            ("SET COPIES any", Set::Copies(Some(Prefer::Voters))),
            ("SET DEADLINE 500ms", Set::Deadline(Some(Duration::from_millis(500)))),
            ("SET\tDEADLINE\n2m", Set::Deadline(Some(Duration::from_secs(120)))),
            ("SET NODE 10.0.0.2:12000", Set::Node(Some("10.0.0.2:12000".to_owned()))),
            ("SET NODE ANY", Set::Node(None)),
            ("SET NODE default", Set::Node(None)),
        ] {
            assert_eq!(Set::parse(query).expect("it is a SET").expect(query), set, "{query}");
        }
        for query in ["SETTLE", "SELECT * FROM Movie WHERE id = 1", "", "é", "UPDATE Movie SET a = 1"] {
            assert!(Set::parse(query).is_none(), "{query}");
        }
    }

    /// What cannot be set is refused, pointing at the word that is wrong
    #[test]
    fn a_wrong_set_points_at_its_word() {
        for (query, wrong) in [
            ("SET LEVEL ALL", "ALL"),
            ("SET SPEED 5", "SPEED"),
            ("SET PAGE 0", "0"),
            ("SET PAGE 10001;", "10001"),
            ("SET COPIES MOST", "MOST"),
            ("SET DEADLINE 5", "5"),
            ("SET DEADLINE 0s", "0s"),
            ("SET DEADLINE 5h", "5h"),
            ("SET DEADLINE é", "é"),
            ("  SET LEVEL ONE TWO", "TWO"),
            ("SET LEVEL", "SET LEVEL"),
        ] {
            let error = Set::parse(query).expect("it is a SET").expect_err(query);
            assert_eq!(&query[error.start..error.end], wrong, "{query}");
        }
    }
}
