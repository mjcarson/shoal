//! A scan of a table, driven a page at a time ([F145](../../../docs/src/features/scan-driver.md))
//!
//! `client.scan(MovieScan::new())` reads a table whole. The driver asks the node for pages
//! ([`ScanPage`]), each over the tablets a **stream** still has to read, and hands the caller each
//! page's rows once its answer is whole and every chunk of it validated
//! ([W4](../../../docs/src/future-work/scans/cursor-and-pages.md),
//! [W10](../../../docs/src/future-work/scans/api.md#the-client)).
//!
//! A client of a standalone node knows no executor, so it learns them: its first page asks every
//! tablet, the executor hosting the lowest reads its own and refuses the rest `HostedElsewhere`,
//! and the refused tablets become a stream of their own. After as many pages as the node has
//! executors there is a stream for each, and each tablet is read by one of them.
//!
//! # Invariants
//!
//! **No row of a page is handed on until its whole answer is in, held to the page that asked it,
//! and every chunk of it validated.** So a page whose connection was cut is asked again from where
//! it began and hands out nothing twice, and an answer that cannot be right hands out nothing.
//!
//! **A short or empty page never ends a scan.** A scan ends when every tablet is finished.
//!
//! **A checkpoint covers exactly the pages handed out**, never a page still in flight or waiting
//! to be handed out: a scan resumed from it hands out what this one had not.
//!
//! **Every ask has a fresh page id**, so a late answer or a cancel of an ask given up never meets
//! the ask after it; and a scan that is dropped cancels the pages it has in flight.

use std::collections::{BTreeMap, HashMap, VecDeque};
use std::future::Future;
use std::io::IoSlice;
use std::pin::Pin;
use std::sync::Arc;
use std::time::{Duration, Instant};

use futures::future::{abortable, AbortHandle};
use futures::stream::{FuturesUnordered, StreamExt};
use rkyv::bytecheck::CheckBytes;
use rkyv::util::AlignedVec;
use rkyv::Archive;
use shoal_channel::KeptReceiver;
use uuid::Uuid;

use super::cancel::{Canceller, ScanPlace};
use super::{cancel_owed, receive_failed, retriable, routing, ClientMsg, Shoal, ShoalConnectionManager, Waiter};
use kanal::{AsyncReceiver, AsyncSender};
use shoal_proto::client::Errors;
use shoal_proto::shared::checksum::crc64;
use shoal_proto::shared::partitions::{PartitionValidator, PartitionedRow, PARTITION_LAYOUT};
use shoal_proto::shared::placement::{TABLET_BITS, TABLET_COUNT};
use shoal_proto::shared::protocol::error::ErrorCode;
use shoal_proto::shared::protocol::read::ReadLevel;
use shoal_proto::shared::protocol::scan::{
    PageExpect, PartitionPage, RowsPage, ScanAnswer, ScanBody, ScanCursor, ScanEnded, ScanIdentity,
    ScanPage, ScanTarget, ScanToken, TabletSet, CLIENT_CAP_SCANS, SCAN_MAX_CURSORS,
    SCAN_PAGES_A_CONNECTION,
};
use shoal_proto::shared::protocol::ProtocolError;
use shoal_proto::shared::identity::TableId;
use shoal_proto::shared::queries::{ScanSpec, ShqlScan, TableScan};
use shoal_proto::shared::responses::ArchivedGetRows;
use shoal_proto::shared::traits::{QuerySupport, RkyvSupport, ShoalProjection, ShoalTableSupport};

/// How many pages a stream asks at once of the executor it settled on, unless a scan names it:
/// what a shard admits of the scan class by default
pub const DEFAULT_STREAMS_PER_SHARD: usize = 2;

/// The most pages a scan has in flight at once on one node
const MAX_PAGES_IN_FLIGHT: usize = 64;

/// The shortest a stream waits before it asks a page that was shed again
const SHED_WAIT_MIN: Duration = Duration::from_millis(2);

/// The longest it waits, each shed in a row doubling it
const SHED_WAIT_MAX: Duration = Duration::from_millis(250);

/// How long a scan goes on asking with no page answered before it ends by the refusal it met
pub const DEFAULT_SCAN_PATIENCE: Duration = Duration::from_secs(60);

/// How long one page's answer is waited for before the ask is given up and made again
const PAGE_WAIT: Duration = Duration::from_secs(45);

/// The most connections of the shared pool a page looks at for a place, for a client that keeps no
/// connections of its scans' own: enough to hold a scan's whole flight at its node's bound
const SHARED_PLACES_LOOKED_AT: usize = MAX_PAGES_IN_FLIGHT / SCAN_PAGES_A_CONNECTION;

/// Where a client's scan pages find a place on a connection, never past what its node serves a
/// connection ([item 386](../../../../docs/src/appendix/resolved/scan-pages-held-to-the-bound.md))
///
/// A node serves at most [`SCAN_PAGES_A_CONNECTION`] pages of scans a connection and sheds the
/// rest. Each connection counts this client's pages in flight on it, and a page is written only on
/// one with room. One ask looks for a place at a time, holding the full connections it has looked at
/// so the pool hands out or opens another, so two asks never hold each other's connections and a
/// burst of asks opens connections one by one.
pub(crate) struct ScanPlaces {
    /// Told whenever a page gives its place back, which an ask that found none waits on
    freed: Arc<tokio::sync::Notify>,
    /// Held by the one ask looking for a place
    choosing: tokio::sync::Mutex<()>,
    /// How many connections an ask looks at before it waits: every one the pool may open
    looked_at: usize,
}

impl ScanPlaces {
    /// Places on a pool's connections
    ///
    /// # Arguments
    ///
    /// * `scan_connections` - The connections set apart for scans, zero for none
    /// * `shared` - The most connections of the shared pool, which scans use when none are set apart
    pub(crate) fn new(scan_connections: u32, shared: u32) -> Self {
        // every connection a scan's own pool may open, or as many of the shared pool's as hold a
        // scan's whole flight, never more than it may open
        let looked_at = if scan_connections > 0 {
            scan_connections as usize
        } else {
            SHARED_PLACES_LOOKED_AT.min(shared as usize)
        };
        ScanPlaces {
            freed: Arc::new(tokio::sync::Notify::new()),
            choosing: tokio::sync::Mutex::new(()),
            looked_at: looked_at.max(1),
        }
    }
}

/// Gives an ask's place back when the ask ends, however it ends: its answer's reader gives it back
/// too, and whichever is first gives it back once
struct PlaceHeld(Arc<ScanPlace>);

impl Drop for PlaceHeld {
    /// Give the place back
    fn drop(&mut self) {
        self.0.release();
    }
}

/// A connection with room for one more of its node's scan pages, and the page's place on it
///
/// The pool hands its idle connections out in turn: one full of this client's pages is held while
/// the next is looked at, so the pool hands out another or opens one, up to every connection it
/// may open. With none to be had the ask waits for a page of this client's to give its place back,
/// so it never writes a page its node would shed for the connection's bound
/// ([item 386](../../../../docs/src/appendix/resolved/scan-pages-held-to-the-bound.md)).
///
/// # Arguments
///
/// * `client` - The client
///
/// # Errors
///
/// A pool that could hand out no connection.
async fn place_a_page<S: QuerySupport>(
    client: &Shoal<S>,
) -> Result<(bb8::PooledConnection<'static, ShoalConnectionManager>, Arc<ScanPlace>), Errors> {
    // a connection set apart for scans, so a page's data frames are ahead of no small answer and
    // its node's pace on the link holds back no object's answer (F147)
    let pool = client.scan_pool.as_ref().unwrap_or(&client.pool);
    let places = &client.scan_places;
    loop {
        // armed before any connection is looked at, so a place given back meanwhile wakes this ask
        let mut freed = std::pin::pin!(places.freed.notified());
        freed.as_mut().enable();
        {
            // one ask looks at a time, so two never hold each other's connections
            let _choosing = places.choosing.lock().await;
            let mut full = Vec::with_capacity(places.looked_at);
            while full.len() < places.looked_at {
                let conn = pool.get_owned().await.map_err(routing::pool_failed)?;
                if let Some(place) = conn.shared.take_scan_place(&places.freed) {
                    return Ok((conn, place));
                }
                // full: held while the next is looked at, and handed back below
                full.push(conn);
            }
        }
        // every connection the pool may open is full of this client's pages: one gives a place back
        freed.await;
    }
}

/// What a row type has to be for a scan to read it back, in either body
///
/// Every table's row and every projection of one is, by its derives; the bounds are stated once
/// here so a scan's own signatures need not repeat them.
pub trait ScanRow<R>: ShoalProjection<Row = R> + Unpin
where
    R: ShoalTableSupport,
{
    /// Read a page's body into its rows, refusing all of it unless every chunk of it is right
    ///
    /// # Arguments
    ///
    /// * `body` - What the page's answer carries its rows as
    /// * `bytes` - The body, in a buffer aligned to sixteen
    /// * `expect` - What the answer's head says of it, and what its page may hold
    ///
    /// # Errors
    ///
    /// A body that is not what its answer describes, none of its rows handed out.
    fn read_body(body: ScanBody, bytes: AlignedVec, expect: &PageExpect) -> Result<Vec<Self>, Errors>;
}

impl<R, P> ScanRow<R> for P
where
    R: ShoalTableSupport + PartitionedRow,
    <R as Archive>::Archived: rkyv::Deserialize<R, rkyv::api::high::HighDeserializer<rkyv::rancor::Error>>,
    P: ShoalProjection<Row = R> + Unpin,
    ArchivedGetRows<P>: rkyv::Portable + for<'a> CheckBytes<PartitionValidator<'a>>,
    <P as Archive>::Archived: rkyv::Deserialize<P, rkyv::api::high::HighDeserializer<rkyv::rancor::Error>>,
{
    /// Read a page's body into its rows: a get's rows as they are, or the table's partitions
    /// decoded into the same rows
    fn read_body(body: ScanBody, bytes: AlignedVec, expect: &PageExpect) -> Result<Vec<Self>, Errors> {
        // a row that will not deserialize after it validated is an allocation that failed
        let unread = |error: rkyv::rancor::Error| Errors::Config(format!("a scan's row could not be read: {error}"));
        match body {
            ScanBody::Rows => RowsPage::<P>::read(bytes, expect)?.into_rows().map_err(unread),
            // only a scan of whole rows asks for partitions, so each row is the projection itself
            ScanBody::Partitions => Ok(PartitionPage::<R>::read(bytes, expect)?
                .into_rows()
                .map_err(unread)?
                .iter()
                .map(P::from_row)
                .collect()),
        }
    }
}

/// A scan of a table about to be started: what it asks, and how its pages are asked
pub struct ScanBuilder<'a, S: QuerySupport, T> {
    /// The client
    client: &'a Shoal<S>,
    /// The table it reads, and what it asks of each row
    what: ScanOf<T>,
    /// The level its pages are read at, or the table's policy
    level: Option<ReadLevel>,
    /// The rows a page may hand out, or zero for a page's default
    rows: u32,
    /// The bytes a page's answer may reach, or zero for a page's default
    answer_bytes: u32,
    /// The bytes a page may read, or zero for a page's default
    work: u32,
    /// The tablets this scan reads
    tablets: TabletSet,
    /// Where it left the tablets it read part of, when it goes on from a token
    cursors: Vec<ScanCursor>,
    /// The scan's identity, a token's when it goes on from one
    id: Uuid,
    /// How many pages a stream asks at once of the executor it settled on
    per_shard: usize,
    /// How long it goes on asking with no page answered
    patience: Duration,
    /// Whether a stream asks its next page as its last page's head arrives, before its rows (X39)
    ahead: bool,
}

/// What reads a page's body into the rows a scan hands out
enum PageReader<T> {
    /// A typed scan's: either body, into the scan's projection
    Typed(fn(ScanBody, AlignedVec, &PageExpect) -> Result<Vec<T>, Errors>),
    /// A scan parsed from SHQL: the rows body, into each row's values
    Rows(fn(AlignedVec, &PageExpect) -> Result<Vec<T>, Errors>),
}

impl<T> Clone for PageReader<T> {
    /// The same reader again
    fn clone(&self) -> Self {
        *self
    }
}

impl<T> Copy for PageReader<T> {}

impl<T> PageReader<T> {
    /// Read a page's body into its rows, refusing all of it unless every chunk of it is right
    ///
    /// # Arguments
    ///
    /// * `body` - What the page's answer carries its rows as
    /// * `bytes` - The body, in a buffer aligned to sixteen
    /// * `expect` - What the answer's head says of it, and what its page may hold
    fn read(self, body: ScanBody, bytes: AlignedVec, expect: &PageExpect) -> Result<Vec<T>, Errors> {
        match self {
            PageReader::Typed(read) => read(body, bytes, expect),
            PageReader::Rows(read) => read(bytes, expect),
        }
    }
}

/// The table a scan reads and what it asks of each row, with the row's type erased
struct ScanOf<T> {
    /// The table
    table: TableId,
    /// The table's name
    table_name: &'static str,
    /// Its spec, archived, or why it could not be
    spec: Result<Vec<u8>, String>,
    /// Whether it keeps every row and every field
    plain: bool,
    /// Whether it asks to be answered in partitions
    partitions: bool,
    /// The most rows it hands out
    limit: Option<u64>,
    /// What reads its pages
    read: PageReader<T>,
}

impl<T> Clone for ScanOf<T> {
    /// The same scan again
    fn clone(&self) -> Self {
        ScanOf {
            table: self.table,
            table_name: self.table_name,
            spec: self.spec.clone(),
            plain: self.plain,
            partitions: self.partitions,
            limit: self.limit,
            read: self.read,
        }
    }
}

/// What a running scan has done
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct ScanStats {
    /// The pages answered
    pub pages: u64,
    /// The rows handed to the scan by its pages, before its limit
    pub rows: u64,
    /// The bytes of their bodies
    pub bytes: u64,
    /// The rows its pages read on their shards, before its filter
    pub rows_read: u64,
    /// The pages asked again: shed, unanswered, or cut off part way
    pub asked_again: u64,
    /// The tablets a page refused as another executor's, each then asked in a stream of its own
    pub hosted_elsewhere: u64,
    /// The pages that ended inside a partition too large for one
    pub cut: u64,
    /// The streams the scan made: one over the tablets it began with, one for each set of
    /// tablets a page refused as another executor's, and each share of a settled stream
    pub streams: u64,
    /// The longest data frame any page's body came in
    pub longest_frame: u32,
    /// The pages asked ahead of a page's rows (X39)
    pub asked_ahead: u64,
    /// Of those, the pages given up because the page they were asked ahead of was asked again
    pub ahead_given_up: u64,
}

/// One stream of a scan: some tablets one page at a time reads through
#[derive(Debug, Clone)]
struct ScanStream {
    /// The tablets it still has to read
    tablets: TabletSet,
    /// Whether a page of it came back with no tablet of another executor's, so it is one's alone
    settled: bool,
    /// How long it waits before its next ask, after a page that was shed or moved nothing
    wait: Duration,
}

/// A page that came back, read and waiting to be handed out
struct ReadyPage<T> {
    /// The page that was asked
    asked: ScanPage,
    /// Its answer's head
    answer: ScanAnswer,
    /// Its rows
    rows: Vec<T>,
}

/// What one ask of a page came to, with the stream that asked it
struct Asked {
    /// The stream
    stream: ScanStream,
    /// The page it asked
    page: ScanPage,
    /// Its answer, its body and the longest data frame the body came in
    outcome: Result<(ScanAnswer, AlignedVec, u32), Errors>,
    /// The page this one was asked ahead of, whose rows are handed out first (X39)
    after: Option<Uuid>,
}

/// A page's answer, its body and the longest data frame the body came in
type Whole = (ScanAnswer, AlignedVec, u32);

/// The rest of a page's answer once its head has come: its body, or the failure of its ask
type Rest<'a> = Pin<Box<dyn Future<Output = Result<Whole, Errors>> + Send + 'a>>;

/// What one ask of a page came to so far
enum Came<'a> {
    /// Its whole answer, or the failure of its ask
    Whole(Asked),
    /// Its answer's head ahead of its body, for a scan that asks ahead (X39)
    Head {
        /// The stream
        stream: ScanStream,
        /// The page it asked
        page: ScanPage,
        /// The answer's head
        answer: ScanAnswer,
        /// What waits for its body
        rest: Rest<'a>,
        /// The page this one was asked ahead of
        after: Option<Uuid>,
    },
    /// Nothing: a page asked ahead of one that was asked again, its ask given up
    Aborted,
}

impl Came<'_> {
    /// The page this came to a page asked ahead of, if it was asked ahead
    fn after(&self) -> Option<Uuid> {
        match self {
            Came::Whole(asked) => asked.after,
            Came::Head { after, .. } => *after,
            Came::Aborted => None,
        }
    }
}

/// A page being asked, which the scan waits on beside the others
type Asking<'a> = Pin<Box<dyn Future<Output = Came<'a>> + Send + 'a>>;

/// What an ask of a page came to: its whole answer, or its head with what waits for its body
enum Answered<'a> {
    /// The whole answer
    Whole(Whole),
    /// The head, its body still to come
    Head(ScanAnswer, Rest<'a>),
}

/// A running scan: its rows a page at a time, and where it stands
pub struct Scan<'a, S: QuerySupport, T> {
    /// The client
    client: &'a Shoal<S>,
    /// The scan's identity, the same on every page
    id: Uuid,
    /// What the scan is, which a token of it is held to
    identity: ScanIdentity,
    /// Its spec, archived, as every page carries it
    spec: Arc<Vec<u8>>,
    /// The rows a page may hand out, the bytes its answer may reach and the bytes it may read
    bounds: (u32, u32, u32),
    /// The streams with no page in flight
    idle: Vec<ScanStream>,
    /// The tablets a page refused as another executor's, in no stream yet
    unplaced: TabletSet,
    /// Where each tablet read part way stands, as the pages asked next carry it
    cursors: BTreeMap<u16, ScanCursor>,
    /// The pages in flight
    flight: FuturesUnordered<Asking<'a>>,
    /// The pages answered and read, in the order they came, waiting to be handed out
    ready: VecDeque<ReadyPage<T>>,
    /// The rows of the page being handed out a row at a time
    buffer: VecDeque<T>,
    /// The page last handed out, which a checkpoint does not cover until its last row is taken
    uncounted: Option<(ScanPage, ScanAnswer)>,
    /// How many of its rows `next` has handed out
    partial: usize,
    /// The tablets not finished by the pages handed out, which a checkpoint names
    handed: TabletSet,
    /// Where each tablet the pages handed out left part way stands
    handed_cursors: BTreeMap<u16, ScanCursor>,
    /// The rows it may still hand out, when the scan names a limit
    limit: Option<u64>,
    /// How many pages a stream asks at once of the executor it settled on
    per_shard: usize,
    /// How long it goes on asking with no page answered
    patience: Duration,
    /// When a page last moved the scan on, or its caller last began to wait for one, if later
    progressed: Instant,
    /// What it has done
    stats: ScanStats,
    /// Whether it ended: every tablet finished, its limit met, or a refusal
    done: bool,
    /// What reads its pages
    read: PageReader<T>,
    /// Whether a stream asks its next page as its last page's head arrives (X39)
    ahead: bool,
    /// The pages whose whole answer has not come with a page asked ahead of them, by id, and what
    /// gives that page up
    successors: HashMap<Uuid, AbortHandle>,
    /// What came for pages asked ahead before the page they were asked ahead of was settled, by
    /// that page's id, in the order it came
    stashed: HashMap<Uuid, Vec<Came<'a>>>,
}

/// What cancels a page nobody waits for any more: a scan that was dropped, or an ask given up
struct CancelOnDrop {
    /// Every query in flight, by id
    channel_map: Arc<papaya::HashMap<Uuid, Waiter>>,
    /// What cancels
    canceller: Option<Canceller>,
    /// The page's id
    id: Uuid,
    /// Whether the page is still owed an answer
    armed: bool,
}

impl Drop for CancelOnDrop {
    /// Cancel the page on the connection that owes it, and forget its slot
    fn drop(&mut self) {
        if self.armed {
            cancel_owed(&self.channel_map, self.canceller.as_ref(), self.id, None);
        }
    }
}

impl<S: QuerySupport> Shoal<S> {
    /// Scan a table: every row its filter keeps, as its projection, in no order across tablets
    ///
    /// # Arguments
    ///
    /// * `scan` - What the scan asks of each row, a table's `{Row}Scan`
    ///
    /// # Examples
    ///
    /// ```ignore
    /// let mut rows = client.scan(MovieScan::new()).start().await?;
    /// while let Some(movie) = rows.next().await {
    ///     index.add(movie?);
    /// }
    /// ```
    pub fn scan<R, P>(&self, scan: TableScan<R, P>) -> ScanBuilder<'_, S, P>
    where
        R: ShoalTableSupport,
        P: ScanRow<R>,
        ScanSpec<R>: RkyvSupport,
    {
        let spec = scan.spec();
        self.scan_of(ScanOf {
            table: TableScan::<R, P>::table(),
            table_name: TableScan::<R, P>::table_name(),
            plain: spec.is_plain(),
            spec: RkyvSupport::serialize(&spec)
                .map(|bytes| bytes.to_vec())
                .map_err(|error| format!("a scan's filter could not be archived: {error}")),
            partitions: scan.partitions,
            limit: scan.limit,
            read: PageReader::Typed(<P as ScanRow<R>>::read_body),
        })
    }

    /// Scan a table by a statement parsed from SHQL, each row handed out as its values
    ///
    /// # Arguments
    ///
    /// * `scan` - The scan, from `QuerySupport::parse_scan`
    pub fn scan_shql(&self, scan: ShqlScan) -> ScanBuilder<'_, S, Vec<String>> {
        self.scan_of(ScanOf {
            table: scan.table,
            table_name: scan.table_name,
            // a parsed scan names no filter exactly when its spec is the plain one; it is asked
            // in rows either way, so nothing here turns on which
            plain: false,
            spec: Ok(scan.spec),
            partitions: false,
            limit: scan.limit,
            read: PageReader::Rows(scan.read),
        })
    }

    /// Scan a table by a SHQL `SCAN` statement, each row handed out as its values
    ///
    /// # Arguments
    ///
    /// * `query` - The statement: `SCAN <table> [WHERE <filter fields>] [LIMIT n]`
    ///
    /// # Errors
    ///
    /// A statement that is not a well formed scan of one of the schema's tables.
    pub fn scan_text(&self, query: &str) -> Result<ScanBuilder<'_, S, Vec<String>>, Errors> {
        Ok(self.scan_shql(S::parse_scan(query)?))
    }

    /// A scan about to be started, with every setting at its default
    ///
    /// # Arguments
    ///
    /// * `what` - The table it reads and what it asks of each row
    fn scan_of<T>(&self, what: ScanOf<T>) -> ScanBuilder<'_, S, T> {
        ScanBuilder {
            client: self,
            what,
            level: None,
            rows: 0,
            answer_bytes: 0,
            work: 0,
            tablets: TabletSet::all(),
            cursors: Vec::new(),
            id: Uuid::now_v7(),
            per_shard: DEFAULT_STREAMS_PER_SHARD,
            patience: DEFAULT_SCAN_PATIENCE,
            ahead: false,
        }
    }

    /// Go on with a scan from a checkpoint another run of it took, on this client or any other
    ///
    /// # Arguments
    ///
    /// * `token` - The checkpoint's bytes
    /// * `scan` - The same scan the checkpoint was taken from
    ///
    /// # Errors
    ///
    /// A token that is damaged, of a version this client does not read, or taken from a scan of
    /// another table, filter, projection or body, by name, before any page is sent.
    pub fn resume<R, P>(&self, token: &[u8], scan: TableScan<R, P>) -> Result<ScanBuilder<'_, S, P>, Errors>
    where
        R: ShoalTableSupport,
        P: ScanRow<R>,
        ScanSpec<R>: RkyvSupport,
    {
        self.scan(scan).resume_from(token)
    }
}

impl<'a, S: QuerySupport, T> ScanBuilder<'a, S, T> {
    /// Go on from a checkpoint a run of this same scan took
    ///
    /// # Arguments
    ///
    /// * `token` - The checkpoint's bytes
    ///
    /// # Errors
    ///
    /// A token that is damaged, of a version this client does not read, or taken from another
    /// scan, by name, before any page is sent.
    pub fn resume_from(mut self, token: &[u8]) -> Result<Self, Errors> {
        let token = ScanToken::decode(token)?;
        self.level = token.identity.level;
        // held to what this scan is, by this client's own build of the table
        let (identity, _) = self.identity()?;
        token.resumes(&identity)?;
        self.id = token.scan;
        self.tablets = token.unfinished;
        self.cursors = token.cursors;
        Ok(self)
    }

    /// Read each page at a level, the table's read policy unless named
    ///
    /// # Arguments
    ///
    /// * `level` - The level
    #[must_use]
    pub fn level(mut self, level: ReadLevel) -> Self {
        self.level = Some(level);
        self
    }

    /// Bound each page: the rows it may hand out, the bytes its answer may reach and the bytes it
    /// may read, each a page's default when zero
    ///
    /// # Arguments
    ///
    /// * `rows` - The rows, 1,000 unless named and 10,000 at most
    /// * `answer_bytes` - The answer's bytes, 1 MiB unless named and 4 MiB at most
    /// * `work` - The bytes read, 4 MiB unless named and at most
    #[must_use]
    pub fn page(mut self, rows: u32, answer_bytes: u32, work: u32) -> Self {
        self.rows = rows;
        self.answer_bytes = answer_bytes;
        self.work = work;
        self
    }

    /// Ask this many pages at once of each executor, two unless named; a shard's admission has
    /// the last word
    ///
    /// # Arguments
    ///
    /// * `streams` - The pages at once, at least one
    #[must_use]
    pub fn streams_per_shard(mut self, streams: usize) -> Self {
        self.per_shard = streams.max(1);
        self
    }

    /// Read only some tablets: one part of a scan cut over workers
    ///
    /// # Arguments
    ///
    /// * `tablets` - The tablets
    #[must_use]
    pub fn tablets(mut self, tablets: TabletSet) -> Self {
        // of those this scan still has to read
        self.tablets = tablets.iter().filter(|tablet| self.tablets.contains(*tablet)).collect();
        self
    }

    /// The tablets this scan reads: every tablet, a part's range, or what a token left unfinished
    #[must_use]
    pub fn reads(&self) -> &TabletSet {
        &self.tablets
    }

    /// Go on asking this long with no page answered before the scan ends by the refusal it met
    ///
    /// # Arguments
    ///
    /// * `patience` - How long
    #[must_use]
    pub fn patience(mut self, patience: Duration) -> Self {
        self.patience = patience;
        self
    }

    /// Ask each stream's next page as its last page's head arrives, before that page's rows, off
    /// unless asked
    ///
    /// [X39](../../../../docs/src/future-work/scans/spikes.md#x39-the-next-cursor-sent-ahead-priced)'s
    /// setting, which prices it: a stream one executor's alone whose page's head is right, refused
    /// nothing and stopped at a bound of its own asks the page after it at once, so the node reads
    /// it while the first's body comes. A stream has at most one page asked ahead, whose rows are
    /// handed out after its predecessor's, and which is given up if its predecessor's body fails.
    /// A scan with a limit never asks ahead.
    ///
    /// # Arguments
    ///
    /// * `ahead` - Whether streams ask ahead
    #[must_use]
    pub fn ahead(mut self, ahead: bool) -> Self {
        self.ahead = ahead;
        self
    }

    /// Cut the scan into parts over disjoint ranges of tablets, each started by a worker of its
    /// own: together they read every tablet this scan would, each once
    ///
    /// # Arguments
    ///
    /// * `parts` - How many, at least one
    #[must_use]
    pub fn split(self, parts: usize) -> Vec<Self> {
        let parts = parts.clamp(1, TABLET_COUNT);
        (0..parts)
            .map(|part| {
                // a contiguous range of the tablet space a part
                let from = part * TABLET_COUNT / parts;
                let to = (part + 1) * TABLET_COUNT / parts;
                // truncation cannot happen: a tablet is below the count
                #[allow(clippy::cast_possible_truncation)]
                let tablets: TabletSet = (from..to)
                    .map(|tablet| tablet as u16)
                    .filter(|tablet| self.tablets.contains(*tablet))
                    .collect();
                ScanBuilder {
                    client: self.client,
                    what: self.what.clone(),
                    level: self.level,
                    rows: self.rows,
                    answer_bytes: self.answer_bytes,
                    work: self.work,
                    cursors: self
                        .cursors
                        .iter()
                        .filter(|cursor| tablets.contains(cursor.tablet()))
                        .cloned()
                        .collect(),
                    tablets,
                    // each part is a scan of its own, checkpointed apart
                    id: Uuid::now_v7(),
                    per_shard: self.per_shard,
                    patience: self.patience,
                    ahead: self.ahead,
                }
            })
            .collect()
    }
}

impl<'a, S: QuerySupport, T> ScanBuilder<'a, S, T> {
    /// What the scan is, and its spec archived, by this client's own build of its table
    ///
    /// # Errors
    ///
    /// A scan this client cannot ask: of a table its schema does not have, or in partitions with
    /// a filter or a projection.
    fn identity(&self) -> Result<(ScanIdentity, Vec<u8>), Errors> {
        let what = &self.what;
        let Some(fingerprint) = S::table_fingerprint_of(what.table) else {
            return Err(Errors::Config(format!(
                "this client's schema has no table {}",
                what.table_name
            )));
        };
        // partitions are a scan of whole rows' alone, refused here before a node refuses it
        if what.partitions && !what.plain {
            return Err(Errors::Config(
                "a scan with a filter or a projection cannot be answered in partitions".to_owned(),
            ));
        }
        let spec = what.spec.clone().map_err(Errors::Config)?;
        let body = if what.partitions {
            ScanBody::Partitions
        } else {
            ScanBody::Rows
        };
        let identity = ScanIdentity {
            kind: ScanTarget::Table,
            level: self.level,
            body,
            // a standalone node is no cluster's
            cluster: Uuid::nil(),
            target: what.table.0,
            fingerprint,
            spec_digest: crc64(&spec),
            layout: if what.partitions { PARTITION_LAYOUT } else { 0 },
        };
        Ok((identity, spec))
    }

    /// Begin the scan: its rows with `next`, or a whole page of them with `next_page`
    ///
    /// # Errors
    ///
    /// A scan this client cannot ask, or a client that sends no queries.
    pub async fn start(self) -> Result<Scan<'a, S, T>, Errors> {
        // a client presenting an ancestor's fingerprint asks no scan either
        self.client.refuse_queries()?;
        let (identity, spec) = self.identity()?;
        let cursors: BTreeMap<u16, ScanCursor> = self
            .cursors
            .into_iter()
            .filter(|cursor| self.tablets.contains(cursor.tablet()))
            .map(|cursor| (cursor.tablet(), cursor))
            .collect();
        // one stream over every tablet, which learns the node's executors as its pages come back
        let idle = if self.tablets.is_empty() {
            Vec::new()
        } else {
            vec![ScanStream {
                tablets: self.tablets.clone(),
                settled: false,
                wait: Duration::ZERO,
            }]
        };
        Ok(Scan {
            client: self.client,
            id: self.id,
            identity,
            spec: Arc::new(spec),
            bounds: (self.rows, self.answer_bytes, self.work),
            unplaced: TabletSet::new(),
            handed_cursors: cursors.clone(),
            cursors,
            flight: FuturesUnordered::new(),
            ready: VecDeque::new(),
            buffer: VecDeque::new(),
            uncounted: None,
            partial: 0,
            handed: self.tablets,
            limit: self.what.limit,
            per_shard: self.per_shard,
            patience: self.patience,
            progressed: Instant::now(),
            stats: ScanStats {
                streams: idle.len() as u64,
                ..Default::default()
            },
            idle,
            done: false,
            read: self.what.read,
            ahead: self.ahead,
            successors: HashMap::new(),
            stashed: HashMap::new(),
        })
    }
}

impl<'a, S: QuerySupport + Sync, T> Scan<'a, S, T> {
    /// The scan's next row, or none once it has ended
    ///
    /// A refusal ends the scan: the error is handed out once, and nothing after it.
    pub async fn next(&mut self) -> Option<Result<T, Errors>> {
        loop {
            if let Some(row) = self.buffer.pop_front() {
                self.partial += 1;
                // a page whose last row is taken is handed out whole, so a checkpoint covers it
                if self.buffer.is_empty() {
                    self.count();
                }
                return Some(Ok(row));
            }
            match self.take_page().await? {
                Ok(rows) => {
                    self.buffer = rows.into();
                    // a page of no rows is handed out whole as it is
                    if self.buffer.is_empty() {
                        self.count();
                    }
                }
                Err(error) => return Some(Err(error)),
            }
        }
    }

    /// The scan's next page of rows, whole, or none once it has ended; a page may hold no row
    ///
    /// Rows a call of `next` left of the page before are handed out first, as a page of their own.
    pub async fn next_page(&mut self) -> Option<Result<Vec<T>, Errors>> {
        if !self.buffer.is_empty() {
            let rest = std::mem::take(&mut self.buffer).into();
            self.count();
            return Some(Ok(rest));
        }
        let page = self.take_page().await;
        // handed out whole at once
        self.count();
        page
    }

    /// The scan's resume token: where it stands after every page it has handed out whole
    ///
    /// Bytes a caller may keep anywhere. A scan resumed from them, on any client, hands out what
    /// this one had not. Rows of a page `next` has handed out only part of are not covered until
    /// its last row is taken: [`Scan::rows_past_checkpoint`] says how many those are.
    #[must_use]
    pub fn checkpoint(&self) -> Vec<u8> {
        ScanToken {
            scan: self.id,
            identity: self.identity,
            unfinished: self.handed.clone(),
            cursors: self.handed_cursors.values().cloned().collect(),
            floors: Vec::new(),
        }
        .encode()
    }

    /// How many rows `next` has handed out past the scan's checkpoint: those of the page it is
    /// part way through, which a scan resumed from the checkpoint would hand out again
    #[must_use]
    pub fn rows_past_checkpoint(&self) -> usize {
        self.partial
    }

    /// What the scan has done so far
    #[must_use]
    pub fn stats(&self) -> ScanStats {
        self.stats
    }

    /// Whether the scan has ended
    #[must_use]
    pub fn is_done(&self) -> bool {
        self.done && self.buffer.is_empty()
    }
}

impl<'a, S: QuerySupport + Sync, T> Scan<'a, S, T> {
    /// Count the page last handed out as handed out whole: a checkpoint covers it from here
    fn count(&mut self) {
        self.partial = 0;
        let Some((asked, answer)) = self.uncounted.take() else {
            return;
        };
        // the tablets it finished are done, and keep no cursor
        for tablet in answer.finished(&asked).iter() {
            self.handed.remove(tablet);
            self.handed_cursors.remove(&tablet);
        }
        // and the tablet it stopped in stands where it stopped
        if let Some(cursor) = answer.cursor() {
            self.handed_cursors.insert(cursor.tablet(), cursor);
        }
    }

    /// The next page answered, its rows read: none once the scan has ended
    async fn take_page(&mut self) -> Option<Result<Vec<T>, Errors>> {
        // the page before this one was handed out whole
        self.count();
        // whether this call has waited for a page yet
        let mut waited = false;
        loop {
            // a page answered and read is handed out before another is waited for
            if let Some(page) = self.ready.pop_front() {
                return Some(Ok(self.hand_out(page)));
            }
            if self.done {
                return None;
            }
            self.launch();
            // the scan's patience counts what it waits, from here, never what its caller took
            // between pages: pages asked before a caller's pause are settled only now (Resolved #384)
            if !waited {
                self.progressed = Instant::now();
                waited = true;
            }
            // nothing in flight and nothing left to ask: every tablet is finished
            let Some(came) = self.flight.next().await else {
                self.done = true;
                return None;
            };
            if let Err(error) = self.take(came) {
                // a refusal ends the scan, and the pages it had in flight are cancelled
                self.end();
                return Some(Err(error));
            }
        }
    }

    /// End the scan: nothing more is asked, and what is in flight is cancelled as it is dropped
    fn end(&mut self) {
        self.done = true;
        self.flight = FuturesUnordered::new();
        self.ready.clear();
        self.idle.clear();
        // what was asked ahead goes with the flight, and what came for it with it
        self.successors.clear();
        self.stashed.clear();
    }

    /// Hand a read page out: its rows within the scan's limit, the scan ended once that is met
    ///
    /// # Arguments
    ///
    /// * `page` - The page
    fn hand_out(&mut self, page: ReadyPage<T>) -> Vec<T> {
        let mut rows = page.rows;
        self.uncounted = Some((page.asked, page.answer));
        if let Some(limit) = &mut self.limit {
            // truncation cannot matter: a page's rows are far below what a usize holds
            #[allow(clippy::cast_possible_truncation)]
            rows.truncate((*limit).min(usize::MAX as u64) as usize);
            *limit -= rows.len() as u64;
            // the limit is met: the scan asks no more
            if *limit == 0 {
                self.end();
            }
        }
        rows
    }

    /// Ask a page for every stream that has none in flight
    fn launch(&mut self) {
        // the tablets pages refused as another executor's are a stream of their own
        if !self.unplaced.is_empty() {
            self.idle.push(ScanStream {
                tablets: std::mem::take(&mut self.unplaced),
                settled: false,
                wait: Duration::ZERO,
            });
            self.stats.streams += 1;
        }
        while self.flight.len() < MAX_PAGES_IN_FLIGHT {
            let Some(stream) = self.idle.pop() else {
                break;
            };
            // a stream with nothing left to read is done
            if stream.tablets.is_empty() {
                continue;
            }
            let page = self.page_of(&stream);
            let asking = self.asking(stream, page, None);
            self.flight.push(asking);
        }
    }

    /// One ask of a stream's page, as the scan waits on it
    ///
    /// # Arguments
    ///
    /// * `stream` - The stream
    /// * `page` - Its page
    /// * `after` - The page it is asked ahead of, if it is
    fn asking(&self, stream: ScanStream, page: ScanPage, after: Option<Uuid>) -> Asking<'a> {
        let client = self.client;
        let ahead = self.ahead;
        Box::pin(async move {
            // a stream whose last page was shed or moved nothing waits before it asks again
            if !stream.wait.is_zero() {
                tokio::time::sleep(stream.wait).await;
            }
            match ask(client, &page, ahead).await {
                Ok(Answered::Whole(whole)) => Came::Whole(Asked {
                    stream,
                    page,
                    outcome: Ok(whole),
                    after,
                }),
                Ok(Answered::Head(answer, rest)) => Came::Head {
                    stream,
                    page,
                    answer,
                    rest,
                    after,
                },
                Err(error) => Came::Whole(Asked {
                    stream,
                    page,
                    outcome: Err(error),
                    after,
                }),
            }
        })
    }

    /// Take in what an ask came to: a page asked ahead waits for the page before it
    ///
    /// # Arguments
    ///
    /// * `came` - What the ask came to
    ///
    /// # Errors
    ///
    /// What ends the scan, as [`Self::settle`] says.
    fn take(&mut self, came: Came<'a>) -> Result<(), Errors> {
        // a page asked ahead of one not yet settled waits for it, so its rows go after that one's
        // and its head is judged against where that one leaves its stream
        if let Some(after) = came.after() {
            if self.successors.contains_key(&after) {
                self.stashed.entry(after).or_default().push(came);
                return Ok(());
            }
        }
        match came {
            Came::Whole(asked) => self.settle(asked),
            Came::Head {
                stream,
                page,
                answer,
                rest,
                after,
            } => {
                self.head(stream, page, answer, rest, after);
                Ok(())
            }
            // given up with the page it was asked ahead of
            Came::Aborted => Ok(()),
        }
    }

    /// Take in a page's head ahead of its body: its body waited for beside the other pages, and
    /// its stream's next page asked now if it may be
    ///
    /// # Arguments
    ///
    /// * `stream` - The stream
    /// * `page` - The page
    /// * `answer` - Its answer's head
    /// * `rest` - What waits for its body
    /// * `after` - The page it was asked ahead of, if it was
    fn head(&mut self, stream: ScanStream, page: ScanPage, answer: ScanAnswer, rest: Rest<'a>, after: Option<Uuid>) {
        // the page after this one, judged before this one's stream goes into its body's wait
        let next = self.ahead_of(&stream, &page, &answer);
        let id = page.page;
        // the body is waited for beside the other pages, and settled as a whole answer is
        self.flight.push(Box::pin(async move {
            let outcome = rest.await;
            Came::Whole(Asked {
                stream,
                page,
                outcome,
                after,
            })
        }));
        if let Some((next_stream, next_page)) = next {
            // given up if this page is asked again, since it was asked from where this one stops
            let (asking, handle) = abortable(self.asking(next_stream, next_page, Some(id)));
            self.successors.insert(id, handle);
            self.stats.asked_ahead += 1;
            self.flight.push(Box::pin(async move { asking.await.unwrap_or(Came::Aborted) }));
        }
    }

    /// The page a stream asks next ahead of a page's rows, from where the page's head says it
    /// stops, if it may ask one
    ///
    /// Only a stream one executor's alone, whose page's head holds to the page, refused nothing and
    /// stopped at a bound of its own after moving the scan on, with tablets left, asks ahead; never
    /// a scan with a limit, which the page may meet.
    ///
    /// # Arguments
    ///
    /// * `stream` - The stream
    /// * `page` - The page
    /// * `answer` - Its answer's head
    fn ahead_of(&self, stream: &ScanStream, page: &ScanPage, answer: &ScanAnswer) -> Option<(ScanStream, ScanPage)> {
        // asked for, never past a limit, and within the scan's flight beside this page's body
        if !self.ahead || self.done || self.limit.is_some() || self.flight.len() + 2 > MAX_PAGES_IN_FLIGHT {
            return None;
        }
        // one executor's alone, a head that holds to its page and refused nothing
        if !stream.settled || !answer.refusals.is_empty() || answer.check_against(page, page_body_bound(page)).is_err()
        {
            return None;
        }
        // stopped by a bound of its own, so its stream reads on where it stopped
        if !matches!(answer.ended, ScanEnded::Rows | ScanEnded::AnswerBytes | ScanEnded::Work) {
            return None;
        }
        // where its stream stands after it, as settling it will leave it
        let finished = answer.finished(page);
        let cursor = answer.cursor();
        let moved = !finished.is_empty()
            || cursor.as_ref() != cursor.as_ref().and_then(|at| self.cursors.get(&at.tablet()));
        if !moved {
            return None;
        }
        let mut next = stream.clone();
        for tablet in finished.iter() {
            next.tablets.remove(tablet);
        }
        next.wait = Duration::ZERO;
        if next.tablets.is_empty() {
            return None;
        }
        // the stream's cursors as the page leaves them; each tablet is this stream's alone
        let mut cursors: BTreeMap<u16, ScanCursor> = self
            .cursors
            .iter()
            .filter(|(tablet, _)| next.tablets.contains(**tablet))
            .map(|(tablet, cursor)| (*tablet, cursor.clone()))
            .collect();
        if let Some(cursor) = cursor {
            cursors.insert(cursor.tablet(), cursor);
        }
        let page = self.page_with(&next, &cursors);
        Some((next, page))
    }

    /// The page a stream asks next: its tablets, and where the scan stands in each read part way
    ///
    /// # Arguments
    ///
    /// * `stream` - The stream
    fn page_of(&self, stream: &ScanStream) -> ScanPage {
        self.page_with(stream, &self.cursors)
    }

    /// The page a stream asks from where some cursors stand
    ///
    /// # Arguments
    ///
    /// * `stream` - The stream
    /// * `cursors` - Where the scan stands in each tablet read part way
    fn page_with(&self, stream: &ScanStream, cursors: &BTreeMap<u16, ScanCursor>) -> ScanPage {
        let mut tablets = stream.tablets.clone();
        let mut cursors: Vec<ScanCursor> = cursors
            .values()
            .filter(|cursor| tablets.contains(cursor.tablet()))
            .cloned()
            .collect();
        // a page carries a bounded number of cursors: past it, the page asks only the tablets up
        // to the last cursor it carries, and the stream's next pages the rest
        if cursors.len() > SCAN_MAX_CURSORS {
            cursors.truncate(SCAN_MAX_CURSORS);
            let last = cursors[SCAN_MAX_CURSORS - 1].tablet();
            tablets = tablets.iter().filter(|tablet| *tablet <= last).collect();
        }
        ScanPage {
            // a fresh id every ask, so an ask given up never meets the one after it
            page: Uuid::now_v7(),
            scan: self.id,
            target: self.identity.target,
            fingerprint: self.identity.fingerprint,
            layout: self.identity.layout,
            kind: self.identity.kind,
            level: self.identity.level,
            body: self.identity.body,
            // truncation cannot happen: the tablet bits are twelve
            #[allow(clippy::cast_possible_truncation)]
            tablet_bits: TABLET_BITS as u8,
            groups: false,
            rows: self.bounds.0,
            answer_bytes: self.bounds.1,
            work: self.bounds.2,
            deadline_ms: 0,
            tablets,
            cursors,
            floors: Vec::new(),
            spec: self.spec.as_ref().clone(),
        }
    }

    /// Take in what one ask came to: its page read and queued to be handed out, its stream moved
    /// on, or its stream set to ask again
    ///
    /// # Arguments
    ///
    /// * `asked` - The ask and its outcome
    ///
    /// # Errors
    ///
    /// What ends the scan: a refusal no later ask would be answered differently, an answer that
    /// cannot be right, or no page answered for the scan's patience.
    fn settle(&mut self, asked: Asked) -> Result<(), Errors> {
        let Asked { mut stream, page, outcome, .. } = asked;
        // a page asked ahead of this one carries its stream on from where this one stops (X39)
        let successor = self.successors.remove(&page.page);
        let (answer, body, longest) = match outcome {
            Ok(answered) => answered,
            // shed, unanswered or cut off part way: asked again from where the page began, under
            // a fresh id, since none of its rows were handed on
            Err(error) if retriable(&error) && self.progressed.elapsed() < self.patience => {
                // and the page asked ahead of it, from where it would have stopped, is given up:
                // its ask aborted, or what came of it dropped, which cancels what is still owed
                if let Some(successor) = successor {
                    successor.abort();
                    self.stashed.remove(&page.page);
                    self.stats.ahead_given_up += 1;
                }
                self.stats.asked_again += 1;
                stream.wait = (stream.wait * 2).clamp(SHED_WAIT_MIN, SHED_WAIT_MAX);
                self.idle.push(stream);
                return Ok(());
            }
            Err(error) => return Err(error),
        };
        // held to the page that asked it before anything of its body is read, by the bound its
        // reader held the body to before allocating it (item 388)
        let max_body = page_body_bound(&page);
        answer
            .check_against(&page, max_body)
            .map_err(|why| Errors::Protocol(ProtocolError::MalformedScan(why)))?;
        // a tablet another executor hosts is asked in a stream of its own; any other refusal of
        // a tablet is one no later ask of this node would be answered differently
        let mut elsewhere = 0u64;
        for refusal in &answer.refusals {
            if refusal.code != ErrorCode::HostedElsewhere {
                return Err(Errors::Server {
                    query_id: Some(page.page),
                    index: None,
                    code: refusal.code,
                    msg: format!("tablet {} of this scan was refused", refusal.tablet),
                });
            }
            stream.tablets.remove(refusal.tablet);
            self.unplaced.insert(refusal.tablet);
            elsewhere += 1;
        }
        // every chunk of the body validated, or none of its rows is handed on
        let expect = PageExpect {
            layout: answer.layout,
            body_len: answer.body_len,
            chunks: answer.chunks,
            partitions: answer.partitions_out,
            rows: answer.rows_out,
            reached: answer.reached,
            max_body,
            cut: !answer.position.is_empty(),
        };
        let bytes = body.len() as u64;
        let rows = self.read.read(answer.body, body, &expect)?;
        // where the scan stands in this stream's tablets after the page
        let finished = answer.finished(&page);
        let cursor = answer.cursor();
        let moved = !finished.is_empty()
            || elsewhere > 0
            || cursor.as_ref() != cursor.as_ref().and_then(|at| self.cursors.get(&at.tablet()));
        for tablet in finished.iter() {
            stream.tablets.remove(tablet);
            self.cursors.remove(&tablet);
        }
        if let Some(cursor) = cursor {
            self.cursors.insert(cursor.tablet(), cursor);
        }
        self.stats.pages += 1;
        self.stats.rows += rows.len() as u64;
        self.stats.bytes += bytes;
        self.stats.rows_read += u64::from(answer.rows_read);
        self.stats.hosted_elsewhere += elsewhere;
        self.stats.cut += u64::from(!answer.position.is_empty());
        self.stats.longest_frame = self.stats.longest_frame.max(longest);
        if moved {
            // a page that moved the scan on is progress, and its stream asks again at once
            self.progressed = Instant::now();
            stream.wait = Duration::ZERO;
        } else if self.progressed.elapsed() >= self.patience {
            return Err(Errors::Server {
                query_id: Some(page.page),
                index: None,
                code: ErrorCode::Timeout,
                msg: format!("no page of this scan moved it on for {:?}", self.patience),
            });
        } else {
            // a page that covered nothing, its budget or deadline met first, is asked again
            // after a wait; a short or empty page never ends a scan
            stream.wait = (stream.wait * 2).clamp(SHED_WAIT_MIN, SHED_WAIT_MAX);
        }
        // a page with no tablet of another executor's is one executor's alone, which may be
        // asked several pages at once, each over tablets of its own
        let id = page.page;
        if successor.is_some() {
            // the stream goes on in the page asked ahead of this one, which a stream one
            // executor's alone asked from where this page stopped
        } else if elsewhere == 0 && !stream.settled {
            stream.settled = true;
            let shares = share(stream, self.per_shard);
            // the stream itself is one of its shares
            self.stats.streams += shares.len() as u64 - 1;
            self.idle.extend(shares);
        } else {
            self.idle.push(stream);
        }
        self.ready.push_back(ReadyPage { asked: page, answer, rows });
        // what came for the page asked ahead of this one is taken in now, after this one's rows
        for came in self.stashed.remove(&id).unwrap_or_default() {
            self.take(came)?;
        }
        Ok(())
    }
}

/// Cut a settled stream's tablets over several streams, so its executor is asked several pages at
/// once and no tablet by two
///
/// # Arguments
///
/// * `stream` - The stream, settled on one executor
/// * `parts` - How many pages at once that executor is asked
fn share(stream: ScanStream, parts: usize) -> Vec<ScanStream> {
    let tablets: Vec<u16> = stream.tablets.iter().collect();
    let parts = parts.clamp(1, tablets.len().max(1));
    // contiguous runs of its tablets, as even as they come
    let run = tablets.len().div_ceil(parts).max(1);
    let shared: Vec<ScanStream> = tablets
        .chunks(run)
        .map(|run| ScanStream {
            tablets: run.iter().copied().collect(),
            settled: true,
            wait: stream.wait,
        })
        .collect();
    // a stream with no tablet left stays one, and is dropped at its next ask
    if shared.is_empty() {
        vec![stream]
    } else {
        shared
    }
}

/// The most a page's answer may carry of a body: twice the answer bytes it asked, since a page
/// may pass its bound by the partition it was reading, and the largest row a node admits past
/// that, never more than any page's body may be
///
/// The reader holds a declared body to this before it allocates a byte of it, and the scan holds
/// the answer to it again before it reads one, so the two never disagree
/// ([item 388](../../../../docs/src/appendix/resolved/scan-body-held-to-its-page.md)).
///
/// # Arguments
///
/// * `page` - The page
fn page_body_bound(page: &ScanPage) -> u64 {
    // the protocol's, which the node holds its own answers to as well
    page.body_bound()
}

/// The most of a page's body its reader reserves before the body's bytes arrive: twice the answer
/// bytes it asked, what a page is answered with unless one large partition carried it past its
/// bound, whose body grows as it comes
///
/// A node that declared the most a page may be would otherwise have its client reserve that for
/// every page before sending a byte of it, 64 pages a node at a row's 64 MiB each
/// ([item 388](../../../../docs/src/appendix/resolved/scan-body-held-to-its-page.md)).
///
/// # Arguments
///
/// * `page` - The page
fn page_body_reserve(page: &ScanPage) -> u64 {
    (u64::from(page.answer_bound()) * 2).min(page_body_bound(page))
}

/// Ask one page once and wait for its whole answer, or for its head when its scan asks ahead
///
/// # Arguments
///
/// * `client` - The client
/// * `page` - The page
/// * `ahead` - Whether its answer's head is handed back as it comes, with what waits for its body
///
/// # Errors
///
/// A page that could not be sent, was refused whole, or was not answered within its wait, which
/// is cancelled on the connection that owes it.
async fn ask<'a, S: QuerySupport + Sync>(client: &'a Shoal<S>, page: &ScanPage, ahead: bool) -> Result<Answered<'a>, Errors> {
    let mut id = page.page;
    // what an ask given up at its wait is refused as: nothing of it was handed on
    let stalled = |during: &str| Errors::Server {
        query_id: Some(page.page),
        index: None,
        code: ErrorCode::Timeout,
        msg: format!("a scan's page made no progress for {PAGE_WAIT:?} {during}"),
    };
    // a connection with room for the page, since its node serves a connection no more than its
    // bound of pages and sheds the rest (item 386)
    let Ok(placed) = tokio::time::timeout(PAGE_WAIT, place_a_page(client)).await else {
        return Err(stalled("waiting for a connection with room for it"));
    };
    let (conn, place) = placed?;
    // the place is given back however this ask ends, as the reader delivering its answer does
    let _held = PlaceHeld(place.clone());
    // a connection not granted scans is sent no scan frame: its server would close it
    if conn.caps & CLIENT_CAP_SCANS == 0 {
        return Err(Errors::Config(
            "the server did not grant scans on this connection: it predates them, is a cluster's \
             node, or this client takes no streams or cancels"
                .to_owned(),
        ));
    }
    // its slot, with the most its body may be, which its reader holds the body to (item 388), and
    // its place, which its reader gives back as it delivers the answer (item 386)
    let (tx, rx) = client.track_page(&mut id, page_body_bound(page), page_body_reserve(page), place, ahead)?;
    // from here the page is cancelled wherever this ask ends early: dropped with its scan, or
    // given up at its wait
    let guard = CancelOnDrop {
        channel_map: client.channel_map.clone(),
        canceller: client.canceller.clone(),
        id,
        armed: true,
    };
    let head = page.encode(client.peer_max_frame_bytes())?;
    match tokio::time::timeout(PAGE_WAIT, conn.shared.write(&mut [IoSlice::new(&head)])).await {
        Ok(written) => written?,
        Err(_) => {
            // a server that stopped reading holds every page on the connection
            client.dead_conns.pin().insert(conn.id, ());
            return Err(stalled("writing its frame"));
        }
    }
    client.owe(&id, &conn, 1, &tx);
    // the connection goes back to its pool once the frame is written: its reader routes the
    // answer by the page's id
    let conn_id = conn.id;
    drop(conn);
    // a connection whose reader already stopped will never answer
    if client.dead_conns.pin().contains_key(&conn_id) {
        return Err(Errors::Server {
            query_id: Some(id),
            index: None,
            code: ErrorCode::ConnectionLost,
            msg: "the connection this page was written to had already stopped".to_owned(),
        });
    }
    // owed its answer: the receive kept since it is raced with the wait, and what is given back or
    // cancelled however the ask ends
    let mut owed = Owed {
        client,
        id,
        answer: KeptReceiver::new(rx.clone()),
        tx,
        rx,
        guard,
        _held,
    };
    match owed.receive().await? {
        // the head ahead of its body, for a scan that asks ahead: handed back with what waits for
        // the body, which owns everything the page is owed by (X39)
        ClientMsg::ScanHead(head) if ahead => {
            let rest = Box::pin(async move {
                // a body that never came is cancelled where it is owed, as an ask given up is
                let msg = owed.receive().await?;
                let outcome = whole_of(owed.id, msg);
                // answered, whatever with: nothing is owed
                owed.answered().await;
                outcome
            });
            Ok(Answered::Head(*head, rest))
        }
        msg => {
            let outcome = whole_of(id, msg);
            owed.answered().await;
            outcome.map(Answered::Whole)
        }
    }
}

/// A page written and owed its answer: what its answer comes on, and what is given back or
/// cancelled however its ask ends
struct Owed<'a, S: QuerySupport> {
    /// The client
    client: &'a Shoal<S>,
    /// The page's id
    id: Uuid,
    /// Its answer's receive, kept since it is raced with the wait
    answer: KeptReceiver<ClientMsg>,
    /// Its channel pair, given back to the queue once it is answered
    tx: AsyncSender<ClientMsg>,
    /// The pair's other half
    rx: AsyncReceiver<ClientMsg>,
    /// What cancels it where it is owed, armed until it is answered
    guard: CancelOnDrop,
    /// Its place on its connection, given back however its ask ends
    _held: PlaceHeld,
}

impl<S: QuerySupport> Owed<'_, S> {
    /// The next message for the page, within its wait
    ///
    /// # Errors
    ///
    /// No message within the page's wait, or its channel gone.
    async fn receive(&mut self) -> Result<ClientMsg, Errors> {
        let Ok(received) = tokio::time::timeout(PAGE_WAIT, self.answer.next()).await else {
            return Err(Errors::Server {
                query_id: Some(self.id),
                index: None,
                code: ErrorCode::Timeout,
                msg: format!("a scan's page made no progress for {PAGE_WAIT:?} waiting for its answer"),
            });
        };
        received.map_err(receive_failed)
    }

    /// The page answered: nothing is owed, and its channel pair goes back to the queue
    async fn answered(mut self) {
        self.guard.armed = false;
        self.client.channel_map.pin().remove(&self.id);
        let _ = self.client.channel_queue_tx.send((self.tx.clone(), self.rx.clone())).await;
    }
}

/// What a page's answer comes to: its whole answer, or the failure it was answered with
///
/// # Arguments
///
/// * `id` - The page's id
/// * `msg` - What its answer came as
fn whole_of(id: Uuid, msg: ClientMsg) -> Result<Whole, Errors> {
    match msg {
        ClientMsg::Scan(answer, body, longest) => Ok((*answer, body, longest)),
        ClientMsg::ServerError(code, msg, _) => Err(Errors::Server {
            query_id: Some(id),
            index: None,
            code,
            msg,
        }),
        // a head where its whole answer was owed cannot be right
        ClientMsg::ScanHead(_) => Err(Errors::Protocol(ProtocolError::MalformedScan(
            "a scan's page was sent its head where its whole answer was owed",
        ))),
        // an answer of another kind cannot be right, and its body was never assembled (item 388)
        ClientMsg::Response(..) | ClientMsg::Admin(_) | ClientMsg::Object(..) | ClientMsg::End(_) => Err(
            Errors::Protocol(ProtocolError::MalformedScan(
                "a scan's page was answered with another kind of answer",
            )),
        ),
    }
}
