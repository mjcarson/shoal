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
//!
//! A client of a cluster knows its members from the topology its node pushed, so it learns nothing
//! by asking: its tablets are dealt once to their copies, followers first, a lane a member, and each
//! member's executors read their lanes in pages of their own, each group held to its floor
//! ([F153](../../../docs/src/features/cluster-scan-driver.md), `scans/cluster.rs`).

mod cluster;
pub mod ordered;

pub use ordered::{OrderedBuilder, OrderedPageFacts, OrderedStream};

use std::collections::{BTreeMap, VecDeque};
use std::future::Future;
use std::io::IoSlice;
use std::pin::Pin;
use std::sync::Arc;
use std::time::{Duration, Instant};

use bytes::Bytes;
use futures::stream::{FuturesUnordered, StreamExt};
use kanal::{AsyncReceiver, AsyncSender};
use tracing::instrument;
use rkyv::bytecheck::CheckBytes;
use rkyv::util::AlignedVec;
use rkyv::Archive;
use shoal_channel::KeptReceiver;
use uuid::Uuid;

use self::cluster::{ClusterAsk, ClusterState, Judged};
use super::cancel::{Canceller, ScanPlace};
use super::{cancel_owed, receive_failed, retriable, routing, ClientMsg, Shoal, ShoalConnectionManager, Waiter};
use shoal_proto::client::Errors;
use shoal_proto::shared::aggregates::{AggregateKind, AggregateTerm, Aggregates, Partial};
use shoal_proto::shared::groups::{GroupAsk, GroupFieldInfo, Grouped, Groups};
use shoal_proto::shared::partitions::{PartitionValidator, PartitionedRow, PARTITION_LAYOUT};
use shoal_proto::shared::placement::{tablet_of, TABLET_BITS, TABLET_COUNT};
use shoal_proto::shared::protocol::error::ErrorCode;
use shoal_proto::client::ShqlParseError;
use shoal_proto::shared::levels::LatencyLevel;
use shoal_proto::shared::queries::parser::{self, latency_prefix};
use shoal_proto::shared::protocol::read::{ReadLevel, SessionToken};
use shoal_proto::shared::listing::{listing_fingerprint, ListedObject};
use shoal_proto::shared::ordered::OrderedSpec;
use shoal_proto::shared::protocol::scan::{
    ListingPage, PageExpect, PageKeys, PartitionPage, RowsPage, ScanAnswer, ScanBody, ScanCursor, ScanFloor, ScanIdentity,
    ScanPage, ScanTarget, ScanToken, TabletSet, TokenError, CLIENT_CAP_SCANS, CLIENT_CAP_SCAN_AGGREGATES,
    SCAN_DEFAULT_ANSWER_BYTES, SCAN_MAX_CURSORS, SCAN_PAGES_A_CONNECTION, SCAN_SHED_WAIT_LEAST,
};
use shoal_proto::shared::protocol::ProtocolError;
use shoal_proto::shared::identity::{BucketId, NodeId, TableId};
use shoal_proto::shared::scan_lanes::Prefer;
use shoal_proto::shared::queries::{ScanSpec, ShqlList, ShqlScan, TableScan};
use shoal_proto::shared::responses::ArchivedGetRows;
use shoal_proto::shared::traits::{QuerySupport, RkyvSupport, ShoalProjection, ShoalTableSupport};

/// How many pages a stream asks at once of the executor it settled on, unless a scan names it: one,
/// half of what a shard admits of the scan class by default, so the rest is left to other principals'
/// scans ([O182](../../../../docs/src/future-work/scans/one-stream-a-shard.md))
pub const DEFAULT_STREAMS_PER_SHARD: usize = 1;

/// The most pages a scan has in flight at once on one node
const MAX_PAGES_IN_FLIGHT: usize = 64;

/// The shortest a stream waits before it asks a page that was shed again: the one both peers read, since a
/// shard's place queue holds as many pages as it drains in it
/// ([O220](../../../../docs/src/appendix/optimizations.md#o220-a-page-shed-past-a-shards-place-queue-waits-out-its-clients-shed-wait))
const SHED_WAIT_MIN: Duration = SCAN_SHED_WAIT_LEAST;

/// The longest it waits, each shed in a row doubling it
const SHED_WAIT_MAX: Duration = Duration::from_millis(250);

/// How long a scan goes on asking with no page answered before it ends by the refusal it met
pub const DEFAULT_SCAN_PATIENCE: Duration = Duration::from_secs(60);

/// How long one page's answer is waited for before the ask is given up and made again
const PAGE_WAIT: Duration = Duration::from_secs(45);

/// What a cluster's page asks of its shard's time: the node's own default, named so the client knows
/// what it waits for ([F153](../../../../docs/src/features/cluster-scan-driver.md))
const CLUSTER_PAGE_DEADLINE: Duration = Duration::from_secs(5);

/// How much longer than its deadline a cluster's page is waited for before its tablets are asked of
/// another copy: its wait for a place in its shard's class and its body's way across the network
const CLUSTER_PAGE_MARGIN: Duration = Duration::from_secs(10);

/// How long a page asks its shard for, of the time its scan gives it: the rest is for its place in a queue and its way
/// back, so a slow page comes back with what it read rather than being cancelled
const PAGE_DEADLINE_ASKED: u32 = 2;

/// How long a scan waits at its start to hear what its node pushes, past which it takes the node to
/// be one that pushes nothing, as a standalone node of a build before maps
const ROUTES_WAIT: Duration = Duration::from_secs(5);

/// The most session tokens a scan is held after: one a write it must see
pub const SCAN_MAX_SESSION_TOKENS: usize = 16;

/// How many connections a page's ask retires for being granted no scans before it ends its scan by
/// name: past a pool's connections, so every connection opened before a cluster activated its
/// scans' wire version is retired and a fresh one tried ([F151](../../../../docs/src/features/scan-wire-version.md))
const SCAN_RETIRES: usize = 16;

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
/// burst of asks opens connections one by one. The looking is a task of its own, so it ends whether
/// or not its scan is polled again: a scan whose caller paused never holds another's search
/// ([item 394](../../../../docs/src/appendix/resolved/scan-place-search-on-its-own.md)).
#[derive(Clone)]
pub(crate) struct ScanPlaces {
    /// Told whenever a page gives its place back, which an ask that found none waits on
    freed: Arc<tokio::sync::Notify>,
    /// Held by the one ask looking for a place
    choosing: Arc<tokio::sync::Mutex<()>>,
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
            choosing: Arc::new(tokio::sync::Mutex::new(())),
            looked_at: looked_at.max(1),
        }
    }
}

/// The connections a client's scan pages go on, to its endpoints or to one node, kept by level: a Bulk
/// page's apart from a Standard or Critical page's, so no page that is not Bulk shares a connection its
/// node paces to Bulk's share of the link
/// ([F177](../../../../docs/src/features/latency-levels-at-a-link.md))
///
/// Each level's pool opens up to the client's `scan_connections`, each only when first needed. A client
/// that sets none apart sends every level's pages on its shared pool, and the levels then look for places
/// on it as one.
#[derive(Clone)]
pub(crate) struct ScanPools {
    /// The connections a Bulk page goes on, if any are set apart for scans
    bulk: Option<bb8::Pool<ShoalConnectionManager>>,
    /// Where a Bulk page finds a place on them, or on the shared pool
    bulk_places: ScanPlaces,
    /// The connections a Standard or Critical page goes on, if any are set apart for scans
    foreground: Option<bb8::Pool<ShoalConnectionManager>>,
    /// Where such a page finds a place on them, or on the shared pool as a Bulk page does
    foreground_places: ScanPlaces,
}

impl ScanPools {
    /// Pools for a client's scan pages, each level's built by `set_apart` at up to `scan_connections`
    ///
    /// # Arguments
    ///
    /// * `scan_connections` - The most connections each level's pages go on, zero for the shared pool
    /// * `shared` - The most connections of the shared pool, which scans use when none are set apart
    /// * `set_apart` - Builds a pool of so many connections, none for none
    pub(crate) fn new(
        scan_connections: u32,
        shared: u32,
        set_apart: impl Fn(u32) -> Option<bb8::Pool<ShoalConnectionManager>>,
    ) -> Self {
        // a place a page on every connection each level may open, eight a connection (item 386)
        let bulk_places = ScanPlaces::new(scan_connections, shared);
        // and the levels' searches one where both look on the shared pool, so neither holds a connection
        // the other's search waits on
        let foreground_places = if scan_connections > 0 {
            ScanPlaces::new(scan_connections, shared)
        } else {
            bulk_places.clone()
        };
        ScanPools {
            bulk: set_apart(scan_connections),
            bulk_places,
            foreground: set_apart(scan_connections),
            foreground_places,
        }
    }

    /// The pool a page at a level goes on, none for the shared pool, and where it finds a place there
    ///
    /// # Arguments
    ///
    /// * `level` - The page's latency level, its kind's default resolved
    pub(crate) fn for_level(&self, level: LatencyLevel) -> (Option<&bb8::Pool<ShoalConnectionManager>>, &ScanPlaces) {
        match level {
            LatencyLevel::Bulk => (self.bulk.as_ref(), &self.bulk_places),
            LatencyLevel::Standard | LatencyLevel::Critical => (self.foreground.as_ref(), &self.foreground_places),
        }
    }

    /// The connections open for Bulk pages and for the others', in that order
    pub(crate) fn connections(&self) -> (u32, u32) {
        // a pool never built holds none
        let open = |pool: &Option<bb8::Pool<ShoalConnectionManager>>| pool.as_ref().map_or(0, |pool| pool.state().connections);
        (open(&self.bulk), open(&self.foreground))
    }
}

/// Gives an ask's place back when the ask ends, however it ends: its answer's reader gives it back
/// too, and whichever is first gives it back once
///
/// A page its client abandoned without a cancel is still owed its answer by its node, which keeps its
/// place until it writes it: its place is then left to the reader, which gives it back as the answer
/// arrives or its connection ends ([Resolved #402](../../../../docs/src/appendix/resolved/uncancelled-page-place.md)).
struct PlaceHeld {
    /// The place
    place: Arc<ScanPlace>,
    /// Whether the place was left to the page's reader to give back
    left: Arc<std::sync::atomic::AtomicBool>,
}

impl Drop for PlaceHeld {
    /// Give the place back, unless its reader gives it back with the page's answer
    fn drop(&mut self) {
        if !self.left.load(std::sync::atomic::Ordering::Acquire) {
            self.place.release();
        }
    }
}

/// A page placed on a connection and written there, owed its answer
struct Written {
    /// The page's id
    id: Uuid,
    /// Its slot's channel
    tx: AsyncSender<ClientMsg>,
    /// The channel's other half, where its answer comes
    rx: AsyncReceiver<ClientMsg>,
    /// Its place on its connection, given back however its ask ends
    held: PlaceHeld,
    /// What cancels it where it is owed, armed until it is answered
    guard: CancelOnDrop,
}

/// What a scan page's front needs of its client, so it is placed and written on a task of its own
/// whatever its scan's caller does ([item 394](../../../../docs/src/appendix/resolved/scan-place-search-on-its-own.md))
struct AskFront {
    /// The pool the page's connection comes from
    pool: bb8::Pool<ShoalConnectionManager>,
    /// Whether that pool is the scans' own, whose connections no other query is owed answers on
    apart: bool,
    /// Told whenever a page gives its place back
    freed: Arc<tokio::sync::Notify>,
    /// Held by the one search looking at connections
    choosing: Arc<tokio::sync::Mutex<()>>,
    /// How many connections a search looks at before it waits
    looked_at: usize,
    /// The client's slots
    channel_map: Arc<papaya::HashMap<Uuid, Waiter>>,
    /// The channel pairs given back
    queue_rx: AsyncReceiver<(AsyncSender<ClientMsg>, AsyncReceiver<ClientMsg>)>,
    /// Where a pair is given back
    queue_tx: AsyncSender<(AsyncSender<ClientMsg>, AsyncReceiver<ClientMsg>)>,
    /// The connections whose reader stopped
    dead_conns: Arc<papaya::HashMap<u64, ()>>,
    /// What cancels a page where it is owed
    canceller: Option<Canceller>,
    /// The largest frame the node accepts
    peer_max_frame_bytes: Arc<std::sync::atomic::AtomicU32>,
}

impl AskFront {
    /// What a page's front needs of its client, for a page at a level
    ///
    /// # Arguments
    ///
    /// * `client` - The client
    /// * `level` - The page's latency level, its kind's default resolved
    fn of<S: QuerySupport>(client: &Shoal<S>, level: LatencyLevel) -> Self {
        // a connection set apart for scans at the page's level, so a page's data frames are ahead of no
        // small answer, its node's pace on the link holds back no object's answer (F147), and a Bulk
        // page's pace no Standard or Critical page's (F177)
        let (scan, places) = client.scan_pools.for_level(level);
        Self::with(client, scan.unwrap_or(&client.pool).clone(), scan.is_some(), places)
    }

    /// What a page's front needs to ask it on one pool's connections, a node's own
    /// ([F153](../../../../docs/src/features/cluster-scan-driver.md))
    ///
    /// # Arguments
    ///
    /// * `client` - The client
    /// * `pool` - The pool the page's connection comes from
    /// * `apart` - Whether that pool is the scans' own
    /// * `places` - Where the pool's connections hold their pages' places
    fn with<S: QuerySupport>(
        client: &Shoal<S>,
        pool: bb8::Pool<ShoalConnectionManager>,
        apart: bool,
        places: &ScanPlaces,
    ) -> Self {
        AskFront {
            pool,
            apart,
            freed: places.freed.clone(),
            choosing: places.choosing.clone(),
            looked_at: places.looked_at,
            channel_map: client.channel_map.clone(),
            queue_rx: client.channel_queue_rx.clone(),
            queue_tx: client.channel_queue_tx.clone(),
            dead_conns: client.dead_conns.clone(),
            canceller: client.canceller.clone(),
            peer_max_frame_bytes: client.peer_max_frame_bytes.clone(),
        }
    }

    /// Place a page on a connection with room for it and write it there
    ///
    /// # Arguments
    ///
    /// * `page` - The page
    /// * `wait` - How long the page waits for a place and for its frame's write
    ///
    /// # Errors
    ///
    /// No connection with room within the page's wait, a connection not granted scans, or a frame
    /// that could not be written.
    async fn write(self, mut page: ScanPage, wait: Duration) -> Result<Written, Errors> {
        let mut id = page.page;
        // what an ask given up at its wait is refused as: nothing of it was handed on
        let stalled = |during: &str| Errors::Server {
            query_id: Some(page.page),
            index: None,
            code: ErrorCode::Timeout,
            msg: format!("a scan's page made no progress for {wait:?} {during}"),
        };
        // a connection with room for the page, since its node serves a connection no more than its
        // bound of pages and sheds the rest (item 386), and one granted scans
        let mut retired = 0;
        let (conn, place) = loop {
            let search = search_for_a_place(
                self.pool.clone(),
                self.freed.clone(),
                self.choosing.clone(),
                self.looked_at,
            );
            let Ok(placed) = tokio::time::timeout(wait, search).await else {
                return Err(stalled("waiting for a connection with room for it"));
            };
            let (conn, place) = placed?;
            // a connection not granted scans is sent no scan frame, nor one not granted aggregates an
            // aggregate's page, nor one not granted ordered pages an ordered page: its server would close
            // it (F156, F166)
            let needs = if page.body == ScanBody::Aggregate {
                CLIENT_CAP_SCANS | CLIENT_CAP_SCAN_AGGREGATES
            } else if page.kind == ScanTarget::Ordered {
                CLIENT_CAP_SCANS | shoal_proto::shared::protocol::scan::CLIENT_CAP_ORDERED_SCANS
            } else {
                CLIENT_CAP_SCANS
            };
            if conn.caps & needs == needs {
                break (conn, place);
            }
            // a cluster's node grants scans only once its scans' wire version is activated, so a
            // connection of the scans' own pool opened before then is retired, the pool opening
            // another, and a scan of a cluster that activated them since finds a fresh one (F151);
            // a shared connection is never retired, since another query's answers may be owed on it
            drop(place);
            if !self.apart || retired >= SCAN_RETIRES {
                return Err(Errors::Server {
                    query_id: Some(page.page),
                    index: None,
                    code: ErrorCode::WireVersion,
                    msg: "the server granted no scans, or no aggregates, on this connection: it predates \
                          them, its cluster has not activated their wire version, or this client takes no \
                          streams or cancels"
                        .to_owned(),
                });
            }
            self.dead_conns.pin().insert(conn.id, ());
            drop(conn);
            retired += 1;
        };
        // the place is given back however the ask ends, as the reader delivering its answer does, or
        // left to the reader when the page is abandoned with no cancel its node would read (#402)
        let left = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let held = PlaceHeld {
            place: place.clone(),
            left: left.clone(),
        };
        // its slot, with the most its body may be, which its reader holds the body to (item 388), and
        // its place, which its reader gives back as it delivers the answer (item 386)
        let slot = super::PageSlot {
            body: page_body_bound(&page),
            reserve: page_body_reserve(&page).min(page_body_bound(&page)),
            place,
        };
        let (tx, rx) = super::track_slot_in(&self.channel_map, &self.queue_rx, &self.queue_tx, &mut id, true, Some(slot))?;
        // from here the page is cancelled wherever its ask ends early: dropped with its scan, or
        // given up at its wait
        let guard = CancelOnDrop {
            channel_map: self.channel_map.clone(),
            canceller: self.canceller.clone(),
            id,
            armed: true,
            left,
        };
        // its latency level said only to a node whose ack said it reads levels: one built before them refuses
        // any flag on a page's head and ends the connection, so it is asked at the page's default (F173)
        page.latency = leveled(page.latency, conn.levels);
        // the frame in two parts, its head and the scan's own spec after it, which is never copied into
        // the head's buffer (O176)
        let head = page.encode_head(self.peer_max_frame_bytes.load(std::sync::atomic::Ordering::Relaxed))?;
        let mut parts = [IoSlice::new(&head), IoSlice::new(&page.spec)];
        match tokio::time::timeout(wait, conn.shared.write(&mut parts)).await {
            Ok(written) => written?,
            Err(_) => {
                // a server that stopped reading holds every page on the connection
                self.dead_conns.pin().insert(conn.id, ());
                return Err(stalled("writing its frame"));
            }
        }
        super::owe_in(&self.channel_map, &id, &conn, 1, &tx);
        // a connection whose reader already stopped will never answer, and nothing of this page is
        // left to it: its slot goes and its place with the ask. Asked before the connection goes back
        // to its pool, whose return asks `has_broken`, which takes the mark (Resolved #413)
        let stopped = self.dead_conns.pin().contains_key(&conn.id);
        // the connection goes back to its pool once the frame is written: its reader routes the
        // answer by the page's id
        drop(conn);
        if stopped {
            let mut guard = guard;
            guard.armed = false;
            self.channel_map.pin().remove(&id);
            return Err(Errors::Server {
                query_id: Some(id),
                index: None,
                code: ErrorCode::ConnectionLost,
                msg: "the connection this page was written to had already stopped".to_owned(),
            });
        }
        Ok(Written { id, tx, rx, held, guard })
    }
}

/// Aborts a task when dropped
struct AbortOnDrop(tokio::task::AbortHandle);

/// Split the `AT <level>` a SHQL statement may open with from the statement, and parse the rest, a refusal of it
/// pointing into the whole statement ([F173](../../../../docs/src/features/latency-levels-on-the-wire.md))
///
/// # Arguments
///
/// * `query` - The statement, with or without a level before it
/// * `parse` - What parses the statement after it
///
/// # Errors
///
/// An `AT` naming no level, or a statement after it that does not parse.
pub(crate) fn leveled_statement<T>(
    query: &str,
    parse: impl FnOnce(&str) -> Result<T, ShqlParseError>,
) -> Result<(Option<LatencyLevel>, T), ShqlParseError> {
    // the level, then the statement it names, every refusal of which is moved past the prefix
    let (latency, rest) = latency_prefix(query)?;
    let parsed = parse(rest).map_err(|error| parser::within(error, query, rest))?;
    Ok((latency, parsed))
}

/// The latency level a page or an operation names down a connection: its own where the connection's node said it
/// reads levels, and none, its kind's default, where it did not
/// ([F173](../../../../docs/src/features/latency-levels-on-the-wire.md))
///
/// # Arguments
///
/// * `latency` - The level it asks for, if any
/// * `levels` - Whether the connection's hello ack said its node reads levels
#[must_use]
pub(crate) const fn leveled(latency: Option<LatencyLevel>, levels: bool) -> Option<LatencyLevel> {
    // a node that never said it reads levels is sent the bits it reads as no level at all
    if levels {
        latency
    } else {
        None
    }
}

impl Drop for AbortOnDrop {
    /// Abort the task, which does nothing to one already done
    fn drop(&mut self) {
        self.0.abort();
    }
}

/// A connection with room for one more of its node's scan pages, and the page's place on it
///
/// The pool hands its idle connections out in turn: one full of this client's pages is held while
/// the next is looked at, so the pool hands out another or opens one, up to every connection it
/// may open. With none to be had the search waits for a page of this client's to give its place
/// back, so it never writes a page its node would shed for the connection's bound
/// ([item 386](../../../../docs/src/appendix/resolved/scan-pages-held-to-the-bound.md)). It runs
/// inside a page's front, a task of its own (item 394).
///
/// # Arguments
///
/// * `pool` - The pool the page's connection comes from
/// * `freed` - Told whenever a page gives its place back
/// * `choosing` - Held by the one search looking at connections
/// * `looked_at` - How many connections a search looks at before it waits
///
/// # Errors
///
/// A pool that could hand out no connection.
async fn search_for_a_place(
    pool: bb8::Pool<ShoalConnectionManager>,
    freed: Arc<tokio::sync::Notify>,
    choosing: Arc<tokio::sync::Mutex<()>>,
    looked_at: usize,
) -> Result<(bb8::PooledConnection<'static, ShoalConnectionManager>, Arc<ScanPlace>), Errors> {
    loop {
        // armed before any connection is looked at, so a place given back meanwhile wakes this search
        let mut given_back = std::pin::pin!(freed.notified());
        given_back.as_mut().enable();
        {
            // one search looks at a time, so two never hold each other's connections
            let _choosing = choosing.lock().await;
            let mut full = Vec::with_capacity(looked_at);
            while full.len() < looked_at {
                let conn = pool.get_owned().await.map_err(routing::pool_failed)?;
                if let Some(place) = conn.shared.take_scan_place(&freed) {
                    return Ok((conn, place));
                }
                // full: held while the next is looked at, and handed back below
                full.push(conn);
            }
        }
        // every connection the pool may open is full of this client's pages: one gives a place back
        given_back.await;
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
    fn read_body(body: ScanBody, bytes: AlignedVec, expect: &PageExpect<'_>) -> Result<Vec<Self>, Errors>;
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
    fn read_body(body: ScanBody, bytes: AlignedVec, expect: &PageExpect<'_>) -> Result<Vec<Self>, Errors> {
        // a row that will not deserialize after it validated is an allocation that failed
        let unread = |error: rkyv::rancor::Error| Errors::Config(format!("a scan's row could not be read: {error}"));
        match body {
            ScanBody::Rows => RowsPage::<P>::read(bytes, expect)?.into_rows().map_err(unread),
            // only a scan of whole rows asks for partitions, so each row is the projection itself, deserialized
            // once from where it lies (O177)
            ScanBody::Partitions => PartitionPage::<R>::read(bytes, expect)?.into_projected::<P>().map_err(unread),
            // an aggregate's page answers no rows, and is never read as a page of them
            ScanBody::Aggregate => Err(Errors::Config(
                "an aggregate's page has no rows to read".to_string(),
            )),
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
    /// The latency level its pages ask for, or its kind's default: Bulk for a whole scan, a listing or an
    /// aggregate, Standard for an ordered scan; never part of its identity nor its token (F173)
    pub(crate) latency: Option<LatencyLevel>,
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
    /// How long any one page may take before it is cancelled and ends the scan, if that was said
    page_deadline: Option<Duration>,
    /// The floors it begins with, a token's when it goes on from one
    floors: Vec<ScanFloor>,
    /// The writes it is held after, each by its session token
    tokens: Vec<SessionToken>,
    /// Which copies of a cluster's tablets it reads from first
    prefer: Prefer,
    /// The most pages it has in flight at once, across every node
    pages_in_flight: usize,
    /// The cluster the token it goes on from was taken in, which its start holds the scan to
    resumed_cluster: Option<Uuid>,
}

/// A grouped page's spec: its ask, then its table's own spec where it lies as it would alone
/// ([F191](../../../../docs/src/features/grouped-aggregates.md))
///
/// # Arguments
///
/// * `ask` - What it groups by and counts
/// * `spec` - The table's archived filter
fn grouped_spec(ask: &GroupAsk, spec: &[u8]) -> Vec<u8> {
    // the ask is a multiple of sixteen bytes, so what follows it is as aligned as it was
    [ask.encode().as_slice(), spec].concat()
}

/// What a grouped page's answer is held to of its table
/// ([F191](../../../../docs/src/features/grouped-aggregates.md))
#[derive(Clone, Copy)]
struct GroupedTable {
    /// The table's fields, by position
    fields: &'static [GroupFieldInfo],
    /// The kind of number the field at a position is, if an aggregate may name it
    kind_of: fn(u16) -> Option<AggregateKind>,
}

/// What reads a page's body into the rows a scan hands out
enum PageReader<T> {
    /// A typed scan's: either body, into the scan's projection
    Typed(fn(ScanBody, AlignedVec, &PageExpect<'_>) -> Result<Vec<T>, Errors>),
    /// A scan parsed from SHQL: the rows body, into each row's values
    Rows(fn(AlignedVec, &PageExpect<'_>) -> Result<Vec<T>, Errors>),
    /// A listing's: its entries, each held to its row by the bucket's route key, the second
    /// ([item 431](../../../../docs/src/appendix/resolved/scanned-keys-held-to-their-page.md))
    #[allow(clippy::type_complexity)]
    Listing(fn(AlignedVec, &PageExpect<'_>, fn(u64) -> u64) -> Result<Vec<T>, Errors>, fn(u64) -> u64),
    /// An aggregate's: no body, its answer's count and values held to the terms its page asked and to the
    /// kind of each field, by the second, into one partial a page
    /// ([F156](../../../../docs/src/features/shard-aggregates.md))
    #[allow(clippy::type_complexity)]
    Aggregate(
        fn(&ScanAnswer, &[AggregateTerm], fn(u16) -> Option<AggregateKind>) -> Result<Vec<T>, Errors>,
        fn(u16) -> Option<AggregateKind>,
    ),
    /// A grouped aggregate's: its body, held to what its page asked, to its table's fields and to the kind of
    /// number each is, by the second and third, into one page's groups
    /// ([F191](../../../../docs/src/features/grouped-aggregates.md))
    #[allow(clippy::type_complexity)]
    Groups(
        fn(&ScanPage, &ScanAnswer, &AlignedVec, &GroupedTable) -> Result<Vec<T>, Errors>,
        GroupedTable,
    ),
    /// An ordered page's: its body held to the range its page read, from inclusive and to exclusive, by the
    /// second and third ([F167](../../../../docs/src/features/client-ordered-scan.md))
    #[allow(clippy::type_complexity)]
    Ordered(fn(AlignedVec, &PageExpect<'_>, &[u8], &[u8]) -> Result<Vec<T>, Errors>),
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
    fn read(self, body: ScanBody, bytes: AlignedVec, expect: &PageExpect<'_>) -> Result<Vec<T>, Errors> {
        match self {
            PageReader::Typed(read) => read(body, bytes, expect),
            PageReader::Rows(read) => read(bytes, expect),
            PageReader::Listing(read, route_key) => read(bytes, expect, route_key),
            PageReader::Aggregate(..) => Err(Errors::Config(
                "an aggregate's page has no body to read rows from".to_owned(),
            )),
            PageReader::Groups(..) => Err(Errors::Config(
                "a grouped page's body is read with what its page asked".to_owned(),
            )),
            PageReader::Ordered(..) => Err(Errors::Config(
                "an ordered page's body is read with the range its page read".to_owned(),
            )),
        }
    }
}

/// Read an aggregate's page as the partial its answer carries, held to the terms its page asked and to
/// its table's fields before it is handed on, so no partial a node could not have come to is folded
/// ([F156](../../../../docs/src/features/shard-aggregates.md))
///
/// # Arguments
///
/// * `answer` - The page's answer, held to its page already
/// * `terms` - The terms its page asked
/// * `kind_of` - The kind of number the table's field at a position is, if an aggregate may name it
///
/// # Errors
///
/// A partial no page of the table could have come to, which ends the scan by name.
fn read_partial(
    answer: &ScanAnswer,
    terms: &[AggregateTerm],
    kind_of: fn(u16) -> Option<AggregateKind>,
) -> Result<Vec<Partial>, Errors> {
    let partial = Partial::from_answer(answer.rows_out, terms, answer.values.clone(), kind_of)
        .map_err(|why| Errors::Protocol(ProtocolError::MalformedScan(why)))?;
    Ok(vec![partial])
}

/// Read a grouped page into the groups its answer's body carries, held to what its page asked and to its table's
/// fields before they are handed on, so no group a node could not have come to is folded
/// ([F191](../../../../docs/src/features/grouped-aggregates.md))
///
/// # Arguments
///
/// * `page` - The page that was asked
/// * `answer` - Its answer, held to its page already
/// * `body` - Its body
/// * `table` - What the answer is held to of its table
///
/// # Errors
///
/// A body that is not what its answer describes, or groups no page of the table could have come to, which ends
/// the scan by name.
fn read_grouped(
    page: &ScanPage,
    answer: &ScanAnswer,
    body: &AlignedVec,
    table: &GroupedTable,
) -> Result<Vec<Groups>, Errors> {
    let malformed = |why| Errors::Protocol(ProtocolError::MalformedScan(why));
    // the ask this client wrote into the page
    let ask = page
        .group_ask()
        .map_err(malformed)?
        .ok_or_else(|| malformed("a page that asked for no groups was read for them"))?;
    // every chunk validated, then every group judged
    let entries = shoal_proto::shared::protocol::scan::read_groups(body, answer.chunks, answer.body_len)?;
    let groups = Groups::from_answer(answer.rows_out, &ask, &page.terms, entries, table.fields, table.kind_of)
        .map_err(malformed)?;
    Ok(vec![groups])
}

/// Read a listing's page into its entries, refusing all of it unless every chunk is of entries and
/// every entry one a put could have made, under the row its path keys
/// ([F159](../../../../docs/src/features/client-listing.md),
/// [item 431](../../../../docs/src/appendix/resolved/scanned-keys-held-to-their-page.md))
///
/// # Arguments
///
/// * `body` - The page's body, in a buffer aligned to sixteen
/// * `expect` - What the answer's head says of it, and what its page may hold
/// * `route_key` - The route key of the bucket's `ObjectMeta` rows' keys
///
/// # Errors
///
/// A body that is not what its answer describes, none of its entries handed out.
fn read_listing(body: AlignedVec, expect: &PageExpect<'_>, route_key: fn(u64) -> u64) -> Result<Vec<ListedObject>, Errors> {
    ListingPage::read(body, expect, route_key)?
        .into_entries()
        .map_err(|error| Errors::Config(format!("a listing's entry could not be read: {error}")))
}

/// Read a listing's page into each entry's values as SHQL's `LIST` shows them: its path, size,
/// ETag, modified time and content type ([F160](../../../../docs/src/features/shql-list.md))
///
/// # Arguments
///
/// * `body` - The page's body, in a buffer aligned to sixteen
/// * `expect` - What the answer's head says of it, and what its page may hold
/// * `route_key` - The route key of the bucket's `ObjectMeta` rows' keys
///
/// # Errors
///
/// A body that is not what its answer describes, none of its entries handed out.
fn read_listing_text(body: AlignedVec, expect: &PageExpect<'_>, route_key: fn(u64) -> u64) -> Result<Vec<Vec<String>>, Errors> {
    Ok(read_listing(body, expect, route_key)?.iter().map(ShqlList::row).collect())
}

/// The table a scan reads and what it asks of each row, with the row's type erased
struct ScanOf<T> {
    /// What its pages name: a table, or a bucket's listing
    /// ([F159](../../../../docs/src/features/client-listing.md))
    kind: ScanTarget,
    /// The identity its pages name: the table's, or a listing's bucket's
    target: u64,
    /// The table, which its pages are routed and their floors kept by: a listing's bucket's
    /// `ObjectMeta`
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
    /// An aggregate's terms, for a scan whose pages are answered as its partials (F156)
    terms: Option<Vec<AggregateTerm>>,
}

impl<T> Clone for ScanOf<T> {
    /// The same scan again
    fn clone(&self) -> Self {
        ScanOf {
            kind: self.kind,
            target: self.target,
            table: self.table,
            table_name: self.table_name,
            spec: self.spec.clone(),
            plain: self.plain,
            partitions: self.partitions,
            limit: self.limit,
            read: self.read,
            terms: self.terms.clone(),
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
    /// The pages dropped whole, a group's boundary below the floor the scan held when it asked them,
    /// and asked again with it ([F153](../../../../docs/src/features/cluster-scan-driver.md))
    pub dropped: u64,
    /// The tablets a cluster's page refused or failed for, each then asked of another copy, a newer
    /// map's, or the same node's executor that hosts it
    pub refused: u64,
    /// The streams the scan made: one over the tablets it began with, one for each set of
    /// tablets a page refused as another executor's, and each share of a settled stream
    pub streams: u64,
    /// The longest data frame any page's body came in
    pub longest_frame: u32,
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

/// What one page of a scan was, beside the rows it handed out, for a test or a tool that holds a
/// scan to its contract ([F153](../../../../docs/src/features/cluster-scan-driver.md))
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PageFacts {
    /// The node it was asked of, or none for the client's endpoints
    pub node: Option<NodeId>,
    /// The slot whose copies it read, on a cluster
    pub slot: Option<u16>,
    /// When the scan asked it: on a cluster as its floors were held, which may be a reader's pause before it was sent
    pub asked: Instant,
    /// When it began to be sent, which waits for its scan to be polled past the pages already answered
    pub sent: Instant,
    /// When its whole answer was in, however long after that its scan's reader came for it
    pub answered: Instant,
    /// The bytes its answer's body held, as [`ScanStats::bytes`] counts them
    pub bytes: u64,
    /// The floors it carried
    pub floors: Vec<ScanFloor>,
    /// Each group it read and the boundary it read it at, none on a standalone node
    pub groups: Vec<ScanFloor>,
    /// Each tablet it read, ascending: those it finished and the one it stopped in
    pub tablets: Vec<TabletFacts>,
    /// How many of the tablets it asked its stream took from another member's lane, on a cluster
    /// ([O187](../../../../docs/src/appendix/optimizations.md#o187-what-holds-europas-share-of-a-scan-through-client-pages))
    pub taken: usize,
}

/// One tablet a page read
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TabletFacts {
    /// The tablet
    pub tablet: u16,
    /// The group its page read it in, once an answer has named it
    pub group: Option<u64>,
    /// The key its page began after: the cursor the page carried for it, or none for its first page
    pub after: Option<u64>,
    /// The key its next page begins after, or none once it is walked
    pub next: Option<u64>,
}

/// Where a page was asked: one of a standalone node's streams, or of a cluster's
enum Origin {
    /// A stream learning its node's executors
    Stream(ScanStream),
    /// A stream of a cluster's member
    Cluster(ClusterAsk),
}

/// A page that came back, read and waiting to be handed out
struct ReadyPage<T> {
    /// The page that was asked
    asked: ScanPage,
    /// Its answer's head
    answer: ScanAnswer,
    /// Its rows
    rows: Vec<T>,
    /// What it was
    facts: PageFacts,
}

/// A page's whole answer
struct Answered {
    /// Its head
    answer: ScanAnswer,
    /// Its body
    body: AlignedVec,
    /// The longest data frame the body came in
    longest: u32,
    /// When the last of it came, whenever the scan is next read
    /// ([Resolved #561](../../../../docs/src/appendix/resolved/a-pages-answer-timed-when-read.md))
    at: Instant,
}

/// What one ask of a page came to, with where it was asked
struct Asked {
    /// Where it was asked
    origin: Origin,
    /// The page it asked
    page: ScanPage,
    /// When it was asked
    at: Instant,
    /// Its whole answer, or its failure
    outcome: Result<Answered, Errors>,
    /// Whether it was given up at the deadline its scan gives each page
    overdue: bool,
}

/// A page being asked, which the scan waits on beside the others
type Asking<'a> = Pin<Box<dyn Future<Output = Asked> + Send + 'a>>;

/// A running scan: its rows a page at a time, and where it stands
pub struct Scan<'a, S: QuerySupport, T> {
    /// The client
    client: &'a Shoal<S>,
    /// The scan's identity, the same on every page
    id: Uuid,
    /// What the scan is, which a token of it is held to
    identity: ScanIdentity,
    /// Its spec, archived, which every page shares rather than copies
    /// ([O176](../../../docs/src/appendix/optimizations.md#o176-a-scans-spec-is-copied-for-every-page-and-read-again-for-every-tablet))
    spec: Bytes,
    /// An aggregate's terms, as every page of one carries them; none for a scan of rows (F156)
    terms: Arc<Vec<AggregateTerm>>,
    /// The latency level its pages ask for, if it named one, which a page's connection may leave unsaid (F173)
    latency: Option<LatencyLevel>,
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
    /// What the page last handed out was
    facts: Option<PageFacts>,
    /// A cluster's scan: its lanes, streams and floors; none for a standalone node's
    cluster: Option<ClusterState>,
    /// The most pages it has in flight at once, across every node
    pages_in_flight: usize,
    /// The newest topology version a cluster's scan has been woken by
    map_seen: u64,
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
    /// How long any one page may take, if that was said
    page_deadline: Option<Duration>,
    /// When a page last moved the scan on, or its caller last began to wait for one, if later
    progressed: Instant,
    /// What it has done
    stats: ScanStats,
    /// Whether it ended: every tablet finished, its limit met, or a refusal
    done: bool,
    /// What reads its pages
    read: PageReader<T>,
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
    /// Set when the page's place is left to its reader, which its ask's place guard then keeps
    left: Arc<std::sync::atomic::AtomicBool>,
}

impl Drop for CancelOnDrop {
    /// Cancel the page on the connection that owes it, and forget its slot; or, for a client that
    /// sends no cancels, leave its slot to the reader, which drops its answer and gives its place back
    /// as it arrives ([Resolved #402](../../../../docs/src/appendix/resolved/uncancelled-page-place.md))
    fn drop(&mut self) {
        if !self.armed {
            return;
        }
        // its node owes the page whatever this client does, and keeps its place until it answers
        if self.canceller.is_none() && leave_to_reader(&self.channel_map, self.id) {
            self.left.store(true, std::sync::atomic::Ordering::Release);
            return;
        }
        cancel_owed(&self.channel_map, self.canceller.as_ref(), self.id, None);
    }
}

/// Leave an abandoned page's slot to its connection's reader, closed, so its answer is dropped as it
/// arrives and its place given back then or when its connection ends, as its node gives back its own;
/// whether there was a page a connection owes to leave
///
/// # Arguments
///
/// * `channel_map` - Every query in flight, by id
/// * `id` - The page's id
fn leave_to_reader(channel_map: &papaya::HashMap<Uuid, Waiter>, id: Uuid) -> bool {
    let map = channel_map.pin();
    let Some(waiter) = map.get(&id) else {
        return false;
    };
    // a page no connection owes is answered by nobody, and its place is the ask's to give back
    if waiter.page.is_none() || waiter.owed.settled() {
        return false;
    }
    match &waiter.open {
        Some(open) => {
            open.store(false, std::sync::atomic::Ordering::Release);
            true
        }
        None => false,
    }
}

impl<S: QuerySupport> Shoal<S> {
    /// Ask one page of a scan exactly as it is written, and wait for its answer and its body
    ///
    /// For tests and tools that hold a node to the frames themselves
    /// ([F152](../../../../docs/src/features/cluster-scan-pages.md)): no stream, cursor or floor is kept,
    /// and the answer is checked only as its connection's reader checks it. A scan reads a table
    /// through [`Shoal::scan`].
    ///
    /// # Arguments
    ///
    /// * `page` - The page, whose id has to be fresh
    ///
    /// # Errors
    ///
    /// The page's refusal by name, or a connection that failed.
    #[doc(hidden)]
    pub async fn ask_scan_page(&self, page: &ScanPage) -> Result<(ScanAnswer, AlignedVec), Errors> {
        let Answered { answer, body, .. } = ask(self, page).await?;
        Ok((answer, body))
    }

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
            kind: ScanTarget::Table,
            target: TableScan::<R, P>::table().0,
            table: TableScan::<R, P>::table(),
            table_name: TableScan::<R, P>::table_name(),
            plain: spec.is_plain(),
            spec: RkyvSupport::serialize(&spec)
                .map(|bytes| bytes.to_vec())
                .map_err(|error| format!("a scan's filter could not be archived: {error}")),
            partitions: scan.partitions,
            limit: scan.limit,
            read: PageReader::Typed(<P as ScanRow<R>>::read_body),
            terms: None,
        })
    }

    /// Aggregate a table: a count of the rows a scan keeps, and each of its terms, a sum, a least or a
    /// greatest of one field, every page answering its part of them as a partial, with no row handed out
    /// ([F156](../../../../docs/src/features/shard-aggregates.md))
    ///
    /// The scan yields one [`Partial`] a page, each folded once, where a scan of rows hands a page out;
    /// [`Scan::total`] folds them all. A caller that resumes keeps its own total beside each checkpoint,
    /// since a checkpoint covers exactly the pages handed out.
    ///
    /// # Arguments
    ///
    /// * `scan` - Which rows it keeps, a table's `{Row}Scan` with no projection, limit or partitions
    /// * `aggregates` - What it folds them into
    ///
    /// # Examples
    ///
    /// ```ignore
    /// let total = client
    ///     .aggregate(MovieScan::new(), Aggregates::new().sum(MovieAggregate::Revenue))
    ///     .start()
    ///     .await?
    ///     .total()
    ///     .await?;
    /// println!("{} movies earned {:?}", total.rows, total.sum(MovieAggregate::Revenue));
    /// ```
    pub fn aggregate<R>(&self, scan: TableScan<R, R>, aggregates: Aggregates<R::Aggregates>) -> ScanBuilder<'_, S, Partial>
    where
        R: ShoalTableSupport + ShoalProjection<Row = R>,
        ScanSpec<R>: RkyvSupport,
    {
        let spec = scan.spec();
        // what a page cannot carry is refused at the scan's start, by name
        let spec = match aggregates.check() {
            Ok(()) => RkyvSupport::serialize(&spec)
                .map(|bytes| bytes.to_vec())
                .map_err(|error| format!("a scan's filter could not be archived: {error}")),
            Err(why) => Err(why.to_owned()),
        };
        self.scan_of(ScanOf {
            kind: ScanTarget::Table,
            target: TableScan::<R, R>::table().0,
            table: TableScan::<R, R>::table(),
            table_name: TableScan::<R, R>::table_name(),
            plain: false,
            spec,
            partitions: scan.partitions,
            limit: scan.limit,
            read: PageReader::Aggregate(read_partial, R::aggregate_kind),
            terms: Some(aggregates.terms().to_vec()),
        })
    }

    /// Go on with an aggregate from a checkpoint another run of it took, its caller keeping the total of
    /// the pages before it (F156)
    ///
    /// # Arguments
    ///
    /// * `token` - The checkpoint's bytes
    /// * `scan` - The same scan the checkpoint was taken from
    /// * `aggregates` - The same terms
    ///
    /// # Errors
    ///
    /// A token that is damaged, of a version this client does not read, or taken from another scan or
    /// other terms, by name, before any page is sent.
    pub fn resume_aggregate<R>(
        &self,
        token: &[u8],
        scan: TableScan<R, R>,
        aggregates: Aggregates<R::Aggregates>,
    ) -> Result<ScanBuilder<'_, S, Partial>, Errors>
    where
        R: ShoalTableSupport + ShoalProjection<Row = R>,
        ScanSpec<R>: RkyvSupport,
    {
        self.aggregate(scan, aggregates).resume_from(token)
    }

    /// Aggregate a table by group: each value of a field a group of its own, with its rows, its sums, leasts and
    /// greatests, the rows that have a value for a field, and a field's distinct values, exact or estimated, all
    /// folded where the rows lie ([F191](../../../../docs/src/features/grouped-aggregates.md))
    ///
    /// The scan yields one [`Groups`] a page, and [`Scan::total`] folds them all, so a group met on many pages is
    /// one. A page's groups are bounded by [`ScanBuilder::page`] and the total's are not: grouping by a field
    /// of as many values as rows, or counting its distinct values exactly, brings every value to this client.
    /// Asked with no field to group by, every row is one group's.
    ///
    /// # Arguments
    ///
    /// * `scan` - Which rows it keeps, a table's `{Row}Scan` with no projection, limit or partitions
    /// * `grouped` - The field it groups by, and what it folds of each group
    ///
    /// # Examples
    ///
    /// ```ignore
    /// let groups = client
    ///     .aggregate_groups(MovieScan::new(), Grouped::new().by(MovieGroup::Status))
    ///     .start()
    ///     .await?
    ///     .total()
    ///     .await?;
    /// for (status, group) in groups.largest(Some(10)) {
    ///     println!("{status}: {} movies", group.rows);
    /// }
    /// ```
    pub fn aggregate_groups<R>(
        &self,
        scan: TableScan<R, R>,
        grouped: Grouped<R::Aggregates, R::Groups>,
    ) -> ScanBuilder<'_, S, Groups>
    where
        R: ShoalTableSupport + ShoalProjection<Row = R>,
        ScanSpec<R>: RkyvSupport,
    {
        let spec = scan.spec();
        // what a page cannot carry, or no node could group by, is refused at the scan's start, by name
        let spec = grouped
            .check()
            .map_err(str::to_owned)
            .and_then(|()| grouped.ask().refusal(R::group_fields()).map_or(Ok(()), Err))
            .and_then(|()| {
                RkyvSupport::serialize(&spec).map_err(|error| format!("a scan's filter could not be archived: {error}"))
            })
            .map(|spec| grouped_spec(grouped.ask(), &spec));
        self.scan_of(ScanOf {
            kind: ScanTarget::Table,
            target: TableScan::<R, R>::table().0,
            table: TableScan::<R, R>::table(),
            table_name: TableScan::<R, R>::table_name(),
            plain: false,
            spec,
            partitions: scan.partitions,
            limit: scan.limit,
            read: PageReader::Groups(
                read_grouped,
                GroupedTable {
                    fields: R::group_fields(),
                    kind_of: R::aggregate_kind,
                },
            ),
            terms: Some(grouped.terms().to_vec()),
        })
    }

    /// Go on with an aggregate by group from a checkpoint another run of it took, its caller keeping the groups of
    /// the pages before it (F191)
    ///
    /// # Arguments
    ///
    /// * `token` - The checkpoint's bytes
    /// * `scan` - The same scan the checkpoint was taken from
    /// * `grouped` - The same field to group by, columns and terms
    ///
    /// # Errors
    ///
    /// A token that is damaged, of a version this client does not read, or taken from another scan or
    /// another ask, by name, before any page is sent.
    pub fn resume_groups<R>(
        &self,
        token: &[u8],
        scan: TableScan<R, R>,
        grouped: Grouped<R::Aggregates, R::Groups>,
    ) -> Result<ScanBuilder<'_, S, Groups>, Errors>
    where
        R: ShoalTableSupport + ShoalProjection<Row = R>,
        ScanSpec<R>: RkyvSupport,
    {
        self.aggregate_groups(scan, grouped).resume_from(token)
    }

    /// List a bucket by its identity: every live object of it, once each, as its fields and none of
    /// its bytes, in no order across tablets
    /// ([F159](../../../../docs/src/features/client-listing.md))
    ///
    /// What [`Objects::list`](super::objects::Objects::list) and a bucket's handle list through, for a
    /// caller that holds a bucket's id and not its marker. A listing reads at `Quorum` unless its level
    /// is named, so it lists every object whose put was acknowledged before it began and none whose
    /// delete was. A bucket this client's schema does not declare is refused by name at its start.
    ///
    /// # Arguments
    ///
    /// * `bucket` - The bucket's identity
    pub fn listing(&self, bucket: BucketId) -> ScanBuilder<'_, S, ListedObject> {
        self.listing_as(bucket, None, read_listing)
    }

    /// List a bucket, each object read by a reader of a listing's pages (F159)
    ///
    /// # Arguments
    ///
    /// * `bucket` - The bucket's identity
    /// * `limit` - The most objects it hands out, if it is held to any
    /// * `read` - What reads each page's body into what the listing hands out, each entry held to its row
    ///   by the bucket's route key
    fn listing_as<T>(
        &self,
        bucket: BucketId,
        limit: Option<u64>,
        read: fn(AlignedVec, &PageExpect<'_>, fn(u64) -> u64) -> Result<Vec<T>, Errors>,
    ) -> ScanBuilder<'_, S, T> {
        // the bucket's object table, which its pages are routed by and its listing reads, and the route
        // key its rows are placed by, which each entry is held to its row by (item 431)
        let ops = S::object_queries(bucket);
        let (table, table_name, spec, route_key) = match ops {
            Some(ops) => (TableId::of(ops.object_table()), ops.name(), Ok(Vec::new()), ops.router()),
            // refused by name at its start, before anything is sent, so its pages are never read
            None => (
                TableId(0),
                "?",
                Err(format!("this client's schema declares no bucket with the identity {bucket}")),
                (|key| key) as fn(u64) -> u64,
            ),
        };
        self.scan_of(ScanOf {
            kind: ScanTarget::Listing,
            target: bucket.0,
            table,
            table_name,
            spec,
            plain: false,
            partitions: false,
            limit,
            read: PageReader::Listing(read, route_key),
            terms: None,
        })
    }

    /// List a bucket by a SHQL `LIST` statement, each object handed out as its path, size, ETag,
    /// modified time and content type
    /// ([F160](../../../../docs/src/features/shql-list.md))
    ///
    /// # Arguments
    ///
    /// * `list` - The statement, from `ShqlList::parse`
    pub fn list_shql(&self, list: ShqlList) -> ScanBuilder<'_, S, Vec<String>> {
        self.listing_as(list.bucket, list.limit, read_listing_text)
    }

    /// List a bucket by a SHQL `LIST <Bucket> [LIMIT n]` statement, each object as its values (F160)
    ///
    /// # Arguments
    ///
    /// * `query` - The statement
    ///
    /// # Errors
    ///
    /// A statement that does not parse, or names a bucket this client's schema does not declare.
    pub fn list_text(&self, query: &str) -> Result<ScanBuilder<'_, S, Vec<String>>, Errors> {
        // a level the statement names before itself, as `AT BULK LIST ..` (F173)
        let (latency, list) = leveled_statement(query, ShqlList::parse::<S>)?;
        Ok(self.list_shql(list).latency_of(latency))
    }

    /// Scan a table by a statement parsed from SHQL, each row handed out as its values
    ///
    /// # Arguments
    ///
    /// * `scan` - The scan, from `QuerySupport::parse_scan`
    pub fn scan_shql(&self, scan: ShqlScan) -> ScanBuilder<'_, S, Vec<String>> {
        // an aggregate hands out its total, never rows, and is asked by `aggregate_shql`, refused at the
        // scan's start by name (F156)
        let spec = match scan.aggregate {
            None => Ok(scan.spec),
            Some(_) => Err("a SCAN of aggregates hands out a total, not rows: ask it with aggregate_shql".to_owned()),
        };
        self.scan_of(ScanOf {
            kind: ScanTarget::Table,
            target: scan.table.0,
            table: scan.table,
            table_name: scan.table_name,
            // a parsed scan names no filter exactly when its spec is the plain one; it is asked
            // in rows either way, so nothing here turns on which
            plain: false,
            spec,
            partitions: false,
            limit: scan.limit,
            read: PageReader::Rows(scan.read),
            terms: None,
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
        // a level the statement names before itself, as `AT BULK SCAN ..` (F173)
        let (latency, scan) = leveled_statement(query, S::parse_scan)?;
        // an aggregate's statement is asked by `aggregate_text` (F156)
        if scan.aggregate.is_some() {
            return Err(Errors::Config(
                "a SCAN of aggregates hands out a total, not rows: ask it with aggregate_text".to_owned(),
            ));
        }
        Ok(self.scan_shql(scan).latency_of(latency))
    }

    /// Aggregate a table by a statement parsed from SHQL: `SCAN COUNT(*), SUM(f) ... FROM <table>`, a
    /// partial a page, which [`ShqlAggregate::row`](shoal_proto::shared::queries::ShqlAggregate::row)
    /// draws as a row of its columns ([F156](../../../../docs/src/features/shard-aggregates.md))
    ///
    /// # Arguments
    ///
    /// * `scan` - The statement, from `QuerySupport::parse_scan`, naming aggregates
    pub fn aggregate_shql(&self, scan: ShqlScan) -> ScanBuilder<'_, S, Partial> {
        // a statement of rows is asked by `scan_shql`, refused at the start by name
        let (spec, terms, kind_of) = match scan.aggregate {
            // and one that groups its rows, or counts a field's, by `groups_shql` (F191)
            Some(aggregate) if aggregate.group.is_some() => (
                Err("a SCAN that groups its rows or counts a field hands out groups: ask it with groups_shql".to_owned()),
                Vec::new(),
                aggregate.kind_of,
            ),
            Some(aggregate) => (Ok(scan.spec), aggregate.terms, aggregate.kind_of),
            None => (
                Err("a SCAN of rows names no aggregate: ask it with scan_shql".to_owned()),
                Vec::new(),
                (|_| None) as fn(u16) -> Option<AggregateKind>,
            ),
        };
        self.scan_of(ScanOf {
            kind: ScanTarget::Table,
            target: scan.table.0,
            table: scan.table,
            table_name: scan.table_name,
            plain: false,
            spec,
            partitions: false,
            limit: scan.limit,
            read: PageReader::Aggregate(read_partial, kind_of),
            terms: Some(terms),
        })
    }

    /// Aggregate a table by a SHQL `SCAN` statement of aggregates
    ///
    /// # Arguments
    ///
    /// * `query` - The statement: `SCAN COUNT(*), SUM(f), MIN(f), MAX(f), AVG(f) FROM <table> [WHERE ...]`
    ///
    /// # Errors
    ///
    /// A statement that is not a well formed aggregate of one of the schema's tables.
    pub fn aggregate_text(&self, query: &str) -> Result<ScanBuilder<'_, S, Partial>, Errors> {
        // a level the statement names before itself, as `AT CRITICAL SCAN COUNT(*) ..` (F173)
        let (latency, scan) = leveled_statement(query, S::parse_scan)?;
        Ok(self.aggregate_shql(scan).latency_of(latency))
    }

    /// Aggregate a table by group by a statement parsed from SHQL: one with a `GROUP BY`, a `COUNT` of a field or
    /// a count of its distinct values. It yields a page's groups a page, and
    /// [`ShqlAggregate::rows`](shoal_proto::shared::queries::ShqlAggregate::rows) draws their total, a group a row
    /// ([F191](../../../../docs/src/features/grouped-aggregates.md))
    ///
    /// # Arguments
    ///
    /// * `scan` - The statement, from `QuerySupport::parse_scan`, whose aggregate names a group
    pub fn groups_shql(&self, scan: ShqlScan) -> ScanBuilder<'_, S, Groups> {
        // a statement of no groups is asked by `aggregate_shql` or `scan_shql`, refused at the start by name
        let refused = "a SCAN of no groups is asked with aggregate_shql, or scan_shql for its rows";
        let none = GroupedTable {
            fields: &[],
            kind_of: |_| None,
        };
        let (spec, terms, table) = match scan.aggregate {
            Some(aggregate) => (
                aggregate
                    .group
                    .as_ref()
                    .map(|ask| grouped_spec(ask, &scan.spec))
                    .ok_or_else(|| refused.to_owned()),
                aggregate.terms,
                GroupedTable {
                    fields: aggregate.fields,
                    kind_of: aggregate.kind_of,
                },
            ),
            None => (Err(refused.to_owned()), Vec::new(), none),
        };
        self.scan_of(ScanOf {
            kind: ScanTarget::Table,
            target: scan.table.0,
            table: scan.table,
            table_name: scan.table_name,
            plain: false,
            spec,
            partitions: false,
            limit: scan.limit,
            read: PageReader::Groups(read_grouped, table),
            terms: Some(terms),
        })
    }

    /// Aggregate a table by group by a SHQL `SCAN` statement (F191)
    ///
    /// # Arguments
    ///
    /// * `query` - The statement: `SCAN COUNT(*), COUNT(DISTINCT f) .. FROM <table> [WHERE ..] [GROUP BY f]`
    ///
    /// # Errors
    ///
    /// A statement that is not a well formed aggregate of one of the schema's tables.
    pub fn groups_text(&self, query: &str) -> Result<ScanBuilder<'_, S, Groups>, Errors> {
        Ok(self.groups_shql(S::parse_scan(query)?))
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
            latency: None,
            rows: 0,
            answer_bytes: 0,
            work: 0,
            tablets: TabletSet::all(),
            cursors: Vec::new(),
            id: Uuid::now_v7(),
            per_shard: DEFAULT_STREAMS_PER_SHARD,
            patience: DEFAULT_SCAN_PATIENCE,
            page_deadline: None,
            floors: Vec::new(),
            tokens: Vec::new(),
            prefer: Prefer::default(),
            pages_in_flight: MAX_PAGES_IN_FLIGHT,
            resumed_cluster: None,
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
    /// scan, by name, before any page is sent; one taken in another cluster is refused by the
    /// scan's start, which is when the client knows its cluster.
    pub fn resume_from(mut self, token: &[u8]) -> Result<Self, Errors> {
        let token = ScanToken::decode(token)?;
        self.level = token.identity.level;
        // held to what this scan is, by this client's own build of the table; its cluster is held
        // to the one the client reaches once the scan starts (F153)
        let (identity, _) = self.identity(token.identity.cluster, self.level)?;
        token.resumes(&identity)?;
        self.resumed_cluster = Some(token.identity.cluster);
        self.id = token.scan;
        self.tablets = token.unfinished;
        self.cursors = token.cursors;
        self.floors = token.floors;
        Ok(self)
    }

    /// Hold the scan after a write: every page reads the write's group at or past it, so the write
    /// is seen if its partition is read at all ([F153](../../../../docs/src/features/cluster-scan-driver.md))
    ///
    /// At most [`SCAN_MAX_SESSION_TOKENS`]; a token of another cluster or another table is refused
    /// at the scan's start, before any page is sent.
    ///
    /// # Arguments
    ///
    /// * `token` - The write's session token, from its answer
    #[must_use]
    pub fn after(mut self, token: SessionToken) -> Self {
        self.tokens.push(token);
        self
    }

    /// Read a cluster's tablets from these copies first: followers unless named
    /// ([X38](../../../../docs/src/future-work/scans/copies-two-ways.md))
    ///
    /// # Arguments
    ///
    /// * `prefer` - Which copies
    #[must_use]
    pub fn copies(mut self, prefer: Prefer) -> Self {
        self.prefer = prefer;
        self
    }

    /// Have at most this many pages in flight at once across every node, 64 unless named
    ///
    /// # Arguments
    ///
    /// * `pages` - The pages, at least one
    #[must_use]
    pub fn pages_in_flight(mut self, pages: usize) -> Self {
        self.pages_in_flight = pages.max(1);
        self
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

    /// Ask for every page at a latency level rather than its kind's default, Bulk for a whole scan, a listing or
    /// an aggregate
    ///
    /// A level is named only to a node whose hello ack said it reads levels; a node built before them is asked at
    /// the default, since it would refuse the page's flag. Critical needs the `critical` grant on the table, or
    /// on the bucket a listing reads, and is refused by name without it; Standard, above these kinds' default, needs
    /// `standard` or `critical` there, and is refused by name without either
    /// ([Resolved #537](../../../../docs/src/appendix/resolved/standard-scans-granted.md)). It is no part of the
    /// scan's identity, so a scan resumed from a token may name another
    /// ([F173](../../../../docs/src/features/latency-levels-on-the-wire.md)).
    ///
    /// # Arguments
    ///
    /// * `level` - The level
    #[must_use]
    pub fn latency(mut self, level: LatencyLevel) -> Self {
        self.latency = Some(level);
        self
    }

    /// Ask at the level a statement named, if it named one, and as before if not (F173)
    ///
    /// # Arguments
    ///
    /// * `level` - The level the statement named
    #[must_use]
    pub(crate) fn latency_of(mut self, level: Option<LatencyLevel>) -> Self {
        // a statement that named none leaves whatever was set
        if level.is_some() {
            self.latency = level;
        }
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

    /// Ask this many pages at once of each executor, one unless named; a shard's admission has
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

    /// Give each page this long, however long the whole scan takes
    ///
    /// A page still out when its time is up is cancelled there and then, and ends the scan `Timeout` by name: it is
    /// never waited for past that and asked again, as one of a scan given no deadline is. The clock is each page's own,
    /// so a scan whose pages come runs to its end. A page asks its shard for half of the time, and one that spends it
    /// answers with what it read. The scan is held to the same time with no page moving it on, its
    /// [patience](ScanBuilder::patience).
    ///
    /// # Arguments
    ///
    /// * `deadline` - How long
    #[must_use]
    pub fn deadline(mut self, deadline: Duration) -> Self {
        self.page_deadline = Some(deadline);
        self.patience = deadline;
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
                    latency: self.latency,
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
                    // each part is a scan of its own, checkpointed apart, held to the same floors
                    // and writes as the scan it was cut from
                    id: Uuid::now_v7(),
                    per_shard: self.per_shard,
                    patience: self.patience,
                    page_deadline: self.page_deadline,
                    floors: self.floors.clone(),
                    tokens: self.tokens.clone(),
                    prefer: self.prefer,
                    pages_in_flight: self.pages_in_flight,
                    resumed_cluster: self.resumed_cluster,
                }
            })
            .collect()
    }
}

impl<'a, S: QuerySupport, T> ScanBuilder<'a, S, T> {
    /// What the scan is, and its spec archived, by this client's own build of its table
    ///
    /// # Arguments
    ///
    /// * `cluster` - The cluster it reads, nil for a standalone node
    /// * `level` - The level its pages are read at, or none for the node's policy
    ///
    /// # Errors
    ///
    /// A scan this client cannot ask: of a table its schema does not have, or in partitions with
    /// a filter or a projection.
    fn identity(&self, cluster: Uuid, level: Option<ReadLevel>) -> Result<(ScanIdentity, Vec<u8>), Errors> {
        let what = &self.what;
        // what this scan cannot ask is refused first, by its own name: a listing of a bucket this
        // client's schema does not declare names no table to look up
        let spec = what.spec.clone().map_err(Errors::Config)?;
        let Some(fingerprint) = S::table_fingerprint_of(what.table) else {
            return Err(Errors::Config(format!(
                "this client's schema has no table {}",
                what.table_name
            )));
        };
        // a listing's is its bucket's rows' and its entries' layout together (F158)
        let fingerprint = match what.kind {
            ScanTarget::Table => fingerprint,
            ScanTarget::Listing => listing_fingerprint(fingerprint),
            // an ordered page's is its table's and its entries' layout together (F166)
            ScanTarget::Ordered => shoal_proto::shared::ordered::ordered_fingerprint(fingerprint),
        };
        // partitions are a scan of whole rows' alone, refused here before a node refuses it
        if what.partitions && !what.plain {
            return Err(Errors::Config(
                "a scan with a filter or a projection cannot be answered in partitions".to_owned(),
            ));
        }
        // an aggregate hands out one partial a page, which no limit cuts and no partition holds (F156)
        if what.terms.is_some() && (what.partitions || what.limit.is_some()) {
            return Err(Errors::Config(
                "an aggregate is answered as partials, never in partitions or under a limit".to_owned(),
            ));
        }
        let body = if what.terms.is_some() {
            ScanBody::Aggregate
        } else if what.partitions {
            ScanBody::Partitions
        } else {
            ScanBody::Rows
        };
        let identity = ScanIdentity {
            kind: what.kind,
            level,
            body,
            // a standalone node is no cluster's, and is named nil
            cluster,
            target: what.target,
            fingerprint,
            // an aggregate's terms are its digest's too, so a token resumes the terms it was folded over
            spec_digest: ScanIdentity::spec_digest_of(&spec, what.terms.as_deref().unwrap_or_default()),
            layout: if what.partitions { PARTITION_LAYOUT } else { 0 },
        };
        Ok((identity, spec))
    }

    /// Refuse the session tokens this scan cannot be held after, before any page is sent
    ///
    /// # Arguments
    ///
    /// * `cluster` - The cluster the scan reads, nil for a standalone node
    ///
    /// # Errors
    ///
    /// More tokens than a scan holds or one of another table, `InvalidRequest`; one of another
    /// cluster, or any on a standalone node, `WrongCluster`.
    fn refuse_tokens(&self, cluster: Uuid) -> Result<(), Errors> {
        // what a token this scan cannot hold is refused as, by name
        let refused = |code: ErrorCode, msg: String| Errors::Server {
            query_id: None,
            index: None,
            code,
            msg,
        };
        if self.tokens.len() > SCAN_MAX_SESSION_TOKENS {
            return Err(refused(
                ErrorCode::InvalidRequest,
                format!(
                    "a scan is held after at most {SCAN_MAX_SESSION_TOKENS} session tokens, and this one names {}",
                    self.tokens.len()
                ),
            ));
        }
        for token in &self.tokens {
            if token.table != self.what.table {
                return Err(refused(
                    ErrorCode::InvalidRequest,
                    format!("a session token of another table was named for a scan of {}", self.what.table_name),
                ));
            }
            // a standalone node commits no write in a group, so no token binds its scan
            if cluster.is_nil() || token.cluster.0 != cluster {
                return Err(refused(
                    ErrorCode::WrongCluster,
                    "a session token was taken in another cluster than the one this scan reads".to_owned(),
                ));
            }
        }
        Ok(())
    }

    /// Begin the scan: its rows with `next`, or a whole page of them with `next_page`
    ///
    /// # Errors
    ///
    /// A scan this client cannot ask, a client that sends no queries, a token taken in another
    /// cluster, a session token this scan cannot be held after, or a client of a cluster pinned to
    /// its endpoints, each by name before any page is sent.
    #[instrument(name = "ScanBuilder::start", skip_all, err(Debug))]
    pub async fn start(self) -> Result<Scan<'a, S, T>, Errors> {
        // a client presenting an ancestor's fingerprint asks no scan either
        self.client.refuse_queries()?;
        // whether it reads a cluster, from what the client's node pushed it (F153)
        let routes = self.client.scan_routes(ROUTES_WAIT).await;
        let cluster = routes.as_ref().map_or(Uuid::nil(), |routes| routes.cluster.0);
        // a token is held to the cluster it was taken in, which only now is known
        if self.resumed_cluster.is_some_and(|resumed| resumed != cluster) {
            return Err(Errors::ScanToken(TokenError::WrongCluster));
        }
        self.refuse_tokens(cluster)?;
        // a cluster's scan reads at one level throughout, its table's policy unless named, resolved
        // once here so a policy changed under it changes none of its pages (Q38)
        let level = match &routes {
            // a listing reads at `Quorum` unless asked otherwise, so it lists every object whose put was
            // acknowledged before it began and none whose delete was, whatever the table's policy (F159)
            Some(_) if self.what.kind == ScanTarget::Listing => Some(self.level.unwrap_or(ReadLevel::Quorum)),
            Some(routes) => Some(self.level.unwrap_or(if routes.strong_reads(self.what.table) {
                ReadLevel::Quorum
            } else {
                ReadLevel::One
            })),
            None => self.level,
        };
        let (identity, spec) = self.identity(cluster, level)?;
        let cursors: BTreeMap<u16, ScanCursor> = self
            .cursors
            .into_iter()
            .filter(|cursor| self.tablets.contains(cursor.tablet()))
            .map(|cursor| (cursor.tablet(), cursor))
            .collect();
        let (idle, cluster) = match routes {
            // a cluster's tablets dealt to their members' copies, each member's executors read by
            // streams of their own, so nothing is learned by asking; a client pinned to its endpoints
            // could only ask the nodes it was given, which hold some of the copies
            Some(routes) => {
                if self.client.router.is_none() {
                    return Err(Errors::Config(
                        "a client pinned to its endpoints cannot scan a cluster: a scan reads every \
                         member's copies, so its client has to route by topology"
                            .to_owned(),
                    ));
                }
                let state = ClusterState::new(
                    routes,
                    self.what.table,
                    level.unwrap_or(ReadLevel::One),
                    self.prefer,
                    self.id,
                    &self.tablets,
                    &self.floors,
                    self.tokens,
                    self.per_shard,
                    self.patience,
                );
                (Vec::new(), Some(state))
            }
            // one stream over every tablet, which learns the node's executors as its pages come back
            None if self.tablets.is_empty() => (Vec::new(), None),
            None => (
                vec![ScanStream {
                    tablets: self.tablets.clone(),
                    settled: false,
                    wait: Duration::ZERO,
                }],
                None,
            ),
        };
        Ok(Scan {
            client: self.client,
            id: self.id,
            // an aggregate's page bounds no rows and no answer, which it never hands out (F156)
            // but one by group bounds its groups' bytes, and always names the bound, which is what says it is
            // one (F191)
            bounds: if matches!(self.what.read, PageReader::Groups(..)) {
                let most = match self.answer_bytes {
                    0 => SCAN_DEFAULT_ANSWER_BYTES,
                    named => named,
                };
                (0, most, self.work)
            } else if self.what.terms.is_some() {
                (0, 0, self.work)
            } else {
                (self.rows, self.answer_bytes, self.work)
            },
            identity,
            latency: self.latency,
            // the scan's one buffer of it, which every page shares (O176)
            spec: Bytes::from(spec),
            terms: Arc::new(self.what.terms.clone().unwrap_or_default()),
            unplaced: TabletSet::new(),
            handed_cursors: cursors.clone(),
            cursors,
            flight: FuturesUnordered::new(),
            ready: VecDeque::new(),
            buffer: VecDeque::new(),
            uncounted: None,
            facts: None,
            map_seen: cluster.as_ref().map_or(0, ClusterState::version),
            cluster,
            pages_in_flight: self.pages_in_flight,
            partial: 0,
            handed: self.tablets,
            limit: self.what.limit,
            per_shard: self.per_shard,
            patience: self.patience,
            page_deadline: self.page_deadline,
            progressed: Instant::now(),
            stats: ScanStats {
                streams: idle.len() as u64,
                ..Default::default()
            },
            idle,
            done: false,
            read: self.what.read,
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
            // every floor a cluster's scan holds: a page not handed out yet only raised one to a
            // boundary some copy reached, which binds a resumed scan no lower than this one
            floors: self.checkpoint_floors(),
        }
        .encode()
    }

    /// The floors a checkpoint keeps: every group's the scan holds, at most a token's worth, the
    /// highest groups' kept when a scan has met more groups than a token holds
    fn checkpoint_floors(&self) -> Vec<ScanFloor> {
        let mut floors = self.cluster.as_ref().map(ClusterState::floors).unwrap_or_default();
        // a scan whose tablets moved under it again and again may hold more groups than a token can
        if floors.len() > TABLET_COUNT {
            floors.drain(..floors.len() - TABLET_COUNT);
        }
        floors
    }

    /// The scan's next page of rows, whole, with what the page was, or none once it has ended
    ///
    /// For a test or a tool that holds a scan to its contract: where the page was asked, the floors
    /// it carried, each group's boundary and where it began and ended in each tablet
    /// ([F153](../../../../docs/src/features/cluster-scan-driver.md)). Rows a call of `next` left of the
    /// page before are handed out first with that page's facts.
    pub async fn next_page_with_facts(&mut self) -> Option<Result<(Vec<T>, PageFacts), Errors>> {
        if !self.buffer.is_empty() {
            let rest = std::mem::take(&mut self.buffer).into();
            let facts = self.facts.clone();
            self.count();
            return facts.map(|facts| Ok((rest, facts)));
        }
        let page = self.take_page().await;
        let facts = self.facts.clone();
        // handed out whole at once
        self.count();
        match page? {
            Ok(rows) => facts.map(|facts| Ok((rows, facts))),
            Err(error) => Some(Err(error)),
        }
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

impl<'a, S: QuerySupport + Sync> Scan<'a, S, Partial> {
    /// Fold every page of an aggregate left into one total: the rows its scan kept, and each term
    /// ([F156](../../../../docs/src/features/shard-aggregates.md))
    ///
    /// Each page is folded once, as it is handed out, so a scan that took a checkpoint between its pages
    /// and is resumed from it folds only the pages after it: its caller adds the total it kept beside the
    /// checkpoint.
    ///
    /// # Errors
    ///
    /// Whatever ended the scan, by name, or partials that cannot be folded: an integer sum past 128 bits.
    pub async fn total(&mut self) -> Result<Partial, Errors> {
        let mut total = Partial::empty(&self.terms);
        while let Some(page) = self.next_page().await {
            for partial in page? {
                total
                    .fold(&partial)
                    .map_err(|error| Errors::Config(format!("an aggregate's partials did not fold: {error}")))?;
            }
        }
        Ok(total)
    }

    /// The terms every page of this aggregate asks, in the order they were asked
    #[must_use]
    pub fn terms(&self) -> &[AggregateTerm] {
        &self.terms
    }
}

impl<'a, S: QuerySupport + Sync> Scan<'a, S, Groups> {
    /// Fold every page of an aggregate by group left into one total, a group met on many pages one group
    /// ([F191](../../../../docs/src/features/grouped-aggregates.md))
    ///
    /// # Errors
    ///
    /// Whatever ended the scan, by name, or groups that cannot be folded: an integer sum past 128 bits.
    pub async fn total(&mut self) -> Result<Groups, Errors> {
        let mut total = self.no_groups()?;
        while let Some(page) = self.next_page().await {
            for groups in page? {
                total
                    .fold(groups)
                    .map_err(|error| Errors::Config(format!("an aggregate's groups did not fold: {error}")))?;
            }
        }
        Ok(total)
    }

    /// A total of no page yet, which a caller that folds the pages itself folds them into (F191)
    ///
    /// # Errors
    ///
    /// A scan whose own ask cannot be read, which none this client starts is.
    pub fn no_groups(&self) -> Result<Groups, Errors> {
        // what every page of the scan asks, at the front of its spec
        let ask = GroupAsk::read(&self.spec).map_err(|why| Errors::Protocol(ProtocolError::MalformedScan(why)))?;
        Ok(Groups::empty(&ask, &self.terms))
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
            if let Err(error) = self.launch() {
                self.end();
                return Some(Err(error));
            }
            // the scan's patience counts what it waits, from here, never what its caller took
            // between pages: pages asked before a caller's pause are settled only now (Resolved #384)
            if !waited {
                self.progressed = Instant::now();
                waited = true;
            }
            let asked = match self.cluster.as_ref() {
                // a cluster's scan waits for a page, or for a tablet's rest or a stream's wait to end,
                // or for a newer map, which may give a resting tablet a copy to ask
                Some(state) => {
                    if state.done() && self.flight.is_empty() {
                        self.done = true;
                        return None;
                    }
                    let wake = state.next_wake();
                    let watch = state.resting() || self.flight.is_empty();
                    // nothing in flight and nothing to wait for, with tablets unfinished, would never end
                    if self.flight.is_empty() && wake.is_none() {
                        self.end();
                        return Some(Err(Errors::Config(
                            "a scan of a cluster has tablets left that no stream of it can ask".to_owned(),
                        )));
                    }
                    let (client, seen) = (self.client, self.map_seen.max(state.version()));
                    tokio::select! {
                        Some(asked) = self.flight.next() => Some(asked),
                        () = sleep_until(wake) => None,
                        reached = map_after(client, seen, watch) => {
                            self.map_seen = reached;
                            None
                        }
                    }
                }
                // nothing in flight and nothing left to ask: every tablet is finished
                None => match self.flight.next().await {
                    Some(asked) => Some(asked),
                    None => {
                        self.done = true;
                        return None;
                    }
                },
            };
            // woken to ask again
            let Some(asked) = asked else {
                continue;
            };
            if let Err(error) = self.settle(asked) {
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
    }

    /// Hand a read page out: its rows within the scan's limit, the scan ended once that is met
    ///
    /// # Arguments
    ///
    /// * `page` - The page
    fn hand_out(&mut self, page: ReadyPage<T>) -> Vec<T> {
        let mut rows = page.rows;
        self.uncounted = Some((page.asked, page.answer));
        self.facts = Some(page.facts);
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
    ///
    /// # Errors
    ///
    /// A cluster's tablet past its patience with no copy that can be asked.
    fn launch(&mut self) -> Result<(), Errors> {
        // a cluster's scan asks by its own state
        if self.cluster.is_some() {
            return self.launch_cluster();
        }
        // the tablets pages refused as another executor's are a stream of their own
        if !self.unplaced.is_empty() {
            self.idle.push(ScanStream {
                tablets: std::mem::take(&mut self.unplaced),
                settled: false,
                wait: Duration::ZERO,
            });
            self.stats.streams += 1;
        }
        while self.flight.len() < self.pages_in_flight {
            let Some(stream) = self.idle.pop() else {
                break;
            };
            // a stream with nothing left to read is done
            if stream.tablets.is_empty() {
                continue;
            }
            let page = self.page_of(&stream);
            let (client, deadline) = (self.client, self.page_deadline);
            self.flight.push(Box::pin(async move {
                // a stream whose last page was shed or moved nothing waits before it asks again
                if !stream.wait.is_zero() {
                    tokio::time::sleep(stream.wait).await;
                }
                let at = Instant::now();
                let (outcome, overdue) = within(deadline, &page, ask(client, &page)).await;
                Asked {
                    origin: Origin::Stream(stream),
                    page,
                    at,
                    outcome,
                    overdue,
                }
            }));
        }
        Ok(())
    }

    /// Ask a page for every stream of a cluster's scan that has none in flight and may ask, on the
    /// node its copies are on, by the newest map the client holds
    ///
    /// # Errors
    ///
    /// A tablet past its patience with no copy that can be asked.
    fn launch_cluster(&mut self) -> Result<(), Errors> {
        let now = Instant::now();
        let room = self.pages_in_flight.saturating_sub(self.flight.len());
        let Some(state) = self.cluster.as_mut() else {
            return Ok(());
        };
        // a newer map deals the tablets that rested again at once
        if let Some(routes) = self.client.newer_routes(state.version()) {
            state.refresh(routes, now)?;
        }
        let asks = state.next_asks(room, now)?;
        self.stats.streams = state.streams();
        for ask in asks {
            let page = self.cluster_page(&ask);
            let (client, deadline) = (self.client, self.page_deadline);
            self.flight.push(Box::pin(async move {
                let at = Instant::now();
                let asking = ask_on(client, &page, Some(ask.node), CLUSTER_PAGE_DEADLINE + CLUSTER_PAGE_MARGIN);
                let (outcome, overdue) = within(deadline, &page, asking).await;
                Asked {
                    origin: Origin::Cluster(ask),
                    page,
                    at,
                    outcome,
                    overdue,
                }
            }));
        }
        Ok(())
    }

    /// What a page asks of its shard's time where its scan gives each page a deadline: half of it, a cluster's
    /// default at most
    fn page_time(&self) -> Option<Duration> {
        self.page_deadline
            .map(|deadline| (deadline / PAGE_DEADLINE_ASKED).clamp(Duration::from_millis(1), CLUSTER_PAGE_DEADLINE))
    }

    /// The page a cluster's stream asks: its tablets, where the scan stands in each read part way,
    /// the floors of their groups and whether it asks for them
    ///
    /// # Arguments
    ///
    /// * `ask` - What the scan's state asks
    fn cluster_page(&self, ask: &ClusterAsk) -> ScanPage {
        // every tablet's cursor, which a batch of at most a page's cursors always carries whole
        let cursors: Vec<ScanCursor> = self
            .cursors
            .values()
            .filter(|cursor| ask.tablets.contains(cursor.tablet()))
            .cloned()
            .collect();
        ScanPage {
            // a fresh id every ask, so an ask given up never meets the one after it
            page: Uuid::now_v7(),
            scan: self.id,
            target: self.identity.target,
            fingerprint: self.identity.fingerprint,
            layout: self.identity.layout,
            kind: self.identity.kind,
            level: self.identity.level,
            latency: self.latency,
            body: self.identity.body,
            // truncation cannot happen: the tablet bits are twelve
            #[allow(clippy::cast_possible_truncation)]
            tablet_bits: TABLET_BITS as u8,
            groups: ask.groups,
            rows: self.bounds.0,
            answer_bytes: self.bounds.1,
            work: self.bounds.2,
            // truncation cannot happen: the deadline is seconds
            #[allow(clippy::cast_possible_truncation)]
            deadline_ms: self.page_time().unwrap_or(CLUSTER_PAGE_DEADLINE).as_millis() as u32,
            tablets: ask.tablets.clone(),
            cursors,
            floors: ask.floors.clone(),
            terms: self.terms.as_ref().clone(),
            // the scan's own spec, shared, never copied (O176)
            spec: self.spec.clone(),
        }
    }

    /// The page a stream asks next: its tablets, and where the scan stands in each read part way
    ///
    /// # Arguments
    ///
    /// * `stream` - The stream
    fn page_of(&self, stream: &ScanStream) -> ScanPage {
        let mut tablets = stream.tablets.clone();
        let mut cursors: Vec<ScanCursor> = self
            .cursors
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
            latency: self.latency,
            body: self.identity.body,
            // truncation cannot happen: the tablet bits are twelve
            #[allow(clippy::cast_possible_truncation)]
            tablet_bits: TABLET_BITS as u8,
            groups: false,
            rows: self.bounds.0,
            answer_bytes: self.bounds.1,
            work: self.bounds.2,
            // none named is the node's own default; truncation cannot happen: it is seconds at most
            #[allow(clippy::cast_possible_truncation)]
            deadline_ms: self.page_time().map_or(0, |time| time.as_millis() as u32),
            tablets,
            cursors,
            floors: Vec::new(),
            terms: self.terms.as_ref().clone(),
            // the scan's own spec, shared, never copied (O176)
            spec: self.spec.clone(),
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
    /// cannot be right, a page given up at its deadline, or no page answered for the scan's patience.
    fn settle(&mut self, asked: Asked) -> Result<(), Errors> {
        let Asked { origin, page, at, outcome, overdue } = asked;
        // a page past the deadline its scan gives each is what the caller asked not to wait past, so it is not asked again
        if overdue {
            return outcome.map(drop);
        }
        match origin {
            Origin::Stream(stream) => self.settle_stream(stream, page, at, outcome),
            Origin::Cluster(ask) => self.settle_cluster(&ask, page, at, outcome),
        }
    }

    /// Read a page's body into its rows, every chunk of it validated or none of its rows handed on
    ///
    /// # Arguments
    ///
    /// * `page` - The page that was asked
    /// * `answer` - Its answer, already held to it
    /// * `body` - Its body
    ///
    /// # Errors
    ///
    /// A body that is not what its answer describes.
    fn read_rows(&self, page: &ScanPage, answer: &ScanAnswer, body: AlignedVec) -> Result<Vec<T>, Errors> {
        let expect = PageExpect {
            layout: answer.layout,
            body_len: answer.body_len,
            chunks: answer.chunks,
            partitions: answer.partitions_out,
            rows: answer.rows_out,
            reached: answer.reached,
            max_body: page_body_bound(page),
            cut: !answer.position.is_empty(),
            // every key it hands out in a tablet its page asked and its answer did not refuse, from its
            // cursor on (item 431)
            keys: PageKeys::of(page, answer),
        };
        // an aggregate's answer is read from its frame, held to the terms its page asked (F156)
        if let PageReader::Aggregate(read, kind_of) = self.read {
            return read(answer, &page.terms, kind_of);
        }
        // a grouped one's from its body, held to what its page asked (F191)
        if let PageReader::Groups(read, table) = self.read {
            return read(page, answer, &body, &table);
        }
        // an ordered page's body is held to the range it read: its bounds, past the position it carried (F167)
        if let PageReader::Ordered(read) = self.read {
            let spec = OrderedSpec::decode(&page.spec).map_err(|why| Errors::Protocol(ProtocolError::MalformedScan(why)))?;
            let position = page.cursors.first().map(|cursor| cursor.position.as_slice()).unwrap_or_default();
            return read(body, &expect, &spec.from(position), &spec.upper);
        }
        self.read.read(answer.body, body, &expect)
    }

    /// Count what a page read into the scan's figures
    ///
    /// # Arguments
    ///
    /// * `answer` - Its answer
    /// * `rows` - The rows it handed the scan
    /// * `bytes` - Its body's bytes
    /// * `longest` - The longest data frame its body came in
    fn count_page(&mut self, answer: &ScanAnswer, rows: usize, bytes: u64, longest: u32) {
        self.stats.pages += 1;
        // an aggregate's page hands out a partial, never a row (F156)
        if answer.body != ScanBody::Aggregate {
            self.stats.rows += rows as u64;
        }
        self.stats.bytes += bytes;
        self.stats.rows_read += u64::from(answer.rows_read);
        self.stats.cut += u64::from(!answer.position.is_empty());
        self.stats.longest_frame = self.stats.longest_frame.max(longest);
    }

    /// Take in what one ask of a cluster's page came to: the page read and queued to be handed out,
    /// dropped below a floor, or its tablets sent where its failure sends them
    ///
    /// # Arguments
    ///
    /// * `ask` - What the scan's state asked, and when, its floors held then
    /// * `page` - The page
    /// * `sent` - When it began to be sent
    /// * `outcome` - Its whole answer, or its failure
    ///
    /// # Errors
    ///
    /// What ends the scan: a refusal no later ask would be answered differently, an answer that
    /// cannot be right, a token of another lineage, a tablet no copy answered for the scan's
    /// patience, or no page moving it on for that long.
    fn settle_cluster(
        &mut self,
        ask: &ClusterAsk,
        page: ScanPage,
        sent: Instant,
        outcome: Result<Answered, Errors>,
    ) -> Result<(), Errors> {
        let now = Instant::now();
        let state = self.cluster.as_mut().expect("a cluster's page is settled by its scan's state");
        let Answered { answer, body, longest, at: answered } = match outcome {
            Ok(answered) => answered,
            // shed, unanswered, cut off part way or refused whole: nothing of it was handed on, so
            // its tablets are asked again where its failure sends them, under a fresh id
            Err(error) => {
                self.stats.asked_again += 1;
                self.stats.refused += ask.tablets.len() as u64;
                state.failed(ask, error, now)?;
                return self.patient(&page);
            }
        };
        // held to the page that asked it before anything of its body is read, by the bound its
        // reader held the body to before allocating it (item 388)
        answer
            .check_against(&page, page_body_bound(&page))
            .map_err(|why| Errors::Protocol(ProtocolError::MalformedScan(why)))?;
        // a group read below the floor the scan held when it asked drops the page whole (P21)
        if state.judge(ask, &page, &answer, now)? == Judged::Dropped {
            self.stats.dropped += 1;
            self.stats.asked_again += 1;
            return self.patient(&page);
        }
        // the groups its tablets were read in, before the tablets it finished are forgotten
        let groups: BTreeMap<u16, u64> = page
            .tablets
            .iter()
            .filter_map(|tablet| state.group_of(tablet).map(|group| (tablet, group)))
            .collect();
        // every chunk of the body validated, or none of its rows is handed on
        let bytes = body.len() as u64;
        let rows = self.read_rows(&page, &answer, body)?;
        // where the scan stands in this page's tablets after it
        let finished = answer.finished(&page);
        let cursor = answer.cursor();
        // a refusal moves the scan on no further: a tablet refused again and again is held to its
        // patience, never counted as progress (Resolved #409)
        let moved = !finished.is_empty()
            || cursor.as_ref() != cursor.as_ref().and_then(|at| self.cursors.get(&at.tablet()));
        for tablet in finished.iter() {
            self.cursors.remove(&tablet);
        }
        // asked when its floors were held, which an oracle reads its floor by (Resolved #411)
        let facts = facts_of(&page, &answer, (ask.asked, sent), answered, bytes, Some((ask.node, ask.slot)), ask.taken, |tablet| {
            groups.get(&tablet).copied()
        });
        if let Some(cursor) = cursor {
            self.cursors.insert(cursor.tablet(), cursor);
        }
        let state = self.cluster.as_mut().expect("a cluster's page is settled by its scan's state");
        state.take(ask, &answer, &finished, moved, now)?;
        self.stats.refused += answer.refusals.len() as u64;
        self.stats.hosted_elsewhere += answer
            .refusals
            .iter()
            .filter(|refusal| refusal.code == ErrorCode::HostedElsewhere)
            .count() as u64;
        self.count_page(&answer, rows.len(), bytes, longest);
        if moved {
            // a page that moved the scan on is progress
            self.progressed = now;
        } else {
            self.patient(&page)?;
        }
        self.ready.push_back(ReadyPage {
            asked: page,
            answer,
            rows,
            facts,
        });
        Ok(())
    }

    /// Hold the scan to its patience: no page moving it on for that long ends it
    ///
    /// # Arguments
    ///
    /// * `page` - The page that moved nothing
    ///
    /// # Errors
    ///
    /// The scan's patience spent, `Timeout` by name.
    fn patient(&self, page: &ScanPage) -> Result<(), Errors> {
        if self.progressed.elapsed() < self.patience {
            return Ok(());
        }
        Err(Errors::Server {
            query_id: Some(page.page),
            index: None,
            code: ErrorCode::Timeout,
            msg: format!("no page of this scan moved it on for {:?}", self.patience),
        })
    }

    /// Take in what one ask of a standalone node's stream came to: its page read and queued to be
    /// handed out, its stream moved on, or its stream set to ask again
    ///
    /// # Arguments
    ///
    /// * `stream` - The stream that asked it
    /// * `page` - The page
    /// * `at` - When it was asked
    /// * `outcome` - Its whole answer, or its failure
    ///
    /// # Errors
    ///
    /// What ends the scan: a refusal no later ask would be answered differently, an answer that
    /// cannot be right, or no page answered for the scan's patience.
    fn settle_stream(
        &mut self,
        mut stream: ScanStream,
        page: ScanPage,
        at: Instant,
        outcome: Result<Answered, Errors>,
    ) -> Result<(), Errors> {
        let Answered { answer, body, longest, at: answered } = match outcome {
            Ok(answered) => answered,
            // shed, unanswered or cut off part way: asked again from where the page began, under
            // a fresh id, since none of its rows were handed on
            Err(error) if retriable(&error) && self.progressed.elapsed() < self.patience => {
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
        let bytes = body.len() as u64;
        let rows = self.read_rows(&page, &answer, body)?;
        // where the scan stands in this stream's tablets after the page
        let finished = answer.finished(&page);
        let cursor = answer.cursor();
        let moved = !finished.is_empty()
            || elsewhere > 0
            || cursor.as_ref() != cursor.as_ref().and_then(|at| self.cursors.get(&at.tablet()));
        let facts = facts_of(&page, &answer, (at, at), answered, bytes, None, 0, |_| None);
        for tablet in finished.iter() {
            stream.tablets.remove(tablet);
            self.cursors.remove(&tablet);
        }
        if let Some(cursor) = cursor {
            self.cursors.insert(cursor.tablet(), cursor);
        }
        self.stats.hosted_elsewhere += elsewhere;
        self.count_page(&answer, rows.len(), bytes, longest);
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
        if elsewhere == 0 && !stream.settled {
            stream.settled = true;
            let shares = share(stream, self.per_shard);
            // the stream itself is one of its shares
            self.stats.streams += shares.len() as u64 - 1;
            self.idle.extend(shares);
        } else {
            self.idle.push(stream);
        }
        self.ready.push_back(ReadyPage {
            asked: page,
            answer,
            rows,
            facts,
        });
        Ok(())
    }
}

/// What a page was: where it was asked, its floors and groups, and where it began and ended in each
/// tablet it read
///
/// # Arguments
///
/// * `page` - The page that was asked
/// * `answer` - Its answer
/// * `asked` - When it was asked, and when it began to be sent
/// * `answered` - When its whole answer was in
/// * `bytes` - The bytes its body held
/// * `place` - The node and slot it was asked of, on a cluster
/// * `taken` - How many of its tablets its stream took from another member's lane
/// * `group_of` - The group each tablet was read in, as the scan knows it
#[allow(clippy::too_many_arguments)]
fn facts_of(
    page: &ScanPage,
    answer: &ScanAnswer,
    (asked, sent): (Instant, Instant),
    answered: Instant,
    bytes: u64,
    place: Option<(NodeId, u16)>,
    taken: usize,
    group_of: impl Fn(u16) -> Option<u64>,
) -> PageFacts {
    let mut tablets = Vec::new();
    // a tablet is read when it is the one the page stopped in or one below it, refused or not
    if let Some(reached) = answer.reached {
        // truncation cannot happen: a tablet is below the count
        #[allow(clippy::cast_possible_truncation)]
        let stopped = tablet_of(reached) as u16;
        let next = answer.cursor().map(|cursor| cursor.key);
        for tablet in page.tablets.iter() {
            if tablet > stopped {
                break;
            }
            if answer.refused(tablet) {
                continue;
            }
            tablets.push(TabletFacts {
                tablet,
                group: group_of(tablet),
                after: page.cursor_of(tablet).map(|cursor| cursor.key),
                next: if tablet == stopped { next } else { None },
            });
        }
    }
    PageFacts {
        node: place.map(|(node, _)| node),
        slot: place.map(|(_, slot)| slot),
        asked,
        sent,
        answered,
        bytes,
        floors: page.floors.clone(),
        groups: answer.groups.clone(),
        tablets,
        taken,
    }
}

/// Sleep until a time, or for ever when there is none
///
/// # Arguments
///
/// * `at` - When to wake
async fn sleep_until(at: Option<Instant>) {
    match at {
        Some(at) => tokio::time::sleep_until(at.into()).await,
        None => std::future::pending().await,
    }
}

/// Wait for a topology newer than a version and say which it reached, or wait for ever when the
/// scan waits for none or its client was dropped
///
/// # Arguments
///
/// * `client` - The client
/// * `since` - The newest version the scan has been woken by
/// * `watch` - Whether the scan waits for a newer map at all
async fn map_after<S: QuerySupport>(client: &Shoal<S>, since: u64, watch: bool) -> u64 {
    if watch {
        if let Ok(reached) = client.topology_changed(since).await {
            return reached;
        }
    }
    std::future::pending().await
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

/// Ask one page once and wait for its whole answer
///
/// # Arguments
///
/// * `client` - The client
/// * `page` - The page
///
/// # Errors
///
/// A page that could not be sent, was refused whole, or was not answered within its wait, which
/// is cancelled on the connection that owes it.
async fn ask<S: QuerySupport>(client: &Shoal<S>, page: &ScanPage) -> Result<Answered, Errors> {
    ask_on(client, page, None, PAGE_WAIT).await
}

/// Wait for a page's answer no longer than its scan gives a page, saying whether that ran out
///
/// A page given up is dropped here, which cancels it on the connection that owes it.
///
/// # Arguments
///
/// * `deadline` - How long the page has, or none for as long as its own waits allow
/// * `page` - The page
/// * `asking` - The ask of it
async fn within(
    deadline: Option<Duration>,
    page: &ScanPage,
    asking: impl Future<Output = Result<Answered, Errors>>,
) -> (Result<Answered, Errors>, bool) {
    let Some(deadline) = deadline else {
        return (asking.await, false);
    };
    match tokio::time::timeout(deadline, asking).await {
        Ok(outcome) => (outcome, false),
        Err(_) => {
            let refused = Errors::Server {
                query_id: Some(page.page),
                index: None,
                code: ErrorCode::Timeout,
                msg: format!("a page of this scan was not answered within its deadline of {deadline:?}, and was cancelled"),
            };
            (Err(refused), true)
        }
    }
}

/// Ask one page once of a node, or of the client's endpoints, and wait for its whole answer
///
/// A cluster's page goes to the node holding the copies it reads, on that node's own connections
/// set apart for scans; a node no connection can be had to is refused `Unavailable`, so its
/// tablets are asked of another copy ([F153](../../../../docs/src/features/cluster-scan-driver.md)).
///
/// # Arguments
///
/// * `client` - The client
/// * `page` - The page
/// * `node` - The node to ask, or none for the client's endpoints
/// * `wait` - How long the page waits for a place, for its frame's write and for its answer, each
///
/// # Errors
///
/// A page that could not be sent, was refused whole, or was not answered within its wait, which
/// is cancelled on the connection that owes it.
async fn ask_on<S: QuerySupport>(
    client: &Shoal<S>,
    page: &ScanPage,
    node: Option<NodeId>,
    wait: Duration,
) -> Result<Answered, Errors> {
    // the level the page is answered at, which its connections are kept by, read before a connection to a
    // node before levels leaves it unsaid (F177)
    let level = page.latency_level();
    // the connections the page goes on: the endpoints', or the node's own
    let front = match (node, client.router.as_ref()) {
        (Some(node), Some(router)) => match router.pools(node).await {
            Some(routing::NodePools::Own { pool, scans, .. }) => {
                let (scan, places) = scans.for_level(level);
                AskFront::with(client, scan.unwrap_or(&pool).clone(), scan.is_some(), places)
            }
            Some(routing::NodePools::Endpoints) => AskFront::of(client, level),
            None => {
                return Err(Errors::Server {
                    query_id: Some(page.page),
                    index: None,
                    code: ErrorCode::Unavailable,
                    msg: format!("no connection to node {node} could be had for a scan's page"),
                })
            }
        },
        _ => AskFront::of(client, level),
    };
    // the page placed and written on a task of its own, which ends whoever polls this ask: a scan
    // whose caller paused holds no other scan's search behind it, and a page it placed is written,
    // so its answer comes and its reader gives its place back (items 386, 394)
    let written = tokio::spawn(front.write(page.clone(), wait));
    // a dropped ask stops its front: its lock, its connections, and its place or page given back
    let abort = AbortOnDrop(written.abort_handle());
    let Written { id, tx, rx, held, guard } = match written.await {
        Ok(written) => written?,
        Err(ended) => return Err(Errors::ConnectionPool(format!("a scan page's front ended: {ended}"))),
    };
    drop(abort);
    // the place is given back however this ask ends, as the reader delivering its answer does; the
    // cancel goes first, declared after it (item 386)
    let _held = held;
    let mut guard = guard;
    // what an ask given up at its wait is refused as: nothing of it was handed on
    let stalled = |during: &str| Errors::Server {
        query_id: Some(id),
        index: None,
        code: ErrorCode::Timeout,
        msg: format!("a scan's page made no progress for {wait:?} {during}"),
    };
    // its answer, the receive kept since it is raced with the wait
    let mut answer = KeptReceiver::new(rx.clone());
    let Ok(received) = tokio::time::timeout(wait, answer.next()).await else {
        return Err(stalled("waiting for its answer"));
    };
    let outcome = match received.map_err(receive_failed)? {
        ClientMsg::Scan(answer, body, longest, at) => Ok(Answered { answer: *answer, body, longest, at }),
        ClientMsg::ServerError(code, msg, _) => Err(Errors::Server {
            query_id: Some(id),
            index: None,
            code,
            msg,
        }),
        // an answer of another kind cannot be right, and its body was never assembled (item 388)
        ClientMsg::Response(..) | ClientMsg::Admin(_) | ClientMsg::Object(..) | ClientMsg::End(_) => Err(
            Errors::Protocol(ProtocolError::MalformedScan(
                "a scan's page was answered with another kind of answer",
            )),
        ),
    };
    // answered: nothing is owed, and its channel pair goes back to the queue
    guard.armed = false;
    client.channel_map.pin().remove(&id);
    let _ = client.channel_queue_tx.send((tx, rx)).await;
    outcome
}

#[cfg(test)]
mod level_tests {
    //! What a scan's page and an object's operation say of their latency level down a connection (F173)

    use super::{leveled, leveled_statement};
    use shoal_proto::shared::levels::LatencyLevel;

    /// A page or an operation names its level only down a connection whose node said it reads levels, and goes at
    /// its kind's default down any other, since a node built before levels refuses a flag on their heads
    #[test]
    fn a_level_is_named_only_to_a_node_that_reads_levels() {
        for level in LatencyLevel::ALL {
            assert_eq!(leveled(Some(level), true), Some(level));
            assert_eq!(leveled(Some(level), false), None, "{level} named to a node that never said it reads levels");
        }
        assert_eq!(leveled(None, true), None);
        assert_eq!(leveled(None, false), None);
    }

    /// A statement's `AT <level>` is split off before it is parsed, and a refusal of the rest points into the whole
    /// statement, past the prefix
    #[test]
    fn a_statements_level_is_split_off_and_its_refusals_point_past_it() {
        // the level, and the statement after it as the parser was handed it
        let (level, rest) = leveled_statement("AT bulk LIST Posters", |rest| Ok(rest.trim().to_owned())).unwrap();
        assert_eq!(level, Some(LatencyLevel::Bulk));
        assert_eq!(rest, "LIST Posters");
        // no level, and the whole statement
        let (level, rest) = leveled_statement("LIST Posters", |rest| Ok(rest.to_owned())).unwrap();
        assert_eq!((level, rest.as_str()), (None, "LIST Posters"));
        // a refusal at the statement's first byte lands just past the prefix
        let query = "AT CRITICAL SCAN Nope";
        let error = leveled_statement::<()>(query, |rest| {
            Err(shoal_proto::client::ShqlParseError::new("no such table", 0, rest.len(), rest))
        })
        .unwrap_err();
        assert_eq!(error.input, query);
        assert_eq!((error.start, error.end), ("AT CRITICAL".len(), query.len()));
        // and an AT naming no level is refused before anything is parsed
        assert!(leveled_statement("AT once SCAN Movie", |_| -> Result<(), _> { panic!("parsed past a bad level") }).is_err());
    }
}
