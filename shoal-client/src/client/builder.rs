//! How a client is described before it is built
//!
//! Everything a caller can say about a client that is not a query. Before this, each of those
//! things arrived as another constructor: [`Shoal::new`] took an address,
//! [`Shoal::with_credentials`] took an address and credentials, and
//! [`Shoal::with_options`] took an address and a [`ClientOptions`] holding the two things that
//! had accumulated by then. `addr × credentials × tls` is already three combinations, and
//! deadlines, pool sizing and a health check are three more axes that would multiply it again.
//!
//! [`ClientOptions`] is kept and still works. It is what this absorbs rather than replaces: a
//! caller holding one hands it to [`ShoalBuilder::options`] and adds whatever else it wants.
//!
//! [`Shoal::new`]: super::Shoal::new
//! [`Shoal::with_credentials`]: super::Shoal::with_credentials
//! [`Shoal::with_options`]: super::Shoal::with_options

use std::collections::HashSet;
use std::marker::PhantomData;
use std::net::SocketAddr;
use std::time::Duration;

use rkyv::rancor::Strategy;
use rkyv::Archive;
use shoal_proto::shared::auth::Credentials;
use shoal_proto::shared::sockets::{is_congestion_name, CONGESTION_NAME_MAX};
use shoal_proto::shared::tls::TlsClientOptions;
use shoal_proto::shared::traits::QuerySupport;
use tracing::{event, Level};

use super::{ClientOptions, Errors, Parts, Routing, SendOptions, Shoal};

/// How the pool of connections underneath a client is sized and aged
///
/// These are `bb8`'s own settings and are named after them, so that a reader who knows the pool
/// crate does not have to learn a second vocabulary for the same five numbers. The defaults are
/// exactly the literals every client was built with before this was configurable, which is what
/// makes adding a builder a change no existing caller can observe.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PoolConfig {
    /// How many connections to keep open when nothing is being sent
    ///
    /// Each of these shakes hands when the client is built, and — against a server that asks for
    /// it — authenticates. A cold client therefore pays this many handshakes concurrently.
    pub min_idle: u32,
    /// The most connections this client will open at once
    pub max_size: u32,
    /// How long a caller waits for a connection before giving up
    ///
    /// This bounds `bb8`'s retry loop and its checkout, and **not** the handshake inside one
    /// connection — that is [`Deadlines::handshake`]. A permanent refusal such as a schema
    /// mismatch is retried until this elapses, which is why such an error takes seconds to
    /// arrive rather than milliseconds.
    ///
    /// For the pool to each node a query is routed to ([`ShoalBuilder::node_pool`]) it also
    /// bounds the lookup of the address the node advertises, which a node's first send waits on
    /// ([item 416](../../../../docs/src/appendix/resolved/member-lookups-retried.md)).
    pub connection_timeout: Duration,
    /// How long an unused connection is kept before it is closed
    pub idle_timeout: Option<Duration>,
    /// How long any connection is kept, used or not
    pub max_lifetime: Option<Duration>,
}

impl Default for PoolConfig {
    /// The pool every client had before it could be configured
    fn default() -> Self {
        PoolConfig {
            min_idle: 10,
            max_size: 50,
            connection_timeout: Duration::from_secs(5),
            idle_timeout: Some(Duration::from_secs(300)),
            max_lifetime: Some(Duration::from_secs(1800)),
        }
    }
}

impl PoolConfig {
    /// The pool a client keeps to each node it routes a query to
    ///
    /// Smaller than the endpoint pool, since a client keeps one to every member it sends to and
    /// a cluster of three is three of them; two kept idle so a routed query seldom waits on a
    /// handshake, and a short checkout so a node that cannot be reached has its runs sent
    /// through the endpoints within a second rather than five
    /// ([F74](../../../../docs/src/features/client-routing.md)).
    #[must_use]
    pub fn per_node() -> Self {
        PoolConfig {
            min_idle: 2,
            max_size: 32,
            connection_timeout: Duration::from_secs(1),
            idle_timeout: Some(Duration::from_secs(300)),
            max_lifetime: Some(Duration::from_secs(1800)),
        }
    }

    /// Check that this pool describes something that can be built
    ///
    /// A minimum above a maximum is a pool `bb8` would never satisfy, and it is worth refusing
    /// here rather than letting a client come up that can never reach its own floor.
    fn validate(&self) -> Result<(), Errors> {
        // a pool that can never reach its own floor is a pool nobody asked for
        if self.min_idle > self.max_size {
            return Err(Errors::Config(format!(
                "a pool cannot keep {} connections idle when it may only open {}",
                self.min_idle, self.max_size
            )));
        }
        // a pool with no connections cannot answer anything
        if self.max_size == 0 {
            return Err(Errors::Config(
                "a pool that may open no connections cannot send a query".to_owned(),
            ));
        }
        Ok(())
    }
}

/// How long each part of a client's work is given before it is given up on
///
/// ~~This holds one deadline today~~ It holds a connection's handshake and an object attempt's
/// progress (item 308), and is a struct rather than an argument because it is the seam the rest
/// of them land on — a read idle deadline belongs here, and changes what a caller must
/// handle rather than only what it may configure. A per bundle deadline is not here: it travels
/// on the wire with the bundle, as [`SendOptions::deadline`], since the server is what enforces it
/// ([F41](../../../../docs/src/features/read-consistency.md)).
///
/// Note this deliberately does **not** hold the pool's `connection_timeout`. That is a `bb8`
/// setting bounding a checkout, it lives on [`PoolConfig`] beside the other four, and calling
/// both of them "connect" is how a reader ends up believing one bounds the other.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Deadlines {
    /// How long a server has to finish its half of opening a connection
    ///
    /// This covers **all three** handshakes a connection can have: the TLS one, the Shoal one,
    /// and the authentication exchange. A peer that stalls between any two of them holds exactly
    /// as much of this client as one that stalls before all three.
    ///
    /// `bb8`'s [`PoolConfig::connection_timeout`] bounds its retry loop and its checkout, not the
    /// connect itself, so without this a server that accepts a connection and then says nothing
    /// would park a client being built forever.
    pub handshake: Duration,
    /// How long an object operation's attempt may go without progress before it is given up
    ///
    /// Progress is a frame of the operation written, or its answer once its last frame is. An
    /// attempt past it is given up, `OutcomeUnknown` for a write and `Timeout` for a read, both
    /// tried again under the operation's identity while its retry budget lasts, and the
    /// connection it was on is discarded. Six of a server's default query deadlines, past the
    /// longest a server's queries for one operation take; before it an attempt waited with no
    /// bound ([Resolved #308](../../../../docs/src/appendix/resolved/an-object-attempt-gives-up.md)).
    pub object_attempt: Duration,
}

impl Default for Deadlines {
    /// The deadlines every client had before they could be configured
    fn default() -> Self {
        Deadlines {
            // generous compared to a handshake that is one 24 byte write and one 24 byte read,
            // and deliberately so - this is here to bound a stalled peer, not to police a slow one
            handshake: Duration::from_secs(10),
            // a frame written or an answer within a minute, six of a server's query deadlines
            object_attempt: Duration::from_secs(60),
        }
    }
}

/// How a client's connections carry what is longer than one frame
///
/// A bundle longer than the server's frame bound is sent as an opener and data frames, and an
/// answer longer than one of the server's data frames arrives as one; this is what this client
/// says it takes and how it cuts what it sends
/// ([F73](../../../../docs/src/features/bodies-across-frames.md)). A server built before streams
/// grants none of it, and is sent and answers exactly what it always was.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct StreamConfig {
    /// The largest frame this client accepts
    ///
    /// Told to the server at the hello. Before F73 every client offered exactly
    /// `DEFAULT_MAX_FRAME_BYTES` whatever it could take.
    pub max_frame_bytes: u32,
    /// The longest answer this client assembles from a stream, a power of two
    ///
    /// An answer longer than this is refused by the server with `ResponseTooLarge` naming both
    /// sizes, as one past the frame bound was before streams.
    pub max_body_bytes: u64,
    /// The payload bytes of each data frame of a bundle this client streams
    pub request_frame_bytes: u32,
    /// Connections set apart for long streams: a bundle past the server's frame, and a send
    /// marked [`SendOptions::bulk`]
    ///
    /// X11 found a small request's p99 on a connection carrying a stream at 1 MiB frames 2.7 to
    /// 32 times its p99 on a connection of its own, and `TCP_NOTSENT_LOWAT` did not close it, so
    /// long streams travel apart ([X11](../../../../docs/src/object-storage/streamed-bodies.md)).
    /// These are opened when first needed, and zero sends everything on the shared pool.
    pub dedicated_connections: u32,
    /// The most connections a node's scans' pages go on, apart from every other connection
    ///
    /// A node serves at most `SCAN_PAGES_A_CONNECTION` (eight) pages of scans a connection and
    /// sheds the rest, so a client holds each connection to that and opens another for a scan that
    /// wants more, up to this many, then waits for a page to end
    /// ([item 386](../../../../docs/src/appendix/resolved/scan-pages-held-to-the-bound.md)). These
    /// are opened when first needed. Eight hold the 64 pages a scan has in flight at most; zero
    /// sends a scan's pages on the shared pool, eight a connection all the same.
    ///
    /// Each latency level's pages have up to this many of their own, a Bulk page's apart from a
    /// Standard or Critical page's, since a node paces a connection carrying a Bulk scan's answer to
    /// its share of the link ([F177](../../../../docs/src/features/latency-levels-at-a-link.md)).
    pub scan_connections: u32,
    /// The most connections to each node a Critical bundle goes on, apart from every other connection
    ///
    /// Each opens saying it is for Critical bundles alone, and a node reads and writes it in its shard's Critical
    /// task queue for a principal holding `critical` somewhere, so a Critical bundle's way in waits behind no other
    /// connection's frames, nor its answer's way out
    /// ([F174](../../../../docs/src/features/latency-levels-in-the-shard.md)). A node ends one at its next frame once
    /// that principal holds `critical` nowhere, and the pool opens an ordinary one in its place
    /// ([item 538](../../../../docs/src/appendix/resolved/critical-judged-by-table.md)). These are opened when first
    /// needed; zero sends a Critical bundle on the shared pool, read in the queue every other connection is.
    pub critical_connections: u32,
}

impl Default for StreamConfig {
    /// The frame bound every client offered before, a gibibyte of answer, X11's frame, and room
    /// for a scan's whole flight of pages
    fn default() -> Self {
        StreamConfig {
            max_frame_bytes: shoal_proto::shared::protocol::DEFAULT_MAX_FRAME_BYTES,
            max_body_bytes: 1 << 30,
            request_frame_bytes: 1 << 20,
            dedicated_connections: 2,
            scan_connections: 8,
            critical_connections: 2,
        }
    }
}

impl StreamConfig {
    /// Check that this describes streams a server can be told about
    ///
    /// # Errors
    ///
    /// A frame bound too small to carry a hello, a body bound that is not a power of two, or a
    /// data frame smaller than a page.
    pub fn validate(&self) -> Result<(), Errors> {
        use shoal_proto::shared::protocol::stream;
        // a frame that cannot hold a page of payload cannot carry anything worth sending
        if self.max_frame_bytes < stream::MIN_STREAM_FRAME_BYTES {
            return Err(Errors::Config(format!(
                "a client that accepts frames of {} bytes cannot be sent a page",
                self.max_frame_bytes
            )));
        }
        // the hello carries the body bound as a power of two
        if !self.max_body_bytes.is_power_of_two() {
            return Err(Errors::Config(format!(
                "the longest answer a client assembles is a power of two, not {}",
                self.max_body_bytes
            )));
        }
        // a data frame is never smaller than a page
        if self.request_frame_bytes < stream::MIN_STREAM_FRAME_BYTES {
            return Err(Errors::Config(format!(
                "a data frame of {} bytes is smaller than the {} a stream's frame may be",
                self.request_frame_bytes,
                stream::MIN_STREAM_FRAME_BYTES
            )));
        }
        Ok(())
    }
}

/// Resolve a list of endpoints, in the order they were given
///
/// A name is expanded to **every** address it resolves to rather than to the first one, which is
/// the difference between a client that has a second server to try and one that does not. Before
/// this, a client resolved one name and took `lookup_host`'s first answer, so a name with three A
/// records behind it produced a client that only ever knew one of them.
///
/// Duplicates are dropped while order is kept, since two names resolving to one address should not
/// make that address twice as likely to be picked.
///
/// This is a free function rather than a method so that what it does can be tested without
/// standing up a schema to parameterise a builder with.
///
/// # Arguments
///
/// * `endpoints` - The addresses or names to resolve
async fn resolve_endpoints(endpoints: &[String]) -> Result<Vec<SocketAddr>, Errors> {
    // a client with nowhere to go is a caller's mistake, and is worth saying so before a
    // resolver is asked about it
    if endpoints.is_empty() {
        return Err(Errors::Config(
            "a client needs at least one endpoint to connect to".to_owned(),
        ));
    }
    // collect every address every endpoint resolves to, in the order they were given
    let mut resolved = Vec::with_capacity(endpoints.len());
    let mut seen = HashSet::with_capacity(endpoints.len());
    for endpoint in endpoints {
        // ask the resolver what this endpoint is
        let addrs = tokio::net::lookup_host(endpoint).await.map_err(|error| {
            Errors::DnsResolution(format!("failed to resolve {endpoint}: {error}"))
        })?;
        // keep every answer this endpoint gave that we have not already got
        for addr in addrs {
            if seen.insert(addr) {
                resolved.push(addr);
            }
        }
    }
    // an endpoint that resolved to nothing leaves us with nowhere to go
    if resolved.is_empty() {
        return Err(Errors::DnsResolution(format!(
            "none of {} endpoints resolved to an address",
            endpoints.len()
        )));
    }
    Ok(resolved)
}

/// Everything a client can be told before it opens a socket
///
/// # Examples
///
/// ```no_run
/// # async fn example<S: shoal_proto::shared::traits::QuerySupport>() -> Result<(), shoal_client::client::Errors>
/// # where for<'a> <<S as shoal_proto::shared::traits::QuerySupport>::ResponseKinds as rkyv::Archive>::Archived:
/// #     rkyv::bytecheck::CheckBytes<rkyv::rancor::Strategy<rkyv::validation::Validator<
/// #         rkyv::validation::archive::ArchiveValidator<'a>,
/// #         rkyv::validation::shared::SharedValidator>, rkyv::rancor::Error>> {
/// use shoal_client::client::{PoolConfig, Shoal};
/// use shoal_proto::shared::auth::Credentials;
///
/// let client = Shoal::<S>::builder()
///     .endpoints(["10.0.0.1:12000", "10.0.0.2:12000"])
///     .pool(PoolConfig {
///         max_size: 200,
///         ..PoolConfig::default()
///     })
///     .credentials(Credentials::scram("reader", "hunter2"))
///     .build()
///     .await?;
/// # Ok(())
/// # }
/// ```
pub struct ShoalBuilder<S: QuerySupport> {
    /// The servers to try, as written, before any of them have been resolved
    ///
    /// These are kept as text until [`ShoalBuilder::build`] so that a name is resolved once the
    /// client is actually being made, rather than at whatever moment the caller happened to name
    /// it.
    endpoints: Vec<String>,
    /// How to size and age the pool underneath this client
    pool: PoolConfig,
    /// How long each part of this client's work is given
    deadlines: Deadlines,
    /// What this client proves itself with and encrypts with
    options: ClientOptions,
    /// What every send says about its reads unless told otherwise
    read_options: SendOptions,
    /// How this client's connections carry what is longer than one frame
    streams: StreamConfig,
    /// Where this client sends its queries
    routing: Routing,
    /// How the pool to each node a query is routed to is sized and aged
    node_pool: PoolConfig,
    /// Whether a result stream that ends before its answers are all in cancels them
    cancel_abandoned: bool,
    /// The fingerprint of an ancestor schema to present instead of this one's, if any
    presented: Option<u64>,
    /// The congestion control a connection runs under once it carries an object operation, if one
    /// is named ([F112](../../../../docs/src/features/object-congestion.md))
    object_congestion: Option<String>,
    /// The database kind this client will query
    phantom: PhantomData<S>,
}

impl<S: QuerySupport> Default for ShoalBuilder<S> {
    /// A builder with no endpoint and every default
    fn default() -> Self {
        ShoalBuilder {
            endpoints: Vec::new(),
            pool: PoolConfig::default(),
            deadlines: Deadlines::default(),
            options: ClientOptions::new(),
            read_options: SendOptions::default(),
            streams: StreamConfig::default(),
            routing: Routing::default(),
            node_pool: PoolConfig::per_node(),
            cancel_abandoned: true,
            presented: None,
            object_congestion: None,
            phantom: PhantomData,
        }
    }
}

impl<S: QuerySupport> ShoalBuilder<S> {
    /// Start describing a client
    pub fn new() -> Self {
        ShoalBuilder::default()
    }

    /// Add one server to try
    ///
    /// # Arguments
    ///
    /// * `endpoint` - The address or name of a server to try
    #[must_use]
    pub fn endpoint<E: ToString>(mut self, endpoint: E) -> Self {
        // keep this as written until the client is built
        self.endpoints.push(endpoint.to_string());
        self
    }

    /// Add several servers to try
    ///
    /// These are tried in the order they are given, one connection at a time, so the first is the
    /// one a healthy client will mostly be talking to.
    ///
    /// # Arguments
    ///
    /// * `endpoints` - The addresses or names of the servers to try
    #[must_use]
    pub fn endpoints<E: ToString, I: IntoIterator<Item = E>>(mut self, endpoints: I) -> Self {
        // keep these as written until the client is built
        self.endpoints
            .extend(endpoints.into_iter().map(|endpoint| endpoint.to_string()));
        self
    }

    /// Set how the pool underneath this client is sized and aged
    ///
    /// # Arguments
    ///
    /// * `pool` - How to size and age the pool
    #[must_use]
    pub fn pool(mut self, pool: PoolConfig) -> Self {
        self.pool = pool;
        self
    }

    /// Set how long each part of this client's work is given
    ///
    /// # Arguments
    ///
    /// * `deadlines` - How long to give each part of this client's work
    #[must_use]
    pub fn deadlines(mut self, deadlines: Deadlines) -> Self {
        self.deadlines = deadlines;
        self
    }

    /// Say how every send's reads are served unless the send says otherwise
    ///
    /// A read level, a deadline shorter than the server's, and tokens earlier writes handed
    /// back; [`Shoal::send_with`] overrides this for one bundle
    /// ([F41](../../../../docs/src/features/read-consistency.md)).
    ///
    /// # Arguments
    ///
    /// * `read_options` - What every send says about its reads
    #[must_use]
    pub fn read_options(mut self, read_options: SendOptions) -> Self {
        self.read_options = read_options;
        self
    }

    /// Say how this client's connections carry what is longer than one frame
    ///
    /// # Arguments
    ///
    /// * `streams` - The frame and body bounds this client takes, and how it cuts what it sends
    #[must_use]
    pub fn streams(mut self, streams: StreamConfig) -> Self {
        self.streams = streams;
        self
    }

    /// Say where this client sends its queries
    ///
    /// [`Routing::Topology`], the default, sends each query to the node that serves it by the
    /// topology the cluster pushes; [`Routing::Endpoints`] sends every bundle through the
    /// endpoints this client was given, as every client did before
    /// [F74](../../../../docs/src/features/client-routing.md).
    ///
    /// # Arguments
    ///
    /// * `routing` - Where this client sends its queries
    #[must_use]
    pub fn routing(mut self, routing: Routing) -> Self {
        self.routing = routing;
        self
    }

    /// Say whether a result stream that ends before its answers are all in cancels them
    ///
    /// On by default: a stream dropped, timed out at its deadline or ended by an error sends a
    /// `Cancel` for its bundle on every connection still owing it answers, to a server that
    /// granted cancels, which stops writing them and runs none of its queries it has not run
    /// yet. Off, a stream abandoned is only forgotten, as every stream was before
    /// [F75](../../../../docs/src/features/client-cancel.md); the switch is what lets one build
    /// measure what a cancel saves.
    ///
    /// # Arguments
    ///
    /// * `cancel_abandoned` - Whether to cancel what an abandoned stream is still owed
    #[must_use]
    pub fn cancel_abandoned(mut self, cancel_abandoned: bool) -> Self {
        self.cancel_abandoned = cancel_abandoned;
        self
    }

    /// Name the congestion control a connection runs under once it carries an object operation
    ///
    /// ~~BBR unless named~~ The host's unless named since
    /// [F113](../../../../docs/src/features/slow-start-after-idle.md). An object's bytes come in
    /// bursts with idles between them, and under cubic a connection idle past its retransmission
    /// timeout starts its next burst from a window of ten segments again; BBR keeps the window it
    /// measured, but across hosts it resent many times the segments cubic did where gets met at one
    /// link ([F112](../../../../docs/src/features/object-congestion.md)). A process not running as root
    /// may take only what its host loaded and allows (`net.ipv4.tcp_allowed_congestion_control`),
    /// and a host that refuses it leaves every connection the host's, which the client says once.
    /// `None` leaves every connection the host's; a connection that carries no object is never
    /// changed.
    ///
    /// # Arguments
    ///
    /// * `name` - The congestion control, or `None` for the host's
    #[must_use]
    pub fn object_congestion(mut self, name: Option<&str>) -> Self {
        self.object_congestion = name.map(str::to_string);
        self
    }

    /// Set how the pool to each node a query is routed to is sized and aged
    ///
    /// # Arguments
    ///
    /// * `node_pool` - How to size and age each node's pool
    #[must_use]
    pub fn node_pool(mut self, node_pool: PoolConfig) -> Self {
        self.node_pool = node_pool;
        self
    }

    /// Prove this client's identity with a username and password
    ///
    /// # Arguments
    ///
    /// * `credentials` - What to prove this client's identity with
    #[must_use]
    pub fn credentials(mut self, credentials: Credentials) -> Self {
        self.options.credentials = credentials;
        self
    }

    /// Encrypt this client's connections
    ///
    /// # Arguments
    ///
    /// * `tls` - Which authority to trust, and what name to ask the server for
    #[must_use]
    pub fn tls(mut self, tls: TlsClientOptions) -> Self {
        self.options.tls = Some(tls);
        self
    }

    /// Take the credentials and encryption from an existing set of options
    ///
    /// This is how a caller that already holds a [`ClientOptions`] moves to the builder without
    /// taking its two fields apart. Anything already set by [`ShoalBuilder::credentials`] or
    /// [`ShoalBuilder::tls`] is replaced.
    ///
    /// # Arguments
    ///
    /// * `options` - What to prove this client's identity with and what to encrypt with
    #[must_use]
    pub fn options(mut self, options: ClientOptions) -> Self {
        self.options = options;
        self
    }

    /// Present the fingerprint of an ancestor schema at the hello, for admin requests alone
    ///
    /// A node is admitted a client whose fingerprint its build's lineage holds, so a node of an
    /// older build, whose schema this one only appends to, refuses this client's own fingerprint.
    /// Presenting the older schema's fingerprint is admitted there, and is safe for admin
    /// requests, which name no table; every query and object operation the client is asked for is
    /// refused before it is sent. This is how `shoaladm upgrade` reaches a cluster still running
    /// the build it replaces ([F93](../../../../docs/src/features/operations-and-the-real-cluster.md)).
    ///
    /// # Arguments
    ///
    /// * `fingerprint` - An element of this schema's fingerprint lineage
    #[must_use]
    pub fn present_ancestor(mut self, fingerprint: u64) -> Self {
        self.presented = Some(fingerprint);
        self
    }

    /// Build the client this describes
    ///
    /// # Errors
    ///
    /// Fails before a socket is opened if this builder has no endpoint, if the pool cannot be
    /// satisfied, or if no endpoint resolves. After that it fails the way every constructor does:
    /// with whatever refused the first connection.
    pub async fn build(self) -> Result<Shoal<S>, Errors>
    where
        for<'a> <<S as QuerySupport>::ResponseKinds as Archive>::Archived:
            rkyv::bytecheck::CheckBytes<
                Strategy<
                    rkyv::validation::Validator<
                        rkyv::validation::archive::ArchiveValidator<'a>,
                        rkyv::validation::shared::SharedValidator,
                    >,
                    rkyv::rancor::Error,
                >,
            >,
    {
        // refuse a pool that cannot be satisfied, or streams a server cannot be told about,
        // before anything opens a socket for them
        self.pool.validate()?;
        self.node_pool.validate()?;
        self.streams.validate()?;
        // a congestion control is a short word a kernel names, or the host's (F112)
        if let Some(name) = &self.object_congestion {
            if !is_congestion_name(name) {
                return Err(Errors::Config(format!(
                    "{name:?} is not a congestion control's name: lowercase letters, digits and \
                     '_', at most {CONGESTION_NAME_MAX} of them"
                )));
            }
        }
        // an ancestor is one this schema only appends to, or it would be a schema the node
        // misreads this client's admin frames under too
        if let Some(fingerprint) = self.presented {
            if !S::FINGERPRINT_LINEAGE.contains(&fingerprint) {
                return Err(Errors::Config(format!(
                    "{fingerprint:#018x} is not the fingerprint of a schema this one appends to"
                )));
            }
        }
        // work out every address this client may talk to
        let endpoints = resolve_endpoints(&self.endpoints).await?;
        // say so when encryption and several endpoints are going to disagree about names
        //
        // the tls handshake falls back to the address it dialled as the name it asks the server
        // for, so several endpoints with no explicit name means each server is asked for a
        // different one and all but the first will fail their certificate check. this is a
        // warning rather than an error because a caller may be running one certificate per host
        if endpoints.len() > 1 {
            if let Some(tls) = &self.options.tls {
                if tls.server_name.is_none() {
                    event!(
                        Level::WARN,
                        msg = "an encrypted client with several endpoints and no server name will \
                               ask each server for a different name",
                        endpoints = endpoints.len(),
                    );
                }
            }
        }
        // and when a routing client will ask each member for the name it advertises
        if self.routing == Routing::Topology {
            if let Some(tls) = &self.options.tls {
                if tls.server_name.is_none() {
                    event!(
                        Level::DEBUG,
                        msg = "an encrypted routing client with no server name asks each member \
                               for the host name it advertises, or its address",
                    );
                }
            }
        }
        Shoal::connect(Parts {
            endpoints,
            options: self.options,
            pool: self.pool,
            node_pool: self.node_pool,
            deadlines: self.deadlines,
            read_options: self.read_options,
            streams: self.streams,
            routing: self.routing,
            cancel_abandoned: self.cancel_abandoned,
            presented: self.presented,
            object_congestion: self.object_congestion,
        })
        .await
    }
}

#[cfg(test)]
mod tests {
    use super::{resolve_endpoints, Deadlines, Errors, PoolConfig, SocketAddr, StreamConfig};
    use std::time::Duration;

    /// Streams a server cannot be told about are refused before a socket opens, and the defaults
    /// are what every client offered before streams plus a gibibyte of answer
    /// ([F73](../../../../docs/src/features/bodies-across-frames.md))
    #[test]
    fn stream_config_refuses_what_a_server_cannot_be_told() {
        let defaults = StreamConfig::default();
        assert!(defaults.validate().is_ok());
        assert_eq!(
            defaults.max_frame_bytes,
            shoal_proto::shared::protocol::DEFAULT_MAX_FRAME_BYTES
        );
        assert_eq!(defaults.max_body_bytes, 1 << 30);
        // a body bound the hello cannot carry, a frame too small for a page, a data frame too small
        let not_a_power = StreamConfig {
            max_body_bytes: 3 << 20,
            ..defaults
        };
        assert!(matches!(not_a_power.validate(), Err(Errors::Config(_))));
        let tiny_frame = StreamConfig {
            max_frame_bytes: 1024,
            ..defaults
        };
        assert!(matches!(tiny_frame.validate(), Err(Errors::Config(_))));
        let tiny_data = StreamConfig {
            request_frame_bytes: 1024,
            ..defaults
        };
        assert!(matches!(tiny_data.validate(), Err(Errors::Config(_))));
    }

    /// Turn a list of string slices into what the resolver takes
    ///
    /// # Arguments
    ///
    /// * `endpoints` - The endpoints to hand over
    fn owned(endpoints: &[&str]) -> Vec<String> {
        endpoints.iter().map(|e| (*e).to_owned()).collect()
    }

    /// Read an address, saying which type it is
    ///
    /// `rkyv` gives `SocketAddr` a second `PartialEq` against its archived form, so a bare
    /// `.parse()` compared against one has two candidate impls and infers neither.
    ///
    /// # Arguments
    ///
    /// * `addr` - The address to read
    fn addr(addr: &str) -> SocketAddr {
        addr.parse().expect("failed to read an address")
    }

    /// The defaults have to be the numbers every client was built with before they were settings
    ///
    /// This is the whole safety argument for adding a builder: if these five drift, then making
    /// the pool configurable silently reconfigured every caller that never asked for anything.
    #[test]
    fn the_pool_defaults_are_the_numbers_that_were_hardcoded() {
        let pool = PoolConfig::default();
        assert_eq!(pool.min_idle, 10);
        assert_eq!(pool.max_size, 50);
        assert_eq!(pool.connection_timeout, Duration::from_secs(5));
        assert_eq!(pool.idle_timeout, Some(Duration::from_secs(300)));
        assert_eq!(pool.max_lifetime, Some(Duration::from_secs(1800)));
        // and the handshake deadline that used to be a constant beside them
        assert_eq!(Deadlines::default().handshake, Duration::from_secs(10));
    }

    /// A pool that can never reach its own floor is refused rather than built
    #[test]
    fn a_pool_that_cannot_be_satisfied_is_refused() {
        let pool = PoolConfig {
            min_idle: 60,
            max_size: 50,
            ..PoolConfig::default()
        };
        assert!(matches!(pool.validate(), Err(Errors::Config(_))));
    }

    /// A pool that may open no connections cannot answer anything
    #[test]
    fn a_pool_of_no_connections_is_refused() {
        let pool = PoolConfig {
            min_idle: 0,
            max_size: 0,
            ..PoolConfig::default()
        };
        assert!(matches!(pool.validate(), Err(Errors::Config(_))));
    }

    /// The default pool is one that can actually be built
    #[test]
    fn the_default_pool_is_valid() {
        assert!(PoolConfig::default().validate().is_ok());
    }

    /// A builder with nowhere to go says so before it asks a resolver anything
    #[tokio::test]
    async fn a_client_with_no_endpoint_is_refused() {
        let resolved = resolve_endpoints(&[]).await;
        assert!(matches!(resolved, Err(Errors::Config(_))));
    }

    /// Every endpoint is kept, in the order it was given
    #[tokio::test]
    async fn endpoints_are_resolved_in_the_order_they_were_given() {
        let resolved = resolve_endpoints(&owned(&["127.0.0.2:12001", "127.0.0.1:12000"]))
            .await
            .expect("failed to resolve two addresses");
        assert_eq!(
            resolved,
            vec![addr("127.0.0.2:12001"), addr("127.0.0.1:12000")]
        );
    }

    /// Two endpoints naming one address do not make that address twice as likely to be picked
    ///
    /// The round robin in the connection manager steps through this list, so a duplicate would
    /// send two out of every three connections to the same server.
    #[tokio::test]
    async fn an_address_given_twice_is_only_kept_once() {
        let resolved = resolve_endpoints(&owned(&[
            "127.0.0.1:12000",
            "127.0.0.2:12001",
            "127.0.0.1:12000",
        ]))
        .await
        .expect("failed to resolve three addresses");
        assert_eq!(
            resolved,
            vec![addr("127.0.0.1:12000"), addr("127.0.0.2:12001")]
        );
    }
}
