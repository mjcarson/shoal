//! A bucket's objects, from the client ([F80](../../../../docs/src/features/object-wire.md))
//!
//! A caller reaches a bucket by its marker - `client.bucket::<Posters>()` - and an object in it by
//! its path, and every operation is one `ObjectOp` frame, a put's bytes in the data frames after
//! it, and one `ObjectAnswer` back, a read's range in the data frames after that
//! ([S12](../../../../docs/src/object-storage/wire-and-client.md)).
//!
//! - **Connections set apart.** An object operation travels on a connection set apart for long
//!   streams, which a client keeps by default, and not on the pool small queries' answers share,
//!   since X11 found a small answer behind a 1 MiB frame waits for it
//!   ([F73](../../../../docs/src/features/bodies-across-frames.md)); only a client that keeps none
//!   apart uses that pool. On a client that routes, it goes on one to the node leading the row of
//!   its path's entry ([F74](../../../../docs/src/features/client-routing.md)).
//! - **Checksums.** A put names the CRC-64/NVME of its bytes in its head, and a read's answer names
//!   the CRC-64/NVME of its range, which is checked here over the whole range once all of it is
//!   in (`judge`); a range that does not match is an error, never a value.
//! - **Retries.** An operation that fails in a way that may be retried is sent again under the same
//!   identity, which a put mints its object's id from, so a retried put is the same write.
//!
//! # Invariants
//!
//! **No object frame is written to a connection that was not granted objects.** A server that
//! receives one closes the connection, so this refuses first, by name.
//!
//! **A read hands back nothing it has not checked.**

use std::future::Future;
use std::io::{IoSlice, SeekFrom};
use std::marker::PhantomData;
use std::ops::Deref;
use std::pin::Pin;
use std::task::{Context, Poll};
use std::time::{Duration, Instant};

use shoal_channel::KeptReceiver;
use shoal_proto::client::Errors;
use shoal_proto::shared::checksum;
use shoal_proto::shared::identity::{BucketId, TableId};
use shoal_proto::shared::levels::LatencyLevel;
use shoal_proto::shared::objects::{path_key, Attributes, BucketRows, ObjectOps};
use shoal_proto::shared::protocol::error::ErrorCode;
use shoal_proto::shared::protocol::object::{
    ObjectAnswer, ObjectOp, ObjectOpKind, ObjectOutcome, CLIENT_CAP_OBJECTS,
};
use shoal_proto::shared::protocol::read::ReadLevel;
use shoal_proto::shared::protocol::stream;
use shoal_proto::shared::traits::QuerySupport;
use uuid::Uuid;

use super::messages::ClientMsg;
use super::scans::ScanBuilder;
use shoal_proto::shared::listing::ListedObject;
use super::{
    node_conn, outcome_unknown, receive_failed, retriable, routing, settle, Checked, Shoal,
    RETRY_BACKOFF_MAX, RETRY_BACKOFF_MIN,
};

/// How long an object operation is retried under its identity unless a caller says otherwise
///
/// Every object operation is the same operation when it is sent again under its identity, so it
/// is always safe to retry; this bounds how long a caller waits on a cluster that cannot answer.
pub const DEFAULT_OBJECT_RETRY: Duration = Duration::from_secs(30);

/// How many bytes an open file asks for at a time when its caller asks for fewer
const READ_AHEAD: u64 = 1 << 20;

/// What an object is, as the server answered for it
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct ObjectInfo {
    /// The object's id, minted by the put that created it and never reused
    pub object: u128,
    /// Moved by every change to the object's content; an ETag is derived from it and the id
    pub content_version: u64,
    /// The object's length in bytes
    pub size: u64,
    /// When the object was created, in milliseconds since the Unix epoch, for people only
    pub created_ms: u64,
    /// When the object was last changed, in milliseconds since the Unix epoch, for people only
    pub modified_ms: u64,
    /// The CRC-64/NVME of what the operation answered: a put's bytes, a read's range, a stat's
    /// whole object
    pub checksum: u64,
    /// What the object says about itself, on a stat
    pub attributes: Option<Attributes>,
    /// Where a write in place or an append put its bytes, and a read's range started
    pub offset: u64,
}

impl ObjectInfo {
    /// The object's ETag, derived from its id and its content version, as a listing's is (M26)
    #[must_use]
    pub fn etag(&self) -> String {
        shoal_proto::shared::objects::etag(self.object, self.content_version)
    }

    /// What an answer says the object is
    ///
    /// # Arguments
    ///
    /// * `answer` - The answer
    fn of(answer: &ObjectAnswer) -> Self {
        ObjectInfo {
            object: answer.object,
            content_version: answer.content_version,
            size: answer.size,
            created_ms: answer.created_ms,
            modified_ms: answer.modified_ms,
            checksum: answer.checksum,
            attributes: answer.attributes.clone(),
            offset: answer.offset,
        }
    }
}

/// What a put says beyond its bytes
#[derive(Debug, Clone, Default)]
pub struct PutOptions {
    /// What the object says about itself
    pub attributes: Option<Attributes>,
    /// The put's identity, a v7 UUID, so a caller retrying it itself sends the same write
    pub identity: Option<Uuid>,
    /// How long to retry the put under its identity, or the client's default
    pub retry: Option<Duration>,
}

impl PutOptions {
    /// Set what the object says about itself
    ///
    /// # Arguments
    ///
    /// * `attributes` - The attributes
    #[must_use]
    pub fn attributes(mut self, attributes: Attributes) -> Self {
        self.attributes = Some(attributes);
        self
    }

    /// Set the put's identity
    ///
    /// # Arguments
    ///
    /// * `identity` - A v7 UUID
    #[must_use]
    pub fn identity(mut self, identity: Uuid) -> Self {
        self.identity = Some(identity);
        self
    }

    /// Set how long the put is retried
    ///
    /// # Arguments
    ///
    /// * `retry` - The budget; zero sends it once
    #[must_use]
    pub fn retry(mut self, retry: Duration) -> Self {
        self.retry = Some(retry);
        self
    }
}

/// The objects of one bucket, by its identity
///
/// What [`BucketHandle`] wraps, for a caller - a benchmark's driver - that holds a bucket's
/// identity and not its marker.
pub struct Objects<'a, S: QuerySupport> {
    /// The client the bucket is reached through
    client: &'a Shoal<S>,
    /// The bucket
    bucket: BucketId,
    /// The bucket's queries, which name the table and the hash its operations are routed by
    ops: Option<&'static dyn ObjectOps<S>>,
    /// How long an operation is retried under its identity
    retry: Duration,
    /// The latency level every operation asks for, or an object operation's default, Standard (F173)
    latency: Option<LatencyLevel>,
}

impl<S: QuerySupport> Clone for Objects<'_, S> {
    /// The same bucket through the same client
    fn clone(&self) -> Self {
        *self
    }
}

impl<S: QuerySupport> Copy for Objects<'_, S> {}

/// A handle to one bucket of a database, named by its marker
pub struct BucketHandle<'a, S: QuerySupport, M: BucketRows<Client = S>> {
    /// The bucket's objects
    objects: Objects<'a, S>,
    /// The bucket this handle names
    marker: PhantomData<M>,
}

impl<'a, S: QuerySupport, M: BucketRows<Client = S>> Deref for BucketHandle<'a, S, M> {
    type Target = Objects<'a, S>;

    /// The bucket's objects
    fn deref(&self) -> &Self::Target {
        &self.objects
    }
}

impl<S: QuerySupport> Shoal<S> {
    /// Reach a bucket the schema declares, by its marker
    ///
    /// # Examples
    ///
    /// ```ignore
    /// let posters = client.bucket::<Posters>();
    /// posters.put("alien/one-sheet.png", &bytes).await?;
    /// let (info, bytes) = posters.get("alien/one-sheet.png").await?;
    /// ```
    #[must_use]
    pub fn bucket<M: BucketRows<Client = S>>(&self) -> BucketHandle<'_, S, M> {
        BucketHandle {
            objects: self.objects(M::id()),
            marker: PhantomData,
        }
    }

    /// Reach a bucket by its identity
    ///
    /// # Arguments
    ///
    /// * `bucket` - The bucket's identity
    #[must_use]
    pub fn objects(&self, bucket: BucketId) -> Objects<'_, S> {
        Objects {
            client: self,
            bucket,
            ops: S::object_queries(bucket),
            retry: DEFAULT_OBJECT_RETRY,
            latency: None,
        }
    }
}

impl<'a, S: QuerySupport> Objects<'a, S> {
    /// The bucket's identity
    #[must_use]
    pub fn id(&self) -> BucketId {
        self.bucket
    }

    /// List every live object of the bucket, once each, as its fields and none of its bytes, in no
    /// order a person would choose ([F159](../../../../docs/src/features/client-listing.md))
    ///
    /// A listing is a scan of the bucket's metadata a page at a time, with every knob a scan has: its
    /// level, its tablets, its parts, its patience and a checkpoint it resumes from. It reads at
    /// `Quorum` unless its level is named, so it lists every object whose put was acknowledged before
    /// it began and none whose delete was. It needs `scan` on the bucket, which `read` never grants.
    ///
    /// # Examples
    ///
    /// ```ignore
    /// let mut listing = client.bucket::<Posters>().list().start().await?;
    /// while let Some(object) = listing.next().await {
    ///     let object = object?;
    ///     println!("{} {} {}", object.path, object.size, object.etag());
    /// }
    /// ```
    #[must_use]
    pub fn list(&self) -> ScanBuilder<'a, S, ListedObject> {
        // at the handle's level, if it named one, as its every operation asks
        // ([Resolved #532](../../../../docs/src/appendix/resolved/m40-review-edges.md))
        self.client.listing(self.bucket).latency_of(self.latency)
    }

    /// Go on with a listing of the bucket from a checkpoint another run of it took (F159)
    ///
    /// # Arguments
    ///
    /// * `token` - The checkpoint's bytes
    ///
    /// # Errors
    ///
    /// A token that is damaged, of a version this client does not read, or taken from another
    /// bucket's listing or another scan, by name, before any page is sent.
    pub fn resume_listing(&self, token: &[u8]) -> Result<ScanBuilder<'a, S, ListedObject>, Errors> {
        self.list().resume_from(token)
    }

    /// Retry every operation through this handle for this long under its identity
    ///
    /// # Arguments
    ///
    /// * `retry` - The budget; zero sends each operation once
    #[must_use]
    pub fn retry(mut self, retry: Duration) -> Self {
        self.retry = retry;
        self
    }

    /// Ask for every operation through this handle at a latency level rather than an object's default, Standard
    ///
    /// Named only to a node whose hello ack said it reads levels; a node built before them is asked at the
    /// default, since it would refuse the operation's flag. Critical needs the `critical` grant on the bucket, and
    /// is refused by name without it ([F173](../../../../docs/src/features/latency-levels-on-the-wire.md)); a listing
    /// through the handle at Standard, above a listing's default of Bulk, needs `standard` or `critical` on it
    /// ([Resolved #537](../../../../docs/src/appendix/resolved/standard-scans-granted.md)).
    ///
    /// # Arguments
    ///
    /// * `level` - The level
    #[must_use]
    pub fn latency(mut self, level: LatencyLevel) -> Self {
        self.latency = Some(level);
        self
    }

    /// Create or replace an object from its bytes
    ///
    /// # Arguments
    ///
    /// * `path` - The object's path
    /// * `bytes` - Every byte of it
    ///
    /// # Errors
    ///
    /// [`Errors::Object`] when the bucket refuses it by name - past its pool's inline threshold, a
    /// bad path - and a server's error when the machinery under it failed past every retry.
    pub async fn put(&self, path: &str, bytes: &[u8]) -> Result<ObjectInfo, Errors> {
        self.put_with(path, bytes, &PutOptions::default()).await
    }

    /// Create or replace an object from its bytes, with what it says about itself
    ///
    /// # Arguments
    ///
    /// * `path` - The object's path
    /// * `bytes` - Every byte of it
    /// * `options` - Its attributes, its identity and its retry budget
    ///
    /// # Errors
    ///
    /// As [`Objects::put`].
    pub async fn put_with(
        &self,
        path: &str,
        bytes: &[u8],
        options: &PutOptions,
    ) -> Result<ObjectInfo, Errors> {
        // the put names the checksum of every byte it carries, so nothing changed on the way is
        // committed
        let identity = options.identity.unwrap_or_else(Uuid::now_v7);
        let mut op = ObjectOp::put(
            identity,
            self.bucket,
            path,
            bytes.len() as u64,
            checksum::crc64(bytes),
        );
        op.attributes = options.attributes.clone();
        let retry = options.retry.unwrap_or(self.retry);
        let started = Instant::now();
        loop {
            match self.run(&op, bytes, retry.saturating_sub(started.elapsed())).await {
                // a try the cluster gave up after its chunks may have landed retired its identity:
                // nothing of it is current, so an identity this client minted is minted again
                // and the same bytes put under it (M20); one the caller named is the caller's
                Err(Errors::Object {
                    outcome: ObjectOutcome::Abandoned,
                    ..
                }) if options.identity.is_none() && started.elapsed() + RETRY_BACKOFF_MIN < retry => {
                    tokio::time::sleep(RETRY_BACKOFF_MIN).await;
                    op.id = Uuid::now_v7();
                }
                answered => {
                    let (answer, _) = answered?;
                    return Ok(ObjectInfo::of(&answer));
                }
            }
        }
    }

    /// Read a whole object
    ///
    /// # Arguments
    ///
    /// * `path` - The object's path
    ///
    /// # Errors
    ///
    /// [`Errors::Object`] with [`ObjectOutcome::NotFound`] when no object is at the path, or with
    /// [`ObjectOutcome::ChecksumMismatch`] when its bytes do not match the server's checksum.
    pub async fn get(&self, path: &str) -> Result<(ObjectInfo, Vec<u8>), Errors> {
        self.read_range(path, 0, u64::MAX, None).await
    }

    /// Read up to `length` bytes of an object from `offset`, at a read level
    ///
    /// A range past the object's end is cut to it; one that starts past it reads nothing.
    ///
    /// # Arguments
    ///
    /// * `path` - The object's path
    /// * `offset` - Where the range starts
    /// * `length` - The most bytes wanted
    /// * `level` - The read level, or the server's default, a strong read
    ///
    /// # Errors
    ///
    /// As [`Objects::get`].
    pub async fn read_range(
        &self,
        path: &str,
        offset: u64,
        length: u64,
        level: Option<ReadLevel>,
    ) -> Result<(ObjectInfo, Vec<u8>), Errors> {
        // a read of nothing asks the server nothing
        if length == 0 {
            let info = self.stat(path).await?;
            return Ok((info, Vec::new()));
        }
        // a server answers a bounded range at a time, so a longer one is asked for again from
        // where the last answer stopped ([F86](../../../docs/src/features/replicated-pools.md));
        // every range has to be of the object the first one read, or a replace between two would
        // hand back the start of one object and the end of another, so a read that sees the
        // object change starts again
        'whole: for _ in 0..READ_RESTARTS {
            let mut out = Vec::new();
            let mut at = offset;
            let mut info: Option<ObjectInfo> = None;
            loop {
                let wanted = length.saturating_sub(at - offset);
                let mut op = ObjectOp::read(Uuid::now_v7(), self.bucket, path, at, wanted);
                op.level = level;
                let (answer, bytes) = self.run(&op, &[], self.retry).await?;
                // the same object, at the same content, as the first range read
                if let Some(first) = &info {
                    if first.object != answer.object || first.content_version != answer.content_version {
                        continue 'whole;
                    }
                }
                let size = answer.size;
                info.get_or_insert_with(|| ObjectInfo::of(&answer));
                at += bytes.len() as u64;
                let empty = bytes.is_empty();
                out.extend_from_slice(&bytes);
                // done at what was wanted, at the object's end, or at an answer of nothing
                if empty || at - offset >= length || at >= size {
                    let info = info.expect("one range was read");
                    return Ok((info, out));
                }
            }
        }
        Err(Errors::Object {
            id: Uuid::nil(),
            outcome: ObjectOutcome::Busy,
            msg: format!("{path} changed under every one of {READ_RESTARTS} reads of it; try it again"),
        })
    }

    /// Write bytes into an object at an offset, in place, growing it if they end past it
    ///
    /// A write into a range it does not hold reads as zeros around it; a write past the end grows
    /// the object to where it ends ([S7](../../../docs/src/object-storage/write-path.md)).
    ///
    /// # Arguments
    ///
    /// * `path` - The object's path
    /// * `offset` - Where the bytes go
    /// * `bytes` - The bytes
    ///
    /// # Errors
    ///
    /// [`Errors::Object`] when the bucket refuses it by name, and a server's error when the
    /// machinery under it failed past every retry.
    pub async fn write_at(&self, path: &str, offset: u64, bytes: &[u8]) -> Result<ObjectInfo, Errors> {
        let op = ObjectOp::write_at(
            Uuid::now_v7(),
            self.bucket,
            path,
            offset,
            bytes.len() as u64,
            checksum::crc64(bytes),
        );
        let (answer, _) = self.run(&op, bytes, self.retry).await?;
        Ok(ObjectInfo::of(&answer))
    }

    /// Write bytes at an object's end, wherever its end is when they commit
    ///
    /// Two appends never write over each other: each claims its own range at the end.
    ///
    /// # Arguments
    ///
    /// * `path` - The object's path
    /// * `bytes` - The bytes
    ///
    /// # Errors
    ///
    /// As [`Objects::write_at`].
    pub async fn append(&self, path: &str, bytes: &[u8]) -> Result<ObjectInfo, Errors> {
        let op = ObjectOp::append(
            Uuid::now_v7(),
            self.bucket,
            path,
            bytes.len() as u64,
            checksum::crc64(bytes),
        );
        let (answer, _) = self.run(&op, bytes, self.retry).await?;
        Ok(ObjectInfo::of(&answer))
    }

    /// Cut an object to a length, or grow it with zeros
    ///
    /// What a cut removes never returns, whatever writes it raced
    /// ([P13](../../../docs/src/object-storage/contract.md)).
    ///
    /// # Arguments
    ///
    /// * `path` - The object's path
    /// * `length` - The length it is cut or grown to
    ///
    /// # Errors
    ///
    /// As [`Objects::write_at`].
    pub async fn truncate(&self, path: &str, length: u64) -> Result<ObjectInfo, Errors> {
        let op = ObjectOp::truncate(Uuid::now_v7(), self.bucket, path, length);
        let (answer, _) = self.run(&op, &[], self.retry).await?;
        Ok(ObjectInfo::of(&answer))
    }

    /// Read an object's bytes from an offset into a buffer
    ///
    /// Returns how many bytes were read, fewer than the buffer holds at the object's end.
    ///
    /// # Arguments
    ///
    /// * `path` - The object's path
    /// * `offset` - Where to start
    /// * `buf` - Where the bytes go
    ///
    /// # Errors
    ///
    /// As [`Objects::get`].
    pub async fn read_at(&self, path: &str, offset: u64, buf: &mut [u8]) -> Result<usize, Errors> {
        let (_, bytes) = self
            .read_range(path, offset, buf.len() as u64, None)
            .await?;
        buf[..bytes.len()].copy_from_slice(&bytes);
        Ok(bytes.len())
    }

    /// Say what an object is, without its bytes
    ///
    /// # Arguments
    ///
    /// * `path` - The object's path
    ///
    /// # Errors
    ///
    /// [`Errors::Object`] with [`ObjectOutcome::NotFound`] when no object is at the path.
    pub async fn stat(&self, path: &str) -> Result<ObjectInfo, Errors> {
        self.stat_at(path, None).await
    }

    /// Say what an object is, without its bytes, at a read level
    ///
    /// A stat at [`ReadLevel::One`] is answered by a holder of its path's row, as a read at one
    /// is, rather than by the row's leader ([F95](../../../docs/src/features/bench-object-read-levels.md)).
    ///
    /// # Arguments
    ///
    /// * `path` - The object's path
    /// * `level` - The read level, or the server's default, a strong read
    ///
    /// # Errors
    ///
    /// As [`Objects::stat`].
    pub async fn stat_at(&self, path: &str, level: Option<ReadLevel>) -> Result<ObjectInfo, Errors> {
        // the level rides the operation, which also decides where it is routed
        let mut op = ObjectOp::bare(Uuid::now_v7(), self.bucket, ObjectOpKind::Stat, path);
        op.level = level;
        let (answer, _) = self.run(&op, &[], self.retry).await?;
        Ok(ObjectInfo::of(&answer))
    }

    /// Remove an object
    ///
    /// Returns whether an object was at the path. A delete of a path with nothing at it is done:
    /// a retry of a delete whose answer was lost is the same delete.
    ///
    /// # Arguments
    ///
    /// * `path` - The object's path
    ///
    /// # Errors
    ///
    /// A server's error when the machinery under it failed past every retry.
    pub async fn delete(&self, path: &str) -> Result<bool, Errors> {
        let op = ObjectOp::bare(Uuid::now_v7(), self.bucket, ObjectOpKind::Delete, path);
        let (answer, _) = self.run(&op, &[], self.retry).await?;
        Ok(answer.object != 0)
    }

    /// Open an object as a file that reads and seeks
    ///
    /// Its size is read once, here. A seek is arithmetic and sends nothing; a read asks for the
    /// range it wants, and a megabyte ahead when it wants less.
    ///
    /// # Arguments
    ///
    /// * `path` - The object's path
    ///
    /// # Errors
    ///
    /// As [`Objects::stat`].
    pub async fn open(&self, path: &str) -> Result<ObjectFile<'a, S>, Errors> {
        let info = self.stat(path).await?;
        Ok(ObjectFile {
            objects: *self,
            path: path.to_string(),
            info,
            position: 0,
            ahead: Vec::new(),
            ahead_at: 0,
            pending: None,
            behind: Vec::new(),
            behind_at: 0,
            flushing: None,
        })
    }

    /// Run an operation, retrying it under its identity while what failed it may be retried
    ///
    /// # Arguments
    ///
    /// * `op` - The operation
    /// * `body` - A put's bytes
    /// * `retry` - How long it may be retried
    async fn run(
        &self,
        op: &ObjectOp,
        body: &[u8],
        retry: Duration,
    ) -> Result<(ObjectAnswer, Vec<u8>), Errors> {
        // a client presenting an ancestor's fingerprint sends no object operation either
        self.client.refuse_queries()?;
        let started = Instant::now();
        let mut pause = RETRY_BACKOFF_MIN;
        let mut unknown = false;
        loop {
            match self.once(op, body).await {
                // an outcome the same operation may meet otherwise later is tried again
                Ok((answer, _))
                    if answer.outcome.retryable() && started.elapsed() + pause < retry =>
                {
                    tokio::time::sleep(pause).await;
                    pause = (pause * 2).min(RETRY_BACKOFF_MAX);
                }
                Ok(done) => return judge(done),
                Err(error) => {
                    // the same operation again, while what failed it says to try again
                    if !retriable(&error) || started.elapsed() + pause >= retry {
                        return Err(settle(error, unknown));
                    }
                    unknown |= outcome_unknown(&error);
                    tokio::time::sleep(pause).await;
                    pause = (pause * 2).min(RETRY_BACKOFF_MAX);
                }
            }
        }
    }

    /// Send an operation once and wait for its answer
    ///
    /// # Arguments
    ///
    /// * `op` - The operation
    /// * `body` - A put's bytes
    async fn once(&self, op: &ObjectOp, body: &[u8]) -> Result<(ObjectAnswer, Vec<u8>), Errors> {
        let client = self.client;
        // the answer comes back under the operation's own id, which a retry keeps
        let mut id = op.id;
        let (tx, rx) = client.track_response(&mut id, true)?;
        // how long the attempt may go without progress: each of its frames written, then its answer
        // after the last; before this bound an attempt waited with no bound (item 308)
        let bound = client.object_attempt;
        // what a stalled attempt is given up as: a write may have been applied, a read was not
        let stalled = |during: &str| Errors::Server {
            query_id: Some(id),
            index: None,
            code: if op.kind.writes() {
                ErrorCode::OutcomeUnknown
            } else {
                ErrorCode::Timeout
            },
            msg: format!(
                "this attempt made no progress for {bound:?} {during}; its connection is discarded"
            ),
        };
        // whether it stalled, which keeps its channel pair out of the queue: its answer may still come
        let mut gave_up = false;
        let outcome = async {
            let conn = self.connection(op).await?;
            // a connection not granted objects is sent no object frame: its server would close it
            if conn.caps & CLIENT_CAP_OBJECTS == 0 {
                return Err(Errors::Config(
                    "the server did not grant object operations on this connection: it predates \
                     them, or this client does not take streams"
                        .to_string(),
                ));
            }
            // a connection that carries objects runs under the client's congestion control for
            // them, which keeps its window through the idles between operations (F112)
            conn.shared.carry_objects(client.object_congestion.as_deref());
            let max = client.peer_max_frame_bytes();
            // its latency level said only to a node whose ack said it reads levels: one built before them
            // refuses any flag on an operation's head but STREAMED and ends the connection (F173)
            let latency = super::scans::leveled(self.latency.or(op.latency), conn.levels);
            // the operation's frame, then a put's bytes in data frames, all on this connection
            let head = if latency == op.latency {
                op.encode(max)?
            } else {
                ObjectOp { latency, ..op.clone() }.encode(max)?
            };
            // each frame written within the bound, or the attempt stalled on a connection its server
            // stopped reading, which is discarded (item 308)
            match tokio::time::timeout(bound, conn.shared.write(&mut [IoSlice::new(&head)])).await {
                Ok(written) => written?,
                Err(_) => {
                    client.dead_conns.pin().insert(conn.id, ());
                    gave_up = true;
                    return Err(stalled("writing its frames"));
                }
            }
            client.owe(&id, &conn, 1, &tx);
            if op.streams() {
                let frame = stream::data_body(client.streams.request_frame_bytes, max);
                let mut pieces = stream::Splitter::new(op.length, frame);
                while let Some(piece) = pieces.next_piece() {
                    let preamble =
                        stream::data_preamble(&id, piece.offset, piece.len, piece.last, max)?;
                    let start = piece.offset as usize;
                    let payload = &body[start..start + piece.len];
                    let mut parts = [IoSlice::new(&preamble), IoSlice::new(payload)];
                    match tokio::time::timeout(bound, conn.shared.write(&mut parts)).await {
                        Ok(written) => written?,
                        Err(_) => {
                            client.dead_conns.pin().insert(conn.id, ());
                            gave_up = true;
                            return Err(stalled("writing its frames"));
                        }
                    }
                }
            }
            // the connection goes back to the pool once the frames are written, as a bundle's does:
            // its reader routes the answer by the operation's id, and an operation that kept its
            // connection until then made every other one queue for it (item 230)
            let conn_id = conn.id;
            drop(conn);
            // a connection whose reader already stopped will never answer
            if client.dead_conns.pin().contains_key(&conn_id) {
                return Err(Errors::Server {
                    query_id: Some(id),
                    index: None,
                    code: ErrorCode::ConnectionLost,
                    msg: "the connection this operation was written to had already stopped"
                        .to_string(),
                });
            }
            // its answer within the bound after its last frame, its receive kept since it is raced; a
            // server that stopped answering it is given up on, and the connection discarded, since a
            // server that stopped reading it holds every operation on it (item 308)
            let mut answer = KeptReceiver::new(rx.clone());
            let received = match tokio::time::timeout(bound, answer.next()).await {
                Ok(received) => received,
                Err(_) => {
                    client.dead_conns.pin().insert(conn_id, ());
                    gave_up = true;
                    return Err(stalled("waiting for its answer"));
                }
            };
            match received.map_err(receive_failed)? {
                ClientMsg::Object(answer, bytes) => Ok((*answer, bytes)),
                ClientMsg::ServerError(code, msg, _) => Err(Errors::Server {
                    query_id: Some(id),
                    index: None,
                    code,
                    msg,
                }),
                ClientMsg::Response(..) | ClientMsg::Admin(_) | ClientMsg::Scan(..) | ClientMsg::End(_) => {
                    Err(Errors::Config(
                        "an object operation was answered with another kind".to_string(),
                    ))
                }
            }
        }
        .await;
        // whatever happened, this id is done; its channel pair goes back to the queue unless the
        // attempt stalled, whose answer may still arrive on it and must reach no later operation
        super::forget_slot(&client.channel_map, &id);
        if !gave_up {
            let _ = client.channel_queue_tx.send((tx, rx)).await;
        }
        outcome
    }

    /// The connection an operation goes on: one set apart, to the node leading its row's group
    /// when the client routes, else through the endpoints
    ///
    /// # Arguments
    ///
    /// * `op` - The operation
    async fn connection(&self, op: &ObjectOp) -> Result<Checked, Errors> {
        let client = self.client;
        // the node its path's row is led from, when the client routes and knows the bucket
        if let (Some(router), Some(ops)) = (&client.router, self.ops) {
            let table = TableId::of(ops.object_table());
            let key = ops.route_key(path_key(&op.path));
            let leader_bound = op.kind.writes() || op.level != Some(ReadLevel::One);
            if let Some(node) = router.node_for(table, key, leader_bound) {
                let pool = &client.pool;
                if let Some(conn) =
                    // an object operation always goes on a connection set apart for long streams, whatever its level
                    // (F174)
                    node_conn(router, node, true, false, pool, client.bulk_pool.as_ref(), None).await
                {
                    return Ok(conn);
                }
            }
        }
        // else a connection set apart through the endpoints, or the shared pool if none is
        let chosen = client.bulk_pool.as_ref().unwrap_or(&client.pool);
        chosen.get_owned().await.map_err(routing::pool_failed)
    }
}

/// An answer as a caller sees it: done, or refused by name; a read's range checked
///
/// # Arguments
///
/// * `done` - The answer and a read's range
fn judge(done: (ObjectAnswer, Vec<u8>)) -> Result<(ObjectAnswer, Vec<u8>), Errors> {
    let (answer, bytes) = done;
    // refused by name
    if answer.outcome != ObjectOutcome::Done {
        return Err(Errors::Object {
            id: answer.id,
            outcome: answer.outcome,
            msg: answer.message,
        });
    }
    // a read's bytes hold the checksum the server answered with, or they are not handed back
    if answer.kind == ObjectOpKind::Read {
        let crc = checksum::crc64(&bytes);
        if crc != answer.checksum || bytes.len() as u64 != answer.length {
            return Err(Errors::Object {
                id: answer.id,
                outcome: ObjectOutcome::ChecksumMismatch,
                msg: format!(
                    "a read of {} bytes has CRC-64/NVME {crc:#018x}, not the {:#018x} of the {} bytes the server answered",
                    bytes.len(),
                    answer.checksum,
                    answer.length
                ),
            });
        }
    }
    Ok((answer, bytes))
}

/// A read of an object's range in flight, for an open file, which moves between threads with it (item 558)
type Pending<'a> = Pin<Box<dyn Future<Output = Result<(ObjectInfo, Vec<u8>), Errors>> + Send + 'a>>;

/// An object opened as a file: it reads from where it is, and seeks without sending anything
pub struct ObjectFile<'a, S: QuerySupport> {
    /// The bucket's objects
    objects: Objects<'a, S>,
    /// The object's path
    path: String,
    /// What the object was when it was opened
    info: ObjectInfo,
    /// Where the next read starts
    position: u64,
    /// Bytes read ahead of the position
    ahead: Vec<u8>,
    /// Where those bytes start
    ahead_at: u64,
    /// A read in flight
    pending: Option<Pending<'a>>,
    /// Bytes written at the position and not yet sent, a unit's worth before they are
    behind: Vec<u8>,
    /// Where those bytes start
    behind_at: u64,
    /// A write of them in flight
    flushing: Option<Flushing<'a>>,
}

/// A write of an open file's bytes in flight, which moves between threads with it (item 558)
type Flushing<'a> = Pin<Box<dyn Future<Output = Result<ObjectInfo, Errors>> + Send + 'a>>;

/// How many times a read of a range longer than one answer starts again when its object changed
/// between two of its answers
pub const READ_RESTARTS: usize = 8;

/// The bytes an open file writes behind before it sends them as one write in place
pub const WRITE_BEHIND: usize = 1 << 20;

impl<S: QuerySupport> ObjectFile<'_, S> {
    /// What the object was when it was opened
    #[must_use]
    pub fn info(&self) -> &ObjectInfo {
        &self.info
    }

    /// Where the next read starts
    #[must_use]
    pub fn position(&self) -> u64 {
        self.position
    }
}

impl<S> tokio::io::AsyncRead for ObjectFile<'_, S>
where
    S: QuerySupport + Send + Sync,
    S::QueryKinds: Send,
    S::ResponseKinds: Send,
    <S::ResponseKinds as rkyv::Archive>::Archived: Send,
{
    /// Read from the position: what was read ahead, else the next range
    ///
    /// # Arguments
    ///
    /// * `cx` - The task's context
    /// * `buf` - Where the bytes go
    fn poll_read(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut tokio::io::ReadBuf<'_>,
    ) -> Poll<std::io::Result<()>> {
        let this = self.get_mut();
        loop {
            // what was read ahead and covers the position
            let end = this.ahead_at + this.ahead.len() as u64;
            if this.position >= this.ahead_at && this.position < end {
                let from = (this.position - this.ahead_at) as usize;
                let take = buf.remaining().min(this.ahead.len() - from);
                buf.put_slice(&this.ahead[from..from + take]);
                this.position += take as u64;
                return Poll::Ready(Ok(()));
            }
            // the end of the object reads nothing
            if this.position >= this.info.size || buf.remaining() == 0 {
                return Poll::Ready(Ok(()));
            }
            // the next range, a megabyte at least, asked for once
            if this.pending.is_none() {
                let objects = this.objects;
                let path = this.path.clone();
                let at = this.position;
                let len = (buf.remaining() as u64).max(READ_AHEAD);
                this.pending = Some(Box::pin(async move {
                    objects.read_range(&path, at, len, None).await
                }));
                // what was read ahead is of an earlier range: left here it would be handed out as this one's the
                // next time this is polled before the answer is in (item 559)
                this.ahead.clear();
                this.ahead_at = at;
            }
            let pending = this.pending.as_mut().expect("a read in flight");
            match pending.as_mut().poll(cx) {
                Poll::Pending => return Poll::Pending,
                Poll::Ready(result) => {
                    this.pending = None;
                    match result {
                        Ok((_, bytes)) => {
                            // a range that came back empty is the object's end
                            if bytes.is_empty() {
                                this.ahead.clear();
                                return Poll::Ready(Ok(()));
                            }
                            this.ahead = bytes;
                        }
                        Err(error) => {
                            return Poll::Ready(Err(std::io::Error::other(error.to_string())))
                        }
                    }
                }
            }
        }
    }
}

impl<S: QuerySupport> tokio::io::AsyncSeek for ObjectFile<'_, S> {
    /// Move the position, which is arithmetic and sends nothing
    ///
    /// # Arguments
    ///
    /// * `position` - Where to
    fn start_seek(self: Pin<&mut Self>, position: SeekFrom) -> std::io::Result<()> {
        let this = self.get_mut();
        // from the start, the end as it was opened, or here
        let target = match position {
            SeekFrom::Start(at) => Some(at),
            SeekFrom::End(delta) => this.info.size.checked_add_signed(delta),
            SeekFrom::Current(delta) => this.position.checked_add_signed(delta),
        };
        match target {
            Some(at) => {
                this.position = at;
                Ok(())
            }
            None => Err(std::io::Error::new(
                std::io::ErrorKind::InvalidInput,
                "a seek before the start of the object",
            )),
        }
    }

    /// The position the seek moved to
    ///
    /// # Arguments
    ///
    /// * `_cx` - The task's context
    fn poll_complete(self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<std::io::Result<u64>> {
        Poll::Ready(Ok(self.position))
    }
}

impl<'a, S> ObjectFile<'a, S>
where
    S: QuerySupport + Send + Sync,
    S::QueryKinds: Send,
    S::ResponseKinds: Send,
    <S::ResponseKinds as rkyv::Archive>::Archived: Send,
{
    /// Drive the write in flight, and start one of what is written behind if asked to
    ///
    /// # Arguments
    ///
    /// * `cx` - The task's context
    /// * `all` - Whether everything written behind has to be sent, however little
    fn poll_behind(&mut self, cx: &mut Context<'_>, all: bool) -> Poll<std::io::Result<()>> {
        loop {
            // the write in flight first
            if let Some(flushing) = self.flushing.as_mut() {
                match flushing.as_mut().poll(cx) {
                    Poll::Pending => return Poll::Pending,
                    Poll::Ready(Ok(info)) => {
                        self.flushing = None;
                        self.info.size = self.info.size.max(info.size);
                        // what was read ahead may hold bytes this write changed
                        self.ahead.clear();
                    }
                    Poll::Ready(Err(error)) => {
                        self.flushing = None;
                        return Poll::Ready(Err(std::io::Error::other(error.to_string())));
                    }
                }
            }
            // nothing more to send, or not enough of it yet
            if self.behind.is_empty() || (!all && self.behind.len() < WRITE_BEHIND) {
                return Poll::Ready(Ok(()));
            }
            let objects = self.objects;
            let path = self.path.clone();
            let at = self.behind_at;
            let bytes = std::mem::take(&mut self.behind);
            self.behind_at = at + bytes.len() as u64;
            self.flushing = Some(Box::pin(async move { objects.write_at(&path, at, &bytes).await }));
        }
    }
}

impl<S> tokio::io::AsyncWrite for ObjectFile<'_, S>
where
    S: QuerySupport + Send + Sync,
    S::QueryKinds: Send,
    S::ResponseKinds: Send,
    <S::ResponseKinds as rkyv::Archive>::Archived: Send,
{
    /// Write at the position: behind, and sent as a write in place a megabyte at a time
    ///
    /// # Arguments
    ///
    /// * `cx` - The task's context
    /// * `buf` - The bytes
    fn poll_write(self: Pin<&mut Self>, cx: &mut Context<'_>, buf: &[u8]) -> Poll<std::io::Result<usize>> {
        let this = self.get_mut();
        // bytes not following on from what is behind send what is behind first
        if !this.behind.is_empty() && this.behind_at + this.behind.len() as u64 != this.position {
            match this.poll_behind(cx, true) {
                Poll::Pending => return Poll::Pending,
                Poll::Ready(Err(error)) => return Poll::Ready(Err(error)),
                Poll::Ready(Ok(())) => {}
            }
        }
        // a full window behind waits for the write in flight
        match this.poll_behind(cx, false) {
            Poll::Pending if this.behind.len() >= WRITE_BEHIND => return Poll::Pending,
            Poll::Ready(Err(error)) => return Poll::Ready(Err(error)),
            _ => {}
        }
        if this.behind.is_empty() {
            this.behind_at = this.position;
        }
        let take = buf.len().min(WRITE_BEHIND.saturating_sub(this.behind.len()).max(1));
        this.behind.extend_from_slice(&buf[..take]);
        this.position += take as u64;
        Poll::Ready(Ok(take))
    }

    /// Send everything written behind, and wait for it
    ///
    /// # Arguments
    ///
    /// * `cx` - The task's context
    fn poll_flush(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<std::io::Result<()>> {
        self.get_mut().poll_behind(cx, true)
    }

    /// Send everything written behind, as a flush does
    ///
    /// # Arguments
    ///
    /// * `cx` - The task's context
    fn poll_shutdown(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<std::io::Result<()>> {
        self.get_mut().poll_behind(cx, true)
    }
}

#[cfg(test)]
mod tests {
    use super::judge;
    use shoal_proto::client::Errors;
    use shoal_proto::shared::checksum;
    use shoal_proto::shared::protocol::object::{ObjectAnswer, ObjectOpKind, ObjectOutcome};
    use uuid::Uuid;

    /// A read is handed back only when its bytes hold the checksum and the length its answer named:
    /// a byte changed, a byte lost, or the checksum of other bytes is refused `ChecksumMismatch`,
    /// never handed back (F109)
    #[test]
    fn a_read_whose_bytes_do_not_match_its_checksum_is_refused() {
        // an answer to a read of these bytes, as a server frames it
        let bytes: Vec<u8> = (0..70_000u32).map(|at| (at.wrapping_mul(7) >> 3) as u8).collect();
        let mut answer = ObjectAnswer::refused(
            Uuid::nil(),
            ObjectOpKind::Read,
            ObjectOutcome::Done,
            String::new(),
        );
        answer.length = bytes.len() as u64;
        answer.checksum = checksum::crc64(&bytes);
        // the bytes it names are handed back
        assert!(judge((answer.clone(), bytes.clone())).is_ok(), "the bytes the answer names");
        // and none of these is
        let mut changed = bytes.clone();
        changed[12_345] ^= 1;
        let mut lost = bytes.clone();
        lost.pop();
        let mut other = answer.clone();
        other.checksum ^= 1;
        let cases = [
            ("a byte changed", answer.clone(), changed),
            ("a byte lost", answer, lost),
            ("another checksum", other, bytes),
        ];
        for (why, answer, bytes) in cases {
            match judge((answer, bytes)) {
                Err(Errors::Object {
                    outcome: ObjectOutcome::ChecksumMismatch,
                    ..
                }) => {}
                judged => panic!(
                    "{why} was {:?}",
                    judged.map(|(answer, bytes)| (answer.outcome, bytes.len()))
                ),
            }
        }
    }
}
