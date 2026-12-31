//! The holder: a lane journal and lane chunks on one glommio executor, on one host
//!
//! What [W17](../../../docs/src/future-work/volumes/writer-lane.md) and
//! [W19](../../../docs/src/future-work/volumes/lane-chunks.md) ask of a slice, built only as far as
//! X24 needs to time a lane write:
//!
//! - a **write** reads its head, then its blocks straight into one buffer for direct I/O behind the
//!   record's block, takes room in the journal (waiting for the tail if the log is full), writes the
//!   record in one write, and waits for the committer's next sync only if it is marked FUA. The
//!   record is then pending: readable from memory, handed to the applier, and answered `Written`;
//! - a **flush** waits for the committer's next sync, which covers every write whose journal write
//!   completed before it, so every write answered before the flush was sent;
//! - the **applier** ([`apply`]) lays records into their chunks by label in the background, syncs,
//!   and only then releases their journal room and drops them from memory;
//! - a **read** takes, for each block, the highest label among the pending records and the chunk's
//!   entry: from memory, from the chunk's unit (verified against the entry's checksum), or zeros with
//!   label `(0, 0)` and no device read;
//! - **stats** and **probe** are X8's: the counters, and the device's sync floor;
//! - a **forward** reads its peers, then its write as a write does, makes one `Write` frame of it
//!   for every peer, and journals the write here while it sends that frame to each peer on a lane
//!   of its own ([`peers`]); it is answered `Forwarded` once every position has answered or
//!   failed, each with its status and its time from the last payload byte read.
//!
//! A holder cuts every stripe by one [`Geometry`], fixed for its life
//! ([X25](../../../docs/src/future-work/volumes/spikes.md#x25-a-volume-pools-geometry)): a write or a
//! read past its stripe is refused, its chunks are that geometry's ([`chunk`]), an apply at 64 KiB
//! units reads the rest of each unit it lays a block into ([`apply`]), and a read verifies whole
//! units.
//!
//! A lane is a connection of its own, the product's mutual kTLS when certificates are given and plain
//! TCP when they are not, Nagle off either way, and carries one request at a time, as X8's do; the
//! holder's concurrency is its lanes'. The executor may be pinned to one cpu, and its I/O goes
//! through its own ring, as a slice's executor's would. No `RefCell` borrow is held across an await.

pub mod apply;
pub mod chunk;
pub mod io;
pub mod journal;
pub mod peers;

use std::cell::{Cell, RefCell};
use std::collections::HashMap;
use std::net::SocketAddr;
use std::os::fd::{AsRawFd, RawFd};
use std::path::{Path, PathBuf};
use std::rc::Rc;
use std::sync::Arc;
use std::time::Instant;

use color_eyre::eyre::{bail, eyre};
use futures::channel::mpsc;
use futures::future::join_all;
use futures::{AsyncReadExt, AsyncWriteExt};
use glommio::io::{DmaBuffer, DmaFile};
use glommio::net::{TcpListener, TcpStream};
use glommio::{CpuSet, ExecutorJoinHandle, LocalExecutorBuilder, Placement, PoolPlacement};
use rustls::ServerConfig;
use shoal::shared::tls::{peer_server_config, PeerTlsOptions};

use crate::wire::{
    self, ForwardHead, ForwardOut, Header, HolderStats, Kind, Label, Position, PositionStatus, ProbeOut, ReadHead,
    Request, WriteHead, BLOCK, HEADER_LEN, MAX_REQUEST, STRIPE_BYTES,
};
pub use crate::wire::Geometry;
use apply::Record;
use chunk::{Chunk, ChunkHeader, Entry};
use journal::{Committer, Ring};
use peers::Peers;

/// The shortest journal a holder runs with: the longest record, the largest write and its block
pub const MIN_RING: u64 = BLOCK + STRIPE_BYTES;

/// The file a probe overwrites, apart from everything measured
const PROBE_BYTES: u64 = 1 << 20;

/// How many times a read resolves a block whose unit failed its entry's checksum before refusing
const READ_TRIES: usize = 4;

/// How an apply round is made durable once its blocks are written in place
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum InPlaceSync {
    /// Every chunk the round wrote syncs by itself, as S6 has an apply
    Each,
    /// One flush covering every chunk the round wrote, X8's supplement
    ///
    /// The committer syncs a small file of its own: on XFS and ext4 an `fdatasync` flushes the
    /// device's cache even with nothing of its own to write
    /// ([X6](../../../docs/src/object-storage/device-store-ssd.md#what-the-probes-found)), so one
    /// flush covers every direct write into a chunk made whole that completed before it.
    Batch,
}

impl InPlaceSync {
    /// The way a name means
    ///
    /// # Arguments
    ///
    /// * `name` - `each` or `batch`
    #[must_use]
    pub fn from_name(name: &str) -> Option<Self> {
        match name {
            "each" => Some(InPlaceSync::Each),
            "batch" => Some(InPlaceSync::Batch),
            _ => None,
        }
    }

    /// The way's name
    #[must_use]
    pub fn name(&self) -> &'static str {
        match self {
            InPlaceSync::Each => "each",
            InPlaceSync::Batch => "batch",
        }
    }
}

/// How a holder is run
#[derive(Debug, Clone)]
pub struct HolderConf {
    /// Where it listens; port zero takes any free port, which [`spawn`] answers with
    pub listen: SocketAddr,
    /// The directory its journal and chunks go in, on the device it measures; absent or empty
    pub dir: PathBuf,
    /// The cpu its executor is pinned to, or none to leave it unbound
    pub cpu: Option<usize>,
    /// The length of the journal, at least [`MIN_RING`] and whole blocks
    pub ring_bytes: u64,
    /// The memory its executor's ring registers for I/O buffers
    pub io_memory: usize,
    /// How an apply round is made durable
    pub in_place: InPlaceSync,
    /// How it cuts every stripe, for its whole life
    pub geometry: Geometry,
    /// Its certificate and key and the authority its lanes' peers are signed by, or none for plain
    /// TCP
    pub tls: Option<PeerTlsOptions>,
}

/// What the holder counts as it goes, beside what its ring and committers count
#[derive(Default)]
struct Counters {
    /// Writes journalled and answered
    writes: Cell<u64>,
    /// Writes marked FUA
    fua_writes: Cell<u64>,
    /// Bytes written to the journal
    journal_bytes: Cell<u64>,
    /// Flushes answered
    flushes: Cell<u64>,
    /// Records applied and synced
    records_applied: Cell<u64>,
    /// Apply rounds
    apply_rounds: Cell<u64>,
    /// Blocks laid into chunks
    blocks_laid: Cell<u64>,
    /// Blocks applied records carried and did not lay
    blocks_skipped: Cell<u64>,
    /// Bytes written in place in chunks
    chunk_bytes: Cell<u64>,
    /// Chunks made whole
    chunks_made: Cell<u64>,
    /// Syncs of a chunk by itself
    chunk_syncs: Cell<u64>,
    /// Reads answered
    reads: Cell<u64>,
    /// Blocks answered from memory
    read_memory: Cell<u64>,
    /// Blocks answered from a chunk
    read_chunk: Cell<u64>,
    /// Blocks answered as zeros
    read_zeros: Cell<u64>,
    /// Device reads, a run each
    device_reads: Cell<u64>,
    /// Blocks resolved again after a checksum failed
    read_retries: Cell<u64>,
    /// Forwards answered
    forwards: Cell<u64>,
    /// Copies of forwarded writes sent whole to a peer
    forward_copies: Cell<u64>,
    /// Bytes of those copies
    forward_bytes: Cell<u64>,
    /// Positions of forwards not written
    forward_misses: Cell<u64>,
    /// Units an apply read before it wrote
    apply_reads: Cell<u64>,
    /// The bytes of those reads
    apply_read_bytes: Cell<u64>,
    /// The bytes reads asked the device for
    device_read_bytes: Cell<u64>,
}

/// Add to a counter
///
/// # Arguments
///
/// * `counter` - The counter
/// * `by` - How much
fn bump(counter: &Cell<u64>, by: u64) {
    counter.set(counter.get() + by);
}

/// Why a write was not answered `Written`
enum Fault {
    /// The frame cannot be right or could not be journalled: answered with why, then the lane ends
    Refused(String),
    /// The lane failed under it: nothing can be answered
    Lane(std::io::Error),
}

/// Everything one holder's executor holds
struct Holder {
    /// The journal's log of offsets
    ring: Ring,
    /// The journal
    journal: Rc<DmaFile>,
    /// What syncs the journal, for FUA writes and flushes
    committer: Rc<Committer>,
    /// How it cuts every stripe
    geometry: Geometry,
    /// Where the chunks are
    chunks_dir: PathBuf,
    /// Every chunk made, by volume and stripe
    chunks: RefCell<HashMap<(u64, u64), Rc<Chunk>>>,
    /// Records journalled and not yet applied and synced, by volume and stripe
    pending: RefCell<HashMap<(u64, u64), Vec<Rc<Record>>>>,
    /// How many records are pending
    pending_now: Cell<u64>,
    /// Where journalled records go to be applied
    applier: mpsc::UnboundedSender<Rc<Record>>,
    /// What covers an apply round with one flush, under `batch`
    in_place: Option<Rc<Committer>>,
    /// A file a probe overwrites
    probe: Rc<DmaFile>,
    /// The lanes forwards go on to peers by
    peers: Peers,
    /// What it has done
    counters: Counters,
}

/// Start a holder on an executor of its own, answering once it listens
///
/// # Arguments
///
/// * `conf` - How to run it
///
/// # Errors
///
/// When its directory holds anything, its journal is too short, its executor cannot be built, or it
/// fails before it listens.
pub fn spawn(conf: HolderConf) -> color_eyre::Result<(SocketAddr, ExecutorJoinHandle<color_eyre::Result<()>>)> {
    // nothing is ever wiped: a directory that holds anything is refused before any thread starts
    claim_dir(&conf.dir)?;
    if conf.ring_bytes < MIN_RING || conf.ring_bytes % BLOCK != 0 {
        bail!("a journal of {} bytes is not whole blocks of at least {MIN_RING}", conf.ring_bytes);
    }
    // the executor, and its blocking thread on the same cpu when it is pinned
    let mut builder = LocalExecutorBuilder::new(conf.cpu.map_or(Placement::Unbound, Placement::Fixed))
        .name("x24-holder")
        .io_memory(conf.io_memory)
        .ring_depth(256);
    if let Some(cpu) = conf.cpu {
        let online = CpuSet::online().map_err(|error| eyre!("the host's cpus: {error}"))?;
        builder = builder.blocking_thread_pool_placement(PoolPlacement::Custom(vec![
            online.filter(|location| location.cpu == cpu)
        ]));
    }
    let (ready, listening) = std::sync::mpsc::channel::<Result<SocketAddr, String>>();
    let handle = builder
        .spawn(move || async move { serve_all(conf, ready).await })
        .map_err(|error| eyre!("the holder's executor: {error}"))?;
    // the address it bound, or why it could not
    match listening.recv() {
        Ok(Ok(addr)) => Ok((addr, handle)),
        Ok(Err(error)) => Err(eyre!("the holder did not start: {error}")),
        Err(_) => match handle.join() {
            Ok(Err(error)) => Err(error.wrap_err("the holder ended before it listened")),
            Ok(Ok(())) => Err(eyre!("the holder ended before it listened")),
            Err(error) => Err(eyre!("the holder's executor ended before it listened: {error}")),
        },
    }
}

/// Run a holder until its process ends
///
/// # Arguments
///
/// * `conf` - How to run it
///
/// # Errors
///
/// When it cannot start or its executor ends with an error.
pub fn run(conf: HolderConf) -> color_eyre::Result<()> {
    // what it was asked to be, said once it listens
    let said = format!(
        "a {} byte journal in {}, {} stripes, {} applies, {}, cpu {}",
        conf.ring_bytes,
        conf.dir.display(),
        conf.geometry.name(),
        conf.in_place.name(),
        if conf.tls.is_some() { "kTLS lanes" } else { "plain TCP lanes" },
        conf.cpu.map_or_else(|| "unbound".to_string(), |cpu| cpu.to_string()),
    );
    let started = Instant::now();
    let (addr, handle) = spawn(conf)?;
    eprintln!("x24-holder: listening on {addr} after {:?}: {said}", started.elapsed());
    handle
        .join()
        .map_err(|error| eyre!("the holder's executor ended: {error}"))?
}

/// Take a directory that is absent or empty, refusing one that holds anything
///
/// # Arguments
///
/// * `dir` - The directory
///
/// # Errors
///
/// When the directory holds anything, is not a directory, or cannot be made.
fn claim_dir(dir: &Path) -> color_eyre::Result<()> {
    // an existing directory must be empty; an absent one is made
    match std::fs::read_dir(dir) {
        Ok(mut entries) => {
            if entries.next().is_some() {
                bail!(
                    "{} holds something: a holder takes only an absent or empty directory, so it never wipes one",
                    dir.display()
                );
            }
        }
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => std::fs::create_dir_all(dir)?,
        Err(error) => return Err(eyre!("reading {}: {error}", dir.display())),
    }
    std::fs::create_dir(dir.join("chunks"))?;
    Ok(())
}

/// Prepare the holder's files and listener, say where it listens, then accept lanes for as long as
/// the process lives
///
/// # Arguments
///
/// * `conf` - How the holder is run
/// * `ready` - Where the bound address, or why there is none, is sent
///
/// # Errors
///
/// When a file cannot be made, the TLS configs cannot be built or the listener cannot bind.
async fn serve_all(conf: HolderConf, ready: std::sync::mpsc::Sender<Result<SocketAddr, String>>) -> color_eyre::Result<()> {
    // every file written ahead and the listener bound before anyone is told it listens
    let (holder, listener, tls) = match prepare(&conf).await {
        Ok(prepared) => prepared,
        Err(error) => {
            let _ = ready.send(Err(format!("{error:#}")));
            return Err(error);
        }
    };
    let addr = listener.local_addr().map_err(|error| eyre!("the listener's address: {error}"))?;
    let _ = ready.send(Ok(addr));
    accept_loop(holder, listener, tls).await;
    Ok(())
}

/// Write the journal and the probe's file ahead, start the committers and the applier, and bind
///
/// # Arguments
///
/// * `conf` - How the holder is run
///
/// # Errors
///
/// When a file cannot be made, the TLS config cannot be built or the listener cannot bind.
async fn prepare(conf: &HolderConf) -> color_eyre::Result<(Rc<Holder>, TcpListener, Option<Arc<ServerConfig>>)> {
    // the lanes' TLS: this holder's leaf, and peers that chain to the authority, both ways
    let tls = match &conf.tls {
        Some(options) => Some(peer_server_config(options).map_err(|error| eyre!("the holder's tls: {error}"))?),
        None => None,
    };
    let peers = Peers::new(conf.tls.as_ref())?;
    // the journal and the probe's file written ahead, so their overwrites commit no metadata
    let journal = Rc::new(io::open(&conf.dir.join("journal"), true).await?);
    io::zero_fill(&journal, conf.ring_bytes).await;
    let probe = Rc::new(io::open(&conf.dir.join("probe"), true).await?);
    io::zero_fill(&probe, PROBE_BYTES).await;
    // the file a batched apply's flush syncs, which holds nothing anyone reads
    let in_place = match conf.in_place {
        InPlaceSync::Each => None,
        InPlaceSync::Batch => {
            let flush = Rc::new(io::open(&conf.dir.join("flush"), true).await?);
            io::zero_fill(&flush, BLOCK).await;
            Some(Committer::start(flush))
        }
    };
    // the holder, and its applier on a task of its own
    let (applier, records) = mpsc::unbounded();
    let holder = Rc::new(Holder {
        ring: Ring::new(conf.ring_bytes),
        committer: Committer::start(journal.clone()),
        journal,
        geometry: conf.geometry,
        chunks_dir: conf.dir.join("chunks"),
        chunks: RefCell::new(HashMap::new()),
        pending: RefCell::new(HashMap::new()),
        pending_now: Cell::new(0),
        applier,
        in_place,
        probe,
        peers,
        counters: Counters::default(),
    });
    glommio::spawn_local(apply::run(holder.clone(), records)).detach();
    let listener = TcpListener::bind(conf.listen).map_err(|error| eyre!("binding {}: {error}", conf.listen))?;
    Ok((holder, listener, tls))
}

/// Accept lanes for as long as the listener is open, each served on a task of its own
///
/// # Arguments
///
/// * `holder` - The holder
/// * `listener` - The listener
/// * `tls` - What the holder proves itself with and checks its peers against, or none for plain TCP
async fn accept_loop(holder: Rc<Holder>, listener: TcpListener, tls: Option<Arc<ServerConfig>>) {
    loop {
        let mut stream = match listener.accept().await {
            Ok(stream) => stream,
            Err(error) => {
                eprintln!("x24-holder: accept failed: {error}");
                continue;
            }
        };
        let holder = holder.clone();
        let tls = tls.clone();
        glommio::spawn_local(async move {
            // Nagle off before any handshake, as Shoal sets it, then the handshake and kTLS if asked
            let _ = io::set_nodelay(stream.as_raw_fd());
            let session = match &tls {
                Some(config) => match shoal::server::tls::accept(&mut stream, config).await {
                    Ok(session) => Some(session),
                    Err(error) => {
                        eprintln!("x24-holder: a TLS handshake failed: {error}");
                        return;
                    }
                },
                None => None,
            };
            if let Err(error) = serve(&holder, &mut stream).await {
                if error.kind() != std::io::ErrorKind::UnexpectedEof {
                    eprintln!("x24-holder: a lane ended: {error}");
                }
            }
            // the session outlives the socket's last byte
            drop(session);
        })
        .detach();
    }
}

/// Serve one lane: a request, its answer, and the next, until the peer closes it
///
/// # Arguments
///
/// * `holder` - The holder
/// * `stream` - The lane
///
/// # Errors
///
/// When the lane fails, or sends a frame that cannot be right, which is answered with why first.
async fn serve(holder: &Rc<Holder>, stream: &mut TcpStream) -> std::io::Result<()> {
    loop {
        // the next header, which a closed lane ends at
        let mut bytes = [0u8; HEADER_LEN];
        stream.read_exact(&mut bytes).await?;
        let header = match Header::decode(&bytes) {
            Ok(header) => header,
            Err(error) => return refuse(stream, error).await,
        };
        // a write's or a forward's blocks go straight to a buffer for direct I/O; anything else is
        // read whole
        let answer = if matches!(header.kind, Kind::Write | Kind::Forward) {
            let answered = if header.kind == Kind::Write {
                holder.write(stream, header.len).await
            } else {
                holder.forward(stream, header.len).await
            };
            match answered {
                Ok(answer) => answer,
                Err(Fault::Refused(why)) => return refuse(stream, why).await,
                Err(Fault::Lane(error)) => return Err(error),
            }
        } else {
            // a request's body is small, and bounded before it is read
            if header.len > MAX_REQUEST {
                return refuse(stream, format!("a {:?} body of {} bytes", header.kind, header.len)).await;
            }
            let mut body = vec![0u8; header.len as usize];
            stream.read_exact(&mut body).await?;
            match Request::decode(header.kind, &body) {
                Ok(request) => holder.answer(request, stream.as_raw_fd()).await,
                Err(error) => wire::frame(Kind::Error, error.as_bytes()),
            }
        };
        stream.write_all(&answer).await?;
    }
}

/// Answer a frame that cannot be right with why, then end its lane
///
/// # Arguments
///
/// * `stream` - The lane
/// * `why` - Why it was refused
///
/// # Errors
///
/// Always, naming why, so the lane ends.
async fn refuse(stream: &mut TcpStream, why: String) -> std::io::Result<()> {
    // the answer is a courtesy; the lane ends either way, since what follows cannot be framed
    let _ = stream.write_all(&wire::frame(Kind::Error, why.as_bytes())).await;
    Err(std::io::Error::new(std::io::ErrorKind::InvalidData, why))
}

/// Read a write's head and its blocks off a lane, the blocks straight into one buffer for direct
/// I/O behind the record's block, which is left for the journal to name
///
/// # Arguments
///
/// * `stream` - The lane, at the write's head
/// * `len` - The bytes of the head and its blocks
///
/// # Errors
///
/// When the head cannot be right or its blocks are not the rest of the body, refused with why, or
/// when the lane fails under it.
async fn read_write(stream: &mut TcpStream, len: u32) -> Result<(WriteHead, DmaBuffer), Fault> {
    // the head, refused whole if it cannot be right
    if (len as usize) < WriteHead::LEN {
        return Err(Fault::Refused(format!("a write of {len} bytes is shorter than its head")));
    }
    let mut bytes = [0u8; WriteHead::LEN];
    stream.read_exact(&mut bytes).await.map_err(Fault::Lane)?;
    let head = WriteHead::decode(&bytes).map_err(Fault::Refused)?;
    head.check_body(len).map_err(Fault::Refused)?;
    // the record's block and its blocks in one buffer for direct I/O, the blocks read straight in
    let mut buffer = glommio::allocate_dma_buffer(BLOCK as usize + head.payload_len());
    stream
        .read_exact(&mut buffer.as_bytes_mut()[BLOCK as usize..])
        .await
        .map_err(Fault::Lane)?;
    Ok((head, buffer))
}

/// The nanoseconds since a moment, saturating
///
/// # Arguments
///
/// * `since` - The moment
fn elapsed_ns(since: Instant) -> u64 {
    u64::try_from(since.elapsed().as_nanos()).unwrap_or(u64::MAX)
}

impl Holder {
    /// Journal a write and answer it: once written, or once synced when it is marked FUA
    ///
    /// # Arguments
    ///
    /// * `stream` - The lane, at the write's head
    /// * `len` - The frame's body length
    ///
    /// # Errors
    ///
    /// When the head cannot be right or the journal write fails, refused with why, or when the lane
    /// fails under it.
    async fn write(&self, stream: &mut TcpStream, len: u32) -> Result<Vec<u8>, Fault> {
        // the head and the blocks, within this holder's stripe, then the record journalled
        let (head, buffer) = read_write(stream, len).await?;
        self.geometry.check_run(head.first, head.blocks).map_err(Fault::Refused)?;
        self.journal_record(head, buffer).await.map_err(Fault::Refused)?;
        Ok(wire::frame(Kind::Written, &[]))
    }

    /// Journal a forward's write here and send it on to every peer it names, answering each
    /// position once every one has answered or failed
    ///
    /// # Arguments
    ///
    /// * `stream` - The lane, at the forward's head
    /// * `len` - The frame's body length
    ///
    /// # Errors
    ///
    /// When the forward's head or the write's cannot be right, refused with why, or when the lane
    /// fails under it. A journal write that fails here, or a peer that refuses or cannot be
    /// reached, is answered in its position instead.
    async fn forward(&self, stream: &mut TcpStream, len: u32) -> Result<Vec<u8>, Fault> {
        // the forward's fixed bytes, its peer count capped before its entries are sized by it
        if (len as usize) < ForwardHead::FIXED_LEN {
            return Err(Fault::Refused(format!("a forward frame of {len} bytes is shorter than its head")));
        }
        let mut fixed = [0u8; ForwardHead::FIXED_LEN];
        stream.read_exact(&mut fixed).await.map_err(Fault::Lane)?;
        let count = ForwardHead::peer_count(&fixed).map_err(Fault::Refused)?;
        let entries = count * ForwardHead::PEER_LEN;
        if (len as usize) < ForwardHead::FIXED_LEN + entries {
            return Err(Fault::Refused(format!("a forward frame of {len} bytes is shorter than its {count} peers")));
        }
        let mut bytes = vec![0u8; ForwardHead::FIXED_LEN + entries];
        bytes[..ForwardHead::FIXED_LEN].copy_from_slice(&fixed);
        stream
            .read_exact(&mut bytes[ForwardHead::FIXED_LEN..])
            .await
            .map_err(Fault::Lane)?;
        let forward = ForwardHead::decode(&bytes).map_err(Fault::Refused)?;
        // then the write, its head and blocks exactly as a write frame's body
        let rest = len - forward.encoded_len() as u32;
        let (head, buffer) = read_write(stream, rest).await?;
        forward.check_body(&head, len).map_err(Fault::Refused)?;
        self.geometry.check_run(head.first, head.blocks).map_err(Fault::Refused)?;
        // the moment the last payload byte was read, which every position is timed from
        let started = Instant::now();
        // one write frame for every peer, its blocks copied once out of the record's buffer
        let frame = wire::write_frame(&head, &buffer.as_bytes()[BLOCK as usize..]);
        // this holder's journal write and every peer's send, together
        let own = async {
            let journalled = self.journal_record(head, buffer).await;
            (journalled, elapsed_ns(started))
        };
        let sends = join_all(forward.peers.iter().map(|peer| {
            let frame = &frame;
            async move {
                let sent = self.peers.send(*peer, frame).await;
                (sent, elapsed_ns(started))
            }
        }));
        let ((journalled, own_ns), sent) = futures::join!(own, sends);
        // position 0 is this holder's, then each peer's in the order named
        let mut positions = Vec::with_capacity(1 + sent.len());
        positions.push(Position {
            status: match &journalled {
                Ok(()) => PositionStatus::Written,
                Err(why) => {
                    eprintln!("x24-holder: a forward's own write was refused: {why}");
                    PositionStatus::Refused
                }
            },
            took_ns: own_ns,
        });
        for (sent, took_ns) in sent {
            // a copy that went out whole counts, whatever the peer said of it
            if sent.wrote {
                bump(&self.counters.forward_copies, 1);
                bump(&self.counters.forward_bytes, frame.len() as u64);
            }
            positions.push(Position {
                status: sent.status,
                took_ns,
            });
        }
        let misses = positions
            .iter()
            .filter(|position| position.status != PositionStatus::Written)
            .count();
        bump(&self.counters.forward_misses, misses as u64);
        bump(&self.counters.forwards, 1);
        Ok(wire::frame(Kind::Forwarded, &ForwardOut { positions }.encode()))
    }

    /// Journal a record whose blocks are in its buffer behind its block: take its room, name it,
    /// write it, wait for the sync if it is marked FUA, then index it and hand it to the applier
    ///
    /// # Arguments
    ///
    /// * `head` - What the write names
    /// * `buffer` - The record's block, to be written here, then its blocks
    ///
    /// # Errors
    ///
    /// When the journal write fails, with why.
    async fn journal_record(&self, head: WriteHead, mut buffer: DmaBuffer) -> Result<(), String> {
        // its place in the journal, once the tail has left room, then its block naming it there
        let record_len = buffer.len();
        let slot = self.ring.take(record_len as u64).await;
        journal::record_block(&head, slot.start, &mut buffer.as_bytes_mut()[..BLOCK as usize]);
        let buffer = Rc::new(buffer);
        // one journal write, and the committer's next sync only for a write marked FUA
        if let Err(error) = self.journal.write_rc_at(buffer.clone(), slot.at).await {
            self.ring.release(slot.start);
            return Err(format!("the journal write failed: {error}"));
        }
        if head.fua() {
            self.committer.durable().await;
            bump(&self.counters.fua_writes, 1);
        }
        // pending: readable from memory at once, and handed to the applier
        let record = Rc::new(Record { head, slot, buffer });
        self.index(record.clone());
        self.applier.unbounded_send(record).expect("the applier listens");
        bump(&self.counters.writes, 1);
        bump(&self.counters.journal_bytes, record_len as u64);
        Ok(())
    }

    /// Answer a request that is not a write
    ///
    /// # Arguments
    ///
    /// * `request` - The request
    /// * `fd` - The lane's socket, which a stats answer says the TLS of
    async fn answer(&self, request: Request, fd: RawFd) -> Vec<u8> {
        match request {
            Request::Flush => {
                // the committer's next sync begins after every answered write's journal write ended
                self.committer.durable().await;
                bump(&self.counters.flushes, 1);
                wire::frame(Kind::Flushed, &[])
            }
            Request::Read(head) => self.read(head).await,
            Request::Stats => wire::frame(Kind::StatsOut, &self.stats(fd).encode()),
            Request::Probe { count } => wire::frame(Kind::ProbeOut, &self.probe(count).await.encode()),
        }
    }

    /// Keep a journalled record readable until its apply is synced
    ///
    /// # Arguments
    ///
    /// * `record` - The record
    fn index(&self, record: Rc<Record>) {
        // by its stripe, beside every other pending record of it
        let key = (record.head.volume, record.head.stripe);
        self.pending.borrow_mut().entry(key).or_default().push(record);
        bump(&self.pending_now, 1);
    }

    /// Drop a record from memory once its apply is synced
    ///
    /// # Arguments
    ///
    /// * `record` - The record
    fn unindex(&self, record: &Record) {
        // by its place in the log, which no other record shares
        let key = (record.head.volume, record.head.stripe);
        let mut pending = self.pending.borrow_mut();
        if let Some(records) = pending.get_mut(&key) {
            records.retain(|held| held.slot.start != record.slot.start);
            if records.is_empty() {
                pending.remove(&key);
            }
        }
        self.pending_now.set(self.pending_now.get().saturating_sub(1));
    }

    /// The chunk of a stripe, made whole first if this is its first apply
    ///
    /// Only the applier calls this, one round at a time, so a chunk is made once.
    ///
    /// # Arguments
    ///
    /// * `volume` - The volume
    /// * `stripe` - The stripe in it
    /// * `allocation` - The allocation count its first write carried
    async fn chunk_or_make(&self, volume: u64, stripe: u64, allocation: u32) -> Rc<Chunk> {
        // a chunk already made, with the borrow dropped before anything awaits
        let known = self.chunks.borrow().get(&(volume, stripe)).cloned();
        if let Some(chunk) = known {
            return chunk;
        }
        let header = ChunkHeader {
            volume,
            stripe,
            allocation,
        };
        let chunk = Rc::new(
            Chunk::make(&self.chunks_dir, self.geometry, header)
                .await
                .expect("a chunk is made whole"),
        );
        self.chunks.borrow_mut().insert((volume, stripe), chunk.clone());
        bump(&self.counters.chunks_made, 1);
        chunk
    }

    /// Answer a read: each block from the highest label among the pending records and its chunk
    ///
    /// # Arguments
    ///
    /// * `head` - What the read names
    async fn read(&self, head: ReadHead) -> Vec<u8> {
        // a run within this holder's stripe, refused by name otherwise
        if let Err(why) = self.geometry.check_run(head.first, head.blocks) {
            return wire::frame(Kind::Error, why.as_bytes());
        }
        let key = (head.volume, head.stripe);
        let count = head.blocks as usize;
        let mut labels = vec![Label::NONE; count];
        let mut bytes = vec![0u8; count * BLOCK as usize];
        // every block to resolve, then those whose unit failed its checksum again
        let mut todo: Vec<u32> = (head.first..head.first + head.blocks).collect();
        for _ in 0..READ_TRIES {
            let (chunk, disk) = self.resolve(key, head.first, &todo, &mut labels, &mut bytes);
            todo = match chunk {
                Some(chunk) if !disk.is_empty() => self.read_units(&chunk, head.first, &disk, &mut labels, &mut bytes).await,
                _ => Vec::new(),
            };
            if todo.is_empty() {
                break;
            }
            bump(&self.counters.read_retries, todo.len() as u64);
        }
        if !todo.is_empty() {
            let why = format!("{} blocks of {key:?} failed their checksums {READ_TRIES} times", todo.len());
            return wire::frame(Kind::Error, why.as_bytes());
        }
        bump(&self.counters.reads, 1);
        wire::read_out_frame(&labels, &bytes)
    }

    /// Resolve blocks from memory or as zeros where that is the highest label, and say which need
    /// their chunk's unit
    ///
    /// # Arguments
    ///
    /// * `key` - The volume and stripe
    /// * `first` - The read's first block
    /// * `todo` - The blocks to resolve, in rising order
    /// * `labels` - The read's labels, by block from its first
    /// * `bytes` - The read's bytes, by block from its first
    fn resolve(
        &self,
        key: (u64, u64),
        first: u32,
        todo: &[u32],
        labels: &mut [Label],
        bytes: &mut [u8],
    ) -> (Option<Rc<Chunk>>, Vec<(u32, Entry)>) {
        // the chunk and the pending records as they are now, no borrow kept past this step
        let chunk = self.chunks.borrow().get(&key).cloned();
        let pending = self.pending.borrow();
        let records = pending.get(&key);
        let mut disk = Vec::new();
        for &block in todo {
            let index = (block - first) as usize;
            let span = index * BLOCK as usize..(index + 1) * BLOCK as usize;
            let newest = records.and_then(|records| {
                records
                    .iter()
                    .filter(|record| record.head.covers(block))
                    .max_by_key(|record| record.head.label)
            });
            let entry = chunk.as_ref().map(|chunk| chunk.entry(block)).unwrap_or_default();
            match newest {
                // a record at the entry's label or above is answered from memory, since its apply
                // may not be synced yet
                Some(record) if record.head.label >= entry.label => {
                    labels[index] = record.head.label;
                    bytes[span].copy_from_slice(record.block(block));
                    bump(&self.counters.read_memory, 1);
                }
                // a block never written is zeros, with no device read
                _ if entry.label.is_none() => {
                    labels[index] = Label::NONE;
                    bytes[span].fill(0);
                    bump(&self.counters.read_zeros, 1);
                }
                // anything else is the chunk's unit
                _ => disk.push((block, entry)),
            }
        }
        (chunk, disk)
    }

/// Read the units a read's blocks are in from their chunk, a device read a run of neighbouring
    /// units, and keep each block whose unit matches its entry's checksum; answer the blocks to
    /// resolve again
    ///
    /// At 4 KiB units a block is its unit. At 64 KiB units a block's unit is read and verified whole,
    /// sixteen blocks for one, which is the read W16 weighs against the preferred geometry.
    ///
    /// # Arguments
    ///
    /// * `chunk` - The chunk
    /// * `first` - The read's first block
    /// * `disk` - The blocks to read with the entries they were resolved by, in rising order
    /// * `labels` - The read's labels, by block from its first
    /// * `bytes` - The read's bytes, by block from its first
    async fn read_units(
        &self,
        chunk: &Rc<Chunk>,
        first: u32,
        disk: &[(u32, Entry)],
        labels: &mut [Label],
        bytes: &mut [u8],
    ) -> Vec<u32> {
        let geometry = chunk.geometry;
        let unit_len = geometry.unit_bytes() as usize;
        // the units the blocks are in, rising and each once, each run of neighbouring units one
        // device read, every read issued together
        let mut units: Vec<u32> = disk.iter().map(|(block, _)| geometry.unit_of(*block)).collect();
        units.dedup();
        let runs = apply::runs(&units);
        let reads = join_all(
            runs.iter()
                .map(|(start, count)| chunk.file.read_at_aligned(geometry.unit_at(*start), *count as usize * unit_len)),
        )
        .await;
        bump(&self.counters.device_reads, runs.len() as u64);
        bump(&self.counters.device_read_bytes, (units.len() * unit_len) as u64);
        // each unit's bytes by its number, a read that failed leaving its units out
        let mut held: HashMap<u32, &[u8]> = HashMap::with_capacity(units.len());
        for ((start, count), read) in runs.iter().zip(&reads) {
            let Ok(read) = read else { continue };
            for offset in 0..*count {
                let at = offset as usize * unit_len;
                if let Some(unit) = read.get(at..at + unit_len) {
                    held.insert(start + offset, unit);
                }
            }
        }
        // each block kept if its unit matches the checksum its entry named, each unit checked once,
        // else resolved again
        let mut verified: HashMap<u32, bool> = HashMap::with_capacity(units.len());
        let mut again = Vec::new();
        for &(block, entry) in disk {
            let unit = geometry.unit_of(block);
            let found = held.get(&unit).copied().filter(|bytes| {
                *verified
                    .entry(unit)
                    .or_insert_with(|| shoal::shared::checksum::crc64(bytes) == entry.crc)
            });
            match found {
                Some(unit_bytes) => {
                    let at = (block - unit * geometry.unit_blocks()) as usize * BLOCK as usize;
                    let index = (block - first) as usize;
                    labels[index] = entry.label;
                    bytes[index * BLOCK as usize..(index + 1) * BLOCK as usize]
                        .copy_from_slice(&unit_bytes[at..at + BLOCK as usize]);
                    bump(&self.counters.read_chunk, 1);
                }
                None => again.push(block),
            }
        }
        again
    }

    /// The holder's counters, as a lane asks for them
    ///
    /// # Arguments
    ///
    /// * `fd` - The lane's socket
    fn stats(&self, fd: RawFd) -> HolderStats {
        let counters = &self.counters;
        HolderStats {
            writes: counters.writes.get(),
            fua_writes: counters.fua_writes.get(),
            journal_bytes: counters.journal_bytes.get(),
            journal_syncs: self.committer.counts.syncs.get(),
            journal_synced: self.committer.counts.records.get(),
            flushes: counters.flushes.get(),
            records_applied: counters.records_applied.get(),
            apply_rounds: counters.apply_rounds.get(),
            blocks_laid: counters.blocks_laid.get(),
            blocks_skipped: counters.blocks_skipped.get(),
            chunk_bytes: counters.chunk_bytes.get(),
            chunks_made: counters.chunks_made.get(),
            chunk_syncs: counters.chunk_syncs.get(),
            in_place_syncs: self.in_place.as_ref().map_or(0, |committer| committer.counts.syncs.get()),
            reads: counters.reads.get(),
            read_memory: counters.read_memory.get(),
            read_chunk: counters.read_chunk.get(),
            read_zeros: counters.read_zeros.get(),
            device_reads: counters.device_reads.get(),
            read_retries: counters.read_retries.get(),
            ring_waits: self.ring.waits(),
            ring_high_water: self.ring.high_water(),
            ring_bytes: self.ring.len(),
            pending_now: self.pending_now.get(),
            exec_cpu_ns: io::thread_cpu_ns(),
            ktls: u64::from(io::is_ktls(fd)),
            batched: u64::from(self.in_place.is_some()),
            forwards: counters.forwards.get(),
            forward_copies: counters.forward_copies.get(),
            forward_bytes: counters.forward_bytes.get(),
            forward_misses: counters.forward_misses.get(),
            peer_lanes: self.peers.opened(),
            stripe_blocks: u64::from(self.geometry.stripe_blocks()),
            unit_blocks: u64::from(self.geometry.unit_blocks()),
            apply_reads: counters.apply_reads.get(),
            apply_read_bytes: counters.apply_read_bytes.get(),
            device_read_bytes: counters.device_read_bytes.get(),
        }
    }

    /// The device's sync floor: a 4 KiB overwrite and its sync, `count` times one after another
    ///
    /// # Arguments
    ///
    /// * `count` - How many, capped by the wire
    async fn probe(&self, count: u32) -> ProbeOut {
        // one block of zeros, overwritten at successive offsets of a file written ahead
        let mut block = glommio::allocate_dma_buffer(BLOCK as usize);
        block.as_bytes_mut().fill(0);
        let block = Rc::new(block);
        let mut took = Vec::with_capacity(count.max(1) as usize);
        for index in 0..u64::from(count.max(1)) {
            let started = Instant::now();
            let at = (index * BLOCK) % PROBE_BYTES;
            if self.probe.write_rc_at(block.clone(), at).await.is_err() || self.probe.fdatasync().await.is_err() {
                break;
            }
            took.push(u64::try_from(started.elapsed().as_nanos()).unwrap_or(u64::MAX));
        }
        took.sort_unstable();
        ProbeOut {
            p50_ns: took.get(took.len() / 2).copied().unwrap_or(0),
            max_ns: took.last().copied().unwrap_or(0),
        }
    }
}
