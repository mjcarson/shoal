//! X24's writer: lane writes numbered, fanned out to every holder or forwarded through one,
//! flushed every N, timed, and read back
//!
//! A lane's write is answered at its slowest holder, and every copy the host sends goes on its one
//! link, so a single holder's figure would mislead
//! ([X24](../../docs/src/future-work/volumes/spikes.md#x24-one-4-kib-write-three-ways)). This is the
//! writer x24-run times: closed-loop workers at a depth, each taking the next write number and
//! sending that write one of two ways ([W17](../../docs/src/future-work/volumes/writer-lane.md)):
//!
//! - **fan**: the same `Write` frame to every holder together, the write answered at the slowest;
//! - **forward**: one `Forward` frame to one holder (`via`), which journals it and sends it on to
//!   the rest, answered once every position has answered or failed, each with its time from the
//!   last payload byte the via holder read. A position the answer says was not written is a miss,
//!   and only the writer marks it.
//!
//! **Write-through** sets FUA on every write; **write-back** sets none, and the worker whose write
//! number is a multiple of the flush interval flushes every holder directly once its write is
//! answered, one small frame and one hop under both ways of sending, timed apart.
//!
//! A write's label is the writer number and its write number, and everything else about it comes
//! from that number alone: its stripe and first block from `mix(write ^ seed)` ([`place`]), its
//! bytes from its label ([`crate::bytes`]). So a run is replayed from its numbers after the fact
//! ([`expected`]), and its read back checks every block it wrote at every holder without the
//! writer keeping anything. The writer number defaults to the Unix time in milliseconds, so a later
//! run on the same holders outranks an earlier one, as a takeover would.
//!
//! Around the run each holder's counters are read before and after (`HolderStats::since`), its
//! device bytes a byte reported, and its `ring_waits` warned on when not zero, since then a write
//! waited on the applies (the note `x24-holders-ring-waits-on-its-applies`). The host's link
//! counters are read too when an interface is named.
//!
//! [X25](../../docs/src/future-work/volumes/spikes.md#x25-a-volume-pools-geometry) adds three things
//! to price a holder's [`Geometry`]: the writer is told the holders' geometry and refuses a holder
//! that reports another, so its places fall within their stripes and its read back reads a 4 MiB
//! stripe in pieces of [`BLOCKS`]; **fill** places write numbers in order over the volume, so a
//! run of `stripes × stripe blocks ÷ blocks` writes preconditions every block of it once; and the
//! **read** op times reads in place of writes, each of `blocks` from a place drawn as a write's is,
//! sent to the holders in turn and checked against the label it answered with.

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::fmt;
use std::net::SocketAddr;
use std::str::FromStr;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

use color_eyre::eyre::{bail, eyre, WrapErr};
use futures::future::join_all;
use serde::Serialize;
use shoal::shared::tls::PeerTlsOptions;

use crate::bytes::{make_block, mix};
use crate::lane::{LaneTls, Pool};
use crate::stats::{fmt as figure, Samples, Summary};
use crate::wire::{
    made_forward_frame, made_write_frame, ForwardHead, ForwardOut, Geometry, HolderStats, Kind, Label, PositionStatus,
    ReadHead, WriteHead, BLOCK, BLOCKS, FUA, MAX_PEERS,
};

/// How long the writer waits for every holder's applies to settle before reading its counters
const SETTLE: Duration = Duration::from_secs(120);

/// How many mismatches or errors a report spells out; the rest are only counted
const SPELLED: usize = 10;

/// A holder as the writer names it: `name=addr`
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct HolderAddr {
    /// What the report calls it
    pub name: String,
    /// Where it listens, which a forward names it to its peers by too
    pub addr: SocketAddr,
}

impl FromStr for HolderAddr {
    type Err = String;

    /// A holder from `name=addr`
    ///
    /// # Arguments
    ///
    /// * `text` - The holder as given
    fn from_str(text: &str) -> Result<Self, String> {
        // a name, an equals sign and an address, the name never empty
        let (name, addr) = text
            .split_once('=')
            .ok_or_else(|| format!("a holder is name=addr, not {text}"))?;
        if name.is_empty() {
            return Err(format!("a holder's name is empty in {text}"));
        }
        let addr = addr
            .parse::<SocketAddr>()
            .map_err(|error| format!("{addr} is not an address and a port: {error}"))?;
        Ok(HolderAddr {
            name: name.to_string(),
            addr,
        })
    }
}

impl fmt::Display for HolderAddr {
    /// The holder as it is given: `name=addr`
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}={}", self.name, self.addr)
    }
}

/// How a write reaches its holders
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Sending {
    /// The same frame to every holder together, answered at the slowest
    Fan,
    /// One frame to one holder, which journals it and sends it on to the rest
    Forward,
}

impl Sending {
    /// The way a name means
    ///
    /// # Arguments
    ///
    /// * `name` - `fan` or `forward`
    #[must_use]
    pub fn from_name(name: &str) -> Option<Self> {
        match name {
            "fan" => Some(Sending::Fan),
            "forward" => Some(Sending::Forward),
            _ => None,
        }
    }

    /// The way's name
    #[must_use]
    pub fn name(&self) -> &'static str {
        match self {
            Sending::Fan => "fan",
            Sending::Forward => "forward",
        }
    }
}

/// When a write is durable
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Mode {
    /// Every write marked FUA, answered once each holder's journal sync covers it
    Through,
    /// No write marked FUA; a flush of every holder every N writes
    Back,
}

impl Mode {
    /// The mode a name means
    ///
    /// # Arguments
    ///
    /// * `name` - `through` or `back`
    #[must_use]
    pub fn from_name(name: &str) -> Option<Self> {
        match name {
            "through" => Some(Mode::Through),
            "back" => Some(Mode::Back),
            _ => None,
        }
    }

    /// The mode's name
    #[must_use]
    pub fn name(&self) -> &'static str {
        match self {
            Mode::Through => "through",
            Mode::Back => "back",
        }
    }
}

/// Where a run's write numbers land
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Placing {
    /// Each at a stripe and a first block drawn from its number ([`place`])
    Random,
    /// In order over the volume, each the next `blocks` ([`fill_place`]), wrapping past its end
    Fill,
}

impl Placing {
    /// The placing a name means
    ///
    /// # Arguments
    ///
    /// * `name` - `random` or `fill`
    #[must_use]
    pub fn from_name(name: &str) -> Option<Self> {
        match name {
            "random" => Some(Placing::Random),
            "fill" => Some(Placing::Fill),
            _ => None,
        }
    }

    /// The placing's name
    #[must_use]
    pub fn name(&self) -> &'static str {
        match self {
            Placing::Random => "random",
            Placing::Fill => "fill",
        }
    }
}

/// What a run times
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Op {
    /// Writes, sent one of two ways and read back after
    Write,
    /// Reads of what an earlier run wrote, each from one holder in turn
    Read,
}

impl Op {
    /// The op a name means
    ///
    /// # Arguments
    ///
    /// * `name` - `write` or `read`
    #[must_use]
    pub fn from_name(name: &str) -> Option<Self> {
        match name {
            "write" => Some(Op::Write),
            "read" => Some(Op::Read),
            _ => None,
        }
    }

    /// The op's name
    #[must_use]
    pub fn name(&self) -> &'static str {
        match self {
            Op::Write => "write",
            Op::Read => "read",
        }
    }
}

/// How a writer is run
#[derive(Debug, Clone)]
pub struct WriterConf {
    /// The holders, in the order positions are reported
    pub holders: Vec<HolderAddr>,
    /// How a write reaches them
    pub sending: Sending,
    /// The holder a forward goes to, by its place in `holders`
    pub via: usize,
    /// When a write is durable
    pub mode: Mode,
    /// Under write-back, a flush of every holder after each write whose number is a multiple of
    /// this; zero for none
    pub flush_every: u64,
    /// How many writes are in flight: one a worker
    pub depth: usize,
    /// The writer number every write's label carries
    pub writer_number: u64,
    /// What a write's place is drawn from with its number
    pub seed: u64,
    /// The volume every write names
    pub volume: u64,
    /// How many stripes the writes land in
    pub stripes: u64,
    /// The blocks of every write or read, 1 to [`BLOCKS`]
    pub blocks: u32,
    /// How the holders cut every stripe, which each must report
    pub geometry: Geometry,
    /// Where write numbers land
    pub placing: Placing,
    /// What the run times
    pub op: Op,
    /// How long from the first write before answers are counted
    pub warmup: Duration,
    /// How long answers are counted after the warm-up
    pub window: Duration,
    /// The writes to send at most, which ends a run before its window does
    pub writes: Option<u64>,
    /// Whether every block written is read back from every holder after the run
    pub read_back: bool,
    /// The host's interface whose byte counters are read around the run
    pub iface: Option<String>,
    /// The writer's leaf, key and authority, or none for plain TCP
    pub tls: Option<PeerTlsOptions>,
}

impl WriterConf {
    /// Refuse a configuration no run could make sense of
    ///
    /// # Errors
    ///
    /// When there are no holders or two share a name, the blocks are not within a stripe, there are
    /// no stripes or no depth, a forward names too many peers or a via holder that is not one, a
    /// flush interval is given to write-through, no write is asked for, a fill's writes do not
    /// tile a stripe, or reads are asked of a forward or a fill.
    pub fn check(&self) -> color_eyre::Result<()> {
        // holders, each named once
        if self.holders.is_empty() {
            bail!("a writer needs at least one holder");
        }
        let names: BTreeSet<&str> = self.holders.iter().map(|holder| holder.name.as_str()).collect();
        if names.len() != self.holders.len() {
            bail!("two holders share a name");
        }
        // a write within a stripe, somewhere to land and something in flight
        if self.blocks == 0 || self.blocks > BLOCKS || self.blocks > self.geometry.stripe_blocks() {
            bail!("a write of {} blocks is not 1 to {BLOCKS}", self.blocks);
        }
        // a fill tiles every stripe with whole writes, and reads go to one holder from a drawn place
        if self.placing == Placing::Fill && self.geometry.stripe_blocks() % self.blocks != 0 {
            bail!(
                "a fill of {}-block writes does not tile a {} stripe of {} blocks",
                self.blocks,
                self.geometry,
                self.geometry.stripe_blocks()
            );
        }
        if self.op == Op::Read && (self.sending == Sending::Forward || self.placing == Placing::Fill) {
            bail!("reads go to one holder at a time from places drawn as random writes'");
        }
        if self.stripes == 0 || self.depth == 0 {
            bail!("a run needs at least one stripe and a depth of one");
        }
        // a forward's peers within the wire's cap, through a holder that is one
        if self.sending == Sending::Forward {
            if self.holders.len() - 1 > MAX_PEERS as usize {
                bail!("a forward names at most {MAX_PEERS} peers, not {}", self.holders.len() - 1);
            }
            if self.via >= self.holders.len() {
                bail!("the via holder {} is not one of {}", self.via, self.holders.len());
            }
        }
        // a flush is write-back's, and a run sends something
        if self.mode == Mode::Through && self.flush_every != 0 {
            bail!("a flush every N writes is write-back's; a write-through write is durable when answered");
        }
        if self.writes == Some(0) {
            bail!("a run of no writes");
        }
        Ok(())
    }

    /// A write's head, from its number alone
    ///
    /// # Arguments
    ///
    /// * `write` - The write number, from one
    #[must_use]
    pub fn head(&self, write: u64) -> WriteHead {
        // its place, its label, and FUA under write-through
        let (stripe, first) = match self.placing {
            Placing::Random => place(self.seed, self.stripes, self.geometry.stripe_blocks(), self.blocks, write),
            Placing::Fill => fill_place(self.stripes, self.geometry.stripe_blocks(), self.blocks, write),
        };
        let mut head = WriteHead::new(self.volume, stripe, first, self.blocks, Label::new(self.writer_number, write));
        if self.mode == Mode::Through {
            head.flags = FUA;
        }
        head
    }

    /// The bytes of one write's blocks
    #[must_use]
    pub fn write_bytes(&self) -> u64 {
        u64::from(self.blocks) * BLOCK
    }

    /// The holder at each position of a write's answer: every holder in order when fanned out; the
    /// via holder, then the rest in order, when forwarded
    #[must_use]
    pub fn positions(&self) -> Vec<usize> {
        match self.sending {
            Sending::Fan => (0..self.holders.len()).collect(),
            Sending::Forward => std::iter::once(self.via)
                .chain((0..self.holders.len()).filter(|holder| *holder != self.via))
                .collect(),
        }
    }
}

/// Where a write lands, from its number alone: its stripe, and its first block in the stripe
///
/// # Arguments
///
/// * `seed` - What every write's place is drawn from
/// * `stripes` - How many stripes the writes land in
/// * `stripe_blocks` - The blocks of a stripe, the holders' geometry's
/// * `blocks` - The blocks of a write, 1 to a stripe's
/// * `write` - The write number
#[must_use]
pub fn place(seed: u64, stripes: u64, stripe_blocks: u32, blocks: u32, write: u64) -> (u64, u32) {
    // one draw: its low bits pick the stripe and its high bits the first block, the run kept within
    // the stripe
    let draw = mix(write ^ seed);
    let stripe = draw % stripes;
    let first = ((draw >> 32) % u64::from(stripe_blocks - blocks + 1)) as u32;
    (stripe, first)
}

/// Where a fill's write lands: write numbers in order over the volume, each the next run of
/// `blocks`, stripe after stripe, wrapping past the last
///
/// # Arguments
///
/// * `stripes` - How many stripes the volume has
/// * `stripe_blocks` - The blocks of a stripe, which `blocks` divides
/// * `blocks` - The blocks of a write
/// * `write` - The write number, from one
#[must_use]
pub fn fill_place(stripes: u64, stripe_blocks: u32, blocks: u32, write: u64) -> (u64, u32) {
    // the writes a stripe takes, then the write's stripe and its run in it
    let per_stripe = u64::from(stripe_blocks / blocks);
    let index = write - 1;
    let stripe = (index / per_stripe) % stripes;
    let first = (index % per_stripe) as u32 * blocks;
    (stripe, first)
}

/// The label every block a run wrote must hold: writes 1 to `last` replayed, the highest label of
/// those covering each block, by stripe and block
///
/// # Arguments
///
/// * `conf` - How the run was configured
/// * `last` - The last write number it sent
#[must_use]
pub fn expected(conf: &WriterConf, last: u64) -> HashMap<(u64, u32), Label> {
    let mut out = HashMap::new();
    for write in 1..=last {
        // every block the write covered takes its label where it is the highest
        let head = conf.head(write);
        for block in head.first..head.first + head.blocks {
            let held = out.entry((head.stripe, block)).or_insert(head.label);
            *held = (*held).max(head.label);
        }
    }
    out
}

/// When answers are counted
#[derive(Debug, Clone, Copy)]
struct Window {
    /// When the warm-up ends
    from: Instant,
    /// When counting ends, and the workers stop
    end: Instant,
}

impl Window {
    /// A window whose warm-up starts now
    ///
    /// # Arguments
    ///
    /// * `warmup` - How long before answers are counted
    /// * `window` - How long they are counted after
    fn starting_now(warmup: Duration, window: Duration) -> Self {
        let from = Instant::now() + warmup;
        Window {
            from,
            end: from + window,
        }
    }

    /// Whether a moment is inside the window
    ///
    /// # Arguments
    ///
    /// * `at` - The moment
    fn holds(&self, at: Instant) -> bool {
        at >= self.from && at <= self.end
    }
}

/// What the workers share
struct Run {
    /// How the run is configured
    conf: WriterConf,
    /// A pool of lanes a holder, in the configuration's order
    pools: Vec<Arc<Pool>>,
    /// The peers a forward names: every holder but the via one, in order
    forward: ForwardHead,
    /// The holder at each position of an answer
    positions: Vec<usize>,
    /// The next write number
    next: AtomicU64,
    /// When answers are counted
    window: Window,
}

/// What a worker saw, merged into the run's at its end
struct Tally {
    /// Writes answered whole inside the window
    counted: u64,
    /// Every write answered, warm-up and tail included, whatever it was answered
    completed: u64,
    /// When the last write counted was answered
    last_counted: Option<Instant>,
    /// Every whole write's latency inside the window
    latency: Samples,
    /// Each position's answer inside the window, a set a position
    positions: Vec<Samples>,
    /// Every flush's latency inside the window
    flush: Samples,
    /// Flushes sent, a round to every holder each
    flushes: u64,
    /// Writes some holder did not take, and flushes some holder failed
    failures: u64,
    /// Positions missed, a count a holder
    misses: Vec<u64>,
    /// The first few failures, as they were said
    errors: Vec<String>,
}

impl Tally {
    /// An empty tally for a run of some holders
    ///
    /// # Arguments
    ///
    /// * `holders` - How many holders
    fn new(holders: usize) -> Self {
        Tally {
            counted: 0,
            completed: 0,
            last_counted: None,
            latency: Samples::default(),
            positions: vec![Samples::default(); holders],
            flush: Samples::default(),
            flushes: 0,
            failures: 0,
            misses: vec![0; holders],
            errors: Vec::new(),
        }
    }

    /// Keep a failure's words, if few are kept yet
    ///
    /// # Arguments
    ///
    /// * `error` - What was said
    fn error(&mut self, error: String) {
        if self.errors.len() < SPELLED {
            self.errors.push(error);
        }
    }

    /// Add another worker's tally to this one
    ///
    /// # Arguments
    ///
    /// * `other` - The worker's tally
    fn merge(&mut self, other: Tally) {
        // the counts, the latest counted answer, every set and every miss
        self.counted += other.counted;
        self.completed += other.completed;
        self.last_counted = self.last_counted.max(other.last_counted);
        self.latency.extend(&other.latency);
        for (mine, theirs) in self.positions.iter_mut().zip(&other.positions) {
            mine.extend(theirs);
        }
        self.flush.extend(&other.flush);
        self.flushes += other.flushes;
        self.failures += other.failures;
        for (mine, theirs) in self.misses.iter_mut().zip(&other.misses) {
            *mine += theirs;
        }
        for error in other.errors {
            self.error(error);
        }
    }
}

/// One holder's part of a run
#[derive(Debug, Clone, Serialize)]
pub struct HolderReport {
    /// Its name
    pub name: String,
    /// Where it listens
    pub addr: String,
    /// Its position in an answer: 0 is the via holder's when forwarded
    pub position: usize,
    /// Its answers inside the window: from the send to its answer when fanned out, or from the via
    /// holder's last payload byte to its answer when forwarded
    pub answer: Summary,
    /// Writes it did not take, as the writer marked them
    pub misses: u64,
    /// The bytes of the writes it journalled over the run: its `writes` by a write's bytes
    pub bytes_written: u64,
    /// Its journal and chunk bytes over those bytes
    pub device_bytes_per_byte: f64,
    /// The bytes of the reads it answered over the run: its `reads` by a read's bytes
    pub bytes_read: u64,
    /// What it asked its device to read a byte: an apply's unit reads over the bytes written for
    /// writes, and its reads' units over the bytes read for reads
    pub device_read_bytes_per_byte: f64,
    /// Writes that waited for its journal's tail, which then timed its applies
    pub ring_waits: u64,
    /// Every counter it reported, over the run (`HolderStats::since`)
    pub stats: BTreeMap<String, u64>,
}

/// The host's link over the run
#[derive(Debug, Clone, Serialize)]
pub struct LinkReport {
    /// The interface
    pub iface: String,
    /// Bytes it sent
    pub tx_bytes: u64,
    /// Bytes it received
    pub rx_bytes: u64,
    /// Bytes sent a byte written: every write completed, warm-up and tail included
    pub tx_per_byte: f64,
    /// Bytes received a byte written
    pub rx_per_byte: f64,
}

/// What the read back found
#[derive(Debug, Clone, Serialize)]
pub struct ReadBack {
    /// The stripes the run touched, each read whole from every holder
    pub stripes: u64,
    /// The holders read
    pub holders: u64,
    /// The blocks checked, every holder's
    pub blocks: u64,
    /// The blocks this run wrote, a holder's
    pub written: u64,
    /// Blocks whose label or bytes were not what the replay says, and reads that failed
    pub mismatches: u64,
    /// The first few, as they were found
    pub first: Vec<String>,
}

/// What a run did
#[derive(Debug, Clone, Serialize)]
pub struct Report {
    /// What it timed: `write` or `read`
    pub op: &'static str,
    /// How the holders cut every stripe
    pub geometry: &'static str,
    /// Where write numbers landed: `random` or `fill`
    pub placing: &'static str,
    /// How writes reached the holders
    pub sending: &'static str,
    /// When a write was durable
    pub mode: &'static str,
    /// The holder forwards went to, when forwarded
    pub via: Option<String>,
    /// The writer number every label carried
    pub writer_number: u64,
    /// What a write's place was drawn from
    pub seed: u64,
    /// The volume
    pub volume: u64,
    /// The stripes the writes landed in
    pub stripes: u64,
    /// The blocks of a write
    pub blocks: u32,
    /// The bytes of a write
    pub write_bytes: u64,
    /// Writes in flight
    pub depth: usize,
    /// The flush interval under write-back, zero for none
    pub flush_every: u64,
    /// The warm-up asked for, in seconds
    pub warmup_secs: f64,
    /// The window asked for, in seconds
    pub window_secs: f64,
    /// The last write number sent, or read number for reads: every one from 1 to it was sent
    pub writes: u64,
    /// Every write answered, warm-up and tail included
    pub completed: u64,
    /// Writes answered whole inside the window
    pub counted: u64,
    /// The seconds they are counted over: the window, or to the last counted answer when the run
    /// ended sooner
    pub secs: f64,
    /// Writes a second inside the window
    pub iops: f64,
    /// Bytes written a second inside the window, a holder's
    pub bytes_per_sec: f64,
    /// Every whole write's latency inside the window, answered at its slowest position
    pub latency: Summary,
    /// Every flush's, a round to every holder, inside the window
    pub flush: Summary,
    /// Flushes sent
    pub flushes: u64,
    /// Writes some holder did not take, and flushes some holder failed
    pub failures: u64,
    /// The first few failures, as they were said
    pub errors: Vec<String>,
    /// Each holder's part, in the configuration's order
    pub holders: Vec<HolderReport>,
    /// The host's link, when an interface was named
    pub link: Option<LinkReport>,
    /// What the read back found, unless it was skipped
    pub read_back: Option<ReadBack>,
    /// What a reader must know before quoting a figure
    pub warnings: Vec<String>,
}

impl Report {
    /// Whether every write was taken by every holder and read back as written
    #[must_use]
    pub fn passed(&self) -> bool {
        // no failure, no miss, and no mismatch when it was read back
        self.failures == 0
            && self.holders.iter().all(|holder| holder.misses == 0)
            && self.read_back.as_ref().is_none_or(|read| read.mismatches == 0)
    }

    /// The report as lines for a person
    #[must_use]
    pub fn show(&self) -> String {
        let mut out = Vec::new();
        // what was run
        let flush = if self.flush_every == 0 {
            String::new()
        } else {
            format!(", a flush every {}", self.flush_every)
        };
        let via = self.via.as_ref().map(|via| format!(" through {via}")).unwrap_or_default();
        let blocks = if self.blocks == 1 { "1 block".to_string() } else { format!("{} blocks", self.blocks) };
        if self.op == Op::Read.name() {
            out.push(format!(
                "x24-writer: reads of {} stripes: {} reads of {blocks} ({} bytes) at depth {}",
                self.geometry, self.writes, self.write_bytes, self.depth
            ));
        } else {
            out.push(format!(
                "x24-writer: {}{via}, write-{}{flush}, {} placed over {} stripes: {} writes of {blocks} ({} bytes) at depth {}, writer {}",
                self.sending,
                self.mode,
                self.placing,
                self.geometry,
                self.writes,
                self.write_bytes,
                self.depth,
                self.writer_number
            ));
        }
        // what the window counted
        out.push(format!(
            "  {} counted over {} s: {} a second, {} MB/s a holder; {} answered in all",
            self.counted,
            figure(self.secs),
            figure(self.iops),
            figure(self.bytes_per_sec / 1e6),
            self.completed
        ));
        out.push(format!("  {:<5}  {}", self.op, self.latency.show()));
        if self.flushes > 0 {
            out.push(format!("  flush  {} ({} sent)", self.flush.show(), self.flushes));
        }
        // each holder
        for holder in &self.holders {
            out.push(format!(
                "  {} (position {}): {}; {} misses; {} device bytes written and {} read a byte; {} ring waits",
                holder.name,
                holder.position,
                holder.answer.show(),
                holder.misses,
                figure(holder.device_bytes_per_byte),
                figure(holder.device_read_bytes_per_byte),
                holder.ring_waits
            ));
        }
        // the link, the read back, the failures and the warnings
        if let Some(link) = &self.link {
            out.push(format!(
                "  {}: {} bytes sent and {} received a byte written",
                link.iface,
                figure(link.tx_per_byte),
                figure(link.rx_per_byte)
            ));
        }
        if let Some(read) = &self.read_back {
            out.push(format!(
                "  read back: {} stripes from {} holders, {} blocks, {} written by this run, {} mismatches",
                read.stripes, read.holders, read.blocks, read.written, read.mismatches
            ));
            out.extend(read.first.iter().map(|line| format!("    {line}")));
        }
        if self.failures > 0 {
            out.push(format!("  {} failures", self.failures));
            out.extend(self.errors.iter().map(|line| format!("    {line}")));
        }
        out.extend(self.warnings.iter().map(|line| format!("  warning: {line}")));
        out.join("\n")
    }
}

/// Run a writer: open the lanes, read the counters, drive the workers to the window's end or the
/// last write, settle the holders, read the counters again, and read every block back
///
/// # Arguments
///
/// * `conf` - How the writer is run
///
/// # Errors
///
/// When the configuration cannot be run, a holder cannot be reached for its lanes or its counters,
/// or the link's counters cannot be read. A write, flush or read a holder fails is reported, not
/// returned.
pub async fn run(conf: WriterConf) -> color_eyre::Result<Report> {
    conf.check()?;
    // a pool of lanes a holder, one a worker, every lane opened before anything is timed
    let tls = conf.tls.as_ref().map(LaneTls::load).transpose()?;
    let mut pools = Vec::with_capacity(conf.holders.len());
    for holder in &conf.holders {
        let pool = Pool::open(&holder.name, holder.addr, conf.depth, tls.as_ref())
            .await
            .wrap_err_with(|| format!("opening lanes to {holder}"))?;
        pools.push(Arc::new(pool));
    }
    // what each holder had done, and what the host's link had carried, before the first write; a
    // holder that cuts its stripes another way than this run's would refuse its places
    let before = stats_of(&pools).await?;
    for (holder, stats) in conf.holders.iter().zip(&before) {
        let theirs = Geometry::from_blocks(stats.stripe_blocks, stats.unit_blocks);
        if theirs != Some(conf.geometry) {
            bail!(
                "{} cuts stripes of {} blocks into units of {}, not {}'s",
                holder.name,
                stats.stripe_blocks,
                stats.unit_blocks,
                conf.geometry
            );
        }
    }
    let link_before = conf.iface.as_deref().map(link_bytes).transpose()?;
    // the forward's peers, each position's holder, and the window, which starts now
    let positions = conf.positions();
    let forward = ForwardHead::new(positions[1..].iter().map(|holder| conf.holders[*holder].addr).collect());
    let run = Arc::new(Run {
        window: Window::starting_now(conf.warmup, conf.window),
        conf: conf.clone(),
        pools: pools.clone(),
        forward,
        positions,
        next: AtomicU64::new(1),
    });
    // every worker to its end, each tally merged
    let workers: Vec<_> = (0..conf.depth)
        .map(|_| match conf.op {
            Op::Write => tokio::spawn(drive(run.clone())),
            Op::Read => tokio::spawn(drive_reads(run.clone())),
        })
        .collect();
    let mut tally = Tally::new(conf.holders.len());
    for worker in workers {
        tally.merge(worker.await.map_err(|error| eyre!("a worker ended: {error}"))?);
    }
    let link_after = conf.iface.as_deref().map(link_bytes).transpose()?;
    // every number taken up to the last write asked for was sent
    let last = (run.next.load(Ordering::Relaxed) - 1).min(conf.writes.unwrap_or(u64::MAX));
    // every apply settled, then what each holder did over the run
    let mut warnings = Vec::new();
    let after = settled(&pools, &mut warnings).await?;
    let read_back = if conf.read_back && conf.op == Op::Write {
        Some(read_back(&conf, &pools, last).await)
    } else {
        None
    };
    Ok(report(&conf, &run, tally, last, &before, &after, link_before.zip(link_after), read_back, warnings))
}

/// Drive one worker: take the next write number, make its frame, send it, count its answer, flush
/// when its number says to, until the window ends or the writes run out
///
/// # Arguments
///
/// * `run` - What the workers share
async fn drive(run: Arc<Run>) -> Tally {
    let conf = &run.conf;
    let mut tally = Tally::new(conf.holders.len());
    loop {
        // the window's end or the last write ends a worker, so a number taken is always sent
        if Instant::now() >= run.window.end {
            break;
        }
        let write = run.next.fetch_add(1, Ordering::Relaxed);
        if conf.writes.is_some_and(|writes| write > writes) {
            break;
        }
        // the write's frame, made before its clock starts
        let head = conf.head(write);
        let frame = match conf.sending {
            Sending::Fan => made_write_frame(&head),
            Sending::Forward => made_forward_frame(&run.forward, &head),
        };
        // sent one way or the other, each position's answer or why it has none
        let started = Instant::now();
        let answers = match conf.sending {
            Sending::Fan => send_fan(&run.pools, &frame, started).await,
            Sending::Forward => send_forward(&run, &frame).await,
        };
        let done = Instant::now();
        tally.completed += 1;
        let counted = run.window.holds(done);
        // each position: its time inside the window, or a miss marked at its holder
        let mut whole = true;
        for (position, answer) in answers.into_iter().enumerate() {
            let holder = run.positions[position];
            match answer {
                Ok(took) if counted => tally.positions[position].push(took),
                Ok(_) => (),
                Err(why) => {
                    whole = false;
                    tally.misses[holder] += 1;
                    tally.error(format!("write {write} at {}: {why}", conf.holders[holder].name));
                }
            }
        }
        // a whole write counts its latency, a write with a miss is a failure
        if !whole {
            tally.failures += 1;
        } else if counted {
            tally.latency.push(done - started);
            tally.counted += 1;
            tally.last_counted = Some(done);
        }
        // write-back's flush, by the worker whose number is a multiple of the interval, once answered
        if conf.mode == Mode::Back && conf.flush_every != 0 && write % conf.flush_every == 0 {
            flush(&run, &mut tally).await;
        }
    }
    tally
}

/// Drive one reader: take the next read number, read its blocks from the holder whose turn it is,
/// check each against the label it was answered with, and count it, until the window ends or the
/// reads run out
///
/// A block read must hold a label, since a read run follows a fill, and that label's bytes.
///
/// # Arguments
///
/// * `run` - What the workers share
async fn drive_reads(run: Arc<Run>) -> Tally {
    let conf = &run.conf;
    let mut tally = Tally::new(conf.holders.len());
    loop {
        // the window's end or the last read ends a worker, so a number taken is always sent
        if Instant::now() >= run.window.end {
            break;
        }
        let read = run.next.fetch_add(1, Ordering::Relaxed);
        if conf.writes.is_some_and(|reads| read > reads) {
            break;
        }
        // its place drawn as a random write's, and its holder in turn
        let (stripe, first) = place(conf.seed, conf.stripes, conf.geometry.stripe_blocks(), conf.blocks, read);
        let holder = ((read - 1) % conf.holders.len() as u64) as usize;
        let head = ReadHead::new(conf.volume, stripe, first, conf.blocks);
        let started = Instant::now();
        let answered = run.pools[holder].read(&head).await;
        let done = Instant::now();
        tally.completed += 1;
        // every block labelled and holding its label's bytes, or the read is a failure
        let wrong = match answered {
            Ok(blocks) => blocks.iter().enumerate().find_map(|(offset, (label, bytes))| {
                let block = first + offset as u32;
                if label.is_none() {
                    Some(format!("stripe {stripe} block {block} holds no label: the volume was not filled there"))
                } else if *bytes != make_block(conf.volume, stripe, *label, block) {
                    Some(format!("stripe {stripe} block {block} holds {label} with other bytes"))
                } else {
                    None
                }
            }),
            Err(error) => Some(format!("{error:#}")),
        };
        match wrong {
            Some(why) => {
                tally.failures += 1;
                tally.error(format!("read {read} at {}: {why}", conf.holders[holder].name));
            }
            None if run.window.holds(done) => {
                tally.latency.push(done - started);
                tally.positions[holder].push(done - started);
                tally.counted += 1;
                tally.last_counted = Some(done);
            }
            None => (),
        }
    }
    tally
}

/// Send a write to every holder together: each position's time from the send to its answer
///
/// # Arguments
///
/// * `pools` - A pool a holder
/// * `frame` - The write's frame
/// * `started` - When its clock started
async fn send_fan(pools: &[Arc<Pool>], frame: &[u8], started: Instant) -> Vec<Result<Duration, String>> {
    // every holder at once, each timed to its own answer
    join_all(pools.iter().map(|pool| async move {
        pool.call(frame, Kind::Written)
            .await
            .map(|_| started.elapsed())
            .map_err(|error| format!("{error:#}"))
    }))
    .await
}

/// Send a write through the via holder: each position's time as the via holder answered it, or why
/// it was not written
///
/// # Arguments
///
/// * `run` - What the workers share
/// * `frame` - The forward's frame
async fn send_forward(run: &Run, frame: &[u8]) -> Vec<Result<Duration, String>> {
    let count = run.positions.len();
    let via = &run.pools[run.conf.via];
    // one frame, answered with every position or not at all
    let answered = match via.call(frame, Kind::Forwarded).await {
        Ok(body) => ForwardOut::decode(&body, count).map_err(|error| format!("{}'s forward: {error}", via.name)),
        Err(error) => Err(format!("{error:#}")),
    };
    match answered {
        Ok(out) => out
            .positions
            .iter()
            .map(|position| match position.status {
                PositionStatus::Written => Ok(Duration::from_nanos(position.took_ns)),
                status => Err(format!("{} after {} µs", status.name(), position.took_ns / 1_000)),
            })
            .collect(),
        Err(why) => vec![Err(why); count],
    }
}

/// Flush every holder directly, timed apart from any write
///
/// # Arguments
///
/// * `run` - What the workers share
/// * `tally` - The worker's tally
async fn flush(run: &Run, tally: &mut Tally) {
    // one small frame to each holder at once, one hop under either way of sending
    let started = Instant::now();
    let flushed = join_all(run.pools.iter().map(|pool| pool.flush())).await;
    let done = Instant::now();
    tally.flushes += 1;
    // a holder that failed one is a failure; the round's latency counts inside the window
    let mut whole = true;
    for (holder, flushed) in flushed.into_iter().enumerate() {
        if let Err(error) = flushed {
            whole = false;
            tally.error(format!("a flush of {}: {error:#}", run.conf.holders[holder].name));
        }
    }
    if !whole {
        tally.failures += 1;
    } else if run.window.holds(done) {
        tally.flush.push(done - started);
    }
}

/// Every holder's counters, in order
///
/// # Arguments
///
/// * `pools` - A pool a holder
///
/// # Errors
///
/// When a holder cannot be asked.
async fn stats_of(pools: &[Arc<Pool>]) -> color_eyre::Result<Vec<HolderStats>> {
    join_all(pools.iter().map(|pool| pool.stats())).await.into_iter().collect()
}

/// Every holder's counters once nothing is pending at any, or once the wait runs out, which is
/// warned on
///
/// # Arguments
///
/// * `pools` - A pool a holder
/// * `warnings` - Where a holder still pending is said
///
/// # Errors
///
/// When a holder cannot be asked.
async fn settled(pools: &[Arc<Pool>], warnings: &mut Vec<String>) -> color_eyre::Result<Vec<HolderStats>> {
    let deadline = Instant::now() + SETTLE;
    loop {
        // asked again until every applier has caught up, or the wait is over
        let stats = stats_of(pools).await?;
        let pending: Vec<_> = pools
            .iter()
            .zip(&stats)
            .filter(|(_, stats)| stats.pending_now != 0)
            .map(|(pool, stats)| format!("{} has {} records pending", pool.name, stats.pending_now))
            .collect();
        if pending.is_empty() {
            return Ok(stats);
        }
        if Instant::now() >= deadline {
            warnings.push(format!("after {} s {}: its chunk bytes are short", SETTLE.as_secs(), pending.join(", ")));
            return Ok(stats);
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
}

/// The bytes an interface has sent and received
///
/// # Arguments
///
/// * `iface` - The interface
///
/// # Errors
///
/// When its counters cannot be read.
fn link_bytes(iface: &str) -> color_eyre::Result<(u64, u64)> {
    // the kernel's two counters, each a decimal line
    let read = |counter: &str| -> color_eyre::Result<u64> {
        let path = format!("/sys/class/net/{iface}/statistics/{counter}");
        let text = std::fs::read_to_string(&path).wrap_err_with(|| format!("reading {path}"))?;
        text.trim().parse().wrap_err_with(|| format!("{path} holds {text:?}"))
    };
    Ok((read("tx_bytes")?, read("rx_bytes")?))
}

/// Read every stripe the run touched whole from every holder, and check each block against the
/// replay: a block written by this run holds its label and its bytes, and any other holds a label
/// below this writer's and that label's bytes, or zeros
///
/// # Arguments
///
/// * `conf` - How the run was configured
/// * `pools` - A pool a holder
/// * `last` - The last write number the run sent
async fn read_back(conf: &WriterConf, pools: &[Arc<Pool>], last: u64) -> ReadBack {
    // the replay, and the stripes it touched
    let expected = expected(conf, last);
    let stripes: BTreeSet<u64> = expected.keys().map(|(stripe, _)| *stripe).collect();
    // every holder read at once, its stripes one after another
    let checks = join_all(pools.iter().map(|pool| check_holder(conf, pool, &expected, &stripes))).await;
    let mut read = ReadBack {
        stripes: stripes.len() as u64,
        holders: pools.len() as u64,
        blocks: 0,
        written: expected.len() as u64,
        mismatches: 0,
        first: Vec::new(),
    };
    for (blocks, mismatches) in checks {
        read.blocks += blocks;
        read.mismatches += mismatches.len() as u64;
        read.first.extend(mismatches.into_iter().take(SPELLED.saturating_sub(read.first.len())));
    }
    read
}

/// Check one holder's stripes against the replay: the blocks checked, and what did not match
///
/// # Arguments
///
/// * `conf` - How the run was configured
/// * `pool` - The holder's lanes
/// * `expected` - The label each block written must hold
/// * `stripes` - The stripes to read
async fn check_holder(
    conf: &WriterConf,
    pool: &Arc<Pool>,
    expected: &HashMap<(u64, u32), Label>,
    stripes: &BTreeSet<u64>,
) -> (u64, Vec<String>) {
    // any label of this writer is at least its first write's
    let floor = Label::new(conf.writer_number, 1);
    let mut checked = 0;
    let mut mismatches = Vec::new();
    let stripe_blocks = conf.geometry.stripe_blocks();
    for &stripe in stripes {
        // the whole stripe, in reads of at most a run's blocks
        let mut blocks = Vec::with_capacity(stripe_blocks as usize);
        let mut failed = false;
        for first in (0..stripe_blocks).step_by(BLOCKS as usize) {
            let count = BLOCKS.min(stripe_blocks - first);
            match pool.read(&ReadHead::new(conf.volume, stripe, first, count)).await {
                Ok(piece) => blocks.extend(piece),
                Err(error) => {
                    mismatches.push(format!("{}'s read of stripe {stripe} from {first} failed: {error:#}", pool.name));
                    failed = true;
                    break;
                }
            }
        }
        if failed {
            continue;
        }
        for (block, (label, bytes)) in blocks.iter().enumerate() {
            let block = block as u32;
            checked += 1;
            // what the block must be: this run's label and bytes, or something older and its own
            let wrong = match expected.get(&(stripe, block)) {
                Some(want) if label != want => Some(format!("holds {label} where {want} was written last")),
                Some(want) if *bytes != make_block(conf.volume, stripe, *want, block) => {
                    Some(format!("holds {want} with other bytes"))
                }
                Some(_) => None,
                None if *label >= floor => Some(format!("holds {label}, which this run never wrote there")),
                None if label.is_none() && bytes.iter().any(|byte| *byte != 0) => {
                    Some("holds no label and bytes that are not zeros".to_string())
                }
                None if !label.is_none() && *bytes != make_block(conf.volume, stripe, *label, block) => {
                    Some(format!("holds {label} with other bytes"))
                }
                None => None,
            };
            if let Some(wrong) = wrong {
                mismatches.push(format!("{} stripe {stripe} block {block} {wrong}", pool.name));
            }
        }
    }
    (checked, mismatches)
}

/// The run's report from its tally and the counters around it
///
/// # Arguments
///
/// * `conf` - How the run was configured
/// * `run` - What the workers shared
/// * `tally` - What they saw
/// * `last` - The last write number sent
/// * `before` - Each holder's counters before the first write
/// * `after` - Each holder's counters once settled
/// * `link` - The host's link counters before and after, when an interface was named
/// * `read_back` - What the read back found, unless it was skipped
/// * `warnings` - What was warned on already
#[allow(clippy::too_many_arguments)]
fn report(
    conf: &WriterConf,
    run: &Run,
    tally: Tally,
    last: u64,
    before: &[HolderStats],
    after: &[HolderStats],
    link: Option<((u64, u64), (u64, u64))>,
    read_back: Option<ReadBack>,
    mut warnings: Vec<String>,
) -> Report {
    // the window counted, to its end or to the last counted answer if the run ended sooner
    let secs = tally
        .last_counted
        .map_or(0.0, |last| last.min(run.window.end).saturating_duration_since(run.window.from).as_secs_f64());
    let per_sec = |count: f64| if secs > 0.0 { count / secs } else { 0.0 };
    // each holder: its answers, its misses, and what it did over the run
    let holders: Vec<HolderReport> = conf
        .holders
        .iter()
        .enumerate()
        .map(|(index, holder)| {
            let position = run.positions.iter().position(|at| *at == index).expect("every holder has a position");
            let did = after[index].since(&before[index]);
            let bytes_written = did.writes * conf.write_bytes();
            let device = (did.journal_bytes + did.chunk_bytes) as f64;
            let bytes_read = did.reads * conf.write_bytes();
            let (device_read, asked) = match conf.op {
                Op::Write => (did.apply_read_bytes, bytes_written),
                Op::Read => (did.device_read_bytes, bytes_read),
            };
            if did.ring_waits != 0 {
                warnings.push(format!(
                    "{} waited for its journal's tail {} times: its writes timed its applies, so quote it apart",
                    holder.name, did.ring_waits
                ));
            }
            HolderReport {
                name: holder.name.clone(),
                addr: holder.addr.to_string(),
                position,
                answer: tally.positions[position].summary(),
                misses: tally.misses[index],
                bytes_written,
                device_bytes_per_byte: if bytes_written == 0 { 0.0 } else { device / bytes_written as f64 },
                bytes_read,
                device_read_bytes_per_byte: if asked == 0 { 0.0 } else { device_read as f64 / asked as f64 },
                ring_waits: did.ring_waits,
                stats: HolderStats::NAMES
                    .iter()
                    .zip(did.fields())
                    .map(|(name, value)| ((*name).to_string(), value))
                    .collect(),
            }
        })
        .collect();
    // the host's link a byte written, every write completed counted
    let written = (tally.completed * conf.write_bytes()) as f64;
    let link = conf.iface.clone().zip(link).map(|(iface, ((tx0, rx0), (tx1, rx1)))| {
        let (tx_bytes, rx_bytes) = (tx1.saturating_sub(tx0), rx1.saturating_sub(rx0));
        LinkReport {
            iface,
            tx_bytes,
            rx_bytes,
            tx_per_byte: if written > 0.0 { tx_bytes as f64 / written } else { 0.0 },
            rx_per_byte: if written > 0.0 { rx_bytes as f64 / written } else { 0.0 },
        }
    });
    Report {
        op: conf.op.name(),
        geometry: conf.geometry.name(),
        placing: conf.placing.name(),
        sending: conf.sending.name(),
        mode: conf.mode.name(),
        via: (conf.sending == Sending::Forward).then(|| conf.holders[conf.via].name.clone()),
        writer_number: conf.writer_number,
        seed: conf.seed,
        volume: conf.volume,
        stripes: conf.stripes,
        blocks: conf.blocks,
        write_bytes: conf.write_bytes(),
        depth: conf.depth,
        flush_every: conf.flush_every,
        warmup_secs: conf.warmup.as_secs_f64(),
        window_secs: conf.window.as_secs_f64(),
        writes: last,
        completed: tally.completed,
        counted: tally.counted,
        secs,
        iops: per_sec(tally.counted as f64),
        bytes_per_sec: per_sec((tally.counted * conf.write_bytes()) as f64),
        latency: tally.latency.summary(),
        flush: tally.flush.summary(),
        flushes: tally.flushes,
        failures: tally.failures,
        errors: tally.errors,
        holders,
        link,
        read_back,
        warnings,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A writer's configuration over three holders, writes of four blocks over four stripes
    ///
    /// # Arguments
    ///
    /// * `sending` - How writes reach the holders
    fn conf(sending: Sending) -> WriterConf {
        WriterConf {
            holders: ["a=127.0.0.1:13500", "b=127.0.0.1:13501", "c=127.0.0.1:13502"]
                .iter()
                .map(|holder| holder.parse().expect("a holder"))
                .collect(),
            sending,
            via: 1,
            mode: Mode::Back,
            flush_every: 32,
            depth: 16,
            writer_number: 7,
            seed: 0x5EED,
            volume: 1,
            stripes: 4,
            blocks: 4,
            geometry: Geometry::OneMib4k,
            placing: Placing::Random,
            op: Op::Write,
            warmup: Duration::ZERO,
            window: Duration::from_secs(60),
            writes: Some(512),
            read_back: true,
            iface: None,
            tls: None,
        }
    }

    /// A write's place is within its stripe and the stripes, and the same each time it is drawn
    #[test]
    fn a_writes_place_is_its_numbers_alone() {
        for stripe_blocks in [BLOCKS, 1024] {
            for blocks in [1, 4, 255, BLOCKS] {
                for write in 1..=2_000 {
                    let (stripe, first) = place(0x5EED, 8, stripe_blocks, blocks, write);
                    assert!(stripe < 8, "write {write}");
                    assert!(first + blocks <= stripe_blocks, "write {write} of {blocks} from {first}");
                    assert_eq!(place(0x5EED, 8, stripe_blocks, blocks, write), (stripe, first), "drawn again");
                }
            }
        }
        // a whole stripe's write starts at its first block, a 4 MiB stripe's writes reach past its
        // first quarter, and another seed moves the writes
        assert_eq!(place(1, 8, BLOCKS, BLOCKS, 9).1, 0);
        assert!((1..=64).any(|write| place(1, 8, 1024, 1, write).1 >= BLOCKS));
        let moved =
            (1..=64).filter(|write| place(1, 1 << 20, BLOCKS, 1, *write) != place(2, 1 << 20, BLOCKS, 1, *write));
        assert!(moved.count() > 60);
        // a head carries its label, and FUA only under write-through
        let back = conf(Sending::Fan);
        let head = back.head(5);
        assert_eq!(head.label, Label::new(7, 5));
        assert_eq!((head.stripe, head.first), place(0x5EED, 4, BLOCKS, 4, 5));
        assert!(!head.fua());
        let through = WriterConf {
            mode: Mode::Through,
            flush_every: 0,
            ..back
        };
        assert!(through.head(5).fua());
    }

    /// A fill covers every block of the volume exactly once, in order, at each geometry, and wraps
    /// past the last stripe
    #[test]
    fn a_fill_covers_every_block_once() {
        for geometry in Geometry::ALL {
            for blocks in [1, 16, BLOCKS] {
                let fill = WriterConf {
                    geometry,
                    blocks,
                    placing: Placing::Fill,
                    stripes: 3,
                    ..conf(Sending::Fan)
                };
                assert!(fill.check().is_ok(), "{geometry} of {blocks}");
                // every write of one pass, each block taken by one write
                let writes = 3 * u64::from(geometry.stripe_blocks() / blocks);
                let mut covered = BTreeMap::new();
                for write in 1..=writes {
                    let head = fill.head(write);
                    for block in head.first..head.first + head.blocks {
                        assert!(covered.insert((head.stripe, block), write).is_none(), "{geometry} block twice");
                    }
                }
                assert_eq!(covered.len() as u64, 3 * u64::from(geometry.stripe_blocks()));
                // the replay of a fill is every block at the write that covered it
                let replay = expected(&fill, writes);
                assert_eq!(replay.len(), covered.len());
                for (block, label) in replay {
                    assert_eq!(label.write, covered[&block], "{geometry} {block:?}");
                }
                // in order: the first write opens the first stripe and the last closes the last
                assert_eq!((fill.head(1).stripe, fill.head(1).first), (0, 0));
                let last = fill.head(writes);
                assert_eq!((last.stripe, last.first + last.blocks), (2, geometry.stripe_blocks()));
                // and past the volume's end it wraps to its start
                assert_eq!((fill.head(writes + 1).stripe, fill.head(writes + 1).first), (0, 0));
            }
        }
    }

    /// The replay gives every block the highest label among the writes covering it, and nothing
    /// to a block no write covered
    #[test]
    fn the_replay_is_the_highest_write_over_each_block() {
        let conf = conf(Sending::Fan);
        let expected = expected(&conf, 512);
        // every block checked against every write, by brute force
        for stripe in 0..conf.stripes {
            for block in 0..BLOCKS {
                let highest = (1..=512u64)
                    .map(|write| conf.head(write))
                    .filter(|head| head.stripe == stripe && head.covers(block))
                    .map(|head| head.label)
                    .max();
                assert_eq!(expected.get(&(stripe, block)).copied(), highest, "stripe {stripe} block {block}");
            }
        }
        // a shorter run is a prefix of the longer
        let shorter = super::expected(&conf, 100);
        assert!(shorter.len() <= expected.len());
        assert!(shorter.values().all(|label| label.write <= 100));
        assert!(super::expected(&conf, 0).is_empty());
    }

    /// A holder is `name=addr`, and anything else is refused
    #[test]
    fn a_holder_is_a_name_and_an_address() {
        let holder: HolderAddr = "h1=172.16.2.4:13500".parse().expect("a holder");
        assert_eq!(holder.name, "h1");
        assert_eq!(holder.addr, "172.16.2.4:13500".parse::<SocketAddr>().expect("an address"));
        assert_eq!(holder.to_string(), "h1=172.16.2.4:13500");
        let v6: HolderAddr = "h2=[fd00::5]:13500".parse().expect("an IPv6 holder");
        assert!(v6.addr.is_ipv6());
        for bad in ["172.16.2.4:13500", "=172.16.2.4:13500", "h1=172.16.2.4", "h1=titan:13500", "h1="] {
            assert!(bad.parse::<HolderAddr>().is_err(), "{bad}");
        }
    }

    /// A configuration no run could make sense of is refused, and positions put the via holder first
    #[test]
    fn a_configuration_is_checked_and_positions_follow_the_sending() {
        let fan = conf(Sending::Fan);
        assert!(fan.check().is_ok());
        assert_eq!(fan.positions(), vec![0, 1, 2]);
        assert!(WriterConf { op: Op::Read, ..fan.clone() }.check().is_ok());
        assert!(WriterConf { geometry: Geometry::FourMib64k, placing: Placing::Fill, blocks: BLOCKS, ..fan.clone() }
            .check()
            .is_ok());
        let forward = conf(Sending::Forward);
        assert!(forward.check().is_ok());
        assert_eq!(forward.positions(), vec![1, 0, 2]);
        // each refusal
        let mut twice = fan.clone();
        twice.holders[1].name = "a".to_string();
        let through = WriterConf {
            mode: Mode::Through,
            ..fan.clone()
        };
        let far = WriterConf { via: 3, ..forward.clone() };
        let mut crowded = forward.clone();
        crowded.holders = (0..=MAX_PEERS + 1)
            .map(|index| format!("h{index}=127.0.0.1:{}", 13_500 + index).parse().expect("a holder"))
            .collect();
        for refused in [
            WriterConf { holders: Vec::new(), ..fan.clone() },
            twice,
            WriterConf { blocks: 0, ..fan.clone() },
            WriterConf { blocks: BLOCKS + 1, ..fan.clone() },
            WriterConf { stripes: 0, ..fan.clone() },
            WriterConf { depth: 0, ..fan.clone() },
            WriterConf { writes: Some(0), ..fan.clone() },
            WriterConf { placing: Placing::Fill, blocks: 3, ..fan.clone() },
            WriterConf { op: Op::Read, ..forward.clone() },
            WriterConf { op: Op::Read, placing: Placing::Fill, ..fan.clone() },
            through,
            far,
            crowded,
        ] {
            assert!(refused.check().is_err(), "{refused:?}");
        }
    }
}
