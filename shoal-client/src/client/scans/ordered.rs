//! A client's ordered scan ([F167](../../../../../docs/src/features/client-ordered-scan.md))
//!
//! An ordered scan reads one placement value's partitions of a declared table, in their declared order
//! between two order values, from the order index of each tablet the value spreads over, through ordered
//! pages ([F166](../../../../../docs/src/features/ordered-pages.md)). Each of its tablets is read by a scan of
//! its own over that one tablet, through the same driver every scan takes, so its routing, floors, barriers,
//! refusals and patience are a scan's; this module merges them. A tablet's pages come one after another, each
//! past the position the last left, so each tablet's entries come in order, and the merge hands out the
//! least of every tablet's next, past its tablet's two bytes, waiting while any tablet not finished has none
//! in hand.
//!
//! # Invariants
//!
//! **No entry is handed out while a tablet that is not finished has none in hand**, so a spread's entries
//! go out in order across its tablets, each once.
//!
//! **A checkpoint names the last encoding handed out**: every tablet not finished goes on past it, its
//! tablet's bytes and the rest of the encoding, so a scan resumed from it hands out exactly what is left.
//!
//! **A page's facts are its tablet's page's own**: where that one page was asked and what it handed out, kept
//! only once a caller asks to keep them, so a scan whose caller never takes them holds none
//! ([item 451](../../../../docs/src/appendix/resolved/ordered-pages-recorded-by-tablet.md)).

use std::collections::VecDeque;
use std::time::Duration;

use rkyv::bytecheck::CheckBytes;
use rkyv::util::AlignedVec;
use rkyv::Archive;
use shoal_proto::client::Errors;
use shoal_proto::shared::order::{OrderedTable, ORDER_TABLET_BYTES};
use shoal_proto::shared::ordered::{ordered_fingerprint, OrderedSpec};
use shoal_proto::shared::partitions::{PartitionValidator, PartitionedRow};
use shoal_proto::shared::placement::tablet_range;
use shoal_proto::shared::levels::LatencyLevel;
use shoal_proto::shared::protocol::read::{ReadLevel, SessionToken};
use shoal_proto::shared::protocol::scan::{
    OrderedPage, PageExpect, RowsPage, ScanBody, ScanCursor, ScanFloor, ScanIdentity, ScanTarget, ScanToken,
    TabletSet, SCAN_DEFAULT_ANSWER_BYTES, SCAN_DEFAULT_ROWS,
};
use shoal_proto::shared::protocol::ProtocolError;
use shoal_proto::shared::identity::TableId;
use shoal_proto::shared::queries::{OrderedScan, ScanSpec, ShqlOrdered, TableScan};
use shoal_proto::shared::responses::ArchivedGetRows;
use shoal_proto::shared::scan_lanes::Prefer;
use shoal_proto::shared::traits::{QuerySupport, RkyvSupport, ShoalProjection, ShoalTableSupport};
use uuid::Uuid;

use super::{PageFacts, PageReader, Scan, ScanOf, ScanStats};
use crate::client::Shoal;

/// An entry or a row an ordered page handed out, beside its encoding, which the merge orders by
type Keyed<T> = (Vec<u8>, T);

/// One page a tablet of an ordered scan read, for a tool that records where an ordered scan's pages were
/// answered ([item 451](../../../../docs/src/appendix/resolved/ordered-pages-recorded-by-tablet.md))
///
/// An ordered scan hands out its tablets' entries merged, so what it hands out at a time is no one page; each of
/// these is one tablet's page, as the scan of that tablet read it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct OrderedPageFacts {
    /// What the page was: the node it was asked of, when, and the tablet it read
    pub facts: PageFacts,
    /// The entries or rows it handed out
    pub rows: u64,
    /// The bytes its answer's body held, as its scan counts them
    pub bytes: u64,
}

/// An ordered scan about to be started: what it reads, and how its pages are asked
pub struct OrderedBuilder<'a, S: QuerySupport, T> {
    /// The client
    client: &'a Shoal<S>,
    /// The table it reads
    table: TableId,
    /// The table's name
    table_name: &'static str,
    /// Each tablet the placement value spreads over and its bounds, from inclusive to exclusive
    tablets: Vec<(u16, Vec<u8>, Vec<u8>)>,
    /// Its bounds as tablet 0's, which its identity's digest is taken of
    zero: (Vec<u8>, Vec<u8>),
    /// The most it hands out
    limit: Option<u64>,
    /// What reads a page into what the scan hands out
    read: fn(AlignedVec, &PageExpect<'_>, &[u8], &[u8]) -> Result<Vec<Keyed<T>>, Errors>,
    /// For whole rows, the table's row spec, archived; none for entries
    row_spec: Option<Vec<u8>>,
    /// The level its pages are read at, or the table's policy
    level: Option<ReadLevel>,
    /// The latency level its pages ask for, or an ordered scan's default, Standard; no part of its identity (F173)
    latency: Option<LatencyLevel>,
    /// Which copies of a cluster's tablets it reads from first
    prefer: Option<Prefer>,
    /// The rows, answer bytes and work a page may take, zero for a page's defaults
    page: (u32, u32, u32),
    /// How long it goes on asking with no page answered, or a scan's default
    patience: Option<Duration>,
    /// How long any one page of its tablets' scans may take, if that was said
    page_deadline: Option<Duration>,
    /// The writes it is held after, each by its session token
    tokens: Vec<SessionToken>,
    /// The checkpoint it goes on from, if it resumes one
    resumed: Option<ScanToken>,
}

impl<S: QuerySupport, T> OrderedBuilder<'_, S, T> {
    /// Read its pages at a level rather than its table's policy
    ///
    /// # Arguments
    ///
    /// * `level` - The level
    #[must_use]
    pub fn level(mut self, level: ReadLevel) -> Self {
        self.level = Some(level);
        self
    }

    /// Ask for every page at a latency level rather than an ordered scan's default, Standard
    ///
    /// Named only to a node whose hello ack said it reads levels, as a scan's is; Critical needs the `critical`
    /// grant on the table ([F173](../../../../../docs/src/features/latency-levels-on-the-wire.md)).
    ///
    /// # Arguments
    ///
    /// * `level` - The level
    #[must_use]
    pub fn latency(mut self, level: LatencyLevel) -> Self {
        self.latency = Some(level);
        self
    }

    /// Read a cluster's tablets from these copies first
    ///
    /// # Arguments
    ///
    /// * `prefer` - The copies
    #[must_use]
    pub fn copies(mut self, prefer: Prefer) -> Self {
        self.prefer = Some(prefer);
        self
    }

    /// Bound each page: the rows it hands out, its answer's bytes and its work, zero for a default
    ///
    /// # Arguments
    ///
    /// * `rows` - The rows
    /// * `answer_bytes` - The answer's bytes
    /// * `work` - The bytes it reads
    #[must_use]
    pub fn page(mut self, rows: u32, answer_bytes: u32, work: u32) -> Self {
        self.page = (rows, answer_bytes, work);
        self
    }

    /// Go on asking with no page answered this long, before it gives up
    ///
    /// # Arguments
    ///
    /// * `patience` - How long
    #[must_use]
    pub fn patience(mut self, patience: Duration) -> Self {
        self.patience = Some(patience);
        self
    }

    /// Give each page of its tablets' scans this long, however long the whole scan takes, as
    /// [`ScanBuilder::deadline`](super::ScanBuilder::deadline) does
    ///
    /// # Arguments
    ///
    /// * `deadline` - How long
    #[must_use]
    pub fn deadline(mut self, deadline: Duration) -> Self {
        self.page_deadline = Some(deadline);
        self
    }

    /// Hold the scan after a write, so its group is read at or past it
    ///
    /// # Arguments
    ///
    /// * `token` - The write's session token
    #[must_use]
    pub fn after(mut self, token: SessionToken) -> Self {
        self.tokens.push(token);
        self
    }

    /// The digest an ordered scan's identity holds of what it asks: its bounds as tablet 0's, and its row
    /// spec, so a token resumes only the same scan
    fn spec_digest(&self) -> u64 {
        let spec = OrderedSpec {
            lower: self.zero.0.clone(),
            upper: self.zero.1.clone(),
            rows: self.row_spec.clone(),
        };
        ScanIdentity::spec_digest_of(&spec.encode(), &[])
    }

    /// What this scan is, for a token to be held to
    ///
    /// # Arguments
    ///
    /// * `cluster` - The cluster it reads, nil for a standalone node
    ///
    /// # Errors
    ///
    /// A table this client's schema does not have.
    fn identity(&self, cluster: Uuid) -> Result<ScanIdentity, Errors> {
        let table = self.table;
        let fingerprint = S::table_fingerprint_of(table)
            .ok_or_else(|| Errors::Config(format!("this client's schema has no table {}", self.table_name)))?;
        Ok(ScanIdentity {
            kind: ScanTarget::Ordered,
            level: self.level,
            body: ScanBody::Rows,
            cluster,
            target: table.0,
            fingerprint: ordered_fingerprint(fingerprint),
            spec_digest: self.spec_digest(),
            layout: 0,
        })
    }

    /// Go on from a checkpoint another run of the same scan took, on this client or any other
    ///
    /// # Arguments
    ///
    /// * `token` - The checkpoint's bytes
    ///
    /// # Errors
    ///
    /// A token that is damaged, of a version this client does not read, or of another scan.
    pub fn resume_from(mut self, token: &[u8]) -> Result<Self, Errors> {
        let token = ScanToken::decode(token)?;
        self.level = token.identity.level;
        token.resumes(&self.identity(token.identity.cluster)?)?;
        self.resumed = Some(token);
        Ok(self)
    }
}

/// What every tablet's pages of entries of an ordered scan ask for together when its caller names no page's
/// bytes, each tablet's page its share, so a spread of thousands holds about one scan's pages
/// ([Resolved #442](../../../../docs/src/appendix/resolved/ordered-spread-shares-its-pages.md))
const ORDERED_PAGES_BYTES: u32 = 16 << 20;

/// The least a tablet's page of entries is asked for, which holds a few entries at their bounds
const ORDERED_PAGE_FLOOR: u32 = 16 << 10;

/// The bytes a tablet's page of an ordered scan asks for: what its caller named, or for entries the tablet's
/// share of [`ORDERED_PAGES_BYTES`] between [`ORDERED_PAGE_FLOOR`] and a page's default, or for whole rows the
/// node's default, since a row may be larger than a share (Resolved #442)
///
/// # Arguments
///
/// * `named` - The bytes its caller named, 0 for none
/// * `tablets` - The tablets the scan reads
/// * `rows` - Whether it reads whole rows
fn ordered_page_bytes(named: u32, tablets: usize, rows: bool) -> u32 {
    // a caller's own size, or a page of rows at the node's default
    if named != 0 || rows {
        return named;
    }
    // each tablet its share of the scan's pages, at least a few entries and at most a page's default
    let tablets = u32::try_from(tablets.max(1)).unwrap_or(u32::MAX);
    (ORDERED_PAGES_BYTES / tablets).clamp(ORDERED_PAGE_FLOOR, SCAN_DEFAULT_ANSWER_BYTES)
}

impl<'a, S: QuerySupport, T> OrderedBuilder<'a, S, T> {
    /// Start the scan: a scan of each of its tablets not finished, each from where a checkpoint left it
    ///
    /// # Errors
    ///
    /// A tablet's scan that could not start.
    pub async fn start(self) -> Result<OrderedStream<'a, S, T>, Errors> {
        let (table, table_name) = (self.table, self.table_name);
        let scan_id = self.resumed.as_ref().map_or_else(Uuid::now_v7, |token| token.scan);
        let cluster = self.resumed.as_ref().map(|token| token.identity.cluster);
        let digest = self.spec_digest();
        // the level every tablet's scan reads at: named, or resolved once by the first tablet's start from its
        // table's policy and held for the rest (Resolved #439)
        let mut level = self.level;
        let mut tablets = Vec::new();
        for (tablet, lower, upper) in self.tablets.iter().cloned() {
            // a tablet a checkpoint finished is read no more
            if self.resumed.as_ref().is_some_and(|token| !token.unfinished.contains(tablet)) {
                continue;
            }
            // its range, past where a checkpoint left it
            let mut spec = OrderedSpec {
                lower,
                upper,
                rows: self.row_spec.clone(),
            };
            if let Some(cursor) = self.resumed.as_ref().and_then(|token| {
                token.cursors.iter().find(|cursor| cursor.tablet() == tablet)
            }) {
                spec.lower = spec.from(&cursor.position);
            }
            // a range a checkpoint left nothing of is finished
            if spec.lower >= spec.upper {
                continue;
            }
            let what = ScanOf {
                kind: ScanTarget::Ordered,
                target: table.0,
                table,
                table_name,
                spec: Ok(spec.encode()),
                plain: true,
                partitions: false,
                limit: None,
                read: PageReader::Ordered(self.read),
                terms: None,
            };
            let mut builder = self.client.scan_of(what);
            builder.tablets = [tablet].into_iter().collect::<TabletSet>();
            builder.level = level;
            builder.latency = self.latency;
            (builder.rows, builder.answer_bytes, builder.work) = self.page;
            // its pages' bytes a share of the scan's, so a wide spread's pages together hold what one scan's would
            builder.answer_bytes = ordered_page_bytes(builder.answer_bytes, self.tablets.len(), self.row_spec.is_some());
            // a scan of a few hands out no page past them
            if let (0, Some(limit)) = (builder.rows, self.limit) {
                // truncation cannot happen: the rows are held below a page's default
                #[allow(clippy::cast_possible_truncation)]
                let rows = limit.clamp(1, u64::from(SCAN_DEFAULT_ROWS)) as u32;
                builder.rows = rows;
            }
            if let Some(prefer) = self.prefer {
                builder.prefer = prefer;
            }
            if let Some(patience) = self.patience {
                builder.patience = patience;
            }
            if let Some(deadline) = self.page_deadline {
                builder = builder.deadline(deadline);
            }
            builder.tokens = self.tokens.clone();
            // a resumed scan's floors, and the cluster its token was taken in, which its start holds it to
            if let Some(token) = &self.resumed {
                builder.floors = token.floors.clone();
                builder.resumed_cluster = cluster;
            }
            let stream = builder.start().await?;
            level = stream.identity.level;
            tablets.push(TabletStream {
                tablet,
                scan: stream,
                rest: VecDeque::new(),
                head: None,
                read: Vec::new(),
                done: false,
            });
        }
        Ok(OrderedStream {
            tablets,
            id: scan_id,
            table: table.0,
            fingerprint: S::table_fingerprint_of(table).map(ordered_fingerprint).unwrap_or(0),
            digest,
            level,
            cluster: cluster.unwrap_or(Uuid::nil()),
            last: self.resumed.as_ref().and_then(|token| token.cursors.first()).map(|cursor| {
                cursor.position[ORDER_TABLET_BYTES.min(cursor.position.len())..].to_vec()
            }),
            limit: self.limit,
            handed: 0,
            done: false,
            failed: None,
            keep_facts: false,
            kept: Vec::new(),
        })
    }
}

/// One tablet's scan of an ordered scan, and the next it handed out, held until the merge takes it
struct TabletStream<'a, S: QuerySupport, T> {
    /// The tablet
    tablet: u16,
    /// Its scan, over the one tablet
    scan: Scan<'a, S, Keyed<T>>,
    /// The rest of the page its scan handed out last, behind its head, in order
    rest: VecDeque<Keyed<T>>,
    /// The next it handed out, not yet handed on
    head: Option<Keyed<T>>,
    /// The pages its scan handed out since the merge last took them, with what each was
    read: Vec<OrderedPageFacts>,
    /// Whether its scan has handed out everything
    done: bool,
}

impl<S: QuerySupport + Sync, T> TabletStream<'_, S, T> {
    /// Put its next in hand: the next of the page it holds, or of its scan's next page, or nothing once its
    /// scan has handed out everything
    ///
    /// # Errors
    ///
    /// Whatever ended its scan, by name.
    async fn fill(&mut self) -> Result<(), Errors> {
        loop {
            // the rest of the page it holds first
            if let Some(item) = self.rest.pop_front() {
                self.head = Some(item);
                return Ok(());
            }
            // its scan's next page whole, with what it was, its bytes its scan's count moved by over it: a scan of one
            // tablet asks its next page only once the one before is answered, so the move is that page's alone
            let before = self.scan.stats().bytes;
            match self.scan.next_page_with_facts().await {
                Some(Ok((items, facts))) => {
                    self.read.push(OrderedPageFacts {
                        facts,
                        rows: items.len() as u64,
                        bytes: self.scan.stats().bytes.saturating_sub(before),
                    });
                    // a page that handed out nothing is read past to the next
                    self.rest = items.into();
                }
                Some(Err(error)) => return Err(error),
                None => {
                    self.done = true;
                    return Ok(());
                }
            }
        }
    }

    /// Whether it has nothing more to hand on: its scan has handed out everything and the merge took all of it
    fn finished(&self) -> bool {
        self.done && self.head.is_none() && self.rest.is_empty()
    }
}

/// A running ordered scan: its tablets' scans, merged by their entries' encodings
pub struct OrderedStream<'a, S: QuerySupport, T> {
    /// Each tablet not finished at its start, with its scan
    tablets: Vec<TabletStream<'a, S, T>>,
    /// The scan's identity, a checkpoint's when it went on from one
    id: Uuid,
    /// The table's id
    table: u64,
    /// The ordered pages' fingerprint
    fingerprint: u64,
    /// The digest of what it asks
    digest: u64,
    /// The level it reads at
    level: Option<ReadLevel>,
    /// The cluster a checkpoint it went on from was taken in, until a tablet's scan says which it reads
    cluster: Uuid,
    /// The last encoding handed out, past its tablet's two bytes
    last: Option<Vec<u8>>,
    /// The most it hands out
    limit: Option<u64>,
    /// What it has handed out
    handed: u64,
    /// Whether it has handed out everything it will
    done: bool,
    /// An error a page met after it gathered some, handed out by the next call (Resolved #439)
    failed: Option<Errors>,
    /// Whether what each of its tablets' pages was is kept for its caller to take (item 451)
    keep_facts: bool,
    /// What each page its tablets read was, since its caller last took them; empty unless kept
    kept: Vec<OrderedPageFacts>,
}

impl<S: QuerySupport + Sync, T> OrderedStream<'_, S, T> {
    /// The next entry or row, in the declared order, or none once the range is read
    ///
    /// Every tablet not finished has its next in hand before the least is handed out.
    pub async fn next(&mut self) -> Option<Result<T, Errors>> {
        // an error a page met is handed out once, after what it gathered
        if let Some(error) = self.failed.take() {
            self.done = true;
            return Some(Err(error));
        }
        if self.done || self.limit.is_some_and(|limit| self.handed >= limit) {
            self.done = true;
            return None;
        }
        // every tablet's next in hand, those not finished asked at once
        let waits = self
            .tablets
            .iter_mut()
            .filter(|tablet| tablet.head.is_none() && !tablet.done)
            .map(TabletStream::fill);
        let filled = futures::future::join_all(waits).await;
        // the pages they read meanwhile, kept for a caller that asked for them and let go otherwise, the
        // pages of a fill that failed among them
        for tablet in &mut self.tablets {
            if self.keep_facts {
                self.kept.append(&mut tablet.read);
            } else {
                tablet.read.clear();
            }
        }
        // a tablet whose scan failed ends the scan: its scan has ended, and would read as finished next
        // (Resolved #439)
        if let Some(error) = filled.into_iter().find_map(Result::err) {
            self.done = true;
            return Some(Err(error));
        }
        // the least of them past its tablet's bytes, which no other tablet holds
        let least = self
            .tablets
            .iter()
            .enumerate()
            .filter_map(|(at, tablet)| tablet.head.as_ref().map(|(key, _)| (at, key)))
            .min_by(|(_, left), (_, right)| left[ORDER_TABLET_BYTES..].cmp(&right[ORDER_TABLET_BYTES..]))
            .map(|(at, _)| at);
        let Some(at) = least else {
            self.done = true;
            return None;
        };
        let (key, item) = self.tablets[at].head.take()?;
        // a tablet's entries never come back past what was handed out, which its reader and the merge hold
        let past = &key[ORDER_TABLET_BYTES..];
        if self.last.as_deref().is_some_and(|last| past <= last) {
            self.done = true;
            return Some(Err(Errors::Protocol(ProtocolError::MalformedScan(
                "an ordered scan's tablets handed out an entry at or before one already handed out",
            ))));
        }
        self.last = Some(past.to_vec());
        self.handed += 1;
        Some(Ok(item))
    }

    /// A checkpoint of what has been handed out: a token every tablet not finished goes on from, past the
    /// last encoding handed out, at its scans' floors
    #[must_use]
    pub fn checkpoint(&self) -> Vec<u8> {
        let mut floors: std::collections::BTreeMap<u64, u64> = std::collections::BTreeMap::new();
        let mut cluster = self.cluster;
        let mut unfinished = TabletSet::new();
        for tablet in &self.tablets {
            // each tablet's scan's floors and the cluster it reads, from its own checkpoint
            if let Ok(token) = ScanToken::decode(&tablet.scan.checkpoint()) {
                cluster = token.identity.cluster;
                for floor in token.floors {
                    let at = floors.entry(floor.group).or_default();
                    *at = (*at).max(floor.boundary);
                }
            }
            // a tablet whose scan is done and whose every entry was handed on is finished
            if !tablet.finished() {
                unfinished.insert(tablet.tablet);
            }
        }
        // every tablet not finished goes on past the last handed out, in its own tablet
        let cursors: Vec<ScanCursor> = match &self.last {
            None => Vec::new(),
            Some(last) => unfinished
                .iter()
                .map(|tablet| {
                    let mut position = tablet.to_be_bytes().to_vec();
                    position.extend_from_slice(last);
                    ScanCursor {
                        key: tablet_range(tablet).0,
                        position,
                    }
                })
                .collect(),
        };
        ScanToken {
            scan: self.id,
            identity: ScanIdentity {
                kind: ScanTarget::Ordered,
                level: self.level,
                body: ScanBody::Rows,
                cluster,
                target: self.table,
                fingerprint: self.fingerprint,
                spec_digest: self.digest,
                layout: 0,
            },
            unfinished,
            cursors,
            floors: floors
                .into_iter()
                .map(|(group, boundary)| ScanFloor { group, boundary })
                .collect(),
        }
        .encode()
    }

    /// The next few entries or rows, in the declared order: at most some, fewer only at its end, none once
    /// it has handed out everything
    ///
    /// # Arguments
    ///
    /// * `most` - The most it hands out
    pub async fn next_page(&mut self, most: usize) -> Option<Result<Vec<T>, Errors>> {
        let mut page = Vec::with_capacity(most.min(1024));
        while page.len() < most.max(1) {
            match self.next().await {
                Some(Ok(item)) => page.push(item),
                // what it gathered is handed out, the error after it, so a checkpoint never passes an entry
                // its caller did not take (Resolved #439)
                Some(Err(error)) if !page.is_empty() => {
                    self.failed = Some(error);
                    break;
                }
                Some(Err(error)) => return Some(Err(error)),
                None => break,
            }
        }
        (!page.is_empty()).then_some(Ok(page))
    }

    /// Whether it has handed out everything it will
    #[must_use]
    pub fn is_done(&self) -> bool {
        self.done
    }

    /// Keep what each page its tablets' scans read was, from here on, until it is taken
    /// ([item 451](../../../../docs/src/appendix/resolved/ordered-pages-recorded-by-tablet.md))
    ///
    /// For a tool that records where an ordered scan's pages were answered: each is kept until
    /// [`OrderedStream::take_page_facts`] takes it, so a caller that keeps them takes them as it reads.
    pub fn keep_page_facts(&mut self) {
        self.keep_facts = true;
    }

    /// What each page its tablets' scans read was since this was last taken, tablet by tablet and each tablet's in the
    /// order it read them: none unless [`OrderedStream::keep_page_facts`] asked for them
    ///
    /// A page is read when the merge needs its tablet's next, so a call of `next` or `next_page` may read
    /// several pages, or none, and the last pages of its tablets may be read ahead of what it hands out.
    pub fn take_page_facts(&mut self) -> Vec<OrderedPageFacts> {
        std::mem::take(&mut self.kept)
    }

    /// What its tablets' scans have done, summed
    #[must_use]
    pub fn stats(&self) -> ScanStats {
        let mut stats = ScanStats::default();
        for tablet in &self.tablets {
            let one = tablet.scan.stats();
            stats.pages += one.pages;
            stats.rows += one.rows;
            stats.bytes += one.bytes;
            stats.asked_again += one.asked_again;
            stats.refused += one.refused;
            stats.dropped += one.dropped;
            stats.rows_read += one.rows_read;
            stats.hosted_elsewhere += one.hosted_elsewhere;
            stats.cut += one.cut;
            stats.streams += one.streams;
            // the longest of any of them, not of all together
            stats.longest_frame = stats.longest_frame.max(one.longest_frame);
        }
        stats
    }
}

/// Read an ordered page's entries, each as its table's entry beside its encoding, held to the range its
/// page read
///
/// # Arguments
///
/// * `body` - The page's body
/// * `expect` - What its answer says of it
/// * `from` - The least encoding the page read
/// * `upper` - The least encoding past what it read
///
/// # Errors
///
/// A body that is not what its answer describes, or an entry its table cannot read back, none handed out.
fn read_entries<R: OrderedTable>(
    body: AlignedVec,
    expect: &PageExpect<'_>,
    from: &[u8],
    upper: &[u8],
) -> Result<Vec<Keyed<R::Entry>>, Errors> {
    let page = OrderedPage::read(body, expect, from, upper)?;
    let mut entries = Vec::with_capacity(page.len() as usize);
    for entry in page.entries() {
        let encoding = entry.encoding.as_slice();
        let decoded = R::decode_entry(&encoding[ORDER_TABLET_BYTES..], entry.cover.as_slice())
            .map_err(|_| Errors::Protocol(ProtocolError::MalformedScan("an ordered entry its table cannot read back")))?;
        entries.push((encoding.to_vec(), decoded));
    }
    Ok(entries)
}

/// Read an ordered page's whole rows, each beside the encoding its table's derive makes of it, every one
/// strictly ascending within the range its page read
///
/// # Arguments
///
/// * `body` - The page's body
/// * `expect` - What its answer says of it
/// * `from` - The least encoding the page read
/// * `upper` - The least encoding past what it read
///
/// # Errors
///
/// A body that is not what its answer describes, or a row out of its order or its range, none handed out.
fn read_rows<R>(body: AlignedVec, expect: &PageExpect<'_>, from: &[u8], upper: &[u8]) -> Result<Vec<Keyed<R>>, Errors>
where
    R: OrderedTable + PartitionedRow,
    ArchivedGetRows<R>: rkyv::Portable + for<'b> CheckBytes<PartitionValidator<'b>>,
    <R as Archive>::Archived: rkyv::Deserialize<R, rkyv::api::high::HighDeserializer<rkyv::rancor::Error>>,
{
    let page = RowsPage::<R>::read_ordered(body, expect)?;
    let rows = page
        .into_rows()
        .map_err(|error| Errors::Config(format!("an ordered page's row could not be read: {error}")))?;
    let mut keyed: Vec<Keyed<R>> = Vec::with_capacity(rows.len());
    let mut cover = Vec::new();
    for row in rows {
        // the row's encoding as its table's derive makes it, held to its page's range and its order
        let mut encoding = Vec::new();
        let declared = row
            .order_entry(row.get_partition_key(), &mut encoding, &mut cover)
            .map_err(|_| Errors::Protocol(ProtocolError::MalformedScan("an ordered page's row has no entry its table could hold")))?;
        if !declared || encoding.as_slice() < from || encoding.as_slice() >= upper {
            return Err(Errors::Protocol(ProtocolError::MalformedScan(
                "an ordered page's row is outside the range its page read",
            )));
        }
        if keyed.last().is_some_and(|(last, _)| encoding <= *last) {
            return Err(Errors::Protocol(ProtocolError::MalformedScan(
                "an ordered page's rows are not strictly ascending",
            )));
        }
        keyed.push((encoding, row));
    }
    Ok(keyed)
}

impl<S: QuerySupport> Shoal<S> {
    /// Read one placement value's entries of a declared table in their declared order, from each tablet's
    /// order index, its order and covered fields and none of its other fields
    /// ([F167](../../../../../docs/src/features/client-ordered-scan.md))
    ///
    /// # Arguments
    ///
    /// * `scan` - The placement value, its order bounds and its limit, a table's `{Row}Scan::under(..)`
    ///
    /// # Examples
    ///
    /// ```ignore
    /// let mut days = client
    ///     .ordered(ReadingScan::under(ReadingPlacement { sensor: 7 }).from(ReadingOrder { day: 100 }))
    ///     .start()
    ///     .await?;
    /// while let Some(entry) = days.next().await {
    ///     chart.add(entry?);
    /// }
    /// ```
    pub fn ordered<R: OrderedTable>(&self, scan: OrderedScan<R, R::Entry>) -> OrderedBuilder<'_, S, R::Entry> {
        OrderedBuilder {
            client: self,
            table: OrderedScan::<R, R::Entry>::table(),
            table_name: OrderedScan::<R, R::Entry>::table_name(),
            tablets: plan_of(&scan),
            zero: scan.bounds(0),
            limit: scan.limit,
            read: read_entries::<R>,
            row_spec: None,
            level: None,
            prefer: None,
            page: (0, 0, 0),
            patience: None,
            page_deadline: None,
            tokens: Vec::new(),
            latency: None,
            resumed: None,
        }
    }

    /// Read one placement value's whole rows of a declared table in their declared order, each partition
    /// read where it lies ([F167](../../../../../docs/src/features/client-ordered-scan.md))
    ///
    /// # Arguments
    ///
    /// * `scan` - The placement value, its order bounds and its limit, `{Row}Scan::under(..).rows()`
    ///
    /// # Errors
    ///
    /// A row spec its table cannot archive.
    pub fn ordered_rows<R>(&self, scan: OrderedScan<R, R>) -> Result<OrderedBuilder<'_, S, R>, Errors>
    where
        R: OrderedTable + PartitionedRow + ShoalTableSupport + ShoalProjection<Row = R>,
        ArchivedGetRows<R>: rkyv::Portable + for<'b> CheckBytes<PartitionValidator<'b>>,
        <R as Archive>::Archived: rkyv::Deserialize<R, rkyv::api::high::HighDeserializer<rkyv::rancor::Error>>,
        ScanSpec<R>: RkyvSupport,
    {
        // the table's own spec of every field, which its rows are written through
        let spec = TableScan::<R, R>::new().spec();
        let row_spec = RkyvSupport::serialize(&spec)
            .map(|bytes| bytes.to_vec())
            .map_err(|error| Errors::Config(format!("an ordered scan's row spec could not be archived: {error}")))?;
        Ok(OrderedBuilder {
            client: self,
            table: OrderedScan::<R, R>::table(),
            table_name: OrderedScan::<R, R>::table_name(),
            tablets: plan_of(&scan),
            zero: scan.bounds(0),
            limit: scan.limit,
            read: read_rows::<R>,
            row_spec: Some(row_spec),
            level: None,
            prefer: None,
            page: (0, 0, 0),
            patience: None,
            page_deadline: None,
            tokens: Vec::new(),
            latency: None,
            resumed: None,
        })
    }

    /// Read an ordered SCAN bound to a declared table, each entry or row as its values under the headers the
    /// statement names ([F169](../../../../../docs/src/features/shql-ordered-scan.md))
    ///
    /// # Arguments
    ///
    /// * `scan` - The bound statement
    pub fn ordered_shql(&self, scan: ShqlOrdered) -> OrderedBuilder<'_, S, Vec<String>> {
        OrderedBuilder {
            client: self,
            table: scan.table,
            table_name: scan.table_name,
            tablets: scan.tablets,
            zero: scan.zero,
            limit: scan.limit,
            read: scan.read,
            row_spec: scan.row_spec,
            level: None,
            prefer: None,
            page: (0, 0, 0),
            patience: None,
            page_deadline: None,
            tokens: Vec::new(),
            latency: None,
            resumed: None,
        }
    }

    /// Read an ordered `SCAN <table> UNDER <placement> [FROM ..] [TO ..] [ROWS] [LIMIT n]` written in SHQL,
    /// and the headers its values come under (F169)
    ///
    /// # Arguments
    ///
    /// * `query` - The statement
    ///
    /// # Errors
    ///
    /// A statement that is not a well formed ordered scan of one of this schema's declared tables.
    pub fn ordered_text(&self, query: &str) -> Result<(OrderedBuilder<'_, S, Vec<String>>, Vec<&'static str>), Errors> {
        // a level the statement names before itself, as `AT CRITICAL SCAN .. UNDER ..` (F173)
        let (latency, scan) = super::leveled_statement(query, S::parse_ordered).map_err(Errors::ShqlParse)?;
        let headers = scan.headers.clone();
        let mut builder = self.ordered_shql(scan);
        builder.latency = latency;
        Ok((builder, headers))
    }
}

/// Each tablet an ordered scan's placement value spreads over, with its bounds
///
/// # Arguments
///
/// * `scan` - The scan
fn plan_of<R: OrderedTable, T>(scan: &OrderedScan<R, T>) -> Vec<(u16, Vec<u8>, Vec<u8>)> {
    scan.tablets()
        .into_iter()
        .map(|tablet| {
            let (lower, upper) = scan.bounds(tablet);
            (tablet, lower, upper)
        })
        .collect()
}


#[cfg(test)]
mod tests {
    use super::*;

    /// A spread's tablets share one scan's pages of entries, each between its floor and a page's default, and a
    /// caller's own size or a page of whole rows is left as it is (Resolved #442)
    #[test]
    fn a_spreads_tablets_share_their_pages() {
        // one tablet or a few: a page's default each
        assert_eq!(ordered_page_bytes(0, 1, false), SCAN_DEFAULT_ANSWER_BYTES);
        assert_eq!(ordered_page_bytes(0, 16, false), SCAN_DEFAULT_ANSWER_BYTES);
        // more: a share each, the scan's together no more than its budget
        assert_eq!(ordered_page_bytes(0, 64, false), 256 << 10);
        assert!(u64::from(ordered_page_bytes(0, 64, false)) * 64 <= u64::from(ORDERED_PAGES_BYTES));
        // the widest spread: its floor
        assert_eq!(ordered_page_bytes(0, 4096, false), ORDERED_PAGE_FLOOR);
        // a caller's size, and whole rows, as asked
        assert_eq!(ordered_page_bytes(4096, 4096, false), 4096);
        assert_eq!(ordered_page_bytes(0, 4096, true), 0);
    }
}
