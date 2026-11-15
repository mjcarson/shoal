//! One page of a scan: some of this shard's tablets read in order until a bound
//! ([F141](../../../../docs/src/features/scan-pages-over-tablets.md))
//!
//! A scan's page names the tablets of one table still to be read and a cursor for each it left
//! part way ([W4](../../../../docs/src/future-work/scans/cursor-and-pages.md#what-one-page-is)).
//! The executor hosting the lowest of them reads its own in ascending order, each from its cursor
//! or its start, until a bound is met: the rows the page may hand out, the bytes its answer may
//! reach, the bytes it may read, its deadline, or the end of its tablets. Every tablet another
//! executor hosts is refused `HostedElsewhere`, and the scan asks the node for it in a page of
//! its own.
//!
//! A page is admitted once, on its shard's loop, and read by one task in the scan queue. That
//! task asks the loop for each tablet in turn as a page of [`walk`](super::walk) of that tablet
//! alone, a scan's, so every tablet of a scan's page is captured from the loop's second inbox,
//! encoded in steps, read in waves, paced by its device and drawn from the scan budget exactly as
//! a walk's page of it is (M23). What this module adds is what lies between them.
//!
//! # Invariants
//!
//! **A page is one page of its class, whichever of its tablets it is reading.** It takes one of
//! `scans.pages_in_flight` at its admission and gives it back when it is answered; its tablets'
//! pages are counted in its place, never beside it.
//!
//! **A tablet that holds nothing is skipped on the loop**, by the counts its table keeps, and
//! costs its page nothing more: a scan of an empty table is one page a hosting executor.
//!
//! **A page's progress is one key.** Tablets are read in ascending order, so `reached` is the
//! last key the page covered, and every tablet below its tablet that was not refused is finished.
//! A tablet read to its end is covered to its last key, a tablet that holds nothing with it.
//!
//! **A page that covered a key always answers with it.** A tablet's page shed or failed after
//! that ends the page short where it stands, and the next page meets the failure first; only a
//! page that covered nothing is refused.
//!
//! **A page draws no more than it holds once a tablet is read.** Each tablet's page is admitted
//! with a draw of the bytes the page has left, and what it drew past what it came to hold goes
//! back before the next tablet draws.

use std::sync::atomic::AtomicU64;
use std::sync::Arc;
use std::time::{Duration, Instant};

use kanal::AsyncSender;
use rkyv::util::AlignedVec;
use shoal_channel::KeptReceiver;
use tracing::{event, instrument, Level, Span};
use uuid::Uuid;

use super::walk::{Serve, WalkAsk, WalkCall, WalkPage, WalkRefusal};
use super::{objects, Shard, ShardContact};
use crate::server::messages::{Reply, ReplyKind};
use crate::shared::grants::Privileges;
use crate::shared::placement::TABLET_BITS;
use crate::shared::protocol::scan::ScanTarget;
use crate::shared::traits::{QuerySupport, TableNameSupport};
use crate::server::stage_profile::{StageStamps, Stamp};
use crate::server::budget::{Budget, Permit, DRAW_WAIT};
use crate::server::database::ShoalDatabase;
use crate::server::messages::ServerMsg;
use crate::server::scan_shares::{HeldBytes, ScanPrincipal, PRINCIPAL_HELD_SHARE};
use crate::server::scans::{OwedPage, PageWatch};
use crate::server::steps::Steps;
use crate::server::tables::walk::rows::RowsBody;
use crate::server::tables::walk::{PartitionBody, WalkedPartition};
use crate::server::ServerError;
use crate::shared::identity::TableId;
use crate::shared::placement::tablet_range;
use crate::shared::protocol::admin::{WalkClass, SCAN_MAX_BYTES, WALK_MAX_LIMIT};
use crate::shared::protocol::error::ErrorCode;
use crate::shared::protocol::scan::{
    ScanAnswer, ScanBody, ScanCursor, ScanEnded, ScanPage, ScanRefusal, TabletSet, SCAN_DEFAULT_ANSWER_BYTES,
    SCAN_DEFAULT_ROWS, SCAN_DEFAULT_WORK_BYTES, SCAN_MAP_REFUSED, SCAN_MAX_ANSWER_BYTES,
    SCAN_MAX_ROWS, SCAN_MAX_WORK_BYTES,
};

/// How long a page may take on its shard when its scan names no deadline
pub const SCAN_PAGE_TIME: Duration = Duration::from_secs(5);

/// The longest deadline a scan may name for a page
pub const SCAN_PAGE_TIME_MAX: Duration = Duration::from_secs(30);

/// What one page of a scan asks a node for
#[derive(Debug, Clone)]
pub struct ScanAsk {
    /// The table
    pub table: TableId,
    /// The tablets the page may read
    pub tablets: TabletSet,
    /// A cursor for each tablet the scan left part way, ascending
    pub cursors: Vec<ScanCursor>,
    /// The rows past which the page hands out no more partitions
    pub rows: u32,
    /// The bytes of answer past which the page hands out no more partitions
    pub answer_bytes: u64,
    /// The bytes read past which the page reads no more
    pub work: u64,
    /// How long the page may take on its shard
    pub deadline: Duration,
    /// What the answer carries its rows as
    pub body: ScanBody,
    /// The scan's spec, its table's archived filter and projection, as a page carried it; none
    /// for a page asked in process for its partitions
    pub spec: Vec<u8>,
}

impl ScanAsk {
    /// A page over some tablets of a table at a scan's default bounds
    ///
    /// # Arguments
    ///
    /// * `table` - The table
    /// * `tablets` - The tablets the page may read
    #[must_use]
    pub fn of(table: TableId, tablets: TabletSet) -> Self {
        ScanAsk {
            table,
            tablets,
            cursors: Vec::new(),
            rows: SCAN_DEFAULT_ROWS,
            answer_bytes: u64::from(SCAN_DEFAULT_ANSWER_BYTES),
            work: u64::from(SCAN_DEFAULT_WORK_BYTES),
            deadline: SCAN_PAGE_TIME,
            body: ScanBody::Partitions,
            spec: Vec::new(),
        }
    }

    /// The same page answered in rows, each held to a spec's filter and built as its projection
    /// ([F143](../../../../docs/src/features/scan-rows.md))
    ///
    /// # Arguments
    ///
    /// * `spec` - The table's archived filter and projection
    #[must_use]
    pub fn in_rows(mut self, spec: Vec<u8>) -> Self {
        self.body = ScanBody::Rows;
        self.spec = spec;
        self
    }

    /// The page a scan's frame asks for, its bounds the frame's or their defaults
    ///
    /// # Arguments
    ///
    /// * `page` - The frame, as a client sent it
    #[must_use]
    pub fn of_page(page: &ScanPage) -> Self {
        // a deadline the frame names none of is the node's, and one it names is held to its most
        let deadline = if page.deadline_ms == 0 {
            SCAN_PAGE_TIME
        } else {
            Duration::from_millis(u64::from(page.deadline_ms)).min(SCAN_PAGE_TIME_MAX)
        };
        ScanAsk {
            table: TableId(page.target),
            tablets: page.tablets.clone(),
            cursors: page.cursors.clone(),
            rows: page.rows_bound(),
            answer_bytes: u64::from(page.answer_bound()),
            work: u64::from(page.work_bound()),
            deadline,
            body: page.body,
            spec: page.spec.clone(),
        }
    }

    /// The same page going on from where the scan left some tablets
    ///
    /// # Arguments
    ///
    /// * `cursors` - A cursor for each tablet left part way, in any order
    #[must_use]
    pub fn from_cursors(mut self, mut cursors: Vec<ScanCursor>) -> Self {
        // a page looks its tablets' cursors up in order
        cursors.sort_by_key(|cursor| cursor.key);
        self.cursors = cursors;
        self
    }

    /// The cursor the page carries for a tablet, if the scan left it part way
    ///
    /// # Arguments
    ///
    /// * `tablet` - The tablet
    fn cursor_of(&self, tablet: u16) -> Option<&ScanCursor> {
        // cursors ascend by key, and so by tablet
        self.cursors
            .binary_search_by_key(&tablet, ScanCursor::tablet)
            .ok()
            .map(|index| &self.cursors[index])
    }

    /// Why this page is one no node reads, if it is: a bound of nothing or past its most, no
    /// tablet, or two cursors in one tablet
    fn refusal(&self) -> Option<&'static str> {
        if self.tablets.is_empty() {
            return Some("the page names no tablet");
        }
        if self.rows == 0 || self.rows > SCAN_MAX_ROWS {
            return Some("the page's rows are none or past what a page may hand out");
        }
        if self.answer_bytes == 0 || self.answer_bytes > u64::from(SCAN_MAX_ANSWER_BYTES) {
            return Some("the page's answer bytes are none or past what a page may carry");
        }
        if self.work == 0 || self.work > u64::from(SCAN_MAX_WORK_BYTES) {
            return Some("the page's work is none or past what a page may read");
        }
        if self.deadline.is_zero() || self.deadline > SCAN_PAGE_TIME_MAX {
            return Some("the page's deadline is none or past what a page may take");
        }
        if self
            .cursors
            .windows(2)
            .any(|pair| pair[0].tablet() >= pair[1].tablet())
        {
            return Some("the page's cursors are out of order, or two are in one tablet");
        }
        None
    }
}

/// What one page of a scan read
#[derive(Debug)]
pub struct ScanRead {
    /// The table
    pub table: TableId,
    /// The partitions it hands out, in ascending key order across its tablets; none for a page
    /// answered in rows
    pub partitions: Vec<WalkedPartition>,
    /// Its answer in rows, for a page that asked for one
    /// ([F143](../../../../docs/src/features/scan-rows.md))
    pub rows_body: Option<RowsBody>,
    /// The bytes of what it hands out: its partitions', or its rows' chunks'
    pub bytes: u64,
    /// The rows it hands out
    pub rows: u64,
    /// Why the page ended
    pub ended: ScanEnded,
    /// The last key the page covered, which may be one it read past without handing out; none
    /// when it covered nothing
    pub reached: Option<u64>,
    /// How far into the partition at `reached` the page got, when it handed that partition out
    /// part way
    pub position: Vec<u8>,
    /// The tablets it did not read, ascending, and why
    pub refusals: Vec<ScanRefusal>,
    /// The bytes it read, handed out or not, which its work bound counts
    pub work: u64,
    /// The bytes it handed out of partitions that were resident
    pub from_memory: u64,
    /// The bytes of the archived records it read
    pub from_archives: u64,
    /// How many of its tablets it read a page of
    pub tablets_read: u32,
    /// How many of its tablets it skipped on the loop, since they held nothing
    pub tablets_empty: u32,
    /// What it drew from its node's scan budget, given back when its bytes are dropped
    pub drawn: Vec<Permit>,
    /// How long it took on its shard, from its admission to its answer
    pub on_shard: Duration,
}

impl ScanRead {
    /// The page's answer in partitions: its partitions as the walk handed them out, each behind
    /// its chunk's head, holding the page's draw until it is dropped
    /// ([F132](../../../../docs/src/features/whole-partitions-in-answers.md))
    ///
    /// Takes the page's partitions and its draw, leaving what the page says of itself.
    ///
    /// # Errors
    ///
    /// Fails if a partition's pieces are not ones a body can hold.
    pub fn partition_body(&mut self) -> Result<PartitionBody, ServerError> {
        // a page that stopped inside its last partition hands it out with more of it to come (F142)
        let cut = !self.position.is_empty()
            && self.partitions.last().map(|partition| partition.key) == self.reached;
        PartitionBody::of_cut(
            std::mem::take(&mut self.partitions),
            std::mem::take(&mut self.drawn),
            cut,
        )
    }

    /// The head of the answer this page is, for the frame that asked it
    ///
    /// A standalone node has no groups: its answer names none, and a page that asked for its
    /// tablets' groups is told each is in none.
    ///
    /// # Arguments
    ///
    /// * `asked` - The frame the page was asked by
    /// * `chunks` - How many chunks its body holds
    /// * `body_len` - The body's bytes, its chunks' heads and padding included
    #[must_use]
    pub fn answer(&self, asked: &ScanPage, chunks: u32, body_len: u64) -> ScanAnswer {
        let mut answer = ScanAnswer::empty(asked.page, asked.body, self.ended);
        answer.reached = self.reached;
        answer.position = self.position.clone();
        answer.refusals = self.refusals.clone();
        answer.map = asked.groups.then(|| vec![SCAN_MAP_REFUSED; asked.tablets.len()]);
        answer.chunks = chunks;
        answer.layout = asked.layout;
        answer.body_len = body_len;
        // the counts fit their fields, which a page's bounds hold them far below
        answer.rows_out = u32::try_from(self.rows).unwrap_or(u32::MAX);
        match &self.rows_body {
            // in rows: what was handed out, and what was read before the filter
            Some(rows) => {
                answer.partitions_out = rows.partitions();
                answer.partitions_read = rows.partitions_read();
                answer.rows_read = u32::try_from(rows.rows_read()).unwrap_or(u32::MAX);
            }
            // in partitions nothing is filtered: what was read is what is handed out
            None => {
                answer.partitions_out = u32::try_from(self.partitions.len()).unwrap_or(u32::MAX);
                answer.partitions_read = answer.partitions_out;
                answer.rows_read = answer.rows_out;
            }
        }
        answer.from_memory = self.from_memory;
        answer.from_archives = self.from_archives;
        answer.on_shard_us = u32::try_from(self.on_shard.as_micros()).unwrap_or(u32::MAX);
        answer
    }
}

/// A scan's page asked of a shard, and where its answer goes
pub struct ScanCall {
    /// What the page asks for
    pub ask: ScanAsk,
    /// Whether another executor of this node already routed it here
    pub routed: bool,
    /// Where the page or the refusal goes
    pub reply: kanal::Sender<Result<ScanRead, WalkRefusal>>,
    /// The page's first draw on its node's scan budget, if it was drawn before the page reached a
    /// loop, in its turn (F118, F135)
    pub permit: Option<Permit>,
    /// What the page has done so far, where whoever waits for its answer watches it and says when
    /// it gave the page up (F128, item 355); none where nothing waits with a deadline
    pub progress: Option<Arc<PageWatch>>,
    /// Who the page is for, whose share of its host's scan class it takes
    /// ([F148](../../../../docs/src/features/scan-shares.md))
    pub principal: ScanPrincipal,
}

impl std::fmt::Debug for ScanCall {
    /// The ask and whether it was routed, since a channel has nothing worth printing
    ///
    /// # Arguments
    ///
    /// * `f` - The formatter to write too
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ScanCall")
            .field("ask", &self.ask)
            .field("routed", &self.routed)
            .finish()
    }
}

/// A scan's page whose task has ended, posted by it to its own shard
pub struct Scanned {
    /// Where the page or the refusal goes
    pub reply: kanal::Sender<Result<ScanRead, WalkRefusal>>,
    /// What the page came to
    pub outcome: Result<ScanRead, WalkRefusal>,
    /// Where its waiter says it gave the page up
    pub watch: Option<Arc<PageWatch>>,
    /// Who the page was for, whose place in its shard's scan class goes back with the page's (F148)
    pub principal: ScanPrincipal,
}

/// One admitted page, read by a task in the scan queue
struct PageTask<D: ShoalDatabase> {
    /// What the page asks for
    ask: ScanAsk,
    /// Every tablet of the page this executor hosts, ascending, those that hold nothing included
    mine: Vec<u16>,
    /// The tablets of `mine` that hold something, ascending: the ones a page is read of
    read: Vec<u16>,
    /// The tablets the page refused at its admission, ascending
    refusals: Vec<ScanRefusal>,
    /// This shard's loop, which reads each tablet's page
    loop_tx: AsyncSender<ServerMsg<D>>,
    /// The node's scan budget
    budget: Arc<Budget>,
    /// The page's first draw, if it came with one
    permit: Option<Permit>,
    /// What the page has done, and whether its waiter gave it up
    progress: Option<Arc<PageWatch>>,
    /// When the page was admitted
    admitted: Instant,
    /// Whether the last tablet read ended for want of room for its next partition (F142)
    full: bool,
    /// The table, as its schema names it, which a page answered in rows is written through
    table: D::TableNames,
    /// The steps a page answered in rows takes as its chunks are written
    steps: Steps,
    /// The tablets of `mine` the page refused where they stood, ascending and a few at most, kept
    /// apart from admission's refusals, which name every tablet another executor hosts (item 387)
    refused: Vec<u16>,
}

/// What reading one of a page's tablets came to
enum TabletRead {
    /// Read to its end
    Done,
    /// Left part way, at this key
    Left(u64),
    /// Refused where it stood, which the page's answer names and its progress never lands in
    /// ([item 387](../../../../docs/src/appendix/resolved/reached-never-in-a-refused-tablet.md))
    Refused,
}

/// Why a page stopped reading its tablets
enum Stop {
    /// A bound was met, or the page was cut short, before or inside a tablet
    Ended(ScanEnded),
    /// The page covered nothing and is refused
    Refused(WalkRefusal),
}

/// The last key of the highest of some tablets that is not among those refused, which is as far as
/// a page's progress may go: an answer whose progress lands in a tablet it refused is one its client
/// must refuse ([item 387](../../../../docs/src/appendix/resolved/reached-never-in-a-refused-tablet.md))
///
/// # Arguments
///
/// * `tablets` - The tablets, ascending
/// * `refused` - The tablets refused, ascending
fn last_not_refused(tablets: &[u16], refused: &[u16]) -> Option<u64> {
    // from the top down, the first not refused: one look a refused tablet at most
    tablets
        .iter()
        .rev()
        .find(|tablet| refused.binary_search(tablet).is_err())
        .map(|tablet| tablet_range(*tablet).1)
}

impl<D: ShoalDatabase> PageTask<D> {
    /// Read the page: each of its tablets that holds something, in order, until a bound
    #[instrument(name = "PageTask::run", skip_all)]
    async fn run(mut self) -> Result<ScanRead, WalkRefusal> {
        let mut page = ScanRead {
            table: self.ask.table,
            partitions: Vec::new(),
            rows_body: (self.ask.body == ScanBody::Rows).then(RowsBody::default),
            bytes: 0,
            rows: 0,
            ended: ScanEnded::Tablets,
            reached: None,
            position: Vec::new(),
            refusals: std::mem::take(&mut self.refusals),
            work: 0,
            from_memory: 0,
            from_archives: 0,
            tablets_read: 0,
            // truncation cannot happen: a page names at most 4,096 tablets
            #[allow(clippy::cast_possible_truncation)]
            tablets_empty: (self.mine.len() - self.read.len()) as u32,
            drawn: Vec::new(),
            on_shard: Duration::ZERO,
        };
        let deadline = self.admitted + self.ask.deadline;
        // every tablet below the one about to be read is finished, the empty ones with it
        let mut stopped = None;
        for tablet in self.read.clone() {
            // every tablet of the page below this one is finished: read to its end, or holding
            // nothing, which is the page moving whatever stops it next; never into one it refused
            page.reached = page.reached.max(self.done_before(tablet));
            // a bound met between tablets ends the page before the next
            if let Some(ended) = self.bound_met(&page, deadline) {
                stopped = Some(Stop::Ended(ended));
                break;
            }
            match self.read_tablet(tablet, &mut page).await {
                // read to its end: covered to its last key, and on to the next
                Ok(TabletRead::Done) => page.reached = Some(tablet_range(tablet).1),
                // refused where it stood: named among the refusals, and the page's progress never
                // lands in it, since its client could not hold the answer to its page (item 387)
                Ok(TabletRead::Refused) => {}
                // left part way: the page ends where its tablet's page did
                Ok(TabletRead::Left(key)) => {
                    page.reached = Some(key);
                    // by the bound it met, by its bytes when its next partition did not fit them,
                    // or short, its device having held it back
                    let ended = match self.bound_met(&page, deadline) {
                        Some(ended) => ended,
                        None if self.full => page.ended,
                        None => ScanEnded::Deadline,
                    };
                    stopped = Some(Stop::Ended(ended));
                    break;
                }
                Err(stop) => {
                    stopped = Some(stop);
                    break;
                }
            }
        }
        match stopped {
            // every tablet read to its end: the page covered its last tablet's last key, or the last
            // key of the last it did not refuse
            None => {
                page.ended = ScanEnded::Tablets;
                page.reached = page.reached.max(self.covered_to());
            }
            Some(Stop::Ended(ended)) => page.ended = ended,
            Some(Stop::Refused(refusal)) => return Err(refusal),
        }
        // the refusals a tablet's page added lie among admission's, in order
        page.refusals.sort_by_key(|refusal| refusal.tablet);
        page.on_shard = self.admitted.elapsed();
        Ok(page)
    }

    /// The bound a page has met, if it has met one
    ///
    /// # Arguments
    ///
    /// * `page` - The page so far
    /// * `deadline` - When the page's time on its shard ends
    fn bound_met(&self, page: &ScanRead, deadline: Instant) -> Option<ScanEnded> {
        if page.rows >= u64::from(self.ask.rows) {
            return Some(ScanEnded::Rows);
        }
        if page.bytes >= self.ask.answer_bytes {
            return Some(ScanEnded::AnswerBytes);
        }
        if page.work >= self.ask.work {
            return Some(ScanEnded::Work);
        }
        (Instant::now() >= deadline).then_some(ScanEnded::Deadline)
    }

    /// The last key of the tablet of this page just below one, which the page covered once it
    /// reached that one: every tablet between two it reads holds nothing; the last below it that
    /// the page did not refuse, since an answer's progress never lands in a refused tablet
    /// ([item 387](../../../../docs/src/appendix/resolved/reached-never-in-a-refused-tablet.md))
    ///
    /// # Arguments
    ///
    /// * `tablet` - The tablet the page stopped before
    fn done_before(&self, tablet: u16) -> Option<u64> {
        // the tablets are ascending, so the ones before it are those below it
        let below = self.mine.partition_point(|mine| *mine < tablet);
        self.last_not_refused(&self.mine[..below])
    }

    /// The last key of the last of this page's tablets it did not refuse, which a page that read
    /// every tablet it had covered
    fn covered_to(&self) -> Option<u64> {
        self.last_not_refused(&self.mine)
    }

    /// The last key of the highest of some of this page's tablets that it did not refuse
    ///
    /// # Arguments
    ///
    /// * `tablets` - The tablets, ascending
    fn last_not_refused(&self, tablets: &[u16]) -> Option<u64> {
        last_not_refused(tablets, &self.refused)
    }

    /// Read one tablet's page into the page, within what the page has left
    ///
    /// Returns whether the tablet was read to its end, left at a key, or refused where it stood.
    ///
    /// # Arguments
    ///
    /// * `tablet` - The tablet
    /// * `page` - The page so far
    ///
    /// # Errors
    ///
    /// Why the page stops here: ended short where it stands if it covered a key, or refused.
    async fn read_tablet(&mut self, tablet: u16, page: &mut ScanRead) -> Result<TabletRead, Stop> {
        // what the page has left of its rows, and of its answer and its work together
        let rows_left = u64::from(self.ask.rows).saturating_sub(page.rows).max(1);
        let bytes_left = (self.ask.answer_bytes.saturating_sub(page.bytes))
            .min(self.ask.work.saturating_sub(page.work))
            .clamp(1, SCAN_MAX_BYTES);
        let (low, high) = tablet_range(tablet);
        // the tablet's cursor, and where the scan stands inside the partition at it, if a page
        // before this one handed that partition out part way (F142)
        let cursor = self.ask.cursor_of(tablet);
        let resume = cursor
            .filter(|cursor| !cursor.position.is_empty())
            .map(|cursor| cursor.position.clone());
        let ask = WalkAsk {
            table: self.ask.table,
            tablet,
            low,
            high,
            after: cursor.map(|cursor| cursor.key),
            // truncation cannot happen: the rows left are held to a page's most
            #[allow(clippy::cast_possible_truncation)]
            limit: rows_left.min(u64::from(WALK_MAX_LIMIT)) as u32,
            max_bytes: bytes_left,
            at_least: None,
            class: WalkClass::Scan,
            plan: true,
        };
        // a page that covered a key ends short on whatever stops it, and one that covered none
        // is refused by it
        let covered = page.reached.is_some() || !page.partitions.is_empty();
        let stop = |refusal: WalkRefusal, short: ScanEnded| {
            if covered {
                Stop::Ended(short)
            } else {
                Stop::Refused(refusal)
            }
        };
        // the tablet's draw: the page's own first, then what room the budget has, waited for a
        // while off the loop, a page its waiter gave up waiting for none
        let permit = match self.permit.take() {
            Some(mut permit) if permit.bytes() >= bytes_left => {
                permit.shrink_to(bytes_left);
                permit
            }
            _ => {
                let watch = self.progress.clone();
                let given_up = || watch.as_deref().is_some_and(PageWatch::is_abandoned);
                match self.budget.draw_until(bytes_left, DRAW_WAIT, given_up).await {
                    Ok(permit) => permit,
                    Err(shed) => {
                        return Err(stop(super::walk::scan_refusal(shed, None), ScanEnded::Budget));
                    }
                }
            }
        };
        // asked of this loop as a walk's page of the tablet alone, a scan's, admitted with this one
        let (reply, answer) = kanal::bounded(1);
        let call = WalkCall {
            ask,
            routed: true,
            reply,
            permit: Some(permit),
            progress: self.progress.clone(),
            paged: true,
            resume,
        };
        if self.loop_tx.send(ServerMsg::Walk(Box::new(call))).await.is_err() {
            return Err(stop(
                WalkRefusal::new(ErrorCode::Unavailable, "the shard's loop is gone"),
                ScanEnded::Deadline,
            ));
        }
        // nothing races this receive: the page's waiter gives it up through its watch, which
        // ends the tablet's page where it waits
        let read = match answer.as_async().recv().await {
            Ok(read) => read,
            Err(_) => {
                return Err(stop(
                    WalkRefusal::new(ErrorCode::Unavailable, "the tablet's page was not answered"),
                    ScanEnded::Deadline,
                ));
            }
        };
        match read {
            Ok(read) => {
                // a tablet left because the page had no room for its next partition, or inside
                // one it cut, ended the page at its bytes whichever of them were the fewer (F142)
                if read.full {
                    let answer_left = self.ask.answer_bytes.saturating_sub(page.bytes);
                    let work_left = self.ask.work.saturating_sub(page.work);
                    page.ended = if work_left < answer_left {
                        ScanEnded::Work
                    } else {
                        ScanEnded::AnswerBytes
                    };
                    self.full = true;
                }
                // read to its end, or left at a key
                Ok(match self.take(page, read).await? {
                    None => TabletRead::Done,
                    Some(key) => TabletRead::Left(key),
                })
            }
            // a tablet whose copy cannot be read now is refused alone, and the page goes on
            Err(refusal)
                if matches!(
                    refusal.code,
                    ErrorCode::StaleTopology | ErrorCode::Quarantined | ErrorCode::Unavailable
                ) =>
            {
                page.refusals.push(ScanRefusal {
                    tablet,
                    code: refusal.code,
                });
                // tablets are read in ascending order, so this keeps them so
                self.refused.push(tablet);
                Ok(TabletRead::Refused)
            }
            // the scan budget or the scan class had no room for it
            Err(refusal) if refusal.code == ErrorCode::Shedding => Err(stop(refusal, ScanEnded::Budget)),
            // anything else is the tablet's own: the page ends before it, and the next meets it first
            Err(refusal) => Err(stop(refusal, ScanEnded::Deadline)),
        }
    }

    /// Take a tablet's page into the page: its partitions, or their rows written into the page's
    /// answer, what it read and what it drew
    ///
    /// Returns the key the tablet was left at, or none once it was read to its end.
    ///
    /// # Arguments
    ///
    /// * `page` - The page so far
    /// * `read` - The tablet's page
    ///
    /// # Errors
    ///
    /// A page answered in rows whose rows could not be written is refused: none of it was handed
    /// out, so its scan asks it again from where it stood.
    async fn take(&mut self, page: &mut ScanRead, mut read: WalkPage) -> Result<Option<u64>, Stop> {
        page.tablets_read += 1;
        page.work = page.work.saturating_add(read.bytes).saturating_add(read.passed);
        page.from_memory = page.from_memory.saturating_add(read.from_memory);
        page.from_archives = page.from_archives.saturating_add(read.from_archives);
        // where the tablet's page stopped inside a partition is where the page did
        page.position = std::mem::take(&mut read.position);
        if let Some(body) = page.rows_body.as_mut() {
            // answered in rows: each row held to the scan's filter and built as its projection,
            // in the scan queue a chunk a step, and the partitions they came from let go (F143)
            let watch = self.progress.clone();
            let given_up = move || watch.as_deref().is_some_and(PageWatch::is_abandoned);
            let open = !page.position.is_empty();
            let wrote = D::scan_rows(
                self.table,
                &self.ask.spec,
                &read.partitions,
                open,
                body,
                &self.budget,
                &mut self.steps,
                &given_up,
            )
            .await;
            match wrote {
                Ok(Ok(())) => {}
                // a chunk the budget shed: the body back to the last partition it holds whole, and
                // the page ends short there by its budget, its walk's own position not handed out;
                // refused only if it covered nothing, so its scan asks it again from where it stood
                // ([item 389](../../../../docs/src/appendix/resolved/rows-page-shed-answers-what-it-covered.md))
                Ok(Err(shed)) => {
                    let through = body.cut_to_whole();
                    page.position.clear();
                    page.bytes = body.len();
                    page.rows = body.rows();
                    page.reached = page.reached.max(through);
                    if page.reached.is_none() {
                        return Err(Stop::Refused(super::walk::scan_refusal(shed, None)));
                    }
                    return Err(Stop::Ended(ScanEnded::Budget));
                }
                Err(error) => {
                    return Err(Stop::Refused(WalkRefusal::new(
                        ErrorCode::Internal,
                        format!("the page's rows could not be written: {error:?}"),
                    )))
                }
            }
            page.bytes = body.len();
            page.rows = body.rows();
            // the partitions and what they drew go with the tablet's page, here
            return Ok(read.next);
        }
        page.bytes = page.bytes.saturating_add(read.bytes);
        page.rows = page
            .rows
            .saturating_add(read.partitions.iter().map(|partition| u64::from(partition.rows)).sum());
        // what the tablet's page drew past what it came to hold goes back before the next draws
        let mut keep = read.held_bytes.max(read.bytes);
        for permit in &mut read.drawn {
            permit.shrink_to(keep);
            keep -= permit.bytes();
        }
        read.drawn.retain(|permit| permit.bytes() > 0);
        page.drawn.append(&mut read.drawn);
        page.partitions.append(&mut read.partitions);
        Ok(read.next)
    }
}

impl<D: ShoalDatabase> Shard<D>
where
    [<<<D as ShoalDatabase>::ClientType as crate::shared::traits::QuerySupport>::QueryKinds as rkyv::Archive>::Archived]:
        rkyv::DeserializeUnsized<
            [<<D as ShoalDatabase>::ClientType as crate::shared::traits::QuerySupport>::QueryKinds],
            rkyv::rancor::Strategy<rkyv::de::Pool, rkyv::rancor::Error>,
        >,
{
    /// Take a page of a scan: route it, admit it, and hand its tablets to a task
    ///
    /// # Arguments
    ///
    /// * `call` - The page and where its answer goes
    #[instrument(name = "Shard::handle_scan", skip_all)]
    pub(super) fn handle_scan(&mut self, call: ScanCall) {
        let reply = call.reply.clone();
        if let Err(refusal) = self.start_scan(call) {
            self.walks.count_refusal(WalkClass::Scan, &refusal);
            let _ = reply.try_send(Err(refusal));
        }
    }

    /// Route and admit a scan's page, handing its tablets to a task in the scan queue
    ///
    /// Returns a refusal to answer the page with; a page routed elsewhere or being read answers
    /// on its own.
    ///
    /// # Arguments
    ///
    /// * `call` - The page and where its answer goes
    fn start_scan(&mut self, call: ScanCall) -> Result<(), WalkRefusal> {
        // a node that answers no scan says so by name, before anything is drawn or read (F116)
        if !self.walks.scans_enabled() {
            return Err(WalkRefusal::new(
                ErrorCode::InvalidRequest,
                "this node answers no scan's pages: its scans.enabled is false",
            ));
        }
        // the table, as this schema names it, and a page a node reads
        let table = D::table_of_id(call.ask.table).ok_or_else(|| {
            WalkRefusal::new(
                ErrorCode::UnknownOperation,
                format!("this schema has no table with the identity {}", call.ask.table),
            )
        })?;
        if let Some(why) = call.ask.refusal() {
            return Err(WalkRefusal::new(ErrorCode::InvalidRequest, why));
        }
        // the spec is its table's filter and projection, and only a scan that keeps every row and
        // every field is answered in partitions (F143)
        let plain = match call.ask.spec.is_empty() {
            true => None,
            false => Some(
                D::scan_plain(table, &call.ask.spec)
                    .map_err(|why| WalkRefusal::new(ErrorCode::InvalidRequest, why))?,
            ),
        };
        match (call.ask.body, plain) {
            (ScanBody::Rows, None) => {
                return Err(WalkRefusal::new(
                    ErrorCode::InvalidRequest,
                    "a scan answered in rows names no filter and projection",
                ));
            }
            (ScanBody::Partitions, Some(false)) => {
                return Err(WalkRefusal::new(
                    ErrorCode::InvalidRequest,
                    "a scan with a filter or a projection cannot be answered in partitions",
                ));
            }
            _ => {}
        }
        // each tablet's host on this node: this executor's are read, the rest refused by name
        // the page belongs to the executor hosting the lowest of its tablets this node holds
        let lowest = call
            .ask
            .tablets
            .iter()
            .find_map(|tablet| self.walk_host(tablet).ok());
        if let Some(host) = lowest.filter(|host| *host != self.shard_id && !call.routed) {
            return self.route_scan(host, call);
        }
        let mut mine = Vec::new();
        let mut refusals = Vec::new();
        for tablet in call.ask.tablets.iter() {
            match self.walk_host(tablet) {
                Ok(host) if host == self.shard_id => mine.push(tablet),
                Ok(_) => refusals.push(ScanRefusal {
                    tablet,
                    code: ErrorCode::HostedElsewhere,
                }),
                // a tablet this node holds no copy of
                Err(refusal) => refusals.push(ScanRefusal {
                    tablet,
                    code: refusal.code,
                }),
            }
        }
        // a shard reads a few scan pages at once and sheds the rest (F116), the principal shed
        // counted as waiting for a place (F148)
        let now = Instant::now();
        if let Some(admits) = self.walks.full(WalkClass::Scan) {
            self.walks.shares.shed(&call.principal, now);
            return Err(WalkRefusal::shed(
                ErrorCode::Shedding,
                format!("this shard is reading {admits} scan pages already"),
                super::walk::ShedCause::Full,
            ));
        }
        // a free place, which the page's principal gives way to another waiting here that holds no
        // more places than it, so one tenant's scans never take every place others ask for (F148)
        if !self.walks.shares.admit(&call.principal, now) {
            return Err(WalkRefusal::shed(
                ErrorCode::Shedding,
                format!(
                    "{} holds its share of this shard's scan class while another principal waits for a place",
                    call.principal
                ),
                super::walk::ShedCause::Share,
            ));
        }
        // a tablet that holds nothing is finished here, by its table's counts, and read by no page
        let read: Vec<u16> = mine
            .iter()
            .copied()
            .filter(|tablet| self.tables.tablet_holds(table, *tablet))
            .collect();
        let task = PageTask::<D> {
            ask: call.ask,
            mine,
            read,
            refusals,
            loop_tx: self.shard_local_tx.clone(),
            budget: self.scans.budget.clone(),
            permit: call.permit,
            progress: call.progress.clone(),
            admitted: Instant::now(),
            full: false,
            table,
            steps: Steps::yielding(),
            refused: Vec::new(),
        };
        // the page is one of its class from here until its task posts what it came to
        let loop_tx = self.shard_local_tx.clone();
        let (reply, watch) = (call.reply, call.progress);
        let principal = call.principal.clone();
        let spawned = glommio::spawn_local_into(
            async move {
                let outcome = task.run().await;
                let _ = loop_tx
                    .send(ServerMsg::Scanned(Box::new(Scanned {
                        reply,
                        outcome,
                        watch,
                        principal,
                    })))
                    .await;
            },
            self.scan_priority,
        );
        match spawned {
            Ok(task) => {
                self.walks.pages += 1;
                task.detach();
                Ok(())
            }
            // never begun: its principal's place goes back as it was taken
            Err(error) => {
                self.walks.shares.release(&call.principal);
                Err(WalkRefusal::new(
                    ErrorCode::Internal,
                    format!("the page's reads could not be started: {error}"),
                ))
            }
        }
    }

    /// Hand a scan's page to the executor hosting its lowest tablet
    ///
    /// # Arguments
    ///
    /// * `host` - The executor
    /// * `call` - The page and where its answer goes
    fn route_scan(&mut self, host: usize, mut call: ScanCall) -> Result<(), WalkRefusal> {
        // routed once: the executor it lands on reads what it hosts and refuses the rest
        call.routed = true;
        let mut comms = self.comms.clone();
        let reply = call.reply.clone();
        glommio::spawn_local(async move {
            // a mesh that cannot reach the executor answers the page itself
            if comms
                .send(&ShardContact::Local(host), ServerMsg::Scan(Box::new(call)))
                .await
                .is_err()
            {
                let _ = reply.try_send(Err(WalkRefusal::new(
                    ErrorCode::Unavailable,
                    format!("executor {host} hosting the page's lowest tablet is not taking messages"),
                )));
            }
        })
        .detach();
        Ok(())
    }

    /// Answer a scan's page whose task has ended, and give its place in its class back
    ///
    /// # Arguments
    ///
    /// * `scanned` - The page, as its task left it
    #[instrument(name = "Shard::handle_scanned", skip_all)]
    pub(super) fn handle_scanned(&mut self, scanned: Scanned) {
        self.walks.pages = self.walks.pages.saturating_sub(1);
        // and its principal's place with it (F148)
        self.walks.shares.release(&scanned.principal);
        // a page its waiter gave up answers nobody, its draws dropping with it here (item 355)
        if scanned.watch.as_deref().is_some_and(PageWatch::is_abandoned) {
            self.walks.count_abandoned(WalkClass::Scan);
            return;
        }
        if let Err(refusal) = &scanned.outcome {
            self.walks.count_refusal(WalkClass::Scan, refusal);
        }
        let _ = scanned.reply.try_send(scanned.outcome);
    }
}

/// How many pages one connection may have in flight on the shard coordinating it, which both
/// peers read from the protocol so a client never asks a connection for more
/// ([item 386](../../../../docs/src/appendix/resolved/scan-pages-held-to-the-bound.md))
pub use crate::shared::protocol::scan::SCAN_PAGES_A_CONNECTION;

/// A page of a scan a shard coordinated, answered or given up, as its task tells the shard
#[derive(Debug)]
pub struct Served {
    /// The connection
    pub client: Uuid,
    /// The page's id
    pub page: Uuid,
    /// Why it ended, if it was read
    pub ended: Option<ScanEnded>,
    /// Whether it was answered in rows
    pub in_rows: bool,
    /// The rows it handed out
    pub rows: u64,
    /// The bytes of its body
    pub bytes: u64,
    /// The tablets it refused
    pub tablets_refused: u64,
    /// The code it was refused with, if it was
    pub refused: Option<ErrorCode>,
}

/// The reply a page that was read is answered with: its head and sections, and its body as the
/// parts its connection's writer streams, holding the page's draw until the last is written
///
/// # Arguments
///
/// * `asked` - The frame the page was asked by
/// * `read` - What the node read
/// * `attempt` - The shard's attempt at the page, which a cancel of it is bounded by
/// * `span` - The page's span
/// * `owed` - The page's place among its connection's owed pages, which its body holds until its
///   last frame is written ([item 380](../../../../docs/src/appendix/resolved/unread-scan-answers-bounded.md))
/// * `held` - Its principal's count of what its unwritten answers hold, which the body's draws are
///   counted against until it is written ([F148](../../../../docs/src/features/scan-shares.md))
fn scan_reply(
    asked: &ScanPage,
    mut read: ScanRead,
    attempt: u64,
    span: &Span,
    owed: Arc<OwedPage>,
    held: Arc<AtomicU64>,
) -> Reply {
    // the body first, since the answer's head says what it holds
    let (answer, range) = match read.rows_body.take() {
        Some(rows) => {
            read.rows_body = Some(rows);
            let (chunks, len) = read
                .rows_body
                .as_ref()
                .map_or((0, 0), |rows| (rows.chunks(), rows.len()));
            let answer = read.answer(asked, chunks, len);
            (
                answer,
                read.rows_body
                    .take()
                    .map(|rows| rows.into_range(Some(owed), Some(held)))
                    .unwrap_or_default(),
            )
        }
        None => {
            // the partitions handed out, counted before the body takes them
            let out = u32::try_from(read.partitions.len()).unwrap_or(u32::MAX);
            let body = match read.partition_body() {
                Ok(body) => body,
                Err(error) => {
                    let why = format!("the page's partitions could not be written: {error:?}");
                    return objects::failure_reply(asked.page, ErrorCode::Internal, &why, attempt, span);
                }
            };
            let mut answer = read.answer(asked, body.chunks(), body.len());
            answer.partitions_out = out;
            answer.partitions_read = out;
            (answer, body.into_range(Some(owed), Some(held)))
        }
    };
    // held to the page as its client will hold it, so no answer its own client must refuse is sent:
    // one that cannot be right is this node's defect, refused by name and never put on the wire
    // ([item 387](../../../../docs/src/appendix/resolved/reached-never-in-a-refused-tablet.md))
    if let Err(why) = answer.check_against(asked, asked.body_bound()) {
        event!(
            Level::ERROR,
            msg = "a scan's page was answered with what its client must refuse",
            page = %asked.page,
            why,
        );
        let why = format!("the page's answer could not be right: {why}");
        return objects::failure_reply(asked.page, ErrorCode::Internal, &why, attempt, span);
    }
    let body = match answer.encode_body() {
        Ok(body) => body,
        Err(error) => {
            let why = format!("the page's answer did not encode: {error}");
            return objects::failure_reply(asked.page, ErrorCode::Internal, &why, attempt, span);
        }
    };
    let mut archived = AlignedVec::with_capacity(body.len());
    archived.extend_from_slice(&body);
    Reply {
        id: asked.page,
        index: 0,
        end: true,
        kind: ReplyKind::Scan,
        span: span.clone(),
        stamps: StageStamps::new(Stamp::now()),
        archived,
        range,
        attempt,
        slot: 0,
        token: None,
        leader: None,
        op: None,
    }
}

impl<D: ShoalDatabase> Shard<D>
where
    [<<<D as ShoalDatabase>::ClientType as crate::shared::traits::QuerySupport>::QueryKinds as rkyv::Archive>::Archived]:
        rkyv::DeserializeUnsized<
            [<<D as ShoalDatabase>::ClientType as crate::shared::traits::QuerySupport>::QueryKinds],
            rkyv::rancor::Strategy<rkyv::de::Pool, rkyv::rancor::Error>,
        >,
{
    /// Whether this node answers a page a connection sent, and by what name if not
    ///
    /// In the order a page is refused in: a listing and tablets cut otherwise, which name no
    /// table; a table this schema does not have; a bucket's generated table, before anything says
    /// who asks; a table not committed; a principal without `scan` on it; a fingerprint that is
    /// not the table's; and then what the page asks of any node.
    ///
    /// # Arguments
    ///
    /// * `client` - The connection
    /// * `page` - The page
    fn judge_scan(&self, client: Uuid, page: &ScanPage) -> Result<(), (ErrorCode, String)> {
        // a cluster answers no scan before its scans' wire version, and grants no connection one
        // until it is activated; a connection that has the grant is past it for its life (F151)
        if self.local.is_some() {
            let activated = self.map.get().activated_wire;
            if activated < crate::shared::protocol::SCAN_WIRE_VERSION {
                return Err((
                    ErrorCode::WireVersion,
                    format!(
                        "this cluster answers no scan until its scans' wire version, {}, is \
                         activated: it has activated {activated}",
                        crate::shared::protocol::SCAN_WIRE_VERSION
                    ),
                ));
            }
            // TODO(M25, F152): the page's copies, floors and barriers before a cluster reads it
            return Err((
                ErrorCode::InvalidRequest,
                "this node is a cluster's, which answers no scan yet".to_owned(),
            ));
        }
        // what names no table of this node's is refused as the page says it
        if page.kind != ScanTarget::Table || u32::from(page.tablet_bits) != TABLET_BITS {
            if let Some((code, why)) = page.refusal() {
                return Err((code, why.to_owned()));
            }
        }
        let table_id = TableId(page.target);
        let Some(table) = D::table_of_id(table_id) else {
            return Err((
                ErrorCode::UnknownOperation,
                format!("this schema has no table with the identity {table_id}"),
            ));
        };
        let position = table.position();
        let name = <D::ClientType as QuerySupport>::table_names()
            .get(position)
            .copied()
            .unwrap_or("?");
        // a bucket's generated table is reached only through its listing, whoever asks (F79)
        if let Some(bucket) = table.bucket() {
            return Err((
                ErrorCode::GeneratedTable,
                format!("{name} is generated for bucket {bucket}, and no client scans it"),
            ));
        }
        if self.uncommitted.get(position).copied().unwrap_or(false) {
            return Err((
                ErrorCode::UncommittedTable,
                format!("{name} is not in the cluster's committed schema yet"),
            ));
        }
        // a scan reads a table whole, which reading its rows by key never grants
        if let Some(access) = self.restricted_access(client) {
            let held = access.on(position);
            if !held.contains(Privileges::SCAN) {
                let principal = self.principals.get(&client).cloned().unwrap_or_default();
                return Err((
                    ErrorCode::Unauthorized,
                    format!("{principal} may not scan {name}: it holds {held} on it"),
                ));
            }
        }
        // the client's build of the table is the node's
        if <D::ClientType as QuerySupport>::table_fingerprint_of(table_id) != Some(page.fingerprint) {
            return Err((
                ErrorCode::WrongFingerprint,
                format!("the scan's fingerprint of {name} is not this node's"),
            ));
        }
        match page.refusal() {
            Some((code, why)) => Err((code, why.to_owned())),
            None => Ok(()),
        }
    }

    /// Answer a page of a scan a connection sent: judge it, draw for it in its turn, have the
    /// executor hosting its lowest tablet read it, and hand its answer to the connection's writer
    ///
    /// # Arguments
    ///
    /// * `client` - The connection
    /// * `span` - The page's span
    /// * `page` - The page
    #[instrument(name = "Shard::handle_scan_frame", skip_all, fields(%client, page = %page.page))]
    pub(super) async fn handle_scan_frame(&mut self, client: Uuid, span: Span, page: ScanPage) {
        // a connection that has gone has nobody to answer
        let Some(reply_tx) = self.client_map.get(&client).cloned() else {
            return;
        };
        // this attempt at the page, which a cancel of it is bounded by (F75)
        let attempt = self.next_attempt;
        self.next_attempt += 1;
        let id = page.page;
        // what is refused here is answered here, once, by name
        if let Err((code, why)) = self.judge_scan(client, &page) {
            self.walks.client.refused += 1;
            if code == ErrorCode::Unauthorized {
                self.walks.client.unauthorized += 1;
            }
            let _ = reply_tx.send(objects::failure_reply(id, code, &why, attempt, &span)).await;
            return;
        }
        // who the page is for: its principal's answered and unwritten pages may hold its share of the
        // scan budget at most, so one tenant's connections that read nothing leave the rest to every
        // other's ([F148](../../../../docs/src/features/scan-shares.md))
        let principal = ScanPrincipal::of(self.principals.get(&client).map(String::as_str));
        let held = self.walks.held_by(client, &principal, &self.scans.principals);
        let most = self.scans.budget.limit() / PRINCIPAL_HELD_SHARE;
        // what the page will draw first, counted against its principal before it draws, so the
        // principal's pages being read count as its answers waiting to be written do (item 396)
        let ask = ScanAsk::of_page(&page);
        let first = ask.answer_bytes.min(ask.work).clamp(1, SCAN_MAX_BYTES);
        let Some(reserved) = HeldBytes::reserve(held.clone(), first, most) else {
            self.walks.client.refused += 1;
            self.walks.client.shed += 1;
            self.walks.client.shed_held += 1;
            let why = format!(
                "{principal}'s scan answers waiting to be written hold its share of this node's scan budget already"
            );
            let _ = reply_tx
                .send(objects::failure_reply(id, ErrorCode::Shedding, &why, attempt, &span))
                .await;
            return;
        };
        // where the page is told its client cancelled it or left, and where its waiter watches it
        let watch = Arc::new(PageWatch::default());
        let owed = match self.walks.serve(client, id, watch.clone()) {
            // a page under an id its connection has in flight is a frame that cannot be right
            Serve::Duplicate => {
                let mut archived = AlignedVec::new();
                archived.extend_from_slice(b"a scan's page was sent under an id already in flight");
                let reply = Reply {
                    id: Uuid::nil(),
                    index: 0,
                    end: true,
                    kind: ReplyKind::Fail {
                        code: ErrorCode::InvalidRequest,
                    },
                    span: span.clone(),
                    stamps: StageStamps::new(Stamp::now()),
                    archived,
                    range: crate::server::objects::RangeParts::default(),
                    attempt,
                    slot: 0,
                    token: None,
                    leader: None,
                    op: None,
                };
                let _ = reply_tx.send(reply).await;
                return;
            }
            // one connection's pages are bounded, answers unwritten among them, and the next is shed
            Serve::Full => {
                self.walks.client.refused += 1;
                self.walks.client.shed += 1;
                let why = format!(
                    "this connection owes {SCAN_PAGES_A_CONNECTION} pages of scans already, their answers written or not"
                );
                let _ = reply_tx
                    .send(objects::failure_reply(id, ErrorCode::Shedding, &why, attempt, &span))
                    .await;
                return;
            }
            Serve::Admitted(owed) => owed,
        };
        let in_rows = ask.body == ScanBody::Rows;
        let budget = self.scans.budget.clone();
        let loop_tx = self.shard_local_tx.clone();
        // a page that makes no progress for a whole query deadline is given up
        let patience = self.conf.networking.query_deadline.duration();
        glommio::spawn_local(async move {
            // its first tablet's draw, in its turn, before it takes a place in the scan class (F118)
            let drawn = {
                let watch = watch.clone();
                budget.draw_until(first, DRAW_WAIT, move || watch.is_abandoned()).await
            };
            // none: its client cancelled it or left, and nobody is answered
            let outcome = match drawn {
                Err(shed) => Some(Err(super::walk::scan_refusal(shed, None))),
                Ok(permit) => {
                    let (reply, answer) = kanal::bounded(1);
                    let call = ScanCall {
                        ask,
                        routed: false,
                        reply,
                        permit: Some(permit),
                        progress: Some(watch.clone()),
                        principal,
                    };
                    if loop_tx.send(ServerMsg::Scan(Box::new(call))).await.is_err() {
                        Some(Err(WalkRefusal::new(ErrorCode::Unavailable, "the shard's loop is gone")))
                    } else {
                        // the receive is kept, never raced bare (Resolved #152)
                        let mut answer = KeptReceiver::new(answer.to_async());
                        match super::walk::answered_while_moving(&mut answer, &watch, patience).await {
                            Some(Ok(outcome)) => Some(outcome),
                            // dropped unanswered: the page was given up
                            Some(Err(_)) => None,
                            None => Some(Err(WalkRefusal::new(
                                ErrorCode::Timeout,
                                "the page made no progress within the deadline",
                            ))),
                        }
                    }
                }
            };
            let mut served = Served {
                client,
                page: id,
                ended: None,
                in_rows,
                rows: 0,
                bytes: 0,
                tablets_refused: 0,
                refused: None,
            };
            let reply = match outcome {
                Some(Ok(read)) => {
                    served.ended = Some(read.ended);
                    served.rows = read.rows;
                    served.bytes = read.bytes;
                    served.tablets_refused = read.refusals.len() as u64;
                    // its answer's holds counted before the reservation goes, so the principal's
                    // count never dips under what the page holds (item 396)
                    let reply = scan_reply(&page, read, attempt, &span, owed, held);
                    drop(reserved);
                    Some(reply)
                }
                Some(Err(refusal)) => {
                    served.refused = Some(refusal.code);
                    Some(objects::failure_reply(id, refusal.code, &refusal.msg, attempt, &span))
                }
                None => None,
            };
            // a page its client cancelled is answered by the cancel alone, and one whose connection
            // ended by nobody; its answer, and the draw it holds, are dropped here. A page its own
            // waiter gave up is told so: its client still waits (Resolved #383)
            if let Some(reply) = reply.filter(|_| !watch.is_unasked()) {
                let _ = reply_tx.send(reply).await;
            }
            let _ = loop_tx.send(ServerMsg::ScanServed(Box::new(served))).await;
        })
        .detach();
    }

    /// This shard's walk and scan figures, the connections it ended for a stalled scan's answer
    /// among its clients' ([item 380](../../../../docs/src/appendix/resolved/unread-scan-answers-bounded.md))
    pub(super) fn scan_figures(&self) -> crate::shared::protocol::stats::ScanFigures {
        let mut figures = self.walks.figures(&self.scans);
        figures.client.stalled = self.scan_stalls.get();
        figures
    }

    /// Forget a page this shard coordinated, and count what it came to
    ///
    /// # Arguments
    ///
    /// * `served` - The page, as its task left it
    pub(super) fn handle_scan_served(&mut self, served: &Served) {
        self.walks.unserve(served.client, served.page);
        let figures = &mut self.walks.client;
        if let Some(ended) = served.ended {
            figures.answered += 1;
            figures.ended[ended as usize - 1] += 1;
            if served.in_rows {
                figures.in_rows += 1;
            } else {
                figures.in_partitions += 1;
            }
            figures.rows += served.rows;
            figures.bytes += served.bytes;
            figures.tablets_refused += served.tablets_refused;
        }
        if let Some(code) = served.refused {
            figures.refused += 1;
            if code == ErrorCode::Shedding {
                figures.shed += 1;
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::last_not_refused;
    use crate::shared::placement::tablet_range;

    /// A page's progress goes as far as the last of its tablets it did not refuse, past a refused
    /// one and never into it ([item 387](../../../../docs/src/appendix/resolved/reached-never-in-a-refused-tablet.md))
    #[test]
    fn a_pages_progress_never_lands_in_a_tablet_it_refused() {
        let tablets = [1u16, 2, 3, 5];
        // nothing refused: the last tablet's last key
        assert_eq!(last_not_refused(&tablets, &[]), Some(tablet_range(5).1));
        // the last refused: the one below it, and past one refused below that
        assert_eq!(last_not_refused(&tablets, &[5]), Some(tablet_range(3).1));
        assert_eq!(last_not_refused(&tablets, &[3, 5]), Some(tablet_range(2).1));
        // one refused in the middle moves nothing
        assert_eq!(last_not_refused(&tablets, &[2]), Some(tablet_range(5).1));
        // every one refused: the page covered nothing
        assert_eq!(last_not_refused(&tablets, &[1, 2, 3, 5]), None);
        assert_eq!(last_not_refused(&[], &[]), None);
    }
}
