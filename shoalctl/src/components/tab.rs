//! The tab bar component for shoalctl
//!
//! This module provides a clickable tab bar that allows users to switch
//! between different views in the application.

use kanal::AsyncSender;
use ratatui::{
    Frame,
    layout::{Position, Rect},
    style::Modifier,
    text::{Line, Span},
    widgets::{Block, Borders, Paragraph},
};
use rkyv::Archive;
use serde::{Deserialize, Serialize};
use shoal::client::scans::{PageFacts, Scan, ScanBuilder};
use shoal::client::{Errors, ListedObject, SendOptions, Shoal};
use shoal::shared::aggregates::Partial;
use shoal::shared::groups::{GroupKey, Groups};
use shoal::shared::identity::{BucketId, NodeId};
use shoal::shared::levels::LatencyLevel;
use shoal::shared::placement::TABLET_COUNT;
use shoal::shared::protocol::read::ReadLevel;
use shoal::shared::protocol::scan::TabletSet;
use shoal::shared::queries::{ShqlShow, ShqlTotal};
use shoal::shared::queries::parser::{self, ColumnInfo, ColumnRole, ParsedSelect, ParsedWrite, ShowBy, TypeValidator, WriteField, read_typed};
use shoal::traits::QuerySupport;
use std::collections::HashMap;
use std::marker::PhantomData;
use std::path::PathBuf;
use std::sync::{Arc, Mutex, PoisonError};
use std::time::{Duration, Instant};
use tokio::sync::{Semaphore, watch};
use tokio::task::AbortHandle;
use unicode_width::UnicodeWidthStr;
use uuid::Uuid;

use crate::AppEvent;
use crate::app::{QueryResult, write_failure};
use crate::clipboard::{self, Copied, CopyAs};
use crate::components::sidebar::Opened;
use crate::exports::{Export, Field, Source};
use crate::guard::{self, Access, Step, WriteKind};
use crate::history::{self, Ended, History, How};
use crate::images::{Drawn, Images};
use crate::imports::Import;
use crate::keymap::Action;
use crate::log::LogLines;
use crate::notices::{Finished, Outcome};
use crate::resume::KeptTab;
use crate::reads::{read_show, read_total};
use crate::script::{self, Halt, Script, Shown, Transcript};
use crate::session::{Session, Set};
use crate::tasks;
use crate::theme::{Role, Theme};
use crate::uploads::{self, Gathered, Upload};
use shoaladm::cluster::{ClusterAction, ClusterModel, Follow};

mod browser;
mod compare;
mod completion;
mod content;
mod deletes;
mod detail;
mod diagnosis;
mod download;
mod drill;
mod edits;
mod error;
mod export;
mod form;
mod grid;
mod highlight;
mod histogram;
mod history_search;
mod key_list;
mod laid;
mod log_view;
mod menu;
mod name;
mod palette;
mod preview;
mod progress;
mod query_bar;
mod rename_prompt;
mod round;
mod route;
mod running;
mod running_view;
mod save_prompt;
mod saved_list;
mod schema_hint;
mod session_list;
mod sort;
mod statement;
mod stats_view;
mod summary;
mod theme_list;
mod typed;
mod undo;
mod delete_objects;
mod upload;
mod trail;
mod value;
mod watching;

pub use browser::{BUCKET_PAUSE, Browser, Chosen, ListingState, SortBy};
pub use completion::{CompletionMenu, CompletionState};
pub use content::TabContent;
pub use delete_objects::{DeleteKeys, DeletePreview};
pub use deletes::{DeleteState, Deletes};
pub use detail::RowsAs;
pub use diagnosis::{Diagnosis, PAUSE, mistake};
pub use download::{DownloadPrompt, Picked, PickedObject, PromptKeys};
pub use drill::Drill;
pub use edits::{CellEditor, Edit, EditOutcome, EditState, EditedRow, Edits, select_row};
pub use error::{ErrorBar, QueryError};
pub use export::{ExportKeys, ExportPrompt};
pub use form::{Form, FormField};
pub use grid::{COLUMN_CAP, CellKind, Column, End, Grid, Hit, Note, Paging, SCAN_VIEW_ROWS, SelectedRow, Selection, Shape, Written};
pub use histogram::{Bar, Histogram, Rest};
pub use history_search::HistorySearch;
pub use key_list::KeyList;
pub use log_view::LogView;
pub use menu::Menu;
pub use name::{NEW_QUERY, OCEAN, OTHERS, TabName, pick};
pub use palette::{Found, Palette, PaletteAction, PaletteKeys, Reach};
pub use preview::{PREVIEW_BOUND, Preview, PreviewKeys, Previewed};
pub use progress::{Cost, LATEST_PAGES, NodeRead, PageLine, PageRead, Progress};
use route::Routed;
use statement::{WATCH_EVERY, explains, watches};
pub use query_bar::{QueryLayout, QueryRow, TabQueryBar, layout_query};
pub use rename_prompt::RenamePrompt;
pub use save_prompt::{SaveKeys, SavePrompt};
pub use saved_list::{SavedKeys, SavedList};
pub use session_list::{SessionKeys, SessionList};
pub use statement::{Statement, WATCH_ROWS};
pub use watching::Watch;
use watching::{Changes, Out};
pub use running_view::{RunningKeys, RunningView, Target};
pub use stats_view::StatsView;
pub use summary::{Holds, Loaded, Number, Summary};
pub use theme_list::{ThemeKeys, ThemeList};
pub use typed::TypedText;
pub use upload::{UploadKeys, UploadPreview, UploadPrompt};
pub use value::ValueEditor;
pub(crate) use browser::{counted, cut_start};
pub(crate) use grid::{cut, drawn_chars, pad, read_value};
pub(crate) use preview::refusal;
pub(crate) use progress::{count, grouped};
pub(crate) use route::explained;
pub(crate) use running::{spinner, time as time_taken};
pub(crate) use statement::found_none;
pub(crate) use typed::path_typed;
use typed::{word_after, word_before};
use undo::{Held, Undo};

/// What a session kept before a tab was named by its query calls a tab that nobody named
const OLD_LABELS: [&str; 2] = ["¯\\_(ツ)_/¯", "New Tab"];

/// What a resumed tab says where its rows would be
const NOT_RUN: &str = "not run since this session was resumed: Enter in the query box runs it";

/// What a tab is for
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum TabKind {
    /// Queries against the schema, which is what every tab was before F50
    Query,
    /// The cluster's state and the operations run on it
    /// ([F50](../../../docs/src/features/cluster-operations.md))
    Cluster,
    /// The latest lines the UI logged, with no query box
    Log,
    /// The cluster's figures over time, as `shoaladm stats` draws them, with no query box
    Stats,
    /// What the cluster is running, each stopped from here, with no query box
    /// ([F192](../../../docs/src/features/running-operations.md))
    Running,
}

impl TabKind {
    /// Whether a tab of this kind has a query box
    #[must_use]
    pub fn has_query_box(self) -> bool {
        !matches!(self, TabKind::Log | TabKind::Stats | TabKind::Running)
    }
}

/// What a cluster tab holds beside its content
#[derive(Debug, Clone, Default)]
pub struct ClusterState {
    /// The cluster as the last poll saw it
    pub model: Option<ClusterModel>,
    /// Why the last poll failed, if it did
    pub poll_error: Option<String>,
    /// An operation typed and previewed, waiting for a second `Enter`
    pub pending: Option<ClusterAction>,
    /// The operation being followed by its record, if one is
    pub following: Option<(Uuid, Follow)>,
    /// Whether that record is being read, so a slow node is asked for it once at a time
    pub reading: bool,
    /// The lines the follow-up last rendered, drawn under the model
    pub outcome: Vec<String>,
    /// The line of the operation that was sent last, which is what its end is said of
    pub sent: String,
    /// Whether the poller should keep going; cleared when the tab closes
    pub alive: Arc<std::sync::atomic::AtomicBool>,
}

/// A tab's hold on the scan it is showing, a page at a time
/// ([F146](../../../docs/src/features/shql-scan.md))
///
/// The scan runs on a task of its own, which asks for one page, sends it to the app, and then
/// waits until the view has asked for another. The tab says it wants one by raising `wanted`,
/// and stops the scan with [`ScanView::stop`], which ends the task wherever it waits: it drops its scan,
/// which cancels the pages it has in flight. A `SELECT` is held the same way, with no pages. The rows are the tab's [`Grid`]'s, never this's, since the task holds a clone.
#[derive(Debug, Clone, Default)]
pub struct ScanView {
    /// Whether the scan's task should keep going; cleared when the tab closes or runs another
    /// query. It is also what tells one scan's pages from the scan before it
    pub alive: Arc<std::sync::atomic::AtomicBool>,
    /// How many pages the view has asked for after the first
    pub wanted: Arc<std::sync::atomic::AtomicU64>,
    /// How many pages have been shown
    pub pages: u64,
    /// Whether the scan has ended
    pub done: bool,
    /// What ends the task, once it is started
    pub task: Option<AbortHandle>,
    /// When what is being waited for was asked: an answer, a total or a page. None while nothing is
    pub since: Option<Instant>,
    /// How far it has got
    pub progress: Progress,
    /// The rows its statement's `LIMIT` holds it to, if it has one
    limit: Option<u64>,
    /// What it was refused as, once it is
    refused: Option<String>,
    /// Whether the cursor goes to the new last row once the next page is in, since it was sent to the last there was
    following: bool,
    /// Whether it is an aggregate's, which reads on to its end without being asked for more
    totals: bool,
    /// What asks a script to stop. Its task is never dropped, since that would lose what became of a write it sent
    halts: Option<Arc<watch::Sender<bool>>>,
}

/// What a scan's task read since it last said so
#[derive(Debug, Clone, Default)]
pub struct ScanRead {
    /// Each page
    pub pages: Vec<PageRead>,
    /// What the scan was refused as, if that is how it ended
    pub refused: Option<String>,
}

/// An aggregate's total over the pages folded so far
#[derive(Debug, Clone)]
pub struct Folded {
    /// The total, a value a column: one row, or a row a group with the largest first
    pub drawn: Vec<Vec<String>>,
    /// How many groups it has, those not drawn among them, for one by group (F191)
    pub groups: Option<u64>,
    /// The rows it counts
    pub rows: u64,
    /// What was read since the last total its tab took
    pub read: ScanRead,
    /// Whether it is of the whole table
    pub done: bool,
}

/// Where an aggregate's newest total waits for its app to take it
///
/// Its task folds pages as fast as they come, and each event the app takes is a draw. So a total that was never
/// taken is replaced by the next, and there is one event at most waiting however far behind the app is.
#[derive(Debug, Clone, Default)]
pub struct FoldedSlot(Arc<Mutex<Option<Folded>>>);

impl FoldedSlot {
    /// Leave a total to be taken, returning whether the app has to be told that there is one
    ///
    /// # Arguments
    ///
    /// * `folded` - The total
    pub fn put(&self, mut folded: Folded) -> bool {
        // nothing panics while it holds this, and a total is whole or absent whatever did
        let mut slot = self.0.lock().unwrap_or_else(PoisonError::into_inner);
        let missed = slot.take();
        let tell = missed.is_none();
        // the pages of a total nobody took are still pages that were read
        if let Some(missed) = missed {
            let newer = std::mem::replace(&mut folded.read.pages, missed.read.pages);
            folded.read.pages.extend(newer);
        }
        *slot = Some(folded);
        tell
    }

    /// Take the newest total, if none has taken it
    #[must_use]
    pub fn take(&self) -> Option<Folded> {
        self.0.lock().unwrap_or_else(PoisonError::into_inner).take()
    }
}

impl ScanView {
    /// A view of a scan just started, none of its pages shown yet
    #[must_use]
    pub fn started() -> Self {
        ScanView {
            alive: Arc::new(std::sync::atomic::AtomicBool::new(true)),
            since: Some(Instant::now()),
            ..ScanView::default()
        }
    }

    /// Stop the scan, if one is running, whatever it is waiting for
    ///
    /// Its task is dropped where it waits, and with it the scan or the query it holds, which has its node
    /// stop too ([F75](../../../docs/src/features/client-cancel.md)).
    pub fn stop(&mut self) {
        // whatever it already sent is dropped by this
        self.alive.store(false, std::sync::atomic::Ordering::SeqCst);
        self.since = None;
        self.following = false;
        // a task that has ended is left as it is
        if let Some(task) = self.task.take() {
            task.abort();
        }
        // a script ends once the write it is at is answered, if it is at one
        if let Some(halts) = self.halts.take() {
            halts.send_replace(true);
        }
    }

    /// Ask the scan for the page after those shown, once however often it is asked for
    pub fn more(&mut self) {
        // a scan that is over has no page to ask for, and an aggregate asks for its own
        if self.running()
            && !self.totals
            && self.wanted.fetch_max(self.pages, std::sync::atomic::Ordering::SeqCst) < self.pages
        {
            // this is what asked for it, so it is waited for from now
            self.since = Some(Instant::now());
        }
    }

    /// Take in what the scan's task read
    ///
    /// # Arguments
    ///
    /// * `read` - What it read
    pub fn take(&mut self, read: ScanRead) {
        read.pages.into_iter().for_each(|page| self.progress.take(page));
        if read.refused.is_some() {
            self.refused = read.refused;
        }
    }

    /// Why the scan ended by itself, once it has
    fn end(&self) -> End {
        match (&self.refused, self.limit) {
            (Some(name), _) => End::Refused(name.clone()),
            (None, Some(limit)) if self.progress.rows >= limit => End::Limit,
            (None, _) => End::Done,
        }
    }

    /// Whether a scan is running and has more to hand out
    pub fn running(&self) -> bool {
        !self.done && self.alive.load(std::sync::atomic::Ordering::SeqCst)
    }
}
/// How long a scan's task waits between looks at whether its view wants another page
const SCAN_VIEW_POLL: std::time::Duration = std::time::Duration::from_millis(50);

/// How long pages that hand out no row are gathered for between two posts of how far their scan has got
const PROGRESS_POST: Duration = Duration::from_millis(100);

/// How the nodes a scan's pages came from are said, each looked up once
#[derive(Default)]
struct Names(HashMap<NodeId, String>);

impl Names {
    /// How the node a page came from is said
    ///
    /// # Arguments
    ///
    /// * `shoal` - The client, which holds the topology
    /// * `node` - The node, or none for a standalone one, whose pages name none
    fn of<S: QuerySupport>(&mut self, shoal: &Shoal<S>, node: Option<NodeId>) -> String {
        match node {
            None => "this node".to_owned(),
            Some(node) => self.0.entry(node).or_insert_with(|| address_of(shoal, node)).clone(),
        }
    }
}

/// What a tab's scan is sent to its app through, a page at a time
struct Pager<S: QuerySupport> {
    /// What it reads through and how, whose client knows its nodes' addresses
    session: Session<S>,
    /// The tab the pages are shown in
    tab_id: Uuid,
    /// The tab's view of the scan: whether it is still wanted, and how many pages are
    view: ScanView,
    /// Where the pages go
    app_tx: AsyncSender<AppEvent<S>>,
    /// How each node a page came from is said
    nodes: Names,
    /// What was read and not sent yet
    read: ScanRead,
    /// When any of it last was
    posted: Instant,
    /// Where an aggregate's newest total waits for the app
    folded: FoldedSlot,
}

impl<S: QuerySupport> Pager<S> {
    /// What sends a scan's pages to a tab
    ///
    /// # Arguments
    ///
    /// * `session` - What it reads through, and how
    /// * `tab_id` - The tab
    /// * `view` - The tab's view of the scan
    /// * `app_tx` - Where the pages go
    fn new(session: Session<S>, tab_id: Uuid, view: ScanView, app_tx: AsyncSender<AppEvent<S>>) -> Self {
        let (nodes, read, posted) = (Names::default(), ScanRead::default(), Instant::now());
        Pager { session, tab_id, view, app_tx, nodes, read, posted, folded: FoldedSlot::default() }
    }

    /// Count a page its scan read
    ///
    /// # Arguments
    ///
    /// * `rows` - The rows it handed the scan
    /// * `facts` - What it was
    fn count(&mut self, rows: u64, facts: &PageFacts) {
        let node = self.nodes.of(self.session.routed(), facts.node);
        self.read.pages.push(PageRead::of(node, rows, facts));
    }

    /// Send a page of the scan, or what ended it, with what was read since the last, false once nobody takes it
    ///
    /// # Arguments
    ///
    /// * `rows` - The page's rows, or why the scan was refused
    /// * `done` - Whether the scan has ended
    async fn send(&mut self, rows: Result<Vec<Vec<String>>, Errors>, done: bool) -> bool {
        self.send_said(rows, done, None).await
    }

    /// Send what [`Pager::send`] does, and what the rows do not say of themselves
    ///
    /// # Arguments
    ///
    /// * `rows` - The page's rows, or why the read was refused
    /// * `done` - Whether it has ended
    /// * `caution` - What there is to say, if there is anything
    async fn send_said(&mut self, rows: Result<Vec<Vec<String>>, Errors>, done: bool, caution: Option<String>) -> bool {
        let rows = rows.map_err(|error| {
            self.read.refused = Some(progress::named(&error));
            format!("{error:?}")
        });
        let (tab_id, alive, read) = (self.tab_id, self.view.alive.clone(), std::mem::take(&mut self.read));
        self.posted = Instant::now();
        self.app_tx.send(AppEvent::ScanPage { tab_id, alive, rows, read, done, caution }).await.is_ok()
    }

    /// Show an aggregate's total in place of the one before it, false once nobody takes it
    ///
    /// # Arguments
    ///
    /// * `drawn` - The total's rows, a value a column
    /// * `groups` - How many groups it has, for one by group
    /// * `rows` - The rows it counts
    /// * `done` - Whether it is of the whole table
    async fn total(&mut self, drawn: Vec<Vec<String>>, groups: Option<u64>, rows: u64, done: bool) -> bool {
        self.posted = Instant::now();
        let folded = Folded { drawn, groups, rows, read: std::mem::take(&mut self.read), done };
        // an app that has yet to take the total before this one takes this one in its place
        if !self.folded.put(folded) {
            return true;
        }
        let (tab_id, alive, folded) = (self.tab_id, self.view.alive.clone(), self.folded.clone());
        self.app_tx.send(AppEvent::ScanTotal { tab_id, alive, folded }).await.is_ok()
    }

    /// Say how far the scan has got where its pages hand out no row, as often as is worth a draw
    async fn progress(&mut self) {
        if self.posted.elapsed() < PROGRESS_POST {
            return;
        }
        let (tab_id, alive, read) = (self.tab_id, self.view.alive.clone(), std::mem::take(&mut self.read));
        self.posted = Instant::now();
        // a tab that is gone ends this task, so nobody has to be told
        let _ = self.app_tx.send(AppEvent::ScanProgress { tab_id, alive, read }).await;
    }

    /// Wait until the view asks for a page past those it was sent, false once it wants none
    ///
    /// # Arguments
    ///
    /// * `served` - How many pages it was sent
    async fn wanted(&self, served: u64) -> bool {
        loop {
            if !self.view.alive.load(std::sync::atomic::Ordering::SeqCst) {
                return false;
            }
            // the first page is asked for by the query itself
            if served == 0 || self.view.wanted.load(std::sync::atomic::Ordering::SeqCst) >= served {
                return true;
            }
            tokio::time::sleep(SCAN_VIEW_POLL).await;
        }
    }

    /// Show a running scan's or listing's pages: one, then another each time the view asks, until it ends
    /// or is stopped; a stopped one is dropped here, which cancels the pages it has in flight
    ///
    /// # Arguments
    ///
    /// * `running` - The scan, started
    async fn show(&mut self, mut running: Scan<'_, S, Vec<String>>)
    where
        S: Send + Sync + 'static,
    {
        let mut served = 0u64;
        while self.wanted(served).await {
            match running.next_page_with_facts().await {
                None => {
                    self.send(Ok(Vec::new()), true).await;
                    return;
                }
                Some(Err(error)) => {
                    self.send(Err(error), true).await;
                    return;
                }
                Some(Ok((rows, facts))) => {
                    self.count(rows.len() as u64, &facts);
                    // a page of no rows is not worth a scroll: the next is asked for at once
                    if rows.is_empty() {
                        self.progress().await;
                        continue;
                    }
                    // a scan whose limit this page met has nothing more to ask
                    let done = running.is_done();
                    if !self.send(Ok(rows), done).await || done {
                        return;
                    }
                    served += 1;
                }
            }
        }
    }
}

/// The address clients reach a node at, or its id where the topology does not have it
///
/// # Arguments
///
/// * `shoal` - The client, which holds the topology
/// * `node` - The node
fn address_of<S: QuerySupport>(shoal: &Shoal<S>, node: NodeId) -> String {
    let members = shoal.topology().map(|topology| topology.members).unwrap_or_default();
    members.into_iter().find(|member| member.node == node).map_or_else(|| node.to_string(), |member| member.client)
}

/// Start a scan, unless the session refused to make it
///
/// # Arguments
///
/// * `made` - The scan, or why it was refused
///
/// # Errors
///
/// Why the session refused it, or why it could not start.
async fn started<S, T>(made: Result<ScanBuilder<'_, S, T>, Errors>) -> Result<Scan<'_, S, T>, Errors>
where
    S: QuerySupport + Send + Sync + 'static,
{
    made?.start().await
}

/// Run a tab's scan: a page, then another each time the view asks, until it ends or is stopped
///
/// # Arguments
///
/// * `pager` - What sends its pages to the tab
/// * `scan` - The scan, as SHQL parsed it
async fn run_scan<S>(mut pager: Pager<S>, scan: shoal::shared::queries::ShqlScan)
where
    S: QuerySupport + Send + Sync + 'static,
{
    let session = pager.session.clone();
    // an aggregate is folded here and drawn as one row of its total so far (F156)
    if let Some(aggregate) = scan.aggregate.clone() {
        // one by group, or of a count that is not of rows, folds groups and is drawn a row a group (F191)
        let folded = if aggregate.group.is_some() {
            match started(session.scan(|shoal| shoal.groups_shql(scan))).await {
                Ok(running) => run_groups(&mut pager, &aggregate, running).await,
                Err(error) => Err(error),
            }
        } else {
            match started(session.scan(|shoal| shoal.aggregate_shql(scan))).await {
                Ok(running) => run_total(&mut pager, &aggregate, running).await,
                Err(error) => Err(error),
            }
        };
        if let Err(error) = folded {
            pager.send(Err(error), true).await;
        }
        return;
    }
    match started(session.scan(|shoal| shoal.scan_shql(scan))).await {
        Ok(running) => pager.show(running).await,
        Err(error) => drop(pager.send(Err(error), true).await),
    }
}

/// Fold a tab's aggregate to its end, showing the total at each page
///
/// It is the client's own fold, [`Scan::total`], which answers only once it has every page.
///
/// # Arguments
///
/// * `pager` - What sends its totals to the tab
/// * `aggregate` - The aggregate, which draws a total as a row
/// * `running` - The scan of its partials, started
///
/// # Errors
///
/// Whatever ended the scan, or partials that cannot be folded: an integer sum past 128 bits.
async fn run_total<S>(
    pager: &mut Pager<S>,
    aggregate: &shoal::shared::queries::ShqlAggregate,
    mut running: Scan<'_, S, Partial>,
) -> Result<(), Errors>
where
    S: QuerySupport + Send + Sync + 'static,
{
    let mut total = Partial::empty(running.terms());
    // a scan says it is over only when asked for a page past its last, so its last is told by the tablets left
    let mut finished = TabletSet::new();
    while let Some(page) = running.next_page_with_facts().await {
        let (partials, facts) = page?;
        for partial in &partials {
            total
                .fold(partial)
                .map_err(|error| Errors::Config(format!("an aggregate's partials did not fold: {error}")))?;
        }
        pager.count(partials.iter().map(|partial| partial.rows).sum(), &facts);
        facts.tablets.iter().filter(|tablet| tablet.next.is_none()).for_each(|tablet| finished.insert(tablet.tablet));
        let done = finished.len() == TABLET_COUNT;
        if !pager.total(vec![aggregate.row(&total)], None, total.rows, done).await || done {
            return Ok(());
        }
    }
    // ended by its scan's own word, with no page that finished the last tablet
    pager.total(vec![aggregate.row(&total)], None, total.rows, true).await;
    Ok(())
}

/// The most groups drawn while an aggregate by group runs: its largest so far, every one drawn once it is final
const RUNNING_GROUPS: usize = 1_000;

/// How many times as long as a running total took to draw is folded for before the next is drawn
///
/// Finding the largest of the groups goes over them all, so a total of millions is drawn less often than one of a few.
const FOLD_PER_DRAW: u32 = 4;

/// A group's value as a row's debug text writes its field, which tells a text of `NULL` from no value
///
/// # Arguments
///
/// * `key` - The group's value
pub(crate) fn written_key(key: &GroupKey) -> String {
    match key {
        GroupKey::Null => "None".to_owned(),
        GroupKey::Text(text) => format!("{text:?}"),
        key => key.to_string(),
    }
}

/// Fold a tab's aggregate by group to its end, showing the largest groups so far as it goes and every one at its end
/// ([F191](../../../docs/src/features/grouped-aggregates.md))
///
/// # Arguments
///
/// * `pager` - What sends its totals to the tab
/// * `aggregate` - The aggregate, which draws a total's groups as rows
/// * `running` - The scan of its groups, started
///
/// # Errors
///
/// Whatever ended the scan, or groups that cannot be folded: an integer sum past 128 bits.
async fn run_groups<S>(
    pager: &mut Pager<S>,
    aggregate: &shoal::shared::queries::ShqlAggregate,
    mut running: Scan<'_, S, Groups>,
) -> Result<(), Errors>
where
    S: QuerySupport + Send + Sync + 'static,
{
    let mut total = running.no_groups()?;
    // a statement with no field to group by is one row, of no group
    let by = aggregate.group.as_ref().is_some_and(|ask| !ask.by.is_empty());
    let shown = |total: &Groups, most: Option<usize>| {
        let groups = by.then_some(total.len() as u64);
        (aggregate.rows_keyed(total, most, written_key), groups, total.rows())
    };
    // when the next running total is due, and whether anything was folded since the last
    let mut due = Instant::now();
    let mut folded = false;
    loop {
        // the page is never dropped while it is waited for, only looked away from to draw what it left waiting
        let page = {
            let mut next = std::pin::pin!(running.next_page_with_facts());
            loop {
                tokio::select! {
                    page = &mut next => break page,
                    () = tokio::time::sleep_until(due.into()), if folded => {
                        let started = Instant::now();
                        let (drawn, groups, rows) = shown(&total, Some(RUNNING_GROUPS));
                        due = Instant::now() + PROGRESS_POST.max(started.elapsed() * FOLD_PER_DRAW);
                        folded = false;
                        if !pager.total(drawn, groups, rows, false).await {
                            return Ok(());
                        }
                    }
                }
            }
        };
        let (pages, facts) = match page {
            Some(Ok(page)) => page,
            Some(Err(error)) => {
                // what was folded before the refusal is shown under it
                if folded {
                    let (drawn, groups, rows) = shown(&total, Some(RUNNING_GROUPS));
                    pager.total(drawn, groups, rows, false).await;
                }
                return Err(error);
            }
            // its scan says it is over once every tablet was read, which is when its total is final
            None => {
                let (drawn, groups, rows) = shown(&total, None);
                pager.total(drawn, groups, rows, true).await;
                return Ok(());
            }
        };
        pager.count(pages.iter().map(Groups::rows).sum(), &facts);
        for groups in pages {
            total
                .fold(groups)
                .map_err(|error| Errors::Config(format!("an aggregate's groups did not fold: {error}")))?;
        }
        folded = true;
    }
}

/// Run a tab's listing of a bucket: a page of its objects, then another each time the view asks,
/// until it ends or is stopped ([F160](../../../docs/src/features/shql-list.md))
///
/// # Arguments
///
/// * `pager` - What sends its pages to the tab
/// * `list` - The listing, as SHQL parsed it
async fn run_list<S>(mut pager: Pager<S>, list: shoal::shared::queries::ShqlList)
where
    S: QuerySupport + Send + Sync + 'static,
{
    let session = pager.session.clone();
    match started(session.scan(|shoal| shoal.list_shql(list))).await {
        Ok(running) => pager.show(running).await,
        Err(error) => drop(pager.send(Err(error), true).await),
    }
}

/// Ask for a tab's total of the rows a `SELECT` would find, which comes whole
/// ([F195](../../../docs/src/features/partition-totals.md))
///
/// # Arguments
///
/// * `pager` - What sends it to the tab
/// * `total` - The statement, as SHQL bound it
async fn run_partition_total<S>(mut pager: Pager<S>, total: ShqlTotal<S::QueryKinds>)
where
    S: QuerySupport + Send + Sync + 'static,
    S::QueryKinds: Send,
    <S::ResponseKinds as Archive>::Archived:
        Send + rkyv::Deserialize<S::ResponseKinds, rkyv::rancor::Strategy<rkyv::de::Pool, rkyv::rancor::Error>>,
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
    let session = pager.session.clone();
    match read_total(&session, total).await {
        Ok((row, rows)) => pager.total(vec![row], None, rows, true).await,
        Err(error) => pager.send(Err(error), true).await,
    };
}

/// Ask every member for a table's largest or busiest partitions, for a tab
/// ([F193](../../../docs/src/features/hot-partitions.md))
///
/// # Arguments
///
/// * `pager` - What sends them to the tab
/// * `show` - The statement, as SHQL bound it
async fn run_show<S>(mut pager: Pager<S>, show: ShqlShow)
where
    S: QuerySupport + Send + Sync + 'static,
{
    let session = pager.session.clone();
    // they come whole, so the one page ends it
    match read_show(&session, &show).await {
        Ok((rows, caution)) => pager.send_said(Ok(rows), true, caution).await,
        Err(error) => pager.send(Err(error), true).await,
    };
}

/// How long a listing being browsed gathers objects for between two posts of them to its tree
///
/// A node answers a page of a thousand objects, and the tree is ordered and drawn again at each post. So a long listing is
/// drawn as often as a tab's running time is, however fast its pages come.
const BROWSE_POST: Duration = Duration::from_millis(100);

/// Read a bucket for the tab browsing it, posting what was read as it comes, until its listing ends, is stopped, or has
/// read as many objects as are read before the view is waited for to ask for more
///
/// # Arguments
///
/// * `session` - What to list through, and how
/// * `tab_id` - The tab whose tree the objects go in
/// * `bucket` - The bucket
/// * `pause` - How many objects to read before each wait
/// * `view` - The tab's view of it: whether it is still wanted, and how many posts are
/// * `app_tx` - Where the objects go
async fn run_browse<S>(
    session: Session<S>,
    tab_id: Uuid,
    bucket: BucketId,
    pause: u64,
    view: ScanView,
    app_tx: AsyncSender<AppEvent<S>>,
) where
    S: QuerySupport + Send + Sync + 'static,
{
    // what was read sent to the app, false once nobody takes it
    let send = |objects: Result<Vec<ListedObject>, String>, read: ScanRead, state: ListingState| {
        let (app_tx, alive) = (app_tx.clone(), view.alive.clone());
        async move { app_tx.send(AppEvent::BucketPage { tab_id, alive, objects, read, state }).await.is_ok() }
    };
    let mut running = match started(session.scan(|shoal| shoal.listing(bucket))).await {
        Ok(running) => running,
        Err(error) => {
            send(Err(format!("{error:?}")), ScanRead::default(), ListingState::Stopped).await;
            return;
        }
    };
    let mut gathered = Vec::new();
    let (mut read, mut nodes) = (ScanRead::default(), Names::default());
    let (mut served, mut unpaused) = (0u64, 0u64);
    let mut posted: Option<Instant> = None;
    loop {
        match running.next_page_with_facts().await {
            None => {
                send(Ok(gathered), read, ListingState::Done).await;
                return;
            }
            Some(Err(error)) => {
                // what was read before the refusal is shown under it, and nothing read leaves up what was shown before
                if gathered.is_empty() || send(Ok(gathered), std::mem::take(&mut read), ListingState::Reading).await {
                    send(Err(format!("{error:?}")), read, ListingState::Stopped).await;
                }
                return;
            }
            Some(Ok((objects, facts))) => {
                read.pages.push(PageRead::of(nodes.of(session.routed(), facts.node), objects.len() as u64, &facts));
                unpaused += objects.len() as u64;
                gathered.extend(objects);
            }
        }
        // the first objects are posted at once, and later ones once enough time has gone by
        let paused = unpaused >= pause;
        let due = posted.is_none_or(|posted| posted.elapsed() >= BROWSE_POST);
        if !paused && (gathered.is_empty() || !due) {
            continue;
        }
        let state = if paused { ListingState::Paused } else { ListingState::Reading };
        if !send(Ok(std::mem::take(&mut gathered)), std::mem::take(&mut read), state).await {
            return;
        }
        served += 1;
        posted = Some(Instant::now());
        if !paused {
            continue;
        }
        // wait until the view asks for more; a stopped listing is dropped here with its task
        unpaused = 0;
        while view.wanted.load(std::sync::atomic::Ordering::SeqCst) < served {
            tokio::time::sleep(SCAN_VIEW_POLL).await;
        }
    }
}

/// The entries or rows a page of an ordered SCAN shows at once (F169)
const ORDERED_VIEW_PAGE: usize = 200;

/// Read an ordered SCAN a page at a time for a tab, as a scan's are (F169)
///
/// # Arguments
///
/// * `pager` - What sends its pages to the tab
/// * `query` - The statement, bound again on this task
async fn run_ordered<S>(mut pager: Pager<S>, query: String)
where
    S: QuerySupport + Send + Sync + 'static,
{
    let session = pager.session.clone();
    // the level a statement named before itself is its session's already, so only the statement after it is bound (F173)
    let statement = parser::latency_prefix(&query).map_or(query.as_str(), |(_, rest)| rest);
    let bound = S::parse_ordered(statement).map_err(|error| Errors::Config(error.to_string()));
    let started = match bound.and_then(|ordered| session.ordered(|shoal| shoal.ordered_shql(ordered))) {
        Ok(ordered) => ordered.start().await,
        Err(error) => Err(error),
    };
    // a page of the view is as large as the pages it is merged from, where that was said
    let most = session.reads.page.map_or(ORDERED_VIEW_PAGE, |rows| rows as usize);
    let mut running = match started {
        Ok(running) => running,
        Err(error) => {
            pager.send(Err(error), true).await;
            return;
        }
    };
    // what it shows is merged from its tablets' own pages, which are what its progress counts
    running.keep_page_facts();
    let mut served = 0u64;
    while pager.wanted(served).await {
        let page = running.next_page(most).await;
        for read in running.take_page_facts() {
            pager.count(read.rows, &read.facts);
        }
        match page {
            None => {
                pager.send(Ok(Vec::new()), true).await;
                return;
            }
            Some(Err(error)) => {
                pager.send(Err(error), true).await;
                return;
            }
            Some(Ok(rows)) => {
                if !pager.send(Ok(rows), false).await {
                    return;
                }
                served += 1;
            }
        }
    }
}

/// The most rows whose updates or deletes are sent at once
const ROWS_IN_FLIGHT: usize = 8;

/// Everything that is done to a cell or its row, in the order a menu lists it
const CELL_ACTIONS: [Action; 19] = [
    Action::EditCell,
    Action::CommitEdits,
    Action::UndoEdit,
    Action::FilterByValue,
    Action::CountByValue,
    Action::GroupByColumn,
    Action::ReadPartition,
    Action::ReadNextRows,
    Action::ReadInOrder,
    Action::SortColumn,
    Action::CopyTsv,
    Action::CopyCsv,
    Action::CopyJson,
    Action::CopyInserts,
    Action::ToggleDetail,
    Action::ToggleHistogram,
    Action::ToggleRoute,
    Action::CopyRow,
    Action::DeleteRows,
];

/// Why nothing can be done to a grid's rows while writes of them are being sent, if any are
///
/// # Arguments
///
/// * `grid` - The grid
fn still_sending(grid: &Grid) -> Option<String> {
    grid.sending()?;
    let what = if grid.edits.sending().is_some() { "edits" } else { "deletes" };
    Some(format!("the {what} are being sent: wait for them, or cancel to stop waiting"))
}

/// A table's fields and what judges a value of each, if the schema has the table
///
/// # Arguments
///
/// * `table` - The table's name
fn form_columns<S: QuerySupport>(table: &str) -> Option<Vec<(ColumnInfo, TypeValidator)>> {
    let columns = S::table_columns(table)?;
    columns.into_iter().map(|info| S::table_field_validator(table, info.name).map(|judge| (info, judge))).collect()
}

/// The rows a `SELECT` says it takes at most, if it says
///
/// # Arguments
///
/// * `query` - The statement
fn limit_of(query: &str) -> Option<u64> {
    ParsedSelect::new(query).ok().and_then(|select| select.limit).map(|limit| limit as u64)
}

/// The table a row is inserted into where a tab shows no table's rows: the one its query names, or the only one
///
/// # Arguments
///
/// * `query` - What the tab's query box holds
fn named_table<S: QuerySupport>(query: &str) -> Option<&'static str> {
    // a bucket's own tables are written by the bucket alone
    let generated = S::generated_tables();
    let tables: Vec<&str> =
        S::table_names().iter().copied().filter(|name| generated.iter().all(|(table, _)| table != name)).collect();
    let words = query.split(|c: char| !parser::is_ident_continue(c));
    let named = words.into_iter().find_map(|word| tables.iter().copied().find(|table| *table == word));
    named.or(match tables[..] {
        [only] => Some(only),
        _ => None,
    })
}

/// Read a row of a table out of a grid: its whole key, and each filter field that is shown
///
/// # Arguments
///
/// * `grid` - The grid
/// * `number` - The row's number
/// * `table` - The name of the table
/// * `columns` - The table's fields
///
/// # Errors
///
/// An answer without the row's whole key, or a value of it or of a filter field that cannot be read back.
fn shown_row<S: QuerySupport>(grid: &Grid, number: u64, table: &str, columns: &[ColumnInfo]) -> Result<EditedRow, String> {
    let Some(key) = grid.row_key(number) else {
        return Err(format!(
            "this answer does not show the whole key of its rows of {table}, so none can be edited or deleted"
        ));
    };
    let judged = |(name, shown)| (name, shown, S::table_field_validator(table, name));
    let filters = columns
        .iter()
        .filter(|info| info.has_role(ColumnRole::Filter))
        .filter_map(|info| Some((info.name, grid.shown(number, info.name)?)));
    EditedRow::read(number, table, key.into_iter().map(judged), filters.map(judged))
}

/// Read the fields of a row that neither name it nor are filters out of a grid, for its delete to be held to
///
/// One that is not shown, or whose value cannot be read back, is left out, which the delete's preview says.
///
/// # Arguments
///
/// * `grid` - The grid
/// * `row` - The row, as it was read
/// * `columns` - Its table's fields
fn other_fields<S: QuerySupport>(grid: &Grid, row: &EditedRow, columns: &[ColumnInfo]) -> Vec<WriteField> {
    columns
        .iter()
        // the key and the filter fields are named already
        .filter(|info| row.key.iter().chain(&row.condition).all(|field| field.name != info.name))
        .filter_map(|info| {
            // a value its type does not take was read as something it is not
            let judge = S::table_field_validator(&row.table, info.name);
            read_typed(grid.shown(row.number, info.name)?, judge).map(|value| WriteField::new(info.name, value))
        })
        .collect()
}

/// Open the cell under a grid's cursor
///
/// # Arguments
///
/// * `grid` - The grid
///
/// # Errors
///
/// Why the cell cannot be edited: what its field is, or what its row lacks.
fn open_cell<S: QuerySupport>(grid: &Grid) -> Result<CellEditor, String> {
    if let Some(why) = still_sending(grid) {
        return Err(why);
    }
    let (number, at) = grid.cursor();
    let Some(column) = grid.columns.get(at).filter(|_| !grid.rows.is_empty()) else {
        return Err("there is no cell to edit".to_owned());
    };
    if grid.deletes.deleted(number) {
        return Err(format!("row {number} was deleted, so it cannot be edited"));
    }
    // a total and a bucket's listing are no rows of a table
    let described = grid.table.as_deref().and_then(|table| Some((table, S::table_columns(table)?)));
    let Some((table, columns)) = described else {
        return Err("these are no table's rows, so none of their cells can be edited".to_owned());
    };
    let name = column.name.as_str();
    let Some(info) = columns.iter().find(|info| info.name == name) else {
        return Err(format!("'{name}' is no field of {table}, so it cannot be edited"));
    };
    // a field is locked by what it was declared to do
    let roles: Vec<String> = info.roles.iter().map(ToString::to_string).collect();
    let roles = roles.join(" and ");
    if info.has_role(ColumnRole::Partition) || info.has_role(ColumnRole::Sort) {
        return Err(format!("'{name}' is locked: it is a {roles} field of {table}, which names its row"));
    }
    if !info.has_role(ColumnRole::Update) {
        let what = if roles.is_empty() { "a field with no role".to_owned() } else { format!("role {roles}") };
        return Err(format!("'{name}' is locked: {what} in {table}, and only an update field can be edited"));
    }
    let Some(validator) = S::table_field_validator(table, name) else {
        return Err(format!("'{name}' is no field of {table}, so it cannot be edited"));
    };
    // the row is named by its whole key, and held to each filter field that is shown
    let row = shown_row::<S>(grid, number, table, &columns)?;
    // start from what is staged for the cell, or what it shows
    let shown = grid.shown(number, name).and_then(|shown| read_typed(shown, Some(validator)));
    let staged = grid.edits.at(number, at).map(|edit| edit.value().clone());
    Ok(CellEditor::open(row, at, info, validator, shown, staged))
}

/// Send a write of one row, returning how a read of the row is held to it
///
/// The read is at `One`, held to the write by the session token the write answered with, so it shows the write
/// whichever copy serves it ([F41](../../../docs/src/features/read-consistency.md)). A standalone node answers
/// with none, and has one copy.
///
/// # Arguments
///
/// * `session` - What to send through
/// * `kind` - What the write is
/// * `table` - The name of the row's table
/// * `write` - The write, bound
///
/// # Errors
///
/// Why it did not land, or is not known to have.
async fn send_write<S>(session: &Session<S>, kind: WriteKind, table: &str, write: S::QueryKinds) -> Result<SendOptions, String>
where
    S: QuerySupport + Send + Sync + 'static,
    S::QueryKinds: Send,
    for<'a> <<S as QuerySupport>::ResponseKinds as rkyv::Archive>::Archived: rkyv::bytecheck::CheckBytes<
            rkyv::rancor::Strategy<
                rkyv::validation::Validator<
                    rkyv::validation::archive::ArchiveValidator<'a>,
                    rkyv::validation::shared::SharedValidator,
                >,
                rkyv::rancor::Error,
            >,
        >,
    <S::ResponseKinds as rkyv::Archive>::Archived: rkyv::Deserialize<
            S::ResponseKinds,
            rkyv::rancor::Strategy<rkyv::de::Pool, rkyv::rancor::Error>,
        >,
{
    // a refusal is told as a typed write's is
    let response = session.write(write).await.map_err(|error| write_failure(kind, table, &error))?;
    let options = SendOptions::new().read(ReadLevel::One);
    Ok(match response.session_token() {
        Some(token) => options.token(token),
        None => options,
    })
}

/// Send a write that leaves a row behind, and read the row back whole once it lands
///
/// # Arguments
///
/// * `session` - What to send through
/// * `kind` - What the write is
/// * `table` - The name of the row's table
/// * `key` - The row's whole key
/// * `write` - The write, bound
async fn write_and_read<S>(
    session: Session<S>,
    kind: WriteKind,
    table: String,
    key: Vec<WriteField>,
    write: S::QueryKinds,
) -> EditOutcome
where
    S: QuerySupport + Send + Sync + 'static,
    S::QueryKinds: Send,
    for<'a> <<S as QuerySupport>::ResponseKinds as rkyv::Archive>::Archived: rkyv::bytecheck::CheckBytes<
            rkyv::rancor::Strategy<
                rkyv::validation::Validator<
                    rkyv::validation::archive::ArchiveValidator<'a>,
                    rkyv::validation::shared::SharedValidator,
                >,
                rkyv::rancor::Error,
            >,
        >,
    <S::ResponseKinds as rkyv::Archive>::Archived: rkyv::Deserialize<
            S::ResponseKinds,
            rkyv::rancor::Strategy<rkyv::de::Pool, rkyv::rancor::Error>,
        >,
{
    let options = match send_write(&session, kind, &table, write).await {
        Ok(options) => options,
        Err(why) => return EditOutcome::Failed(why),
    };
    // then the row it is in, whole
    let query = match S::parse(&select_row(&table, &key)) {
        Ok(query) => query,
        Err(error) => return EditOutcome::Unread(error.to_string()),
    };
    match session.client().send_one_with(query, &options).await {
        Ok(response) => match response.format_response() {
            Some((headers, mut rows)) if !rows.is_empty() => EditOutcome::Read {
                headers: headers.into_iter().map(str::to_owned).collect(),
                values: rows.swap_remove(0),
            },
            _ => EditOutcome::Gone,
        },
        // a get that finds no row answers that it did not succeed
        Err(Errors::QueryDidNotSucceed { .. }) => EditOutcome::Gone,
        Err(error) => EditOutcome::Unread(format!("{error:?}")),
    }
}

/// Send writes of several rows, up to [`ROWS_IN_FLIGHT`] at once, posting what comes of each as it is answered
///
/// No write's handle is kept, since nothing that stops a tab stops a write already entered.
///
/// # Arguments
///
/// * `app_tx` - Where each row's outcome goes
/// * `rows` - Each row's number, and its write's round trip
/// * `lost` - What came of a write whose task panicked, from what it said
/// * `event` - The event a row's outcome is posted as
fn send_rows<S, O, W, L, E>(app_tx: &AsyncSender<AppEvent<S>>, rows: Vec<(u64, W)>, lost: L, event: E)
where
    S: QuerySupport,
    AppEvent<S>: Send,
    O: Send + 'static,
    W: Future<Output = O> + Send + 'static,
    L: FnOnce(String) -> O + Clone + Send + 'static,
    E: FnOnce(u64, O) -> AppEvent<S> + Clone + Send + 'static,
{
    let slots = Arc::new(Semaphore::new(ROWS_IN_FLIGHT));
    for (number, work) in rows {
        // what posts the row's outcome, whether it is one or a panic
        let (app_tx, event, lost, slots) = (app_tx.clone(), event.clone(), lost.clone(), slots.clone());
        let post = move |outcome| async move {
            // with the UI gone there is nobody to tell
            let _ = app_tx.send(event(number, outcome)).await;
        };
        let answered = post.clone();
        let sending = async move {
            // the semaphore is never closed, so this only waits its turn
            let _slot = slots.acquire().await;
            answered(work.await).await;
        };
        tasks::spawn(sending, move |said| post(lost(said)));
    }
}

/// How long an answer's rows are exported as they are shown, after which its statement is run again for them, as decided with
/// the user (2026-12-23)
pub const FRESH: Duration = Duration::from_secs(10 * 60);

/// What a scan's or a listing's first page will be shown in, once it comes
#[derive(Debug, Clone)]
enum Opening {
    /// Rows, in a grid
    Grid(Grid),
    /// A bucket's objects, in a tree of their paths
    Bucket(Browser),
}

/// A query of the query box that has yet to end, as the history is told of it
#[derive(Debug, Clone)]
struct Run {
    /// What the history knows it by
    id: Uuid,
    /// Its text
    query: String,
    /// The rows or objects it handed out so far, or those its total counts, if it has any to
    rows: Option<u64>,
    /// How long its answers so far were waited for, which leaves out the time its reader took over them
    waited: Duration,
}

impl Run {
    /// How many rows or objects it handed out, as it is said, if it has any to
    fn handed_out(&self) -> Option<String> {
        // a listing hands out a bucket's objects
        let lists = self.query.split_whitespace().next().is_some_and(|word| word.eq_ignore_ascii_case("LIST"));
        self.rows.map(|rows| count(rows, if lists { "object" } else { "row" }))
    }
}

/// A query of the history that the query box holds as it was run
#[derive(Debug, Clone)]
struct Recalled {
    /// Which it is, for the one before or after it
    id: Uuid,
    /// What the box held before the first was recalled
    draft: String,
}

/// A file of statements that was read for a `SOURCE`
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Sourced {
    /// The `SOURCE` it was read for, as the query box held it
    pub query: String,
    /// The file, as it is named in the script's failures
    pub name: String,
    /// Its statements as they were read, which are what is run whatever becomes of the file
    pub script: Arc<Script>,
}

/// The script a tab ran last, while what came of it is shown
#[derive(Debug, Clone)]
struct Ran {
    /// The file it was read from
    name: String,
    /// What came of it so far
    transcript: Transcript,
    /// Whether it is running
    running: bool,
}

/// A single tab in the application
#[derive(Debug, Clone)]
pub struct Tab<S: QuerySupport> {
    /// The unique identifier for this tab
    pub id: Uuid,
    /// What this tab is for
    pub kind: TabKind,
    /// The cluster this tab shows, on a cluster tab
    pub cluster: ClusterState,
    /// The view of the log, on a log tab
    pub log: Option<LogView>,
    /// The cluster's figures, on a stats tab
    pub stats: Option<StatsView>,
    /// What the cluster is running, on a running tab
    pub operations: Option<RunningView>,
    /// The scan this tab shows, when its query was one
    pub scan: ScanView,
    /// What this tab is called
    pub name: TabName,
    /// The rows to display, which are drawn in place of `content` while there are any
    pub grid: Option<Grid>,
    /// How rows are shown here, whichever query they are of
    rows_as: RowsAs,
    /// The bucket being browsed, which is never shown beside rows
    pub browser: Option<Browser>,
    /// How many objects of a bucket are read before a key is waited for to read as many more
    pub bucket_pause: u64,
    /// What a scan or a listing that has yet to answer is shown in, once its first page comes
    opening: Option<Opening>,
    /// Whether what this tab runs has yet to answer, `content` saying what that is
    waiting: bool,
    /// What this tab was running when it was cancelled and how long it had, until it runs something else
    cancelled: Option<String>,
    /// Whether more rows were to come under those this tab holds a copy of, until it shows an answer of its own
    held: Option<Paging>,
    /// The write previewed last, sent by a second `Enter` and forgotten by `Esc` or any edit
    /// ([F188](../../../docs/src/features/shql-writes.md))
    pub preview: Option<ParsedWrite>,
    /// The file of statements previewed last, one of which writes, sent and forgotten as a write is
    pub script_preview: Option<Sourced>,
    /// The script whose transcript `content` is, if it is one's
    ran_script: Option<Ran>,
    /// The row being filled in to be inserted, drawn over the rows, if one is
    pub form: Option<Form>,
    /// The writes of its rows previewed last, sent by a second `Enter` and forgotten by `Esc`: the updates its staged
    /// edits make, the deletes of the rows selected, or the insert of the row filled in, never some of each
    pub rows_preview: Option<Vec<ParsedWrite>>,
    /// How far down that preview is scrolled, in lines
    pub preview_scroll: usize,
    /// The write this tab waits for the outcome of, if it does
    writing: Option<WriteKind>,
    /// The query of the box that is running, until it ends
    run: Option<Run>,
    /// What happened to this tab's queries that the history has yet to be told
    ran: Vec<history::Event>,
    /// What ended here, or stopped to wait for its reader, since the UI last asked, whichever kind of work it was
    finished: Vec<Finished>,
    /// How the work stands that ended here last, and when it did, while this tab has yet to be shown since
    pub unseen: Option<(Outcome, Instant)>,
    /// The query of the box that was run last, which the rows shown next answer
    asked: Option<String>,
    /// The query this tab runs again on a timer, while it does
    pub watch: Option<Watch>,
    /// The path the rows or the bucket shown are exported to, while it is being typed
    pub export_prompt: Option<ExportPrompt>,
    /// The query of the history that the box holds, until it is edited
    recalled: Option<Recalled>,
    /// The text to display where there are no rows: a message, or a cluster tab's frames
    pub content: String,
    /// The error to display under the query, which is cleared by any edit to it
    pub error: Option<QueryError>,
    /// What is wrong with the query as it is typed, before it is run
    pub diagnosis: Diagnosis,
    /// This query string for this tab
    pub query: String,
    /// The cursor position within the query text
    pub query_cursor: usize,
    /// The latency level this tab's queries ask for, or each kind's default; a query's own `AT <level>` wins
    /// ([F173](../../../docs/src/features/latency-levels-on-the-wire.md))
    pub latency: Option<LatencyLevel>,
    /// What the query box held before each edit
    undo: Undo,
    /// The completions on offer for the query as it currently stands
    pub completion: CompletionState,
    /// Vertical scroll offset for the content area, in lines: any number of them, since the pane draws only the
    /// lines it shows ([item 480](../../../docs/src/appendix/resolved/long-views-scroll-to-their-end.md))
    pub scroll_y: usize,
    /// Horizontal scroll offset for the content area
    pub scroll_x: u16,
    /// The type of queries this Tab can handle
    phantom: PhantomData<S>,
}

impl<S: QuerySupport> Tab<S> {
    /// Show an answer's rows whole, in place of whatever this tab showed
    ///
    /// # Arguments
    ///
    /// * `table` - The name of the table the rows are of
    /// * `headers` - The name of each column
    /// * `rows` - The rows, a value a column
    pub fn show_rows(&mut self, table: &str, headers: &[&str], rows: Vec<Vec<String>>) {
        self.count_run(rows.len() as u64);
        self.end_run(How::Done);
        // the table's fields say which columns are a row's key
        let mut grid = Grid::of_rows::<S, _>(table, headers);
        grid.push(rows);
        // the rows after these are read as many at a time
        grid.limit = self.scan.limit;
        self.put_up(grid);
        self.browser = None;
        self.ran_script = None;
        // no scan's page may be added to these
        self.opening = None;
        self.waiting = false;
        self.writing = None;
        self.cancelled = None;
        self.scan = ScanView::default();
        self.error = None;
    }

    /// Show a grid in place of whatever rows this tab showed, the way it shows them
    ///
    /// # Arguments
    ///
    /// * `grid` - The grid
    fn put_up(&mut self, mut grid: Grid) {
        grid.show_as(self.rows_as);
        // what they answer is what is run again to export them
        grid.statement.clone_from(&self.asked);
        grid.answered = Instant::now();
        self.grid = Some(grid);
        // these are its own, whatever it held a copy of
        self.held = None;
        // a path half typed was for the rows before
        self.export_prompt = None;
    }

    /// Show rows some way here, or as cells alone where they are shown that way already
    ///
    /// # Arguments
    ///
    /// * `rows_as` - The way to show them
    pub fn toggle_rows_as(&mut self, rows_as: RowsAs) {
        self.show_rows_as(if self.rows_as == rows_as { RowsAs::Grid } else { rows_as });
    }

    /// Show rows some way here, those shown now and those of whatever is run after
    ///
    /// # Arguments
    ///
    /// * `rows_as` - The way to show them
    pub fn show_rows_as(&mut self, rows_as: RowsAs) {
        self.rows_as = rows_as;
        if let Some(grid) = &mut self.grid {
            grid.show_as(rows_as);
        }
    }

    /// Where the row shown whole, or the histogram, beside the cells is drawn, if it is on screen
    #[must_use]
    pub fn detail_area(&self) -> Option<Rect> {
        self.grid.as_ref().filter(|_| !self.covers_rows())?.detail_area()
    }

    /// Whether a preview or a row being filled in is drawn over this tab's rows
    fn covers_rows(&self) -> bool {
        self.preview.is_some() || self.script_preview.is_some() || self.rows_preview.is_some() || self.form.is_some()
    }

    /// What of this tab's rows is drawn at a place on the screen, if they can be clicked there
    ///
    /// # Arguments
    ///
    /// * `at` - The place
    #[must_use]
    pub fn hit(&self, at: Position) -> Option<Hit> {
        // where an export's path is typed, the keys are its own until it is put away
        let free = !self.covers_rows() && self.export_prompt.is_none();
        self.grid.as_ref().filter(|_| free)?.hit(at.x, at.y)
    }

    /// Do what a click does to this tab's rows: go to a cell, sort by a column, or take hold of its edge
    ///
    /// A cell half typed is staged first, as a spreadsheet does, and one that holds no value its field can take keeps the keys.
    /// A scan is asked for nothing, since a click goes only to what is on screen.
    ///
    /// Returns whether it went to a cell.
    ///
    /// # Arguments
    ///
    /// * `at` - Where on the screen the click was
    /// * `alone` - Whether the cell is to be all that is selected, even in select mode
    pub(crate) fn click(&mut self, at: Position, alone: bool) -> bool {
        let Some(hit) = self.hit(at) else { return false };
        let Some(grid) = &mut self.grid else { return false };
        // whatever was said under the rows was of what was done before this
        grid.note = None;
        if let Some(editor) = &grid.editor {
            // a click in the cell being typed in leaves it as it is
            if matches!(hit, Hit::Cell { row, column } if editor.cell() == (grid.number_at(row), column)) {
                return false;
            }
            grid.stage();
            if grid.editor.is_some() {
                return false;
            }
        }
        // and so was sending the cursor to the end
        self.scan.following = false;
        match hit {
            Hit::Cell { row, column } => {
                if alone {
                    grid.clear_selection();
                }
                grid.go_to(row, column);
                return true;
            }
            Hit::Header(column) => grid.sort_by(column),
            Hit::Edge(column) => grid.hold_edge(column, at.x),
        }
        false
    }

    /// Whether the cell under the cursor can be edited, by its field, its row and what the session may do
    ///
    /// # Arguments
    ///
    /// * `access` - Whether the session may write
    #[must_use]
    pub fn edits_cell(&self, access: &Access) -> bool {
        let rows = self.grid.as_ref().filter(|grid| !grid.rows.is_empty());
        rows.is_some_and(|grid| access.check(WriteKind::Update).is_ok() && open_cell::<S>(grid).is_ok())
    }

    /// What can be done to the cell under the cursor, by what its field was declared to do, its row and what the session may do
    ///
    /// # Arguments
    ///
    /// * `access` - Whether the session may write
    #[must_use]
    pub fn menu_actions(&mut self, access: &Access) -> Vec<Action> {
        if self.covers_rows() || self.export_prompt.is_some() {
            return Vec::new();
        }
        // one total has no values to draw, which is known once they are looked at
        let drawn = self.grid.as_mut().is_some_and(|grid| grid.histogram().is_ok());
        let Some(grid) = self.grid.as_ref().filter(|grid| !grid.rows.is_empty() && grid.editor.is_none()) else {
            return Vec::new();
        };
        let may = |kind| access.check(kind).is_ok();
        let idle = still_sending(grid).is_none();
        let staged = !grid.edits.is_empty() && idle;
        // whose fields are known, so a row of it can be filled in
        let table = grid.table.as_deref().is_some_and(|table| S::table_columns(table).is_some());
        let fits = |action: &Action| match action {
            Action::EditCell => self.edits_cell(access),
            Action::CommitEdits => staged && may(WriteKind::Update),
            Action::UndoEdit => staged,
            Action::ToggleHistogram => drawn,
            Action::ToggleRoute => drill::partition_of::<S>(grid, grid.cursor().0).is_ok(),
            Action::CopyRow => table && self.no_form(access).is_none(),
            Action::CopyInserts => {
                let columns = grid.table.as_deref().and_then(S::table_columns);
                columns.is_some_and(|columns| clipboard::missing(&columns, &grid.fields::<S>()).is_none())
            }
            Action::DeleteRows => idle && may(WriteKind::Delete) && self.selected_deletes().is_ok(),
            // a query says for itself whether the cell can be asked it, and the rest are done to any
            _ => self.offers(*action),
        };
        CELL_ACTIONS.iter().copied().filter(fits).collect()
    }

    /// Look up where the row under the cursor is held, for the pane that says so, while it is shown
    ///
    /// # Arguments
    ///
    /// * `session` - The session a query of the row would be sent through
    pub(crate) fn find_route(&mut self, session: &Session<S>) {
        let Some(grid) = self.grid.as_mut().filter(|grid| grid.rows_as == RowsAs::Route) else { return };
        let (number, _) = grid.cursor();
        grid.route.routed = match grid.rows.is_empty() {
            true => None,
            false => Some(drill::partition_of::<S>(grid, number).and_then(|statement| {
                let query = S::parse(&statement).map_err(|error| format!("SHQL refuses {statement}: {}", error.message))?;
                Ok(Routed::of(session, statement, &query))
            })),
        };
    }

    /// Show text in place of whatever this tab showed
    ///
    /// # Arguments
    ///
    /// * `text` - The text
    pub fn show_text(&mut self, text: String) {
        self.end_run(How::Done);
        self.grid = None;
        self.export_prompt = None;
        self.browser = None;
        self.opening = None;
        self.waiting = false;
        self.writing = None;
        self.cancelled = None;
        self.scan = ScanView::default();
        self.ran_script = None;
        self.content = text;
        self.scroll_y = 0;
        self.scroll_x = 0;
        self.error = None;
    }

    /// Start showing a scan of a table, or its aggregate's total
    /// ([F146](../../../docs/src/features/shql-scan.md), [F156](../../../docs/src/features/shard-aggregates.md))
    ///
    /// # Arguments
    ///
    /// * `scan` - The scan, as SHQL bound it
    pub fn open_scan(&mut self, scan: &shoal::shared::queries::ShqlScan) {
        let grid = Grid::of_scan::<S>(scan);
        self.open(grid, format!("scanning {}...", scan.table_name), scan.limit);
        self.scan.totals = scan.aggregate.is_some();
        // it reads every tablet, so what is left of it can be told
        self.scan.progress = Progress::of_every_tablet();
    }

    /// Start showing a listing of a bucket ([F160](../../../docs/src/features/shql-list.md))
    ///
    /// # Arguments
    ///
    /// * `list` - The listing, as SHQL bound it
    pub fn open_list(&mut self, list: &shoal::shared::queries::ShqlList) {
        self.open(Grid::of_listing(), format!("listing {}...", list.bucket_name), list.limit);
        self.scan.progress = Progress::of_every_tablet();
    }

    /// Start waiting for the total of the rows a `SELECT` would find
    /// ([F195](../../../docs/src/features/partition-totals.md))
    ///
    /// # Arguments
    ///
    /// * `total` - The statement, as SHQL bound it
    pub fn open_total(&mut self, total: &ShqlTotal<S::QueryKinds>) {
        self.open(Grid::of_aggregate(&total.aggregate.headings), format!("totalling rows of {}...", total.table_name), None);
        self.scan.totals = true;
    }

    /// Start waiting for a table's largest or busiest partitions, saying how long a count of its queries takes
    ///
    /// # Arguments
    ///
    /// * `show` - The statement, as SHQL bound it
    pub fn open_show(&mut self, show: &ShqlShow) {
        let waiting = match show.by {
            ShowBy::Largest => format!("sizing the partitions of {}...", show.table_name),
            ShowBy::Busiest { window } => format!("counting the queries of {} for {window:?}...", show.table_name),
        };
        self.open(Grid::of_show::<S>(show), waiting, Some(show.limit.into()));
    }

    /// Say what the rows of a read do not say of themselves, for as long as they are shown
    ///
    /// # Arguments
    ///
    /// * `alive` - The read's flag, whose rows are shown unless something was being done to those before
    /// * `caution` - What there is to say, if there is anything
    pub(crate) fn caution(&mut self, alive: &Arc<std::sync::atomic::AtomicBool>, caution: Option<String>) {
        if caution.is_some()
            && self.runs(alive)
            && let Some(grid) = &mut self.grid
        {
            grid.caution = caution;
        }
    }

    /// Start browsing a bucket as a tree of its objects' paths
    ///
    /// # Arguments
    ///
    /// * `list` - The listing, as SHQL bound it, which names no limit
    pub fn open_bucket(&mut self, list: &shoal::shared::queries::ShqlList) {
        self.wait(format!("listing {}...", list.bucket_name));
        self.opening = Some(Opening::Bucket(Browser::new(list.bucket, list.bucket_name)));
        self.scan.progress = Progress::of_objects();
    }

    /// Add what was read of a bucket to its tree, or show the refusal that ended its listing over the tree so far
    ///
    /// # Arguments
    ///
    /// * `objects` - The objects, or the refusal that ended the listing
    /// * `state` - How far the listing has got
    pub fn show_bucket_page(&mut self, objects: Result<Vec<ListedObject>, String>, state: ListingState) {
        let objects = match objects {
            Ok(objects) => objects,
            Err(error) => {
                self.show_failure(&error);
                return;
            }
        };
        // the first objects put their tree in place of whatever was shown before
        if let Some(Opening::Bucket(opened)) = self.opening.take() {
            self.browser = Some(opened);
            self.grid = None;
            self.export_prompt = None;
        }
        self.waiting = false;
        self.scan.pages += 1;
        self.scan.done = state == ListingState::Done;
        // a listing that reads on by itself is still waited for, from when it was asked
        if state != ListingState::Reading {
            self.answered();
        }
        self.scan.progress.rows += objects.len() as u64;
        self.count_run(objects.len() as u64);
        match state {
            ListingState::Done => self.end_run(How::Done),
            ListingState::Paused => self.pause_run(),
            _ => {}
        }
        self.error = None;
        if let Some(browser) = &mut self.browser {
            browser.add(objects);
            browser.state = state;
        }
    }

    /// Have a paused listing read on
    pub fn read_more(&mut self) {
        let Some(browser) = self.browser.as_mut().filter(|browser| browser.state == ListingState::Paused) else {
            return;
        };
        browser.state = ListingState::Reading;
        self.scan.more();
    }

    /// Open what the cursor is on in a bucket's tree: show a directory's entries, or read an object to preview it
    ///
    /// An object opened again is read again.
    ///
    /// # Arguments
    ///
    /// * `shoal` - The client to read through
    /// * `app_tx` - Where what was read goes
    /// * `keys` - The keys the object's last line names
    pub fn open_entry(&mut self, shoal: &Arc<Shoal<S>>, app_tx: &AsyncSender<AppEvent<S>>, keys: PreviewKeys)
    where
        S: Send + Sync + 'static,
        S::QueryKinds: Send,
        S::ResponseKinds: Send,
        <S::ResponseKinds as rkyv::Archive>::Archived: Send,
    {
        let Some(browser) = &mut self.browser else {
            return;
        };
        if let Some(Chosen::Object { path, .. }) = browser.under_cursor() {
            // whatever was still being read of another ends as this takes its place
            browser.preview = Some(Preview::new(path, keys));
            self.read_object(shoal, app_tx);
        } else {
            browser.act(Action::OpenDirectory);
        }
    }

    /// Read on from what was read of the object that is open, if there is more of it
    ///
    /// # Arguments
    ///
    /// * `shoal` - The client to read through
    /// * `app_tx` - Where what was read goes
    pub fn read_further(&mut self, shoal: &Arc<Shoal<S>>, app_tx: &AsyncSender<AppEvent<S>>)
    where
        S: Send + Sync + 'static,
        S::QueryKinds: Send,
        S::ResponseKinds: Send,
        <S::ResponseKinds as rkyv::Archive>::Archived: Send,
    {
        let preview = self.browser.as_ref().and_then(|browser| browser.preview.as_ref());
        if preview.is_some_and(Preview::has_further) {
            self.read_object(shoal, app_tx);
        }
    }

    /// Start reading the object that is open, from its start or from where what is held of it ends
    ///
    /// # Arguments
    ///
    /// * `shoal` - The client to read through
    /// * `app_tx` - Where what was read goes
    fn read_object(&mut self, shoal: &Arc<Shoal<S>>, app_tx: &AsyncSender<AppEvent<S>>)
    where
        S: Send + Sync + 'static,
        S::QueryKinds: Send,
        S::ResponseKinds: Send,
        <S::ResponseKinds as rkyv::Archive>::Archived: Send,
    {
        let Some(browser) = &mut self.browser else {
            return;
        };
        let bucket = browser.bucket();
        let Some(preview) = &mut browser.preview else {
            return;
        };
        // told from the read before it, whose answer may already be on its way
        let (tab_id, sent, app_tx) = (self.id, Uuid::new_v4(), app_tx.clone());
        let post = move |outcome| async move {
            // with the UI gone there is nobody to tell
            let _ = app_tx.send(AppEvent::Previewed { tab_id, sent, outcome }).await;
        };
        let reading = preview::read(shoal.clone(), bucket, preview.path().to_owned(), preview.held());
        let answered = post.clone();
        let task = tasks::spawn(async move { answered(reading.await).await }, move |said| post(Err(said)));
        preview.wait(sent, task);
    }

    /// Show what a read of an object came to, if it is still the one that is open, and read the rest of an image
    ///
    /// # Arguments
    ///
    /// * `sent` - What the read was asked for under
    /// * `outcome` - What was read, or why nothing was
    /// * `shoal` - The client to read the rest through
    /// * `app_tx` - Where the rest goes
    pub fn settle_preview(
        &mut self,
        sent: Uuid,
        outcome: Result<Previewed, String>,
        shoal: &Arc<Shoal<S>>,
        app_tx: &AsyncSender<AppEvent<S>>,
    ) where
        S: Send + Sync + 'static,
        S::QueryKinds: Send,
        S::ResponseKinds: Send,
        <S::ResponseKinds as rkyv::Archive>::Archived: Send,
    {
        if let Some(preview) = self.preview_mut() {
            preview.settle(sent, outcome);
            if preview.wants_rest() {
                self.read_object(shoal, app_tx);
            }
        }
    }

    /// The object that is open, if one is
    pub(crate) fn preview_mut(&mut self) -> Option<&mut Preview> {
        self.browser.as_mut()?.preview.as_mut()
    }

    /// Start drawing the image that is open for the pane the last frame had for it, unless it is drawn already
    ///
    /// # Arguments
    ///
    /// * `images` - How images are drawn in this terminal
    /// * `app_tx` - Where the image goes
    pub(crate) fn draw_image(&mut self, images: &Images, app_tx: &AsyncSender<AppEvent<S>>)
    where
        S: Send + Sync + 'static,
        S::QueryKinds: Send,
        S::ResponseKinds: Send,
        <S::ResponseKinds as rkyv::Archive>::Archived: Send,
    {
        let tab_id = self.id;
        let Some(preview) = self.preview_mut() else {
            return;
        };
        let Some((kind, bytes, pane)) = preview.to_draw() else {
            return;
        };
        let (sent, app_tx) = (Uuid::new_v4(), app_tx.clone());
        let post = move |outcome| async move {
            // with the UI gone there is nobody to tell
            let _ = app_tx.send(AppEvent::Drawn { tab_id, sent, outcome }).await;
        };
        let (drawing, answered) = (images.clone().draw(kind, bytes, pane), post.clone());
        let task = tasks::spawn(async move { answered(drawing.await).await }, move |said| post(Err(said)));
        preview.wait_drawn(sent, pane, task);
    }

    /// Show what the drawing of an image came to, if it is still the one waited for
    ///
    /// # Arguments
    ///
    /// * `sent` - What the drawing was asked for under
    /// * `outcome` - The image, or why it could not be drawn
    pub(crate) fn settle_drawn(&mut self, sent: Uuid, outcome: Result<Drawn, String>) {
        if let Some(preview) = self.preview_mut() {
            preview.settle_drawn(sent, outcome);
        }
    }

    /// Start showing an ordered scan's entries or rows
    /// ([F169](../../../docs/src/features/shql-ordered-scan.md))
    ///
    /// # Arguments
    ///
    /// * `ordered` - The scan, as SHQL bound it
    pub fn open_ordered(&mut self, ordered: &shoal::shared::queries::ShqlOrdered) {
        let grid = Grid::of_rows::<S, _>(ordered.table_name, &ordered.headers);
        self.open(grid, format!("reading {} in order...", ordered.table_name), ordered.limit);
    }

    /// Start showing a scan, the rows before it left up until its first page
    ///
    /// # Arguments
    ///
    /// * `grid` - The grid its pages go in
    /// * `waiting` - What to say until the first comes
    /// * `limit` - The rows its statement's `LIMIT` holds it to, if it has one
    fn open(&mut self, mut grid: Grid, waiting: String, limit: Option<u64>) {
        self.wait(waiting);
        grid.limit = limit;
        self.scan.limit = limit;
        self.opening = Some(Opening::Grid(grid.capped()));
    }

    /// Start waiting for an answer, the rows before it left up until it comes
    ///
    /// # Arguments
    ///
    /// * `waiting` - What to say until then
    fn wait(&mut self, waiting: String) {
        // a view of its own, so what is left of whatever ran before it is told apart and dropped
        self.halt();
        self.scan = ScanView::started();
        self.waiting = true;
        self.cancelled = None;
        self.ran_script = None;
        self.content = waiting;
        self.error = None;
        self.scroll_y = 0;
        self.scroll_x = 0;
    }

    /// Tell the history that a query was run
    ///
    /// # Arguments
    ///
    /// * `query` - The query, which is the one the box holds unless the rows' own is watched
    fn begin_run(&mut self, query: &str) {
        let id = Uuid::new_v4();
        let query = query.trim().to_owned();
        self.asked = Some(query.clone());
        // a file of statements or a `SET` is of no table, and leaves the tab called what it was
        if let Some(read) = Statement::<S>::parse(&query).ok().and_then(|statement| statement.of()) {
            self.name.call(read);
        }
        self.ran.push(history::Event::Started { id, at: history::now(), query: query.clone() });
        self.run = Some(Run { id, query, rows: None, waited: Duration::ZERO });
        // one that was recalled is the newest now, so the one before it is looked for from there
        if let Some(recalled) = &mut self.recalled {
            recalled.id = id;
        }
    }

    /// Count rows that the query running handed out, if one of the box's is
    ///
    /// # Arguments
    ///
    /// * `rows` - How many
    fn count_run(&mut self, rows: u64) {
        if let Some(run) = &mut self.run {
            run.rows = Some(run.rows.unwrap_or(0) + rows);
        }
    }

    /// Stop timing what was waited for, since it is in, and add how long that was to the query running
    fn answered(&mut self) {
        if let Some(since) = self.scan.since.take()
            && let Some(run) = &mut self.run
        {
            run.waited += since.elapsed();
        }
    }

    /// Take in a `SET` the app did for what the box holds, leaving whatever this tab shows and runs as it is
    ///
    /// # Arguments
    ///
    /// * `query` - The statement
    /// * `came` - What came of it: nothing, or why it could not be done
    pub(crate) fn settle_set(&mut self, query: &str, came: Result<(), String>) {
        let how = match &came {
            Ok(()) => How::Done,
            Err(why) => How::Failed(why.lines().next().unwrap_or_default().to_owned()),
        };
        // it is a query of its own to the history, whatever this tab is running
        let id = Uuid::new_v4();
        self.ran.push(history::Event::Started { id, at: history::now(), query: query.trim().to_owned() });
        self.ran.push(history::Event::Ended { id, ended: Ended { how, rows: None, ms: 0 } });
        match &came {
            Ok(()) => self.finish(Outcome::Done, query, "set"),
            Err(why) => self.finish(Outcome::Failed, query, why.lines().next().unwrap_or_default()),
        }
        self.error = came.err().map(QueryError::plain);
        self.completion.close();
    }

    /// Tell the history how the query running ended, if one of the box's is and it was not told already
    ///
    /// Whatever ends a query calls this before it changes anything else, so what it is told first is what is kept.
    ///
    /// # Arguments
    ///
    /// * `how` - How it ended
    fn end_run(&mut self, how: How) {
        let Some(run) = self.run.take() else { return };
        // what it was still waiting for counts too
        let waited = run.waited + self.scan.since.map_or(Duration::ZERO, |since| since.elapsed());
        let ms = u64::try_from(waited.as_millis()).unwrap_or(u64::MAX);
        match &how {
            How::Done => {
                let took = running::took(waited);
                let said = run.handed_out().map_or_else(|| format!("done in {took}"), |rows| format!("{rows} in {took}"));
                self.finish(Outcome::Done, &run.query, &said);
            }
            How::Failed(why) => self.finish(Outcome::Failed, &run.query, why),
            // whoever stopped it was here to do so
            How::Stopped | How::Unknown => {}
        }
        self.ran.push(history::Event::Ended { id: run.id, ended: Ended { how, rows: run.rows, ms } });
    }

    /// Say that work of this tab ended, or stopped to wait for its reader, for a notice to be raised if nobody sees it
    ///
    /// # Arguments
    ///
    /// * `outcome` - How it stands
    /// * `what` - What it was
    /// * `how` - What came of it
    pub(crate) fn finish(&mut self, outcome: Outcome, what: &str, how: &str) {
        self.finished.push(Finished::new(outcome, what, how));
    }

    /// Say that the query running stopped to wait for its reader, with rows to be read
    fn pause_run(&mut self) {
        let Some(run) = &self.run else { return };
        let said = run.handed_out().map_or_else(|| "more to read".to_owned(), |rows| format!("{rows} so far, more to read"));
        self.finished.push(Finished::new(Outcome::Paused, &run.query, &said));
    }

    /// Take what ended here since the UI last asked, the latest last
    pub(crate) fn take_finished(&mut self) -> Vec<Finished> {
        std::mem::take(&mut self.finished)
    }

    /// Give up on the query running, as closing this tab or running another query in it does
    pub(crate) fn leave_run(&mut self) {
        // a write that nobody waits for any more may be applied all the same
        self.end_run(if self.writing.is_some() { How::Unknown } else { How::Stopped });
    }

    /// Take what happened to this tab's queries since the history was last told
    pub(crate) fn take_ran(&mut self) -> Vec<history::Event> {
        std::mem::take(&mut self.ran)
    }

    /// Forget the error shown under the query
    ///
    /// This is called by every edit to the query and by none of the cursor moves, because an
    /// error describes the query it was parsed from. Moving the cursor leaves that query alone,
    /// so the error is still true; changing a character of it means the error is about a query
    /// that no longer exists, and the span it carries no longer points at what it named.
    ///
    /// A previewed write is forgotten with it, since it is not what the box holds any more, and so is which query of the
    /// history it held.
    fn clear_error(&mut self) {
        self.error = None;
        self.preview = None;
        self.script_preview = None;
        self.recalled = None;
    }

    /// Put a query of the history in the query box, to be run or edited
    ///
    /// # Arguments
    ///
    /// * `id` - Which it is
    /// * `query` - Its text
    pub(crate) fn recall(&mut self, id: Uuid, query: String) {
        self.undo.record_recall(&self.query, self.query_cursor);
        // what was typed is kept from before the first, however many are looked at after it
        let shown = std::mem::replace(&mut self.query, query);
        let draft = self.recalled.take().map_or(shown, |recalled| recalled.draft);
        self.query_cursor = self.query.len();
        self.clear_error();
        self.recalled = Some(Recalled { id, draft });
        // nothing is offered over a whole query, so the next Enter runs it
        self.completion.close();
    }

    /// Whether the arrows step through the history before they move in an open menu: the box is empty, or holds a query
    /// of the history that was not edited
    #[must_use]
    pub fn recalls(&self) -> bool {
        self.kind == TabKind::Query && (self.query.is_empty() || self.recalled.is_some())
    }

    /// Put the query run before or after the one the box holds in it, returning whether there was anything to do
    ///
    /// The one after the newest is what the box held before the first was recalled.
    ///
    /// # Arguments
    ///
    /// * `history` - The queries run
    /// * `older` - Whether to go to the one before
    pub fn step_history(&mut self, history: &History, older: bool) -> bool {
        // a cluster tab's line is an operation, and none was kept
        if self.kind != TabKind::Query {
            return false;
        }
        let from = self.recalled.as_ref().map(|recalled| recalled.id);
        let found = match (older, from) {
            (true, from) => history.older(from, &self.query),
            (false, Some(id)) => history.newer(id, &self.query),
            // what was typed has nothing after it
            (false, None) => return false,
        };
        match found.map(|ran| (ran.id, ran.query.clone())) {
            Some((id, query)) => self.recall(id, query),
            // the oldest stays where there is none before it
            None if older => return from.is_some(),
            None => {
                self.undo.record_recall(&self.query, self.query_cursor);
                self.query = self.recalled.take().map(|recalled| recalled.draft).unwrap_or_default();
                self.query_cursor = self.query.len();
                self.clear_error();
            }
        }
        true
    }

    /// Stop whatever this tab is running, nothing it has yet to answer waited for any more
    fn halt(&mut self) {
        self.leave_run();
        // whatever is run in place of a watched query ends the watch
        if let Some(mut watch) = self.watch.take() {
            watch.stop();
        }
        self.scan.stop();
        self.opening = None;
        self.writing = None;
        // a tree that was still being read never will be
        if let Some(browser) = self.browser.as_mut().filter(|browser| browser.state != ListingState::Done) {
            browser.state = ListingState::Stopped;
        }
        // what was being waited for is no answer to leave up
        if std::mem::take(&mut self.waiting) {
            self.content.clear();
        }
    }

    /// Stop what this tab is running because it was asked to, saying so and leaving up the rows there are
    ///
    /// Nothing is done to a tab that runs nothing. A write is not stopped by this, on its node or anywhere: a
    /// tab waiting for one only stops waiting, and says that it may still be applied. A cluster tab's operation
    /// is a write too, and is left as it is. Edits and deletes being sent are stopped waiting for before a scan is
    /// cancelled, and a row being filled in before either. An object being read is stopped before its bucket's listing.
    ///
    /// Returns whether there was anything to stop.
    pub fn cancel(&mut self) -> bool {
        // a row being filled in has the keys, so it is what is given up on: its preview, its insert, or itself
        if let Some(form) = &mut self.form {
            if self.rows_preview.take().is_none() && !form.stop_waiting() {
                self.close_form();
            }
            return true;
        }
        // each edit nobody waits for any more is kept, saying so, and so is each row that may yet be deleted
        if let Some(grid) = &mut self.grid {
            let updates = grid.edits.stop_waiting();
            if updates || grid.deletes.stop_waiting() {
                let what = if updates { "updates" } else { "deletes" };
                grid.say(format!("stopped waiting: the {what} may still be applied"), true);
                return true;
            }
        }
        // an object being read was asked for after the listing it is in, so it is given up on first
        if self.stop_preview() {
            return true;
        }
        // a watch between two runs, or with a later one out, is all there is left to stop
        if !self.waiting && !self.scan.running() {
            return self.stop_watch();
        }
        // how long it was waited for, which a scan waiting for its reader was not
        let after = self.elapsed().map_or_else(String::new, |ran| format!(" after {}", running::time(ran)));
        let script = self.ran_script.as_ref().filter(|ran| ran.running);
        let what = match self.waiting {
            true => self.content.trim_end_matches('.').to_owned(),
            false if let Some(ran) = script => ran.name.clone(),
            false if self.browser.is_some() => "the listing".to_owned(),
            false => "the scan".to_owned(),
        };
        let said = match self.writing {
            // no later statement is sent, and the one it was at may be a write
            Some(WriteKind::Script) => {
                format!("{what} was cancelled{after}: the statement it was at may still be applied, and none after it is sent")
            }
            // its end is said under this once those are answered
            Some(WriteKind::Import) => {
                format!("{what} was cancelled{after}: the rows already sent are waited for, and none after them is sent")
            }
            Some(kind) => format!("stopped waiting{after}: the {} may still be applied", kind.name()),
            None => format!("{what} was cancelled{after}"),
        };
        self.halt();
        // what a script came to is left up, with this under it
        if let Some(ran) = &mut self.ran_script {
            ran.running = false;
            ran.transcript.add(&said);
        } else if self.grid.is_none() && self.browser.is_none() {
            // a tab with no rows says it where they would be
            self.content.clone_from(&said);
        }
        self.cancelled = Some(said);
        true
    }

    /// Stop the read of the object that is open, returning whether one was being read
    ///
    /// Nothing is stopped while the tab waits for another query, which was asked for after it.
    pub fn stop_preview(&mut self) -> bool {
        !self.waiting && self.preview_mut().is_some_and(Preview::stop)
    }

    /// The path of a download being typed over this tab's tree, if one is
    pub(crate) fn prompt_mut(&mut self) -> Option<&mut DownloadPrompt> {
        self.browser.as_mut()?.prompt.as_mut()
    }

    /// Whether the path of a download is being typed
    #[must_use]
    pub fn prompting(&self) -> bool {
        self.browser.as_ref().is_some_and(|browser| browser.prompt.is_some())
    }

    /// The path of an upload being typed over this tab's tree, if one is
    pub(crate) fn upload_prompt_mut(&mut self) -> Option<&mut UploadPrompt> {
        self.browser.as_mut()?.upload_prompt.as_mut()
    }

    /// Whether the path of an upload is being typed, or its files looked for
    #[must_use]
    pub fn uploading_from(&self) -> bool {
        self.browser.as_ref().is_some_and(|browser| browser.upload_prompt.is_some())
    }

    /// Whether the files of an upload are previewed, for the next `Enter` to send
    #[must_use]
    pub fn previewing_upload(&self) -> bool {
        self.browser.as_ref().is_some_and(|browser| browser.upload_preview.is_some())
    }

    /// Ask what is to be uploaded into the directory shown, if the session may write
    ///
    /// # Arguments
    ///
    /// * `access` - Whether the session may write
    /// * `typed` - The path to start from
    /// * `keys` - The keys the prompt and the preview name
    pub fn ask_upload(&mut self, access: &Access, typed: String, keys: UploadKeys) {
        let Some(browser) = &mut self.browser else { return };
        // a path typed for nothing is refused before it is typed
        match access.check(WriteKind::Upload) {
            Err(refused) => self.error = Some(QueryError::plain(refused.to_string())),
            Ok(()) => {
                let target = format!("{}/{}", browser.name(), browser.directory());
                browser.upload_prompt = Some(UploadPrompt::new(target, typed, keys));
            }
        }
    }

    /// Look for the files of the path that was typed, on a task of its own since the disk is waited for
    ///
    /// # Arguments
    ///
    /// * `app_tx` - Where what was found goes
    pub fn gather_upload(&mut self, app_tx: &AsyncSender<AppEvent<S>>)
    where
        S: Send + Sync + 'static,
        S::QueryKinds: Send,
        S::ResponseKinds: Send,
        <S::ResponseKinds as rkyv::Archive>::Archived: Send,
    {
        let Some(browser) = &mut self.browser else { return };
        let (bucket, under, tab_id) = (browser.bucket(), browser.directory(), self.id);
        let Some((line, replace, sent, stop)) = browser.upload_prompt.as_mut().and_then(UploadPrompt::gather) else {
            return;
        };
        let app_tx = app_tx.clone();
        let post = move |outcome| async move {
            // with the UI gone there is nobody to tell
            let _ = app_tx.send(AppEvent::Gathered { tab_id, sent, outcome }).await;
        };
        let answered = post.clone();
        let look = async move {
            let look = move || uploads::gather(&line, bucket, &under, replace, &stop);
            // a panic of it is this task's own, which says so
            let found = tokio::task::spawn_blocking(look).await.expect("looking for the files panicked");
            answered(found).await;
        };
        tasks::spawn(look, move |said| post(Err(said)));
    }

    /// Preview the files that were found, or say under their path why there are none to send
    ///
    /// # Arguments
    ///
    /// * `access` - Whether the session may write
    /// * `sent` - What they were asked for under
    /// * `outcome` - The files, or why there are none
    pub fn settle_gathered(&mut self, access: &Access, sent: Uuid, outcome: Result<Gathered, String>) {
        let Some(browser) = &mut self.browser else { return };
        // those of a path that has changed since, or was put away, are nobody's
        let Some(prompt) = &mut browser.upload_prompt else { return };
        if !prompt.gathered(sent) {
            return;
        }
        let gathered = match outcome {
            Ok(gathered) => gathered,
            Err(why) => return prompt.refuse(why),
        };
        let (target, keys) = (prompt.target().to_owned(), prompt.keys().clone());
        browser.upload_prompt = None;
        let there = browser.there(&gathered.upload);
        let incomplete = browser.state != ListingState::Done;
        match UploadPreview::new(access, gathered, target, there, incomplete, keys) {
            Ok(preview) => browser.upload_preview = Some(preview),
            Err(refused) => self.error = Some(QueryError::plain(refused.to_string())),
        }
    }

    /// Enter the files that are previewed, handing them back to be sent with where they go
    ///
    /// # Arguments
    ///
    /// * `access` - Whether the session may write
    pub(crate) fn enter_upload(&mut self, access: &Access) -> Option<(Upload, String)> {
        let browser = self.browser.as_mut()?;
        let entered = browser.upload_preview.as_mut()?.enter(access);
        match entered {
            Ok(None) => None,
            Ok(Some(sent)) => {
                browser.upload_preview = None;
                Some(sent)
            }
            Err(refused) => {
                browser.upload_preview = None;
                self.error = Some(QueryError::plain(refused.to_string()));
                None
            }
        }
    }

    /// Whether objects to be deleted are previewed, for the next `Enter` to send
    #[must_use]
    pub fn previewing_delete(&self) -> bool {
        self.browser.as_ref().is_some_and(|browser| browser.delete_preview.is_some())
    }

    /// Preview deleting what is marked in the tree, or what its cursor is on, if the session may write
    ///
    /// # Arguments
    ///
    /// * `access` - Whether the session may write
    /// * `keys` - The keys the preview names
    pub fn ask_delete(&mut self, access: &Access, keys: DeleteKeys) {
        let Some(browser) = &mut self.browser else { return };
        let Some(picked) = browser.picked() else { return };
        // an object by its own path, and several by the directory that has them all
        let path = picked.objects.first().map_or("", |object| match picked.one {
            true => object.path.as_str(),
            false => &object.path[..picked.base],
        });
        let target = format!("{}/{path}", browser.name());
        match DeletePreview::new(access, picked, target, keys) {
            Ok(preview) => browser.delete_preview = Some(preview),
            Err(refused) => self.error = Some(QueryError::plain(refused.to_string())),
        }
    }

    /// Enter the delete that is previewed, handing it back to be sent with what it is of, its marks dropped
    ///
    /// # Arguments
    ///
    /// * `access` - Whether the session may write
    pub(crate) fn enter_delete(&mut self, access: &Access) -> Option<(Picked, String)> {
        let browser = self.browser.as_mut()?;
        match browser.delete_preview.as_mut()?.enter(access) {
            Ok(None) => None,
            Ok(Some(sent)) => {
                browser.delete_preview = None;
                browser.act(Action::DropMarks);
                Some(sent)
            }
            Err(refused) => {
                browser.delete_preview = None;
                self.error = Some(QueryError::plain(refused.to_string()));
                None
            }
        }
    }

    /// Have the objects that differ from the files previewed replaced, or not
    ///
    /// # Arguments
    ///
    /// * `access` - Whether the session may write
    pub fn toggle_replace_previewed(&mut self, access: &Access) {
        let Some(browser) = &mut self.browser else { return };
        if let Some(Err(refused)) = browser.upload_preview.as_mut().map(|preview| preview.toggle_replace(access)) {
            browser.upload_preview = None;
            self.error = Some(QueryError::plain(refused.to_string()));
        }
    }

    /// Ask where to download what is marked in the tree, or what its cursor is on
    ///
    /// # Arguments
    ///
    /// * `keys` - The keys the prompt names
    pub fn ask_target(&mut self, keys: PromptKeys) {
        if let Some(browser) = &mut self.browser {
            browser.prompt = browser.picked().map(|picked| DownloadPrompt::new(picked, keys));
        }
    }

    /// Whether the rows shown are the whole of an answer that came lately, and so are exported as they are
    fn fresh(&self) -> bool {
        let Some(grid) = &self.grid else { return false };
        // a scan's rows are only those its grid still has, and a total is whole only once it is of the whole table
        let whole = match self.paging() {
            Paging::Whole => true,
            Paging::Ended(End::Done) => grid.is_total(),
            _ => false,
        };
        whole && grid.answered.elapsed() <= FRESH
    }

    /// Ask where the rows shown go, or the listing of the bucket shown, if there is either
    ///
    /// # Arguments
    ///
    /// * `keys` - The keys the prompt names
    pub fn ask_export(&mut self, keys: ExportKeys) {
        if let Some(browser) = &self.browser {
            let from = "the whole bucket is listed again, whichever directory is shown".to_owned();
            self.export_prompt = Some(ExportPrompt::new(Some(browser.name()), from, keys));
            return;
        }
        let Some(grid) = &self.grid else { return };
        let mut from = match (self.fresh(), &grid.statement) {
            (true, _) if grid.sorted_by().is_some() => "the rows shown are written, in the order they are sorted in here".to_owned(),
            (true, _) => "the rows shown are written".to_owned(),
            (false, Some(statement)) => {
                // a query of several lines is said in one
                let order = if grid.sorted_by().is_some() { ", in its own order and not the one here" } else { "" };
                format!("run again to its end{order}: {}", statement.split_whitespace().collect::<Vec<_>>().join(" "))
            }
            (false, None) => "what these rows answered is not known, so they cannot be read again".to_owned(),
        };
        if !grid.edits.is_empty() {
            from = format!("the edits staged are left out; {from}");
        }
        self.export_prompt = Some(ExportPrompt::new(grid.table.as_deref(), from, keys));
    }

    /// Take the export whose path was typed, or nothing where it cannot be started, which is said
    pub(crate) fn take_export(&mut self) -> Option<Export<S>> {
        let (path, format, replace) = self.export_prompt.as_mut()?.target()?;
        match self.export_source() {
            Ok((source, fields)) => {
                self.export_prompt = None;
                Some(Export { source, fields, path, format, replace })
            }
            Err(why) => {
                self.export_prompt.as_mut()?.refuse(why);
                None
            }
        }
    }

    /// Where the rows of what is shown come from, and their columns
    ///
    /// # Errors
    ///
    /// When there are none, or their statement cannot be run again.
    fn export_source(&self) -> Result<(Source<S>, Vec<Field>), String> {
        if let Some(browser) = &self.browser {
            return Ok((Source::again(&format!("LIST {}", browser.name()))?, Grid::of_listing().fields::<S>()));
        }
        let grid = self.grid.as_ref().ok_or("there are no rows to export")?;
        if self.fresh() {
            // a row that was deleted since is still drawn, and is no row any more
            let numbers = grid.numbers(grid.first()..=grid.last()).filter(|number| !grid.deletes.deleted(*number));
            let rows = numbers.filter_map(|number| grid.row(number).cloned()).collect();
            return Ok((Source::Held(rows), grid.fields::<S>()));
        }
        let statement = grid.statement.as_deref().ok_or("what these rows answered is not known, so they cannot be read again")?;
        Ok((Source::again(statement)?, grid.fields::<S>()))
    }

    /// What is selected, or the cell under the cursor, as the text it is copied as
    ///
    /// Rows are in the order they are drawn in. One deleted since is left out and an edit staged is not in it, as in an export.
    ///
    /// # Arguments
    ///
    /// * `copy_as` - What to copy it as
    ///
    /// # Errors
    ///
    /// When there is nothing to copy, or its rows cannot be written as `INSERT`s.
    pub fn copied(&self, copy_as: CopyAs) -> Result<Copied, String> {
        let Some((grid, selection)) = self.grid.as_ref().and_then(|grid| Some((grid, grid.selection()?))) else {
            return Err("there is no row to copy".to_owned());
        };
        // a selection is of places, which a sort has apart from the rows' numbers
        let numbers = grid.numbers(selection.rows).filter(|number| !grid.deletes.deleted(*number));
        let rows: Vec<(u64, &[String])> = numbers.filter_map(|number| Some((number, grid.row(number)?.as_slice()))).collect();
        let Some((first, _)) = rows.first() else {
            return Err("every row selected was deleted".to_owned());
        };
        let fields = grid.fields::<S>();
        let many = count(rows.len() as u64, "row");
        let (text, mut what) = if copy_as == CopyAs::Inserts {
            // a row is written whole, whichever of its columns are selected
            let described = grid.table.as_deref().and_then(|table| Some((table, S::table_columns(table)?)));
            let (table, columns) = described.ok_or("these are no table's rows, so no INSERT writes them")?;
            (clipboard::inserts(table, &columns, &fields, &rows)?, many)
        } else {
            let what = match (selection.shape, selection.columns.clone().count()) {
                (Shape::Cell, _) => format!("{} of row {first}", grid.columns[*selection.columns.start()].name),
                (_, wide) if wide == grid.columns.len() => many,
                (_, wide) => format!("{} of {many}", count(wide as u64, "column")),
            };
            let cells: Vec<&[String]> = rows.iter().filter_map(|(_, row)| row.get(selection.columns.clone())).collect();
            (clipboard::values(copy_as, fields[selection.columns].to_vec(), &cells), what)
        };
        if !grid.edits.is_empty() {
            what += " without the edits staged";
        }
        Ok(Copied { text, what })
    }

    /// Whether `Esc` over the rows has neither a selection to drop nor another way of showing them to leave
    #[must_use]
    pub fn nothing_to_drop(&self) -> bool {
        self.rows_as == RowsAs::Grid && self.grid.as_ref().is_some_and(|grid| !grid.selects())
    }

    /// How long this tab has waited for the answer, the total or the page it is running for, if it is
    ///
    /// A scan whose reader has yet to ask for its next page is waited for by nobody.
    #[must_use]
    pub fn elapsed(&self) -> Option<Duration> {
        let since = self.scan.since.or_else(|| self.sending().map(|(since, _)| since));
        since.map(|since| since.elapsed())
    }

    /// The title of the results: what is being waited for and how long it has been, or what became of it
    #[must_use]
    pub fn title(&self) -> String {
        // rows are an earlier query's until a page of this one's is shown
        let earlier = self.scan.pages == 0 && (self.grid.is_some() || self.browser.is_some());
        match (&self.cancelled, self.elapsed()) {
            // what a script came to is up to the statement that failed
            _ if self.error.is_some() && self.ran_script.is_some() => "Results (failed)".to_owned(),
            // an error is about the query in the box, which the rows do not answer
            _ if self.error.is_some() => "Results (stale)".to_owned(),
            (Some(cancelled), _) if earlier => format!("Results (stale: {cancelled})"),
            (Some(cancelled), _) => format!("Results ({cancelled})"),
            (None, Some(ran)) => {
                // edits being sent are said where nothing is being read
                let sending = self.sending().filter(|_| self.scan.since.is_none()).map(|(_, said)| said);
                let paging = match self.browser {
                    Some(_) => "reading the listing...",
                    None if let Some(ran) = &self.ran_script => {
                        &ran.transcript.importing().unwrap_or_else(|| format!("running {}...", ran.name))
                    }
                    // an aggregate is waited for to its end, and not a page at a time
                    None if self.scan.totals => "reading the table...",
                    None => "reading the next page...",
                };
                let what = self.waiting().or(sending.as_deref()).unwrap_or(paging);
                // pages that hand out no row are all there is to say of a scan until one does
                let read = match self.scan.progress.pages {
                    pages if pages > 0 && self.scan.pages == 0 => format!(" {} read", progress::count(pages, "page")),
                    _ => String::new(),
                };
                format!("Results ({what}{read} {} {})", running::spinner(ran), running::time(ran))
            }
            (None, None) => match &self.watch {
                Some(watch) => format!("Results ({})", watch.said(self.holds())),
                None => "Results".to_owned(),
            },
        }
    }

    /// Stop watching, the rows of the last run left up, returning whether anything was watched
    pub fn stop_watch(&mut self) -> bool {
        let Some(mut watch) = self.watch.take() else { return false };
        watch.stop();
        if let Some(grid) = &mut self.grid {
            grid.say(watch.stopped(), false);
        }
        true
    }

    /// Why the rows shown may not be replaced now by those of a watched query's next run, if they may not
    ///
    /// What is staged, selected or being typed is of these rows, and would be lost with them or be of others.
    fn holds(&self) -> Option<&'static str> {
        if self.form.is_some() {
            return Some("a row is filled in");
        }
        if self.rows_preview.is_some() || self.preview.is_some() || self.script_preview.is_some() {
            return Some("a write is previewed");
        }
        let grid = self.grid.as_ref()?;
        if grid.editor.is_some() {
            return Some("a cell is edited");
        }
        if still_sending(grid).is_some() {
            return Some("rows are being written");
        }
        if !grid.edits.is_empty() {
            return Some("edits are staged");
        }
        grid.selects().then_some("cells are selected")
    }

    /// Whether a flag is that of a later run of the query this tab watches
    ///
    /// # Arguments
    ///
    /// * `alive` - The flag an answer came with
    #[must_use]
    pub fn runs_again(&self, alive: &Arc<std::sync::atomic::AtomicBool>) -> bool {
        self.watch.as_ref().is_some_and(|watch| watch.is_out(alive))
    }

    /// How long a later run of the query this tab watches has been out, if one is
    #[must_use]
    pub fn watching_for(&self) -> Option<Duration> {
        self.watch.as_ref().and_then(Watch::elapsed)
    }

    /// Take a page of a later run of the watched query, showing the run once it is whole
    ///
    /// # Arguments
    ///
    /// * `alive` - The run's flag
    /// * `rows` - The page's rows, or the refusal that ended the run
    /// * `read` - What the pages were
    /// * `done` - Whether the run has ended
    pub(crate) fn take_page(
        &mut self,
        alive: &Arc<std::sync::atomic::AtomicBool>,
        rows: Result<Vec<Vec<String>>, String>,
        read: ScanRead,
        done: bool,
    ) {
        let Some(out) = self.watch.as_mut().and_then(|watch| watch.out_of(alive)) else { return };
        out.view.take(read);
        let rows = match rows {
            Ok(rows) => rows,
            Err(why) => return self.fail_again(&why),
        };
        out.view.pages += 1;
        out.view.progress.rows += rows.len() as u64;
        if let Some(grid) = &mut out.grid {
            grid.push(rows);
        }
        match done {
            true => self.show_again(),
            // nobody moves down over rows that are not shown, so it asks for its own next page
            false => out.view.more(),
        }
    }

    /// Take a total of a later run of the watched query, showing it once it is of the whole table
    ///
    /// # Arguments
    ///
    /// * `alive` - The run's flag
    /// * `folded` - The total
    pub(crate) fn take_total(&mut self, alive: &Arc<std::sync::atomic::AtomicBool>, folded: Folded) {
        let Some(out) = self.watch.as_mut().and_then(|watch| watch.out_of(alive)) else { return };
        let Folded { mut drawn, groups, rows, read, done } = folded;
        out.view.take(read);
        out.view.pages += 1;
        out.view.progress.rows = rows;
        // a total that is still running would be taken for one that fell
        if !done {
            return;
        }
        if let Some(grid) = &mut out.grid {
            match groups {
                Some(groups) => grid.set_groups(drawn, groups),
                None => drawn.drain(..).for_each(|row| grid.set_total(row)),
            }
        }
        self.show_again();
    }

    /// Take the answer of a later run of a watched `SELECT`
    ///
    /// # Arguments
    ///
    /// * `alive` - The run's flag
    /// * `answer` - Its rows, or why there are none
    pub(crate) fn take_answer(&mut self, alive: &Arc<std::sync::atomic::AtomicBool>, answer: Result<Grid, String>) {
        let Some(out) = self.watch.as_mut().and_then(|watch| watch.out_of(alive)) else { return };
        match answer {
            Ok(mut grid) => {
                grid.limit = out.view.limit;
                out.grid = Some(grid);
                self.show_again();
            }
            Err(why) => self.fail_again(&why),
        }
    }

    /// Show the run of the watched query that is out, all of it being in, unless something is being done to the rows shown
    fn show_again(&mut self) {
        let held = self.holds().is_some();
        let Some(watch) = &mut self.watch else { return };
        watch.ended();
        let Some(Out { mut view, grid }) = watch.out.take() else { return };
        let Some(grid) = grid.filter(|_| !held) else { return };
        view.done = true;
        (view.since, view.task) = (None, None);
        self.scan = view;
        match &mut self.grid {
            Some(shown) if shown.alike(&grid) => shown.renew(grid),
            // rows under other columns are other rows, and nothing of those before is said of them
            _ => {
                self.put_up(grid);
                self.watch_rows();
            }
        }
    }

    /// What the answer of a later run of a watched `SELECT` came to: its rows, none being no failure, or why it failed
    ///
    /// # Arguments
    ///
    /// * `table` - The name of the table it reads
    /// * `result` - The answer
    pub(crate) fn found(&self, table: &str, result: QueryResult<S>) -> Result<Grid, String> {
        match result {
            QueryResult::Response { response, cost } => {
                let (headers, rows) = response.format_response().ok_or_else(|| "it was answered with no rows".to_owned())?;
                let mut grid = Grid::of_rows::<S, _>(table, &headers);
                grid.push(rows);
                grid.cost = Some(cost);
                Ok(grid)
            }
            // the columns are those shown, since an answer with no row does not say them
            QueryResult::Error(Errors::QueryDidNotSucceed { .. }) => {
                let statement = self.watch.as_ref().map(|watch| watch.statement.as_str()).unwrap_or_default();
                Ok(self.grid.as_ref().map_or_else(|| found_none::<S>(statement, table), Grid::emptied))
            }
            QueryResult::Error(error) => Err(refusal(&error)),
            QueryResult::Panicked(said) => Err(said),
        }
    }

    /// Show that a watched `SELECT` found no row, as a grid that rows found later go in
    ///
    /// # Arguments
    ///
    /// * `table` - The name of the table it reads
    pub(crate) fn show_found_none(&mut self, table: &str) {
        let statement = self.asked.clone().unwrap_or_default();
        let headers: Vec<String> = found_none::<S>(&statement, table).columns.into_iter().map(|column| column.name).collect();
        let headers: Vec<&str> = headers.iter().map(String::as_str).collect();
        self.show_rows(table, &headers, Vec::new());
    }

    /// Say under the rows that the run of the watched query that is out failed, and leave them up for the next
    ///
    /// # Arguments
    ///
    /// * `why` - Why it did
    fn fail_again(&mut self, why: &str) {
        let Some(watch) = &mut self.watch else { return };
        watch.ended();
        watch.out = None;
        if let Some(grid) = &mut self.grid {
            let why = why.lines().next().unwrap_or_default().to_owned();
            grid.changes.get_or_insert_default().fail(why);
        }
    }

    /// Mark what changes in the rows shown from here on
    fn watch_rows(&mut self) {
        if let Some(grid) = &mut self.grid {
            grid.changes = Some(Changes::of(grid));
        }
    }

    /// Have the watched query run again in time, once the run before is over and nothing else will
    ///
    /// This is the only place a timer is set, so no run is ever begun beside another.
    ///
    /// # Arguments
    ///
    /// * `app_tx` - What is told when it is time
    pub(crate) fn wait_to_run_again(&mut self, app_tx: &AsyncSender<AppEvent<S>>)
    where
        S: 'static,
        S::QueryKinds: Send,
        S::ResponseKinds: Send,
        AppEvent<S>: Send,
    {
        // the first run is the tab's own, and is over once it waits for nothing and reads on no further
        let first_out = self.waiting || self.scan.running();
        let Some(watch) = self.watch.as_mut().filter(|watch| watch.idle() && !first_out) else { return };
        let first = watch.runs() == 0;
        // a first run that failed would most often fail each time after, and has no rows to leave up
        if first && self.error.is_some() {
            self.watch = None;
            return;
        }
        if first {
            watch.ended();
        }
        let (tab_id, id, due, app_tx) = (self.id, watch.id, watch.due_in(), app_tx.clone());
        let waiting = async move {
            tokio::time::sleep(due).await;
            // with the UI gone there is nothing to run it for
            let _ = app_tx.send(AppEvent::WatchDue { tab_id, watch: id }).await;
        };
        watch.wait(tasks::spawn(waiting, |_| async {}));
        if first {
            self.watch_rows();
        }
    }

    /// Have the query judged once nothing has been typed in it for a pause, unless a timer for that is out already
    ///
    /// # Arguments
    ///
    /// * `app_tx` - Where it is said that the timer ran out
    pub(crate) fn wait_to_diagnose(&mut self, app_tx: &AsyncSender<AppEvent<S>>)
    where
        S: 'static,
        S::QueryKinds: Send,
        S::ResponseKinds: Send,
        AppEvent<S>: Send,
    {
        // a cluster tab's line is an operation, and no other tab has one
        if self.kind != TabKind::Query {
            return;
        }
        let Some(left) = self.diagnosis.follow(&self.query, self.query_cursor, Instant::now()) else { return };
        let (tab_id, app_tx) = (self.id, app_tx.clone());
        let waiting = async move {
            tokio::time::sleep(left).await;
            // with the UI gone there is nobody to tell
            let _ = app_tx.send(AppEvent::TypingPaused { tab_id }).await;
        };
        tasks::spawn(waiting, |_| async {});
    }

    /// Show why this tab's query, or its scan, came to nothing, under the rows there are
    ///
    /// # Arguments
    ///
    /// * `error` - What to say
    pub fn show_failure(&mut self, error: &str) {
        self.end_run(How::Failed(error.lines().next().unwrap_or_default().to_owned()));
        self.halt();
        self.error = Some(QueryError::plain(format!("Error: {error}")));
    }

    /// Whether a flag is that of what this tab is running, rather than of what it ran before or stopped
    ///
    /// # Arguments
    ///
    /// * `alive` - The flag an answer came with
    #[must_use]
    pub fn runs(&self, alive: &Arc<std::sync::atomic::AtomicBool>) -> bool {
        Arc::ptr_eq(alive, &self.scan.alive) && alive.load(std::sync::atomic::Ordering::SeqCst)
    }

    /// Show a page of this tab's scan under the pages before it, the rows on its screen kept where they are as
    /// its grid lets its earliest go, or the refusal that ended the scan under the rows it handed out
    /// ([O177](../../../docs/src/appendix/optimizations.md#o177-small-copies-a-chunk-and-a-row-in-a-scans-answer-and-shoalctl-formats-every-row-again-at-each-page))
    ///
    /// # Arguments
    ///
    /// * `rows` - The page's rows, or the refusal that ended the scan
    /// * `done` - Whether the scan has ended
    pub fn show_scan_page(&mut self, rows: Result<Vec<Vec<String>>, String>, done: bool) {
        self.scan.done = done;
        // the page waited for is in
        self.answered();
        match rows {
            Ok(rows) => {
                // the first page puts its scan's grid in place of whatever was shown before
                if let Some(Opening::Grid(opened)) = self.opening.take() {
                    self.put_up(opened);
                    self.browser = None;
                }
                self.waiting = false;
                self.scan.progress.rows += rows.len() as u64;
                self.count_run(rows.len() as u64);
                // a cursor sent to the end goes on to the new one, unless the keys are somewhere else by now
                let follows = std::mem::take(&mut self.scan.following) && self.rows_preview.is_none() && self.form.is_none();
                if let Some(grid) = &mut self.grid {
                    grid.push(rows);
                    // which asks for no page itself, or the scan would be read to its end by nobody
                    if follows && grid.editor.is_none() {
                        grid.go_to_end();
                    }
                }
                self.scan.pages += 1;
                self.error = None;
                if done {
                    self.end_run(How::Done);
                } else if self.watch.is_some() {
                    // a watched query's runs are each read to their end, and the first is no other
                    self.scan.more();
                } else if self.scan.pages == 1 {
                    // its reader may have left before there was anything to read
                    self.pause_run();
                }
            }
            // the rows handed out so far stay, under the refusal that ended the scan
            Err(error) => self.show_failure(&error),
        }
    }

    /// Show an aggregate's total in place of the one before it, the first in place of whatever was shown before
    ///
    /// # Arguments
    ///
    /// * `row` - The total, a value a column
    /// * `rows` - The rows it counts
    /// * `done` - Whether it is of the whole table
    pub fn show_total(&mut self, row: Vec<String>, rows: u64, done: bool) {
        self.show_folded(vec![row], None, rows, done);
    }

    /// Show an aggregate's total, one row or a row a group, in place of the one before it
    ///
    /// # Arguments
    ///
    /// * `drawn` - The total's rows, a value a column
    /// * `groups` - How many groups it has, those not drawn among them, for one by group
    /// * `rows` - The rows it counts
    /// * `done` - Whether it is of the whole table
    pub fn show_folded(&mut self, mut drawn: Vec<Vec<String>>, groups: Option<u64>, rows: u64, done: bool) {
        // the first total puts its grid in place of whatever was shown before
        if let Some(Opening::Grid(opened)) = self.opening.take() {
            self.put_up(opened);
            self.browser = None;
        }
        self.waiting = false;
        self.error = None;
        if let Some(grid) = &mut self.grid {
            match groups {
                Some(groups) => grid.set_groups(drawn, groups),
                None => drawn.drain(..).for_each(|row| grid.set_total(row)),
            }
        }
        self.scan.progress.rows = rows;
        // each total is of the pages of the one before it too
        if let Some(run) = &mut self.run {
            run.rows = Some(rows);
        }
        self.scan.pages += 1;
        self.scan.done = done;
        // it is waited for from when it was asked until it is final, however many totals come before
        if done {
            self.answered();
            self.end_run(How::Done);
            if let Some(grid) = &mut self.grid {
                grid.answered = Instant::now();
            }
        }
    }

    /// Whether more rows will come under those in the grid
    #[must_use]
    pub fn paging(&self) -> Paging {
        // the grid is still the answer before while a scan is opening
        if self.scan.pages == 0 {
            self.held.clone().unwrap_or(Paging::Whole)
        } else if self.scan.done {
            Paging::Ended(self.scan.end())
        } else if self.scan.running() {
            Paging::Running
        } else {
            Paging::Cancelled
        }
    }

    /// What the selected rows come to in the cursor's column, while a selection of them is in view
    ///
    /// # Arguments
    ///
    /// * `width` - The columns there are to say it in, which only its figures are held to
    pub fn summary_line(&mut self, width: usize) -> Option<String> {
        // a row being filled in is drawn in place of the rows
        if self.form.is_some() {
            return None;
        }
        let paging = self.paging();
        let grid = self.grid.as_mut()?;
        let loaded = grid.loaded(paging);
        Some(grid.summary()?.line(&loaded, width))
    }

    /// Show what a script came to since the last frame, its last line kept in view while it was
    ///
    /// # Arguments
    ///
    /// * `height` - The lines the pane shows
    pub(crate) fn follow_script(&mut self, height: usize) {
        let Some((text, dropped)) = self.ran_script.as_ref().and_then(|ran| ran.transcript.take()) else { return };
        let furthest = |text: &str| text.lines().count().saturating_sub(height);
        let following = self.scroll_y >= furthest(&self.content);
        self.scroll_y = match following {
            true => furthest(&text),
            // a reader who scrolled up is left at the lines they are on, as those above are let go of
            false => self.scroll_y.saturating_sub(dropped),
        };
        self.content = text;
    }

    /// Show that a script ran to its end, or what stopped it, under what it came to
    ///
    /// # Arguments
    ///
    /// * `ended` - Why it stopped, if it did not run to its end
    pub(crate) fn end_script(&mut self, ended: Result<(), String>) {
        let Some(ran) = &mut self.ran_script else { return };
        ran.running = false;
        match ended {
            Ok(()) => {
                self.end_run(How::Done);
                self.scan = ScanView::default();
                self.writing = None;
            }
            Err(why) => {
                // the text has the statement too, and the box and the history the line that says where and why
                ran.transcript.add(&why);
                let why = why.lines().next().unwrap_or_default().to_owned();
                self.end_run(How::Failed(why.clone()));
                self.writing = None;
                self.halt();
                self.error = Some(QueryError::plain(why));
            }
        }
    }

    /// Whether nothing was typed or run here yet, so that a statement run here loses nothing
    #[must_use]
    pub fn untouched(&self) -> bool {
        // nothing was ever shown, and nothing that was run has yet to say so
        let shows = self.grid.is_some() || self.browser.is_some() || self.form.is_some() || !self.content.is_empty();
        let runs = self.opening.is_some() || self.waiting || self.writing.is_some() || self.scan.since.is_some();
        self.kind == TabKind::Query && self.query.is_empty() && self.error.is_none() && !shows && !runs
    }

    /// The write this tab waits for the outcome of, if it does
    #[must_use]
    pub fn writing(&self) -> Option<WriteKind> {
        self.writing
    }

    /// Whether a write or an operation is previewed here, for the next `Enter` to send
    #[must_use]
    pub fn previewing(&self) -> bool {
        self.preview.is_some() || self.script_preview.is_some() || self.cluster.pending.is_some()
    }

    /// Whether a cell of this tab's rows is being edited
    #[must_use]
    pub fn editing(&self) -> bool {
        self.grid.as_ref().is_some_and(|grid| grid.editor.is_some())
    }

    /// When the writes of its rows, or the read of an object, being waited for were sent, and what to say of them
    fn sending(&self) -> Option<(Instant, String)> {
        let form = self.form.as_ref().and_then(Form::sending);
        let rows = form.or_else(|| self.grid.as_ref()?.sending());
        // or an object of its bucket is being read
        rows.or_else(|| self.browser.as_ref()?.preview.as_ref()?.reading())
    }

    /// Say something where it will be seen: under the rows, or under the query where there are none
    ///
    /// # Arguments
    ///
    /// * `why` - What went wrong
    pub(crate) fn tell(&mut self, why: String) {
        match &mut self.grid {
            Some(grid) => grid.say(why, true),
            None => self.error = Some(QueryError::plain(why)),
        }
    }

    /// Why no row can be filled in here now, if none can
    ///
    /// The row takes the place of those shown once it is inserted, so nothing may be lost with them.
    ///
    /// # Arguments
    ///
    /// * `access` - Whether the session may write
    fn no_form(&self, access: &Access) -> Option<String> {
        // a row typed for nothing is refused before it is typed
        if let Err(refused) = access.check(WriteKind::Insert) {
            return Some(refused.to_string());
        }
        if let Some(kind) = self.writing {
            return Some(format!("the {} before this has yet to answer: wait for it, or cancel to stop waiting", kind.name()));
        }
        let grid = self.grid.as_ref()?;
        still_sending(grid).or_else(|| {
            (!grid.edits.is_empty()).then(|| {
                "there are edits staged on these rows, and an inserted row takes their place: send them or undo them first"
                    .to_owned()
            })
        })
    }

    /// Open a form to insert a row from: into the table whose rows are shown, or else the one the query names
    ///
    /// # Arguments
    ///
    /// * `access` - Whether the session may write
    pub fn insert_row(&mut self, access: &Access) {
        // a cluster and a log have no rows, and a preview is sent or forgotten before anything else
        if self.kind != TabKind::Query || self.form.is_some() || self.rows_preview.is_some() {
            return;
        }
        if let Some(why) = self.no_form(access) {
            self.tell(why);
            return;
        }
        let shown = self.grid.as_ref().and_then(|grid| grid.table.clone());
        let table = shown.or_else(|| named_table::<S>(&self.query).map(str::to_owned));
        let columns = table.as_deref().and_then(form_columns::<S>);
        match table.zip(columns) {
            Some((table, columns)) => self.open_form(Form::blank(&table, columns)),
            None => self.tell("no table to insert into: name one in the query box, as SELECT * FROM a table does".to_owned()),
        }
    }

    /// Whether an action can be done to the cell under the cursor, which only one that asks a query of it may not be
    ///
    /// # Arguments
    ///
    /// * `action` - The action
    #[must_use]
    pub fn offers(&self, action: Action) -> bool {
        // any other action says for itself what it cannot do
        let Some(drill) = Drill::of(action) else { return true };
        self.grid.as_ref().is_some_and(|grid| drill.offered::<S>(grid))
    }

    /// The statement a query of the cell under the cursor is, or none once why there is none is said under the rows
    ///
    /// # Arguments
    ///
    /// * `drill` - What is asked of the cell
    pub fn drill(&mut self, drill: Drill) -> Option<Opened> {
        let grid = self.grid.as_mut()?;
        // whatever was said there was of what was done before this
        grid.note = None;
        match drill.statement::<S>(grid) {
            Ok(opened) => Some(opened),
            Err(why) => {
                grid.say(why, true);
                None
            }
        }
    }

    /// Open a form filled in from the row under the cursor
    ///
    /// # Arguments
    ///
    /// * `access` - Whether the session may write
    pub fn copy_row(&mut self, access: &Access) {
        if let Some(why) = self.no_form(access) {
            self.tell(why);
            return;
        }
        let Some(grid) = &self.grid else { return };
        let (number, _) = grid.cursor();
        let columns = grid.table.as_deref().and_then(|table| Some((table, form_columns::<S>(table)?)));
        let form = match columns {
            _ if grid.rows.is_empty() => Err("there is no row to copy".to_owned()),
            None => Err("these are no table's rows, so none of them can be copied".to_owned()),
            Some((table, columns)) => Ok(Form::copy(table, columns, number, |name| grid.shown(number, name))),
        };
        match form {
            Ok(form) => self.open_form(form),
            Err(why) => self.tell(why),
        }
    }

    /// Put up a form over the rows
    ///
    /// # Arguments
    ///
    /// * `form` - The form
    fn open_form(&mut self, form: Form) {
        // a write previewed in the query box would be drawn over it
        self.preview = None;
        if let Some(grid) = &mut self.grid {
            grid.note = None;
        }
        self.form = Some(form);
    }

    /// Close the form, asking for it twice where anything was typed in it
    fn close_form(&mut self) {
        if self.form.as_mut().is_some_and(Form::close) {
            self.form = None;
        }
    }

    /// Do what an action does to the row being filled in, returning whether it does anything to it
    ///
    /// # Arguments
    ///
    /// * `action` - The action to do
    pub fn edit_form(&mut self, action: Action) -> bool {
        // its preview has the keys while there is one
        if self.rows_preview.is_some() {
            return false;
        }
        let Some(form) = &mut self.form else { return false };
        if action == Action::CloseForm {
            self.close_form();
            return true;
        }
        form.edit(action)
    }

    /// Take in what came of the insert of the row filled in
    ///
    /// The row as it was read back is shown in place of those there were, and the form is left as it was filled in
    /// where the row did not go in.
    ///
    /// # Arguments
    ///
    /// * `sent` - What the insert was sent under
    /// * `outcome` - What came of it
    pub fn settle_insert(&mut self, sent: Uuid, outcome: EditOutcome) {
        // an outcome nobody waits for any more is of a form that says so already
        let Some(form) = self.form.as_mut().filter(|form| form.waits_for(sent)) else { return };
        let table = form.table().to_owned();
        let what = format!("INSERT INTO {table}");
        if let EditOutcome::Failed(why) = outcome {
            form.refuse(why.clone());
            self.finish(Outcome::Failed, &what, why.lines().next().unwrap_or_default());
            return;
        }
        let said = format!("inserted one row into {table}");
        self.finish(Outcome::Done, &what, &said);
        self.form = None;
        // what is still being read is of the rows this one takes the place of
        self.halt();
        // and so is the limit they were held to
        self.scan.limit = None;
        match outcome {
            EditOutcome::Read { headers, values } => {
                let headers: Vec<&str> = headers.iter().map(String::as_str).collect();
                // no query of the box's is what this row answers, but the read of it by its key
                self.asked = None;
                self.show_rows(&table, &headers, vec![values]);
                if let Some(grid) = &mut self.grid {
                    let columns = S::table_columns(&table).unwrap_or_default();
                    let row = shown_row::<S>(grid, grid.first(), &table, &columns);
                    grid.statement = row.ok().map(|row| select_row(&table, &row.key));
                    grid.say(said, false);
                }
            }
            EditOutcome::Gone => self.show_text(format!("{said}, which was gone when it was read back")),
            EditOutcome::Unread(why) => self.show_text(format!("{said}, which could not be read back: {why}")),
            // it was told apart above
            EditOutcome::Failed(_) => {}
        }
    }

    /// The deletes of the selected rows, each beside its row, those already deleted left out
    ///
    /// # Errors
    ///
    /// A selection that is of no table's rows or of whole columns, and a row that cannot be named or held.
    fn selected_deletes(&self) -> Result<Vec<(EditedRow, ParsedWrite)>, String> {
        let Some((grid, selection)) = self.grid.as_ref().and_then(|grid| Some((grid, grid.selection()?))) else {
            return Err("there is no row to delete".to_owned());
        };
        let described = grid.table.as_deref().and_then(|table| Some((table, S::table_columns(table)?)));
        let Some((table, columns)) = described else {
            return Err("these are no table's rows, so none of them can be deleted".to_owned());
        };
        // columns are over every row there is, which is not what selecting one asks for
        if selection.shape == Shape::Columns {
            return Err("whole columns are selected: select the rows to delete".to_owned());
        }
        let rows = grid.numbers(selection.rows).filter(|number| !grid.deletes.deleted(*number));
        let deletes: Vec<_> = rows
            .map(|number| {
                let row = shown_row::<S>(grid, number, table, &columns)?;
                // a delete takes every field with it, so it is held to each that is shown
                let delete = row.delete(other_fields::<S>(grid, &row, &columns));
                Ok((row, delete))
            })
            .collect::<Result<_, String>>()?;
        if deletes.is_empty() {
            return Err("every row selected was deleted already".to_owned());
        }
        Ok(deletes)
    }

    /// Take in what came of a row's delete
    ///
    /// # Arguments
    ///
    /// * `round` - The round of deletes it was sent in
    /// * `row` - The row's number
    /// * `outcome` - Whether it landed, or why it did not
    pub fn settle_delete(&mut self, round: Uuid, row: u64, outcome: &Result<(), String>) {
        // an outcome nobody waits for any more is of a row that says so already
        let Some(grid) = self.grid.as_mut().filter(|grid| grid.deletes.waits_for(round)) else {
            return;
        };
        // a row that is gone has nothing left to edit
        if outcome.is_ok() {
            grid.edits.drop_row(row);
        }
        if let Some((said, problem)) = grid.deletes.settle(row, outcome) {
            let what = format!("deletes of {}", grid.table.as_deref().unwrap_or("rows"));
            grid.say(said.clone(), problem);
            self.finish(if problem { Outcome::Failed } else { Outcome::Done }, &what, &said);
        }
    }

    /// Open the cell under the cursor to be edited, or say under the rows why it cannot be
    ///
    /// Only an update field's can be, of a row whose whole key is shown, in a session that may write.
    ///
    /// # Arguments
    ///
    /// * `access` - Whether the session may write
    pub fn edit_cell(&mut self, access: &Access) {
        let Some(grid) = &mut self.grid else { return };
        // a value typed for nothing is refused before it is typed
        let opened = match access.check(WriteKind::Update) {
            Err(refused) => Err(refused.to_string()),
            Ok(()) => open_cell::<S>(grid),
        };
        match opened {
            Ok(editor) => {
                // the cell is all that is selected while it is typed in
                grid.clear_selection();
                grid.note = None;
                grid.editor = Some(editor);
            }
            Err(why) => grid.say(why, true),
        }
    }

    /// Do what an action does to the cell or the path being edited, returning whether it does anything to it
    ///
    /// # Arguments
    ///
    /// * `action` - The action to do
    fn edit_text(&mut self, action: Action) -> bool {
        // the path of a download is typed over a tree, which has no cells
        if let Some(prompt) = self.prompt_mut() {
            return prompt.edit(action);
        }
        // nor has it any where the path of an upload is
        if let Some(prompt) = self.upload_prompt_mut() {
            return prompt.edit(action);
        }
        let Some(grid) = &mut self.grid else { return false };
        let Some(editor) = &mut grid.editor else { return false };
        // whatever was said of the text before is of other text
        grid.note = None;
        match action {
            Action::StageEdit => grid.stage(),
            Action::DropEdit => grid.editor = None,
            // no value is staged as it is chosen, since there is nothing more to type
            Action::SetNull => match editor.typed_mut().set_null() {
                Ok(()) => grid.stage(),
                Err(why) => grid.say(why, true),
            },
            _ => return editor.typed_mut().edit(action),
        }
        true
    }

    /// Drop the last edit staged on this tab's rows
    pub fn undo_edit(&mut self) {
        let Some(grid) = &mut self.grid else { return };
        if let Some(why) = still_sending(grid) {
            grid.say(why, true);
        } else if !grid.edits.undo() {
            grid.say("there is no edit to undo", true);
        }
    }

    /// What this tab is waiting for the answer or the first page of, if it is
    #[must_use]
    pub fn waiting(&self) -> Option<&str> {
        self.waiting.then_some(self.content.as_str())
    }
}

impl<S: QuerySupport + Sync + Send> Tab<S>
where
    S::TableNames: Send,
    for<'a> <<S as QuerySupport>::ResponseKinds as rkyv::Archive>::Archived:
        rkyv::bytecheck::CheckBytes<
                rkyv::rancor::Strategy<
                    rkyv::validation::Validator<
                        rkyv::validation::archive::ArchiveValidator<'a>,
                        rkyv::validation::shared::SharedValidator,
                    >,
                    rkyv::rancor::Error,
                >,
            >,
    <S::ResponseKinds as rkyv::Archive>::Archived: rkyv::Deserialize<
            S::ResponseKinds,
            rkyv::rancor::Strategy<rkyv::de::Pool, rkyv::rancor::Error>,
        >,
    <S::ResponseKinds as rkyv::Archive>::Archived: std::marker::Send,
{
    /// Create a new tab with a generated UUID, called something until it is named or runs a query
    ///
    /// # Arguments
    ///
    /// * `name` - What it is called
    pub fn new<L: Into<String>>(name: L) -> Self {
        Self {
            id: Uuid::new_v4(),
            kind: TabKind::Query,
            cluster: ClusterState::default(),
            log: None,
            stats: None,
            operations: None,
            scan: ScanView::default(),
            name: TabName::new(name.into()),
            grid: None,
            rows_as: RowsAs::default(),
            browser: None,
            bucket_pause: BUCKET_PAUSE,
            opening: None,
            waiting: false,
            cancelled: None,
            held: None,
            preview: None,
            script_preview: None,
            ran_script: None,
            form: None,
            rows_preview: None,
            preview_scroll: 0,
            writing: None,
            run: None,
            ran: Vec::new(),
            finished: Vec::new(),
            unseen: None,
            asked: None,
            watch: None,
            export_prompt: None,
            recalled: None,
            content: String::new(),
            error: None,
            diagnosis: Diagnosis::default(),
            query: String::new(),
            query_cursor: 0,
            latency: None,
            undo: Undo::default(),
            completion: CompletionState::default(),
            scroll_y: 0,
            scroll_x: 0,
            phantom: PhantomData,
        }
    }

    /// A tab that holds a copy of the rows shown here as they are now, if there are any
    ///
    /// It reads and writes nothing by itself: the edits staged, the cell being edited and the deletes yet to be answered are this
    /// tab's alone, and a scan goes on here and not there.
    #[must_use]
    pub fn held_copy(&self) -> Option<Self> {
        let grid = self.grid.as_ref()?;
        // a copy of a copy is called what the first is
        let mut held = Tab::new(self.name.held());
        held.grid = Some(grid.held_copy());
        // whether more was to come is as it was, but for a scan that read on, which this does not
        held.held = Some(match self.paging() {
            Paging::Running => Paging::Held,
            paging => paging,
        });
        held.scan.progress = self.scan.progress.clone();
        held.rows_as = self.rows_as;
        // the statement the rows answer, which the box may no longer hold
        held.query = grid.statement.clone().unwrap_or_else(|| self.query.clone());
        held.query_cursor = held.query.len();
        held.asked.clone_from(&self.asked);
        Some(held)
    }

    /// What is kept of this tab for its session to be resumed: what was typed, and none of the rows it was answered with
    #[must_use]
    pub fn kept(&self) -> KeptTab {
        // a copy of rows is resumed as the statement they answered
        let label = self.name.unheld();
        // a name that says nothing of the tab is no description of it, where the table its query names is
        let called = (!self.name.blank()).then(|| label.to_owned());
        let named = || Some(self.query.as_str()).filter(|query| !query.trim().is_empty()).and_then(named_table::<S>).map(str::to_owned);
        KeptTab {
            kind: self.kind,
            label: label.to_owned(),
            given: self.name.given().map(str::to_owned),
            // of a copy, what the tab it is of is called
            default: Some(if self.name.given().is_some() { self.name.default_name() } else { label }.to_owned()),
            emoji: self.name.emoji(),
            about: called.or_else(named),
            query: self.query.clone(),
            cursor: self.query_cursor,
            rows_as: self.rows_as,
        }
    }

    /// Put what was kept of a tab in this one, running nothing
    ///
    /// # Arguments
    ///
    /// * `kept` - What was kept
    pub fn resume(&mut self, kept: &KeptTab) {
        self.resume_name(kept);
        self.query.clone_from(&kept.query);
        // a file somebody edited may name a place inside a character
        self.query_cursor = Some(kept.cursor).filter(|at| self.query.is_char_boundary(*at)).unwrap_or(self.query.len());
        self.show_rows_as(kept.rows_as);
        // nothing is offered over a whole query, so the next Enter is the query's
        self.completion.close();
        if self.kind == TabKind::Query && !self.query.trim().is_empty() {
            self.content = NOT_RUN.to_owned();
        }
    }

    /// Call this tab what a kept one was called, by the name the user gave or by the one it had without
    ///
    /// # Arguments
    ///
    /// * `kept` - What was kept of the tab
    fn resume_name(&mut self, kept: &KeptTab) {
        let label = kept.label.as_str();
        if let Some(default) = &kept.default {
            self.name.call(default.clone());
            self.name.give(kept.given.as_deref().unwrap_or_default());
            return;
        }
        // a session kept before tabs were named does not say who gave a label, so it is told by what the label is
        let of_schema = S::table_names().contains(&label) || S::bucket_names().contains(&label);
        if self.kind != TabKind::Query {
            // no other kind of tab could be given one
        } else if OLD_LABELS.contains(&label) {
            self.name.call(kept.about.clone().unwrap_or_else(|| NEW_QUERY.to_owned()));
        } else if of_schema {
            self.name.call(label.to_owned());
        } else {
            self.name.give(label);
        }
    }

    /// Get the byte offset of the character before the cursor
    ///
    /// Table and field names can be any valid rust identifier, so the query is stepped through
    /// a character at a time rather than a byte at a time.
    fn prev_boundary(&self) -> Option<usize> {
        self.query[..self.query_cursor]
            .char_indices()
            .next_back()
            .map(|(index, _)| index)
    }

    /// Get the byte offset just past the character at the cursor
    fn next_boundary(&self) -> Option<usize> {
        self.query[self.query_cursor..]
            .chars()
            .next()
            .map(|c| self.query_cursor + c.len_utf8())
    }

    /// Insert a character at the current cursor position
    ///
    /// # Arguments
    ///
    /// * `c` - The character to insert
    pub fn insert_char(&mut self, c: char) {
        self.undo.record_typed(&self.query, self.query_cursor, c);
        self.query.insert(self.query_cursor, c);
        self.query_cursor += c.len_utf8();
        // the query this error was about has just been edited
        self.clear_error();
    }

    /// Delete the character before the cursor (backspace)
    pub fn delete_char_before(&mut self) {
        // find the character behind the cursor, if there is one
        if let Some(start) = self.prev_boundary() {
            self.delete(start, self.query_cursor);
        }
    }

    /// Delete the character at the cursor (delete)
    pub fn delete_char_at(&mut self) {
        // there is only a character to delete if the cursor isn't at the end
        if let Some(end) = self.next_boundary() {
            self.delete(self.query_cursor, end);
        }
    }

    /// Delete part of the query, leaving the cursor where it was, unless there is nothing in it
    ///
    /// # Arguments
    ///
    /// * `start` - Where it starts, in bytes
    /// * `end` - Where it ends
    fn delete(&mut self, start: usize, end: usize) {
        if start < end {
            self.undo.record(&self.query, self.query_cursor);
            self.query.replace_range(start..end, "");
            self.query_cursor = start;
            // the query this error was about has just been edited
            self.clear_error();
        }
    }

    /// Put text that was pasted at the cursor, its line breaks kept where the box takes them
    ///
    /// It runs nothing, whatever is in it.
    ///
    /// # Arguments
    ///
    /// * `text` - The text
    pub(crate) fn paste(&mut self, text: &str) {
        // a terminal may send a line's end as any of three
        let text = text.replace("\r\n", "\n").replace('\r', "\n");
        // a cluster tab's line is one operation
        let breaks = self.kind == TabKind::Query;
        let kept = |c: char| if c.is_control() && !(breaks && c == '\n') { ' ' } else { c };
        let text: String = text.trim_end_matches('\n').chars().map(kept).collect();
        if text.is_empty() {
            return;
        }
        // all of it is one edit
        self.undo.record(&self.query, self.query_cursor);
        self.query.insert_str(self.query_cursor, &text);
        self.query_cursor += text.len();
        self.clear_error();
        self.completion.undismiss();
        self.refresh_completions(false);
    }

    /// Put another query in the box, which is only shown and never run
    ///
    /// # Arguments
    ///
    /// * `query` - The query
    pub(crate) fn replace_query(&mut self, query: String) {
        // one that is as it was keeps what is shown of it
        if query == self.query {
            return;
        }
        self.undo.record(&self.query, self.query_cursor);
        self.query = query;
        self.query_cursor = self.query.len();
        self.clear_error();
        // nothing is offered over a whole query, so the next Enter is the query's
        self.completion.close();
    }

    /// Undo the last edit to the query, or do the one undone last again
    ///
    /// # Arguments
    ///
    /// * `redo` - Whether to do it again
    fn step_undo(&mut self, redo: bool) {
        let now = Held { query: self.query.clone(), cursor: self.query_cursor };
        let held = if redo { self.undo.redo(now) } else { self.undo.undo(now) };
        if let Some(Held { query, cursor }) = held {
            self.query = query;
            self.query_cursor = cursor;
            // it is another query, so a write that was previewed is not the one that would be sent
            self.clear_error();
        }
    }

    /// The start and the end of the line the cursor is in, in bytes
    fn line(&self) -> (usize, usize) {
        let (before, after) = self.query.split_at(self.query_cursor);
        let start = before.rfind('\n').map_or(0, |at| at + 1);
        (start, self.query_cursor + after.find('\n').unwrap_or(after.len()))
    }

    /// Move the cursor to the line above or below, returning whether there is one
    ///
    /// # Arguments
    ///
    /// * `up` - Whether to move up
    pub(crate) fn move_line(&mut self, up: bool) -> bool {
        let (start, end) = self.line();
        let column = self.query[start..self.query_cursor].chars().count();
        // the first character of the line to move to
        let to = match up {
            true if start == 0 => return false,
            true => self.query[..start - 1].rfind('\n').map_or(0, |at| at + 1),
            false if end == self.query.len() => return false,
            false => end + 1,
        };
        // as far into it as the cursor was, or its end if it is shorter
        let line = self.query[to..].split('\n').next().unwrap_or_default();
        self.query_cursor = to + line.char_indices().nth(column).map_or(line.len(), |(at, _)| at);
        // a menu opened by the move would take the next arrow
        self.completion.close();
        true
    }

    /// Move the cursor left
    pub fn move_cursor_left(&mut self) {
        // step back to the start of the character behind the cursor
        if let Some(start) = self.prev_boundary() {
            self.query_cursor = start;
        }
    }

    /// Move the cursor right
    pub fn move_cursor_right(&mut self) {
        // step forward past the character at the cursor
        if let Some(end) = self.next_boundary() {
            self.query_cursor = end;
        }
    }

    /// Rebuild the completions on offer for the query as it currently stands
    ///
    /// # Arguments
    ///
    /// * `forced` - Whether the user asked for completions rather than just typing
    pub fn refresh_completions(&mut self, forced: bool) {
        // a cluster tab's command line is not a query, and offers nothing
        if self.kind == TabKind::Cluster {
            self.completion.close();
            return;
        }
        // a `SET` is no query either, and `SET` is letters of `SELECT`, which an Enter would take in its place
        // and nothing is offered of a statement being explained
        if Set::parse(&self.query).is_some() || explains(&self.query).is_some() {
            self.completion.close();
            return;
        }
        // the statement a `WATCH` is of is completed as it would be by itself
        let before = watches(&self.query).map_or(0, |(_, of)| self.query.len() - of.len());
        let Some(cursor) = self.query_cursor.checked_sub(before).filter(|cursor| before == 0 || *cursor > 0) else {
            self.completion.close();
            return;
        };
        // ask the client what could be typed at our cursor
        let mut completions = parser::suggest::<S>(&self.query[before..], cursor);
        completions.word_start += before;
        completions.word_end += before;
        // hand those to the menu, which decides whether they are worth showing
        self.completion.refresh(completions, forced);
    }

    /// Type a character into the query, which always gives the menu another chance to open
    ///
    /// # Arguments
    ///
    /// * `c` - The character typed
    pub fn type_char(&mut self, c: char) {
        self.insert_char(c);
        self.completion.undismiss();
        self.refresh_completions(false);
    }

    /// Do what an action does to the query or its completion menu, returning whether it does anything
    /// to them
    ///
    /// # Arguments
    ///
    /// * `action` - The action to do
    pub fn edit(&mut self, action: Action) -> bool {
        match action {
            // the menu's own actions leave what it offers alone
            Action::ShowCompletions => {
                // ask for completions even when there is no word to trigger on
                self.refresh_completions(true);
                return true;
            }
            Action::NextCompletion => {
                self.completion.move_down();
                return true;
            }
            Action::PreviousCompletion => {
                self.completion.move_up();
                return true;
            }
            Action::AcceptCompletion => {
                self.accept_completion();
                return true;
            }
            Action::CloseCompletions => {
                self.completion.close();
                return true;
            }
            // put the fix offered in the query
            Action::ApplyFix => {
                self.apply_fix();
                return true;
            }
            // delete character before cursor
            Action::DeleteBefore => self.delete_char_before(),
            // delete character at cursor
            Action::DeleteAt => self.delete_char_at(),
            // move cursor left
            Action::CursorLeft => self.move_cursor_left(),
            // move cursor right
            Action::CursorRight => self.move_cursor_right(),
            // move cursor to the start of its line
            Action::CursorStart => self.query_cursor = self.line().0,
            // move cursor to the end of its line
            Action::CursorEnd => self.query_cursor = self.line().1,
            // move over a word, or delete it
            Action::WordLeft => self.query_cursor = word_before(&self.query, self.query_cursor),
            Action::WordRight => self.query_cursor = word_after(&self.query, self.query_cursor),
            Action::DeleteWordBefore => self.delete(word_before(&self.query, self.query_cursor), self.query_cursor),
            Action::DeleteWordAt => self.delete(self.query_cursor, word_after(&self.query, self.query_cursor)),
            // a cluster tab's line is one operation, and stays one line
            Action::NewLine if self.kind == TabKind::Query => {
                self.type_char('\n');
                return true;
            }
            Action::UndoQuery | Action::RedoQuery => self.step_undo(action == Action::RedoQuery),
            // this action is not of the query
            _ => return false,
        }
        // the cursor or the word at it has changed, and what could be typed there with it
        self.refresh_completions(false);
        true
    }

    /// Accept the selected completion, splicing it into the query
    pub fn accept_completion(&mut self) {
        // there is nothing to accept unless the menu has a selection
        let Some(text) = self
            .completion
            .selected()
            .map(|suggestion| suggestion.insert_text())
        else {
            return;
        };
        // replace the word the menu was built for with the completed one
        let (start, end) = self.completion.word_span();
        self.undo.record(&self.query, self.query_cursor);
        self.query.replace_range(start..end, &text);
        self.query_cursor = start + text.len();
        // the query this error was about has just been edited
        self.clear_error();
        // the word we were completing is gone, so build the menu for whatever comes next
        self.refresh_completions(false);
    }

    /// What is said to be wrong with the query: why it could not be run, or the mistake found in it as it was typed
    #[must_use]
    pub fn wrong(&self) -> Option<&QueryError> {
        self.error.as_ref().or_else(|| self.diagnosis.of(&self.query))
    }

    /// Whether what is wrong with the query offers it a fix
    #[must_use]
    pub fn offers_fix(&self) -> bool {
        self.kind == TabKind::Query && self.wrong().is_some_and(|wrong| wrong.fixed(&self.query).is_some())
    }

    /// Put the fix that is offered in the query, as one edit that can be undone, or do nothing where none is
    ///
    /// Nothing is run: the query is there to be read, and run by whoever asked for it.
    pub fn apply_fix(&mut self) {
        if !self.offers_fix() {
            return;
        }
        let fixed = self.wrong().and_then(|wrong| wrong.fixed(&self.query));
        let Some((fix, fixed)) = fixed else { return };
        // the cursor stays where it was in the text, so that typing goes on from there, or goes after what took its place
        let put = fix.start + fix.with.len();
        let cursor = match self.query_cursor {
            before if before <= fix.start => before,
            after if after >= fix.end => put + (after - fix.end),
            _ => put,
        };
        self.undo.record(&self.query, self.query_cursor);
        self.query = fixed;
        self.query_cursor = cursor;
        // the query this error was about has just been edited
        self.clear_error();
        // the word at the cursor is whole, so nothing is offered for it, and the key is free for the next fix
        self.completion.close();
    }

    /// Why nothing else can be run here now, if nothing can: something would be lost with what is shown or waited for
    fn busy(&self) -> Option<String> {
        // a write still out is waited for, since running anything else would lose what became of it
        if let Some(kind) = self.writing {
            return Some(format!(
                "the {} before this has yet to answer, and running this would lose what became of it: wait for \
                 it, or cancel it to stop waiting",
                kind.name()
            ));
        }
        // an answer would be shown under the row being filled in, and an insert that lands would take its place
        if self.form.is_some() {
            return Some("a row is being filled in below, and this would run under it: insert it or drop it first".to_owned());
        }
        let grid = self.grid.as_ref()?;
        if grid.edits.is_empty() {
            // nor would anybody be told what became of the rows being deleted
            return still_sending(grid);
        }
        // an answer would take the place of the rows the staged edits are of, and the edits with them
        Some(
            "there are edits staged on the rows below, and running this would lose them: send them or undo \
             them first"
                .to_owned(),
        )
    }

    /// Try to submit the current query, which runs on a task of its own and posts what comes of it
    ///
    /// # Arguments
    ///
    /// * `session` - What to send through
    /// * `app_tx` - Where the answer goes
    /// * `access` - Whether the session may write
    /// * `skip_bad_rows` - Whether an import skips the rows it cannot read
    pub fn submit_query(
        &mut self,
        session: &Session<S>,
        app_tx: &AsyncSender<AppEvent<S>>,
        access: &Access,
        skip_bad_rows: bool,
    ) where
        S: 'static,
        S::QueryKinds: Send,
        S::ResponseKinds: Send,
    {
        // Don't submit empty queries
        if self.query.trim().is_empty() {
            return;
        }
        // a cluster tab's line is an operation, previewed once and sent on the second Enter
        if self.kind == TabKind::Cluster {
            self.submit_action(session.routed(), app_tx, access);
            return;
        }
        if let Some(why) = self.busy() {
            self.error = Some(QueryError::plain(why));
            return;
        }
        // anything but a write ends what this tab was running, whether or not it parses, a level named before it or not,
        // and so does a `SET` only where it shows what is set
        let sets = Set::parse(&self.query).is_some_and(|set| !matches!(set, Ok(Set::Show)));
        let writes = parser::is_write(parser::latency_prefix(&self.query).map_or(self.query.as_str(), |(_, rest)| rest));
        if !writes && !sets {
            self.preview = None;
            self.halt();
        }
        // the level a statement names before itself, `AT CRITICAL ..`, wins over the tab's own (F173)
        let (named, statement) = match Statement::<S>::leveled(&self.query) {
            Ok(leveled) => leveled,
            Err(error) => {
                // show what was wrong and leave the query for the user to fix, with the span kept apart from the message
                // so the query box can underline it
                self.preview = None;
                self.error = Some(QueryError::parse(&error));
                return;
            }
        };
        // the statement goes at its own level, or else at its tab's
        let session = &session.at(named.or(self.latency));
        match statement {
            // an INSERT, UPDATE or DELETE is previewed once and sent on the second Enter (F188)
            Statement::Write(write, query) => self.submit_write(write, query, session, app_tx, access),
            // a whole bucket is browsed as a tree of its paths, and one held to a limit is its first objects as rows (F160)
            Statement::List(list) if list.limit.is_none() => {
                self.open_bucket(&list);
                self.begin_run(&self.query.clone());
                let reading = run_browse::<S>(
                    session.clone(),
                    self.id,
                    list.bucket,
                    self.bucket_pause,
                    self.scan.clone(),
                    app_tx.clone(),
                );
                self.scan.task = Some(tasks::spawn(reading, self.lost_listing(app_tx)));
            }
            // rows and totals are read as they are looked at
            read @ (Statement::List(_) | Statement::Show(_) | Statement::Ordered(_) | Statement::Scan(_) | Statement::Get(_) | Statement::Total(_)) => {
                let query = self.query.clone();
                self.run_read(read, &query, session, app_tx);
                self.begin_run(&query);
            }
            // the same, and then again and again
            Statement::Watch { every, statement } => {
                let query = self.query.clone();
                self.start_watch(every, statement, &query, session, app_tx);
            }
            // a file is read, and then run at once if nothing in it writes
            Statement::Source(path) => self.submit_source(path, session, app_tx, access, skip_bad_rows),
            Statement::Import(import) => self.submit_import(import, session, app_tx, access, skip_bad_rows),
            // how the session is set, which is an answer of text as any other is
            Statement::Set(Set::Show) => {
                self.begin_run(&self.query.clone());
                self.show_text(session.listed());
            }
            // where a statement would be sent is looked up, and none of it is
            Statement::Explain { statement, query } => {
                self.begin_run(&self.query.clone());
                self.show_text(explained(session, &statement, &query));
            }
            // the app changes the session itself, before a tab is asked anything
            Statement::Set(_) => {}
        }
    }

    /// Run a statement that reads, the rows before it left up until it answers
    ///
    /// # Arguments
    ///
    /// * `statement` - The statement
    /// * `query` - Its text
    /// * `session` - What to send through
    /// * `app_tx` - Where the answer goes
    fn run_read(&mut self, statement: Statement<S>, query: &str, session: &Session<S>, app_tx: &AsyncSender<AppEvent<S>>)
    where
        S: 'static,
        S::QueryKinds: Send,
        S::ResponseKinds: Send,
    {
        match &statement {
            // a SCAN is shown a page at a time
            Statement::Scan(scan) => self.open_scan(scan),
            Statement::List(list) => self.open_list(list),
            Statement::Show(show) => self.open_show(show),
            Statement::Total(total) => self.open_total(total),
            // an ordered SCAN of a declared order, its entries or rows shown a page at a time as a scan's (F169)
            Statement::Ordered(ordered) => self.open_ordered(ordered),
            Statement::Get(get) => {
                self.wait(format!("reading {}...", S::query_table_name(get)));
                self.scan.limit = limit_of(query);
            }
            _ => return,
        }
        self.scan.task = self.send_read(&self.scan, statement, query, session, app_tx);
    }

    /// Send a statement that reads on a task of its own, which posts what comes of it under a view's flag
    ///
    /// # Arguments
    ///
    /// * `view` - The view it is for
    /// * `statement` - The statement
    /// * `query` - Its text
    /// * `session` - What to send through
    /// * `app_tx` - Where the answer goes
    fn send_read(
        &self,
        view: &ScanView,
        statement: Statement<S>,
        query: &str,
        session: &Session<S>,
        app_tx: &AsyncSender<AppEvent<S>>,
    ) -> Option<AbortHandle>
    where
        S: 'static,
        S::QueryKinds: Send,
        S::ResponseKinds: Send,
    {
        // a read goes at the level its statement names before itself, or else at its tab's, a watch's each time (F173)
        let named = parser::latency_prefix(query).ok().and_then(|(level, _)| level);
        let session = &session.at(named.or(self.latency));
        let pager = Pager::new(session.clone(), self.id, view.clone(), app_tx.clone());
        let lost = self.lost_pages(view, app_tx);
        Some(match statement {
            Statement::List(list) => tasks::spawn(run_list::<S>(pager, list), lost),
            Statement::Show(show) => tasks::spawn(run_show::<S>(pager, show), lost),
            Statement::Ordered(_) => tasks::spawn(run_ordered::<S>(pager, query.to_owned()), lost),
            Statement::Scan(scan) => tasks::spawn(run_scan::<S>(pager, scan), lost),
            Statement::Total(total) => tasks::spawn(run_partition_total::<S>(pager, total), lost),
            // run it off the loop, which draws and takes keys meanwhile
            Statement::Get(get) => {
                let table = S::query_table_name(&get).to_string();
                self.spawn_query(view, table, query_bar::run::<S>(session.clone(), get, false), app_tx)
            }
            _ => return None,
        })
    }

    /// Run a statement that reads, then again each time an interval has passed
    ///
    /// # Arguments
    ///
    /// * `every` - The interval
    /// * `statement` - The statement
    /// * `query` - The `WATCH` as it was written, which is what the history keeps
    /// * `session` - What to send through
    /// * `app_tx` - Where the answers go
    fn start_watch(
        &mut self,
        every: Duration,
        statement: String,
        query: &str,
        session: &Session<S>,
        app_tx: &AsyncSender<AppEvent<S>>,
    ) where
        S: 'static,
        S::QueryKinds: Send,
        S::ResponseKinds: Send,
    {
        let read = match Statement::<S>::parse(&statement) {
            Ok(read) => read,
            Err(error) => {
                self.error = Some(QueryError::plain(error.message));
                return;
            }
        };
        self.run_read(read, &statement, session, app_tx);
        self.begin_run(query);
        // the statement says how many rows there are to be, so all of them are held
        if let Some(Opening::Grid(grid)) = &mut self.opening {
            grid.uncapped();
        }
        // what an export or a copy runs again is the statement, and not another watch of it
        self.asked = Some(statement.clone());
        self.watch = Some(Watch::new(statement, every));
    }

    /// Run the watched query again, its rows gathered apart from those shown, unless something is being done to those
    ///
    /// # Arguments
    ///
    /// * `watch` - The watch whose time has come
    /// * `session` - What to send through
    /// * `app_tx` - Where the answer goes
    pub(crate) fn run_again(&mut self, watch: Uuid, session: &Session<S>, app_tx: &AsyncSender<AppEvent<S>>)
    where
        S: 'static,
        S::QueryKinds: Send,
        S::ResponseKinds: Send,
    {
        let held = self.holds().is_some();
        let Some(due) = self.watch.as_mut().filter(|due| due.id == watch) else { return };
        due.woken();
        // the next is waited for all the same
        if held {
            return;
        }
        let query = due.statement.clone();
        // it parsed when it was first run, and the schema is this program's own
        let Ok(statement) = Statement::<S>::parse(&query) else { return };
        let mut view = ScanView::started();
        let grid = match &statement {
            Statement::Scan(scan) => {
                (view.limit, view.totals, view.progress) = (scan.limit, scan.aggregate.is_some(), Progress::of_every_tablet());
                Some(Grid::of_scan::<S>(scan))
            }
            Statement::List(list) => {
                (view.limit, view.progress) = (list.limit, Progress::of_every_tablet());
                Some(Grid::of_listing())
            }
            Statement::Show(show) => {
                view.limit = Some(show.limit.into());
                Some(Grid::of_show::<S>(show))
            }
            Statement::Total(total) => {
                view.totals = true;
                Some(Grid::of_aggregate(&total.aggregate.headings))
            }
            Statement::Ordered(ordered) => {
                view.limit = ordered.limit;
                Some(Grid::of_rows::<S, _>(ordered.table_name, &ordered.headers))
            }
            _ => {
                view.limit = limit_of(&query);
                None
            }
        };
        let grid = grid.map(|mut grid| {
            grid.limit = view.limit;
            grid
        });
        view.task = self.send_read(&view, statement, &query, session, app_tx);
        if let Some(watch) = &mut self.watch {
            watch.begin(Out { view, grid });
        }
    }

    /// Watch the query the rows shown answer, or stop watching
    ///
    /// # Arguments
    ///
    /// * `session` - What to send through
    /// * `app_tx` - Where the answers go
    pub fn toggle_watch(&mut self, session: &Session<S>, app_tx: &AsyncSender<AppEvent<S>>)
    where
        S: 'static,
        S::QueryKinds: Send,
        S::ResponseKinds: Send,
    {
        if self.stop_watch() {
            return;
        }
        if let Some(why) = self.busy() {
            self.tell(why);
            return;
        }
        let Some(statement) = self.grid.as_ref().and_then(|grid| grid.statement.clone()) else {
            self.tell("these rows answer no statement that can be run again".to_owned());
            return;
        };
        let query = format!("WATCH {WATCH_EVERY:?} {statement}");
        match Statement::<S>::parse(&query) {
            Ok(Statement::Watch { every, statement }) => self.start_watch(every, statement, &query, session, app_tx),
            Ok(_) => {}
            Err(error) => self.tell(error.message),
        }
    }

    /// Take a SHQL write: preview it, or send the one previewed
    ///
    /// It was bound already, so one that could not be sent was refused by the first `Enter`.
    ///
    /// # Arguments
    ///
    /// * `write` - The write
    /// * `query` - The query it was bound to
    /// * `session` - What to send through
    /// * `app_tx` - Where the outcome goes
    /// * `access` - Whether the session may write
    fn submit_write(
        &mut self,
        write: ParsedWrite,
        query: S::QueryKinds,
        session: &Session<S>,
        app_tx: &AsyncSender<AppEvent<S>>,
        access: &Access,
    ) where
        S: 'static,
        S::QueryKinds: Send,
        S::ResponseKinds: Send,
    {
        // say what is being done as it is waited for
        let table = write.table().name.clone();
        let kind = WriteKind::of(&write);
        let waiting = match &write {
            ParsedWrite::Insert(_) => format!("inserting into {table}..."),
            ParsedWrite::Update(_) => format!("updating {table}..."),
            ParsedWrite::Delete(_) => format!("deleting from {table}..."),
        };
        match guard::enter(access, kind, &mut self.preview, write) {
            Ok(Step::Send(_)) => {
                self.start(waiting, table, query_bar::run::<S>(session.clone(), query, true), app_tx);
                self.writing = Some(kind);
                self.begin_run(&self.query.clone());
                // its handle is not kept, so nothing that stops this tab stops a write already entered
                self.scan.task = None;
            }
            // the menu is put away, so the next Enter is the preview's
            Ok(Step::Previewed) => {
                self.error = None;
                self.completion.close();
            }
            // the statement is left as it was typed, under what refused it
            Err(refused) => self.error = Some(QueryError::plain(refused.to_string())),
        }
    }

    /// Take a `SOURCE`: run the script that is previewed, or read the file it names
    ///
    /// # Arguments
    ///
    /// * `path` - The file
    /// * `session` - What to run it through
    /// * `app_tx` - Where the file's statements, or what came of them, go
    /// * `access` - Whether the session may write
    /// * `skip_bad_rows` - Whether an import in it skips the rows it cannot read
    fn submit_source(
        &mut self,
        path: PathBuf,
        session: &Session<S>,
        app_tx: &AsyncSender<AppEvent<S>>,
        access: &Access,
        skip_bad_rows: bool,
    ) where
        S: 'static,
        S::QueryKinds: Send,
        S::ResponseKinds: Send,
    {
        // what was previewed is what is sent, so the file is not read again
        if let Some(sourced) = self.script_preview.clone().filter(|sourced| sourced.query == self.query) {
            self.enter_script(sourced, session, app_tx, access);
            return;
        }
        let name = path.display().to_string();
        let place = name.clone();
        self.read_script(name, app_tx, move || {
            let text = std::fs::read_to_string(&path).map_err(|error| format!("{place}: {error}"))?;
            Script::parse::<S>(&[(place, text)], skip_bad_rows).map_err(|failure| failure.to_string())
        });
    }

    /// Take an `IMPORT`: send the rows that were previewed, or read the file it names
    ///
    /// # Arguments
    ///
    /// * `import` - What it was read as
    /// * `session` - What to send them through
    /// * `app_tx` - Where what the file holds, or what came of it, goes
    /// * `access` - Whether the session may write
    /// * `skip_bad_rows` - Whether it skips the rows it cannot read
    fn submit_import(
        &mut self,
        import: Import,
        session: &Session<S>,
        app_tx: &AsyncSender<AppEvent<S>>,
        access: &Access,
        skip_bad_rows: bool,
    ) where
        S: 'static,
        S::QueryKinds: Send,
        S::ResponseKinds: Send,
    {
        // one that would be refused is not read first, which may take long
        if let Err(refused) = access.check(WriteKind::Import) {
            self.error = Some(QueryError::plain(refused.to_string()));
            return;
        }
        // its file is not read again to be sent unless it is the one that was previewed
        if let Some(sourced) = self.script_preview.clone().filter(|sourced| sourced.query == self.query) {
            self.enter_script(sourced, session, app_tx, access);
            return;
        }
        let (name, query) = (import.path.display().to_string(), self.query.clone());
        self.read_script(name, app_tx, move || Script::of_import::<S>(&query, &import, skip_bad_rows));
    }

    /// Read a script where a long file holds up nothing, and post what it holds
    ///
    /// # Arguments
    ///
    /// * `name` - The file, as it is named to the user
    /// * `app_tx` - Where the script, or why there is none, goes
    /// * `read` - What reads it
    fn read_script<R>(&mut self, name: String, app_tx: &AsyncSender<AppEvent<S>>, read: R)
    where
        S: 'static,
        S::QueryKinds: Send,
        S::ResponseKinds: Send,
        R: FnOnce() -> Result<Script, String> + Send + 'static,
    {
        self.wait(format!("reading {name}..."));
        // what posts its statements, or why there are none
        let (tab_id, alive, app_tx) = (self.id, self.scan.alive.clone(), app_tx.clone());
        let post = move |read| async move {
            // with the UI gone there is nobody to tell
            let _ = app_tx.send(AppEvent::ScriptRead { tab_id, alive, read }).await;
        };
        let (answered, query) = (post.clone(), self.query.clone());
        let reading = async move {
            let read = tokio::task::spawn_blocking(read).await;
            let read = read.unwrap_or_else(|error| Err(format!("{name}: shoalctl failed reading it: {error}")));
            answered(read.map(|script| Sourced { query, name, script: Arc::new(script) })).await;
        };
        self.scan.task = Some(tasks::spawn(reading, move |said| post(Err(said))));
    }

    /// Take the statements of the file a `SOURCE` names, returning whether they are previewed
    ///
    /// A script that only reads is run. One that writes is held as a write is, for a second `Enter`.
    ///
    /// # Arguments
    ///
    /// * `read` - The statements, or why there are none to run
    /// * `session` - What to run them through
    /// * `app_tx` - Where what comes of them goes
    /// * `access` - Whether the session may write
    pub(crate) fn settle_source(
        &mut self,
        read: Result<Sourced, String>,
        session: &Session<S>,
        app_tx: &AsyncSender<AppEvent<S>>,
        access: &Access,
    ) -> bool
    where
        S: 'static,
        S::QueryKinds: Send,
        S::ResponseKinds: Send,
    {
        // what this tab sends goes at its latency level (F173)
        let session = &session.at(self.latency);
        self.halt();
        match read {
            // the line says which statement, which the box has no room for under it
            Err(why) => self.error = Some(QueryError::plain(why.lines().next().unwrap_or_default().to_owned())),
            // the box holds something else by now, which is what the next Enter is of
            Ok(sourced) if sourced.query != self.query => {}
            Ok(sourced) if sourced.script.writes() == 0 => self.start_script(sourced, session, app_tx),
            Ok(sourced) => self.enter_script(sourced, session, app_tx, access),
        }
        self.script_preview.is_some()
    }

    /// Enter a script that writes: preview it, or send the one previewed
    ///
    /// # Arguments
    ///
    /// * `sourced` - The script
    /// * `session` - What to run it through
    /// * `app_tx` - Where what comes of it goes
    /// * `access` - Whether the session may write
    fn enter_script(
        &mut self,
        sourced: Sourced,
        session: &Session<S>,
        app_tx: &AsyncSender<AppEvent<S>>,
        access: &Access,
    ) where
        S: 'static,
        S::QueryKinds: Send,
        S::ResponseKinds: Send,
    {
        match guard::enter(access, sourced.script.kind(), &mut self.script_preview, sourced) {
            Ok(Step::Send(sourced)) => self.start_script(sourced, session, app_tx),
            Ok(Step::Previewed) => {
                self.error = None;
                self.preview_scroll = 0;
                self.completion.close();
            }
            Err(refused) => self.error = Some(QueryError::plain(refused.to_string())),
        }
    }

    /// Run a script on a task of its own, what comes of it shown as text in place of whatever this tab showed
    ///
    /// # Arguments
    ///
    /// * `sourced` - The script
    /// * `session` - What to run it through
    /// * `app_tx` - Where its end goes
    fn start_script(&mut self, sourced: Sourced, session: &Session<S>, app_tx: &AsyncSender<AppEvent<S>>)
    where
        S: 'static,
        S::QueryKinds: Send,
        S::ResponseKinds: Send,
    {
        let Sourced { name, script, .. } = sourced;
        self.wait(format!("running {name}..."));
        // its text is shown as it comes, so no rows are left up until there is some
        self.waiting = false;
        self.grid = None;
        self.browser = None;
        self.export_prompt = None;
        self.writing = (script.writes() > 0).then_some(script.kind());
        self.begin_run(&self.query.clone());
        let transcript = Transcript::default();
        self.ran_script = Some(Ran { name, transcript: transcript.clone(), running: true });
        // it is asked to stop rather than dropped, so its task is not kept
        let (halts, stop) = watch::channel(false);
        self.scan.halts = Some(Arc::new(halts));
        let (tab_id, alive, app_tx) = (self.id, self.scan.alive.clone(), app_tx.clone());
        let post = move |ended| async move {
            // with the UI gone there is nobody to tell
            let _ = app_tx.send(AppEvent::ScriptEnded { tab_id, alive, ended }).await;
        };
        let (answered, session, mut out) = (post.clone(), session.clone(), transcript);
        let running = async move {
            let ran = script::run(&session, &script, Shown::Table, &mut out, stop).await;
            answered(match ran {
                // the one statement there is needs no place in a file
                Err(Halt::Failed(failure)) if script.kind() == WriteKind::Import => Err(failure.why),
                Err(Halt::Failed(failure)) => Err(failure.to_string()),
                // one that was stopped is no longer this tab's, and a transcript is never closed
                Ok(()) | Err(Halt::Stopped | Halt::Closed) => Ok(()),
            })
            .await;
        };
        tasks::spawn(running, move |said| post(Err(said)));
    }

    /// Enter this tab's staged edits: preview the `UPDATE`s they make, or send those previewed
    ///
    /// Each is bound before any is previewed, so one that could not be sent is refused by the first entry.
    ///
    /// # Arguments
    ///
    /// * `session` - What to send through
    /// * `app_tx` - Where each row's outcome goes
    /// * `access` - Whether the session may write
    pub fn commit_edits(&mut self, session: &Session<S>, app_tx: &AsyncSender<AppEvent<S>>, access: &Access)
    where
        S: 'static,
        S::QueryKinds: Send,
        S::ResponseKinds: Send,
    {
        // what this tab sends goes at its latency level (F173)
        let session = &session.at(self.latency);
        let Some(grid) = &mut self.grid else { return };
        grid.note = None;
        if let Some(why) = still_sending(grid) {
            grid.say(why, true);
            return;
        }
        let updates = grid.edits.updates();
        if updates.is_empty() {
            grid.say("there is no edit to send", true);
            return;
        }
        // bind every one before any is shown
        let bound: Result<Vec<_>, _> = updates.iter().map(|(_, update)| S::bind_write(update)).collect();
        let bound = match bound {
            Ok(bound) => bound,
            Err(error) => {
                self.rows_preview = None;
                grid.say(error.to_string(), true);
                return;
            }
        };
        // an error of the query box is of a query that was not run, and would have these rows read as stale
        self.error = None;
        let (rows, writes): (Vec<EditedRow>, Vec<ParsedWrite>) = updates.into_iter().unzip();
        match guard::enter(access, WriteKind::Update, &mut self.rows_preview, writes) {
            Ok(Step::Send(_)) => {}
            Ok(Step::Previewed) => {
                self.preview_scroll = 0;
                return;
            }
            Err(refused) => {
                grid.say(refused.to_string(), true);
                return;
            }
        }
        let round = grid.edits.sent(rows.len());
        let tab_id = self.id;
        let sending = rows.into_iter().zip(bound).map(|(row, update)| {
            let work = write_and_read::<S>(session.clone(), WriteKind::Update, row.table, row.key, update);
            (row.number, work)
        });
        send_rows(
            app_tx,
            sending.collect(),
            |said| EditOutcome::Failed(format!("{said}, so the update may still be applied")),
            move |row, outcome| AppEvent::EditOutcome { tab_id, round, row, outcome },
        );
    }

    /// Enter the deletes of the selected rows: preview them, or send those previewed
    ///
    /// They are read out of the rows again on the second entry, so what is sent is what is selected then, and is
    /// previewed anew if that is not what was shown.
    ///
    /// # Arguments
    ///
    /// * `session` - What to send through
    /// * `app_tx` - Where each row's outcome goes
    /// * `access` - Whether the session may write
    pub fn delete_rows(&mut self, session: &Session<S>, app_tx: &AsyncSender<AppEvent<S>>, access: &Access)
    where
        S: 'static,
        S::QueryKinds: Send,
        S::ResponseKinds: Send,
    {
        // what this tab sends goes at its latency level (F173)
        let session = &session.at(self.latency);
        // a session that may not write is told so before anything of its selection
        let deletes = match (access.check(WriteKind::Delete), self.grid.as_ref().and_then(still_sending)) {
            (Err(refused), _) => Err(refused.to_string()),
            (Ok(()), Some(why)) => Err(why),
            (Ok(()), None) => self.selected_deletes(),
        };
        // bind every one before any is shown
        let bound = deletes.and_then(|deletes| {
            let bound: Result<Vec<_>, _> = deletes.iter().map(|(_, delete)| S::bind_write(delete)).collect();
            Ok((deletes, bound.map_err(|error| error.to_string())?))
        });
        let (deletes, bound) = match bound {
            Ok(bound) => bound,
            Err(why) => {
                self.rows_preview = None;
                self.tell(why);
                return;
            }
        };
        self.error = None;
        let Some(grid) = &mut self.grid else { return };
        grid.note = None;
        let (rows, writes): (Vec<EditedRow>, Vec<ParsedWrite>) = deletes.into_iter().unzip();
        match guard::enter(access, WriteKind::Delete, &mut self.rows_preview, writes) {
            Ok(Step::Send(_)) => {}
            Ok(Step::Previewed) => {
                self.preview_scroll = 0;
                return;
            }
            Err(refused) => {
                grid.say(refused.to_string(), true);
                return;
            }
        }
        // the rows are drawn as deleted one by one, so nothing is left selected over them
        grid.clear_selection();
        let numbers: Vec<u64> = rows.iter().map(|row| row.number).collect();
        let round = grid.deletes.sent(&numbers);
        let tab_id = self.id;
        let sending = rows.into_iter().zip(bound).map(|(row, delete)| {
            let session = session.clone();
            // a row that is gone is not read back
            let work = async move { send_write(&session, WriteKind::Delete, &row.table, delete).await.map(|_| ()) };
            (row.number, work)
        });
        send_rows(
            app_tx,
            sending.collect(),
            |said| Err(format!("{said}, so the row may still be deleted")),
            move |row, outcome| AppEvent::DeleteOutcome { tab_id, round, row, outcome },
        );
    }

    /// Enter the row being filled in: preview its insert, or send the one previewed
    ///
    /// # Arguments
    ///
    /// * `session` - What to send through
    /// * `app_tx` - Where its outcome goes
    /// * `access` - Whether the session may write
    pub fn submit_form(&mut self, session: &Session<S>, app_tx: &AsyncSender<AppEvent<S>>, access: &Access)
    where
        S: 'static,
        S::QueryKinds: Send,
        S::ResponseKinds: Send,
    {
        // what this tab sends goes at its latency level (F173)
        let session = &session.at(self.latency);
        let Some(form) = &mut self.form else { return };
        if form.sending().is_some() {
            form.say(form::STILL_INSERTING);
            return;
        }
        // a field with something wrong is gone to, and says what
        let Ok(insert) = form.insert() else {
            self.rows_preview = None;
            return;
        };
        let bound = match S::bind_write(&insert) {
            Ok(bound) => bound,
            Err(error) => {
                self.rows_preview = None;
                form.say(error.to_string());
                return;
            }
        };
        match guard::enter(access, WriteKind::Insert, &mut self.rows_preview, vec![insert]) {
            Ok(Step::Send(_)) => {}
            Ok(Step::Previewed) => {
                self.preview_scroll = 0;
                return;
            }
            Err(refused) => {
                form.say(refused.to_string());
                return;
            }
        }
        let (tab_id, sent) = (self.id, form.sent());
        let work = write_and_read::<S>(session.clone(), WriteKind::Insert, form.table().to_owned(), form.key(), bound);
        // it has no row's number yet
        send_rows(
            app_tx,
            vec![(0, work)],
            |said| EditOutcome::Failed(format!("{said}, so the insert may still be applied")),
            move |_, outcome| AppEvent::InsertOutcome { tab_id, sent, outcome },
        );
    }

    /// Send the writes previewed over this tab's rows, whichever they are
    ///
    /// # Arguments
    ///
    /// * `session` - What to send through
    /// * `app_tx` - Where what comes of them goes
    /// * `access` - Whether the session may write
    pub fn send_previewed(&mut self, session: &Session<S>, app_tx: &AsyncSender<AppEvent<S>>, access: &Access)
    where
        S: 'static,
        S::QueryKinds: Send,
        S::ResponseKinds: Send,
    {
        // what this tab sends goes at its latency level (F173)
        let session = &session.at(self.latency);
        // they are all of one kind, so the first says which
        match self.rows_preview.as_ref().and_then(|writes| writes.first()) {
            Some(ParsedWrite::Insert(_)) => self.submit_form(session, app_tx, access),
            Some(ParsedWrite::Update(_)) => self.commit_edits(session, app_tx, access),
            Some(ParsedWrite::Delete(_)) => self.delete_rows(session, app_tx, access),
            None => {}
        }
    }

    /// Take in what came of an edited row's update
    ///
    /// # Arguments
    ///
    /// * `round` - The round of updates it was sent in
    /// * `row` - The row's number
    /// * `outcome` - What came of it
    pub fn settle_edit(&mut self, round: Uuid, row: u64, outcome: &EditOutcome) {
        // an outcome nobody waits for any more is of edits that say so already
        let Some(grid) = self.grid.as_mut().filter(|grid| grid.edits.waits_for(round)) else {
            return;
        };
        // the row as it is now is shown in place of the edits that made it so
        if let EditOutcome::Read { headers, values } = outcome {
            grid.set_row(row, headers, values);
        }
        if let Some((said, problem)) = grid.edits.settle(row, outcome) {
            let what = format!("edits of {}", grid.table.as_deref().unwrap_or("rows"));
            grid.say(said.clone(), problem);
            self.finish(if problem { Outcome::Failed } else { Outcome::Done }, &what, &said);
        }
    }

    /// Run a query on a task of its own, the rows before it left up until it answers
    ///
    /// # Arguments
    ///
    /// * `table` - The name of the table the query reads
    /// * `work` - The query's round trip
    /// * `app_tx` - Where what comes of it goes
    pub fn start_query<W>(&mut self, table: String, work: W, app_tx: &AsyncSender<AppEvent<S>>)
    where
        S: 'static,
        S::QueryKinds: Send,
        S::ResponseKinds: Send,
        W: Future<Output = QueryResult<S>> + Send + 'static,
    {
        self.start(format!("reading {table}..."), table, work, app_tx);
    }

    /// Run a read or a write on a task of its own, the rows before it left up until it answers
    ///
    /// # Arguments
    ///
    /// * `waiting` - What to say until it answers
    /// * `table` - The name of the table it is of
    /// * `work` - The query's round trip
    /// * `app_tx` - Where what comes of it goes
    fn start<W>(&mut self, waiting: String, table: String, work: W, app_tx: &AsyncSender<AppEvent<S>>)
    where
        S: 'static,
        S::QueryKinds: Send,
        S::ResponseKinds: Send,
        W: Future<Output = QueryResult<S>> + Send + 'static,
    {
        self.wait(waiting);
        self.scan.task = Some(self.spawn_query(&self.scan, table, work, app_tx));
    }

    /// Run a query's round trip on a task of its own, which posts what comes of it under a view's flag
    ///
    /// # Arguments
    ///
    /// * `view` - The view it is for
    /// * `table` - The name of the table it is of
    /// * `work` - The round trip
    /// * `app_tx` - Where what comes of it goes
    fn spawn_query<W>(&self, view: &ScanView, table: String, work: W, app_tx: &AsyncSender<AppEvent<S>>) -> AbortHandle
    where
        S: 'static,
        S::QueryKinds: Send,
        S::ResponseKinds: Send,
        W: Future<Output = QueryResult<S>> + Send + 'static,
    {
        // what posts the query's answer, whether it is one or a panic
        let (tab_id, alive, app_tx) = (self.id, view.alive.clone(), app_tx.clone());
        let post = move |result| async move {
            // with the UI gone there is nobody to tell
            let _ = app_tx
                .send(AppEvent::QueryResult {
                    tab_id,
                    alive,
                    table,
                    result,
                })
                .await;
        };
        let answered = post.clone();
        tasks::spawn(
            async move { answered(work.await).await },
            move |said| post(QueryResult::Panicked(said)),
        )
    }

    /// What ends this tab's listing of the bucket it browses if the task reading it panics
    ///
    /// # Arguments
    ///
    /// * `app_tx` - Where the listing's end goes
    fn lost_listing(
        &self,
        app_tx: &AsyncSender<AppEvent<S>>,
    ) -> impl FnOnce(String) -> futures::future::BoxFuture<'static, ()> + Send + 'static
    where
        S: 'static,
        S::QueryKinds: Send,
        S::ResponseKinds: Send,
    {
        let (tab_id, alive, app_tx) = (self.id, self.scan.alive.clone(), app_tx.clone());
        move |said| {
            Box::pin(async move {
                let state = ListingState::Stopped;
                let _ = app_tx.send(AppEvent::BucketPage { tab_id, alive, objects: Err(said), read: ScanRead::default(), state }).await;
            })
        }
    }

    /// What ends a scan if the task reading its pages panics
    ///
    /// # Arguments
    ///
    /// * `view` - The view the scan is for
    /// * `app_tx` - Where the scan's end goes
    fn lost_pages(
        &self,
        view: &ScanView,
        app_tx: &AsyncSender<AppEvent<S>>,
    ) -> impl FnOnce(String) -> futures::future::BoxFuture<'static, ()> + Send + 'static
    where
        S: 'static,
        S::QueryKinds: Send,
        S::ResponseKinds: Send,
    {
        let (tab_id, alive, app_tx) = (self.id, view.alive.clone(), app_tx.clone());
        move |said| {
            Box::pin(async move {
                let _ = app_tx
                    .send(AppEvent::ScanPage {
                        tab_id,
                        alive,
                        rows: Err(said),
                        read: ScanRead { refused: Some("shoalctl failed".to_owned()), ..ScanRead::default() },
                        done: true,
                        caution: None,
                    })
                    .await;
            })
        }
    }
}

impl<S: QuerySupport + Sync + Send> Tab<S>
where
    S::TableNames: Send,
    for<'a> <<S as QuerySupport>::ResponseKinds as rkyv::Archive>::Archived:
        rkyv::bytecheck::CheckBytes<
                rkyv::rancor::Strategy<
                    rkyv::validation::Validator<
                        rkyv::validation::archive::ArchiveValidator<'a>,
                        rkyv::validation::shared::SharedValidator,
                    >,
                    rkyv::rancor::Error,
                >,
            >,
    <S::ResponseKinds as rkyv::Archive>::Archived: rkyv::Deserialize<
            S::ResponseKinds,
            rkyv::rancor::Strategy<rkyv::de::Pool, rkyv::rancor::Error>,
        >,
    <S::ResponseKinds as rkyv::Archive>::Archived: std::marker::Send,
{
    /// A cluster tab: the frames polled every second, the command line taking operations
    /// ([F50](../../../docs/src/features/cluster-operations.md))
    ///
    /// # Arguments
    ///
    /// * `shoal` - The client to poll through
    /// * `app_tx` - Where the frames go
    pub fn cluster(shoal: &Arc<Shoal<S>>, app_tx: &AsyncSender<AppEvent<S>>) -> Self
    where
        S: 'static,
        S::QueryKinds: Send,
        S::ResponseKinds: Send,
    {
        let mut tab = Tab::new("Cluster");
        tab.kind = TabKind::Cluster;
        tab.cluster
            .alive
            .store(true, std::sync::atomic::Ordering::SeqCst);
        tab.content = "polling the cluster...".to_string();
        let alive = tab.cluster.alive.clone();
        let shoal = shoal.clone();
        let app_tx = app_tx.clone();
        let id = tab.id;
        // a poller that panicked polls no more, which the tab says over the last frames it drew
        let lost = app_tx.clone();
        let panicked = move |said| async move {
            let _ = lost.send(AppEvent::ClusterFrame { tab_id: id, model: Err(said) }).await;
        };
        let polling = async move {
            while alive.load(std::sync::atomic::Ordering::SeqCst) {
                let model = shoaladm::cluster::poll_with_stats(&shoal).await;
                if app_tx
                    .send(AppEvent::ClusterFrame { tab_id: id, model })
                    .await
                    .is_err()
                {
                    break;
                }
                tokio::time::sleep(std::time::Duration::from_secs(1)).await;
            }
        };
        tasks::spawn(polling, panicked);
        tab
    }

    /// Draw the cluster as this tab last saw it, with the pending preview or the follow-up
    pub fn redraw_cluster(&mut self) {
        let mut lines = match (&self.cluster.model, &self.cluster.poll_error) {
            (Some(model), None) => model.render_lines(),
            (Some(model), Some(error)) => {
                let mut lines = model.render_lines();
                lines.insert(0, format!("(the last poll failed: {error})"));
                lines
            }
            (None, Some(error)) => vec![format!("the cluster could not be read: {error}")],
            (None, None) => vec!["polling the cluster...".to_string()],
        };
        if let Some(pending) = &self.cluster.pending {
            lines.push(String::new());
            lines.push("--- preview: Enter submits, Esc forgets ---".to_string());
            let model = self.cluster.model.clone().unwrap_or_default();
            lines.extend(pending.preview(&model));
        }
        if !self.cluster.outcome.is_empty() {
            lines.push(String::new());
            lines.extend(self.cluster.outcome.iter().cloned());
        }
        self.content = lines.join("\n");
    }

    /// Take the command line: preview an operation, or send the one previewed
    ///
    /// # Arguments
    ///
    /// * `shoal` - The client to send through
    /// * `app_tx` - Where the outcome goes
    /// * `access` - Whether the session may write
    fn submit_action(&mut self, shoal: &Arc<Shoal<S>>, app_tx: &AsyncSender<AppEvent<S>>, access: &Access)
    where
        S: 'static,
        S::QueryKinds: Send,
        S::ResponseKinds: Send,
    {
        let line = self.query.trim().to_string();
        if line == "help" {
            self.undo.record(&self.query, self.query_cursor);
            self.cluster.pending = None;
            self.cluster.outcome = ClusterAction::help();
            self.query.clear();
            self.query_cursor = 0;
            self.redraw_cluster();
            return;
        }
        let action = match ClusterAction::parse(&line) {
            Ok(action) => action,
            Err(error) => {
                self.error = Some(QueryError::plain(error));
                return;
            }
        };
        // the first Enter on a mutation previews it, and the second, on the same line, sends it; a read
        // changes nothing, so it is sent at once and in any session
        let action = if action.is_mutation() {
            match guard::enter(access, WriteKind::Operation, &mut self.cluster.pending, action) {
                Ok(Step::Send(action)) => action,
                Ok(Step::Previewed) => {
                    self.cluster.outcome.clear();
                    self.redraw_cluster();
                    return;
                }
                // the line is left as it was typed, under what refused it
                Err(refused) => {
                    self.error = Some(QueryError::plain(refused.to_string()));
                    return;
                }
            }
        } else {
            self.cluster.pending = None;
            action
        };
        self.undo.record(&self.query, self.query_cursor);
        self.cluster.sent = line;
        self.query.clear();
        self.query_cursor = 0;
        // a node that cannot decode a kind closes the connection, so a kind the model says the
        // node does not answer is refused here (F93)
        if let Some(model) = self.cluster.model.as_ref() {
            let (name, read) = action.needs();
            let advertised = if read {
                model.answers(name)
                    || matches!(
                        name,
                        "members" | "readiness" | "replication" | "plans" | "backups" | "recoveries"
                            | "plan_status" | "repair_status" | "backup_status" | "restore_status" | "move_status"
                    )
            } else {
                model.takes(name)
            };
            if !advertised {
                self.error = Some(QueryError::plain(format!(
                    "the node does not answer {name}; it runs a build that does not know it"
                )));
                return;
            }
        }
        // written against the topology version, or a stripe's row's sequence (F93)
        let version = action.expected_version(self.cluster.model.as_ref().map_or(0, |model| model.version));
        let (kind, follow) = action.request();
        let op = match &action {
            ClusterAction::Status { op } => *op,
            _ => Uuid::new_v4(),
        };
        self.cluster.outcome = vec![format!("sending {op}...")];
        self.redraw_cluster();
        let shoal = shoal.clone();
        let app_tx = app_tx.clone();
        let id = self.id;
        let is_status = matches!(action, ClusterAction::Status { .. });
        // a retry is followed by the record of the restore it retries
        let followed = action.followed(op);
        // an operation whose task panicked may still have been sent, so its panic is all there is to say
        let lost = app_tx.clone();
        let panicked = move |said| async move {
            let _ = lost
                .send(AppEvent::AdminOutcome {
                    tab_id: id,
                    outcome: Err(said),
                    follow: None,
                })
                .await;
        };
        let sending = async move {
            let outcome = send_admin::<S>(&shoal, op, version, kind, follow, is_status).await;
            let follow_up = match &outcome {
                Ok(_) if follow != Follow::None && !is_status => Some((followed, follow)),
                _ => None,
            };
            let _ = app_tx
                .send(AppEvent::AdminOutcome {
                    tab_id: id,
                    outcome,
                    follow: follow_up,
                })
                .await;
        };
        tasks::spawn(sending, panicked);
    }
}

/// Send an operation and read its record once, or read a record
///
/// # Arguments
///
/// * `shoal` - The client to send through
/// * `op` - The operation
/// * `version` - The topology version the request is written against
/// * `kind` - What to ask for
/// * `follow` - How the record is read afterwards
/// * `is_status` - Whether this is a read of an existing record rather than a new operation
async fn send_admin<S>(
    shoal: &Arc<Shoal<S>>,
    op: Uuid,
    version: u64,
    kind: shoal::shared::protocol::admin::AdminKind,
    follow: Follow,
    is_status: bool,
) -> Result<Vec<String>, String>
where
    S: QuerySupport + Send + Sync + 'static,
{
    use shoal::shared::protocol::admin::{AdminKind, AdminOutcome, AdminRequest};
    // a status is read as a plan first, then as whatever other record answers by that id
    if is_status {
        for status in [
            AdminKind::PlanStatus { op },
            AdminKind::RepairStatus { op },
            AdminKind::BackupStatus { op },
            AdminKind::RestoreStatus { op },
            AdminKind::MoveStatus { op },
        ] {
            let kind_follow = match &status {
                AdminKind::PlanStatus { .. } => Follow::Plan,
                AdminKind::RepairStatus { .. } => Follow::Repair,
                AdminKind::BackupStatus { .. } => Follow::Backup,
                AdminKind::RestoreStatus { .. } => Follow::Restore,
                _ => Follow::Move,
            };
            let response = shoal
                .admin(&AdminRequest {
                    op: Uuid::new_v4(),
                    expected_version: 0,
                    kind: status,
                })
                .await
                .map_err(|error| format!("{error:?}"))?;
            if let Ok(AdminOutcome::Read(record)) = response.outcome {
                return Ok(kind_follow.render(op, &record));
            }
        }
        return Err(format!("no record of {op} on this node"));
    }
    let response = shoal
        .admin(&AdminRequest {
            op,
            expected_version: version,
            kind: kind.clone(),
        })
        .await
        .map_err(|error| format!("{error:?}"))?;
    match response.outcome {
        // a read a person reads is drawn as lines: the grants, the pools, the buckets and the
        // devices (F77, F85, F93)
        Ok(AdminOutcome::Read(value)) if shoaladm::cluster::actions::render_read(&kind, &value).is_some() => {
            Ok(shoaladm::cluster::actions::render_read(&kind, &value).unwrap_or_default())
        }
        Ok(AdminOutcome::Applied { version }) => {
            Ok(vec![format!("{op} applied at version {version}")])
        }
        Ok(AdminOutcome::Repeated { version }) => Ok(vec![format!(
            "{op} was applied before, at version {version}"
        )]),
        Ok(AdminOutcome::Read(value)) => {
            let _ = follow;
            Ok(vec![format!("{op}: {value}")])
        }
        Err(error) => Err(format!("{} ({:?})", error.msg, error.code())),
    }
}

/// The tab bar component
///
/// Renders a horizontal tab bar and tracks tab positions for click detection.
pub struct TabSelector {
    /// The clickable regions for each tab as (start_x, end_x, index)
    tab_positions: Vec<(u16, u16, usize)>,
    /// The clickable region for the add button as (start_x, end_x)
    add_button_position: Option<(u16, u16)>,
    /// The area where the tabs were last rendered
    area: Rect,
}

impl TabSelector {
    /// Create a new tabs component
    ///
    /// # Returns
    ///
    /// A new Tabs instance with no tracked positions
    pub fn new() -> Self {
        Self {
            tab_positions: Vec::new(),
            add_button_position: None,
            area: Rect::default(),
        }
    }

    /// Check if a screen position corresponds to a tab
    ///
    /// # Arguments
    ///
    /// * `x` - The column position to check
    /// * `y` - The row position to check
    ///
    /// # Returns
    ///
    /// * `Some(index)` - The index of the tab at the given position
    /// * `None` - No tab at the given position
    pub fn tab_index_at_position(&self, x: u16, y: u16) -> Option<usize> {
        // tabs are rendered on the row inside the border
        let tab_y = self.area.y + 1;
        // check if the click is on the correct row
        if y != tab_y {
            return None;
        }
        // check each tab's horizontal range
        for &(start, end, index) in &self.tab_positions {
            if x >= start && x < end {
                return Some(index);
            }
        }
        None
    }

    /// Check if a screen position corresponds to the add button
    ///
    /// # Arguments
    ///
    /// * `x` - The column position to check
    /// * `y` - The row position to check
    ///
    /// # Returns
    ///
    /// * `true` - The click is on the add button
    /// * `false` - The click is not on the add button
    pub fn is_add_button_clicked(&self, x: u16, y: u16) -> bool {
        // add button is rendered on the row inside the border
        let tab_y = self.area.y + 1;
        // check if the click is on the correct row
        if y != tab_y {
            return false;
        }
        // check if the click is within the add button region
        if let Some((start, end)) = self.add_button_position {
            return x >= start && x < end;
        }
        false
    }

    /// Render the tab bar to the frame
    ///
    /// # Arguments
    ///
    /// * `frame` - The frame to render to
    /// * `area` - The area to render the tabs in
    /// * `tabs` - The list of tabs to render
    /// * `selected_index` - The index of the currently selected tab
    /// * `theme` - What it is drawn in
    pub fn render<S: QuerySupport + Send + Sync>(
        &mut self,
        frame: &mut Frame,
        area: Rect,
        tabs: &TabState<S>,
        theme: &Theme,
    ) {
        // store the area for click detection
        self.area = area;
        // clear previous positions
        self.tab_positions.clear();
        self.add_button_position = None;
        // build spans for each tab and track positions
        let mut spans: Vec<Span> = Vec::new();
        // start position after the left border
        let mut x = area.x + 1;
        // build each tab span
        for (index, tab) in tabs.tabs.iter().enumerate() {
            let name = tab.name.shown();
            // add padding around the label, and a spinner while the tab is running something, how what ended there stands until
            // it is shown, or a mark while it watches a query
            let label = match (tab.elapsed(), tab.unseen) {
                (Some(ran), _) => format!(" {} {name} ", running::spinner(ran)),
                (None, Some((outcome, _))) => format!(" {} {name} ", outcome.mark()),
                (None, None) if tab.watch.is_some() => format!(" ↻ {name} "),
                (None, None) => format!(" {name} "),
            };
            let label_len = label.width() as u16;
            // track this tab's position
            self.tab_positions.push((x, x + label_len, index));
            // style based on selection
            let style = if index == tabs.active {
                theme.on(Role::OnBadge, Role::ActiveTab).add_modifier(Modifier::BOLD)
            } else if let (None, Some((outcome, _))) = (tab.elapsed(), tab.unseen) {
                // the whole label has its colour, since one character of it is easily missed
                theme.on(Role::OnBadge, outcome.role())
            } else {
                theme.on(Role::Text, Role::OtherTab)
            };
            spans.push(Span::styled(label, style));
            // update position
            x += label_len;
            // add a space between tabs
            spans.push(Span::raw(" "));
            x += 1;
        }
        // add the "+" button
        let add_label = " + ";
        let add_len = add_label.len() as u16;
        self.add_button_position = Some((x, x + add_len));
        spans.push(Span::styled(
            add_label,
            theme.on(Role::OnBadge, Role::NewTab)
                .add_modifier(Modifier::BOLD),
        ));
        // build the line from spans
        let line = Line::from(spans);
        // render as a paragraph inside a block
        let paragraph =
            Paragraph::new(line).block(Block::default().borders(Borders::ALL).title("Tabs"));
        frame.render_widget(paragraph, area);
    }
}

/// The current state of tabs
pub struct TabState<S: QuerySupport + Send + Sync> {
    /// All open tabs in shoalctl
    pub tabs: Vec<Tab<S>>,
    /// The currently active tab
    pub active: usize,
    /// The visible height of the content viewport (set during render)
    pub viewport_height: u16,
    /// The visible width of the content viewport (set during render)
    pub viewport_width: u16,
    /// The tabs shown in panes other than the active one's, which moving to the next tab goes past
    pub(crate) elsewhere: Vec<Uuid>,
    /// The two tabs whose rows are scrolled together, if two are
    pub(crate) paired: Option<[Uuid; 2]>,
    /// Whether a tab of queries is given an emoji
    emoji: bool,
    /// The type of queries this Tab can handle
    phantom: PhantomData<S>,
}

impl<S: QuerySupport + Send + Sync> Default for TabState<S>
where
    S::TableNames: Send,
    for<'a> <<S as QuerySupport>::ResponseKinds as rkyv::Archive>::Archived:
        rkyv::bytecheck::CheckBytes<
                rkyv::rancor::Strategy<
                    rkyv::validation::Validator<
                        rkyv::validation::archive::ArchiveValidator<'a>,
                        rkyv::validation::shared::SharedValidator,
                    >,
                    rkyv::rancor::Error,
                >,
            >,
    <S::ResponseKinds as rkyv::Archive>::Archived: rkyv::Deserialize<
            S::ResponseKinds,
            rkyv::rancor::Strategy<rkyv::de::Pool, rkyv::rancor::Error>,
        >,
    <S::ResponseKinds as rkyv::Archive>::Archived: std::marker::Send,
{
    /// Create a default initial tab state
    fn default() -> Self {
        // create a default Tab state
        let mut first = Tab::new(NEW_QUERY);
        first.name.wear(Some(pick(&[])));
        TabState {
            tabs: vec![first],
            active: 0,
            viewport_height: 0,
            viewport_width: 0,
            elsewhere: Vec::new(),
            paired: None,
            emoji: true,
            phantom: PhantomData,
        }
    }
}

impl<S: QuerySupport + Sync + Send> TabState<S>
where
    S::TableNames: Send,
    for<'a> <<S as QuerySupport>::ResponseKinds as rkyv::Archive>::Archived:
        rkyv::bytecheck::CheckBytes<
                rkyv::rancor::Strategy<
                    rkyv::validation::Validator<
                        rkyv::validation::archive::ArchiveValidator<'a>,
                        rkyv::validation::shared::SharedValidator,
                    >,
                    rkyv::rancor::Error,
                >,
            >,
    <S::ResponseKinds as rkyv::Archive>::Archived: rkyv::Deserialize<
            S::ResponseKinds,
            rkyv::rancor::Strategy<rkyv::de::Pool, rkyv::rancor::Error>,
        >,
    <S::ResponseKinds as rkyv::Archive>::Archived: std::marker::Send,
{
    /// Get the currently selected tab
    pub fn get_active(&self) -> Option<&Tab<S>> {
        self.tabs.get(self.active)
    }

    /// Get the currently selected tab
    pub fn get_active_mut(&mut self) -> Option<&mut Tab<S>> {
        self.tabs.get_mut(self.active)
    }

    /// Change our active tab
    ///
    /// # Arguments
    ///
    /// * `new` - The index of the new tab to set as active
    pub fn set_active(&mut self, new: usize) {
        // only change our tab if its valid tab
        if new < self.tabs.len() {
            self.active = new;
        }
    }

    /// Give no tab an emoji, those open and those to come
    #[must_use]
    pub fn without_emoji(mut self) -> Self {
        self.emoji = false;
        self.tabs.iter_mut().for_each(|tab| tab.name.wear(None));
        self
    }

    /// An emoji for one more tab, which no open one has while any is free, or none where tabs are given none
    fn next_emoji(&self) -> Option<char> {
        let used: Vec<char> = self.tabs.iter().filter_map(|tab| tab.name.emoji()).collect();
        self.emoji.then(|| pick(&used))
    }

    /// Put what was kept of a tab in the active one, running nothing
    ///
    /// # Arguments
    ///
    /// * `kept` - What was kept
    /// * `coming` - The emoji of the tabs still to be resumed, which are left for them
    pub fn resume(&mut self, kept: &KeptTab, coming: &[char]) {
        // the emoji of every other tab open here
        let others = self.tabs.iter().enumerate().filter(|(at, _)| *at != self.active);
        let mut used: Vec<char> = others.filter_map(|(_, tab)| tab.name.emoji()).collect();
        // one that a tab open here has already, or that somebody wrote in the file, is not taken from it
        let free = |emoji: &char| !used.contains(emoji) && (OCEAN.contains(emoji) || OTHERS.contains(emoji));
        let own = kept.emoji.filter(free);
        // where it can't have its own back it is given another, and not one that a later tab is to have
        used.extend(coming);
        let emoji = (self.emoji && kept.kind == TabKind::Query).then(|| own.unwrap_or_else(|| pick(&used)));
        let Some(tab) = self.get_active_mut() else { return };
        tab.resume(kept);
        if emoji.is_some() {
            tab.name.wear(emoji);
        }
    }

    /// Add a new tab and make it active
    pub fn add_tab(&mut self) {
        // add a new generic tab
        let mut tab = Tab::new(NEW_QUERY);
        tab.name.wear(self.next_emoji());
        self.tabs.push(tab);
        // set this new tab as active
        self.active = self.tabs.len() - 1;
    }

    /// Add a tab after the active one, which stays active
    ///
    /// # Arguments
    ///
    /// * `tab` - The tab
    pub(crate) fn add_beside(&mut self, mut tab: Tab<S>) {
        // it is a tab of its own, whatever it holds a copy of
        tab.name.wear(self.next_emoji());
        let at = (self.active + 1).min(self.tabs.len());
        self.tabs.insert(at, tab);
    }

    /// Open a cluster tab, which starts polling at once
    /// ([F50](../../../docs/src/features/cluster-operations.md))
    ///
    /// # Arguments
    ///
    /// * `shoal` - The client to poll through
    /// * `app_tx` - Where the frames go
    pub fn add_cluster_tab(&mut self, shoal: &Arc<Shoal<S>>, app_tx: &AsyncSender<AppEvent<S>>)
    where
        S: 'static,
        S::QueryKinds: Send,
        S::ResponseKinds: Send,
    {
        self.tabs.push(Tab::cluster(shoal, app_tx));
        self.active = self.tabs.len() - 1;
    }

    /// Go to the log tab, opening it if there is none
    ///
    /// # Arguments
    ///
    /// * `lines` - The lines it shows
    pub fn show_log(&mut self, lines: &LogLines) {
        // one is enough, since each would show the same lines
        if let Some(open) = self.tabs.iter().position(|tab| tab.kind == TabKind::Log) {
            self.active = open;
            return;
        }
        let mut tab = Tab::new("Log");
        tab.kind = TabKind::Log;
        tab.log = Some(LogView::new(lines.clone()));
        self.tabs.push(tab);
        self.active = self.tabs.len() - 1;
    }

    /// Go to the stats tab, opening it if there is none, and return its id if it was opened
    ///
    /// # Arguments
    ///
    /// * `view` - Makes what it shows
    pub fn show_stats(&mut self, view: impl FnOnce() -> StatsView) -> Option<Uuid> {
        // one is enough, since each would read the same figures again
        if let Some(open) = self.tabs.iter().position(|tab| tab.kind == TabKind::Stats) {
            self.active = open;
            return None;
        }
        let mut tab = Tab::new("Stats");
        tab.kind = TabKind::Stats;
        tab.stats = Some(view());
        let id = tab.id;
        self.tabs.push(tab);
        self.active = self.tabs.len() - 1;
        Some(id)
    }

    /// Go to the running tab, opening it if there is none, and return its id if it was opened
    ///
    /// # Arguments
    ///
    /// * `view` - Makes what it shows
    pub fn show_running(&mut self, view: impl FnOnce() -> RunningView) -> Option<Uuid> {
        // one is enough, since each would ask every member the same again
        if let Some(open) = self.tabs.iter().position(|tab| tab.kind == TabKind::Running) {
            self.active = open;
            return None;
        }
        let mut tab = Tab::new("Running");
        tab.kind = TabKind::Running;
        tab.operations = Some(view());
        let id = tab.id;
        self.tabs.push(tab);
        self.active = self.tabs.len() - 1;
        Some(id)
    }

    /// Close our currently active tab
    pub fn close_active_tab(&mut self) -> bool {
        // the last may be closed already, while an upload cleans up before the UI exits
        if self.tabs.is_empty() {
            return true;
        }
        // a cluster tab's poller stops with it, and so does a scan a query tab is showing
        if let Some(tab) = self.tabs.get_mut(self.active) {
            tab.cluster
                .alive
                .store(false, std::sync::atomic::Ordering::SeqCst);
            tab.scan.stop();
            tab.stop_watch();
        }
        // remove our current tab
        self.tabs.remove(self.active);
        // if we have no more tabs left then exit
        if self.tabs.is_empty() {
            // we have no more tabs so flag that we should exit
            return true;
        }
        // the tab after the closed one is at its index now, or the one before it if it was the last
        // (item 556)
        self.active = self.active.min(self.tabs.len() - 1);
        // we still have tabs so no need to exit
        false
    }

    /// Move to the next tab in the tab order that no other pane shows
    ///
    /// Wraps around from the last tab to the first.
    pub fn next(&mut self) {
        self.step(1);
    }

    /// Move to the previous tab in the tab order that no other pane shows
    ///
    /// Wraps around from the first tab to the last.
    pub fn prev(&mut self) {
        // one back is all but one on, around the end
        self.step(self.tabs.len().saturating_sub(1));
    }

    /// Move some tabs on, and as many again for as long as another pane shows the one that is come to
    ///
    /// # Arguments
    ///
    /// * `by` - How many tabs
    fn step(&mut self, by: usize) {
        let count = self.tabs.len();
        // with every other tab in a pane of its own this comes back to where it was
        let steps = (1..=count).map(|step| (self.active + step * by) % count);
        if let Some(next) = steps.into_iter().find(|at| !self.elsewhere.contains(&self.tabs[*at].id)) {
            self.active = next;
        }
    }

    /// Rebuild the completions on offer for the active tab's query
    ///
    /// This is what puts the menu up when the query box is focused rather than typed in.
    pub fn refresh_completions(&mut self) {
        // get our currently active tab
        if let Some(active_tab) = self.get_active_mut() {
            // show whatever could be typed at its cursor
            active_tab.refresh_completions(false);
        }
    }

    /// Do what an action does to the active tab, returning whether it does anything to it
    ///
    /// # Arguments
    ///
    /// * `action` - The action to do
    pub fn act(&mut self, action: Action) -> bool {
        if let Some(tab) = self.get_active_mut() {
            // a cell being edited takes what is done to text before the query box does
            if tab.edit_text(action) {
                return true;
            }
            // and so does the path of an export
            if tab.export_prompt.as_mut().is_some_and(|prompt| prompt.edit(action)) {
                return true;
            }
            // whatever was said under the rows was of what was done before this
            if let Some(grid) = &mut tab.grid {
                grid.note = None;
            }
            // and so was sending the cursor to the end
            tab.scan.following = false;
        }
        match action {
            // drop the last edit staged
            Action::UndoEdit => {
                if let Some(tab) = self.get_active_mut() {
                    tab.undo_edit();
                }
            }
            // move over the cells of an answer's rows
            Action::MoveDown => self.move_cursor(1, 0),
            Action::MoveUp => self.move_cursor(-1, 0),
            Action::MoveLeft => self.move_cursor(0, -1),
            Action::MoveRight => self.move_cursor(0, 1),
            Action::PageDown | Action::PageUp => self.jump(|grid| grid.page(action == Action::PageDown)),
            // show the row under the cursor whole beside the cells, every row so, its column's values counted, or where it is held
            Action::ToggleDetail | Action::ToggleExpanded | Action::ToggleHistogram | Action::ToggleRoute => {
                let rows_as = match action {
                    Action::ToggleDetail => RowsAs::Detail,
                    Action::ToggleExpanded => RowsAs::Expanded,
                    Action::ToggleRoute => RowsAs::Route,
                    _ => RowsAs::Histogram,
                };
                if let Some(tab) = self.get_active_mut() {
                    tab.toggle_rows_as(rows_as);
                }
            }
            Action::DetailDown | Action::DetailUp => self.jump(|grid| grid.scroll_half(action == Action::DetailDown)),
            // go to the nearest row that differs from the result compared with
            Action::NextDifference | Action::PreviousDifference => {
                self.jump(|grid| grid.go_to_difference(action == Action::NextDifference));
            }
            // drop the selection, and with none to drop go back to the cells
            Action::ClearSelection => {
                if let Some(tab) = self.get_active_mut()
                    && tab.grid.as_mut().is_some_and(|grid| !grid.clear_selection())
                    && tab.rows_as != RowsAs::Grid
                {
                    tab.toggle_rows_as(tab.rows_as);
                }
            }
            Action::GoToStart => self.jump(|grid| {
                grid.go_to_start();
                false
            }),
            Action::GoToEnd => {
                self.jump(|grid| {
                    grid.go_to_end();
                    true
                });
                // the last row there is now is not the last once the page this asked for is in
                if let Some(tab) = self.get_active_mut() {
                    tab.scan.following = tab.scan.running();
                }
            }
            // put the rows in the order of the cursor's column
            Action::SortColumn => self.jump(|grid| {
                grid.sort_by(grid.cursor().1);
                false
            }),
            // scroll whatever is shown
            Action::ScrollDown => self.scroll(1, 0),
            Action::ScrollUp => self.scroll(-1, 0),
            Action::ScrollLeft => self.scroll(0, -1),
            Action::ScrollRight => self.scroll(0, 1),
            // read on where a listing waits to be asked
            Action::ReadMore => {
                if let Some(tab) = self.get_active_mut() {
                    tab.read_more();
                }
            }
            // empty the query box
            Action::ClearQuery => self.clear_query(),
            // forget the write or the operation being previewed
            Action::ForgetPreview => {
                if let Some(tab) = self.get_active_mut() {
                    tab.preview = None;
                    tab.script_preview = None;
                    tab.rows_preview = None;
                    if let Some(browser) = &mut tab.browser {
                        browser.upload_preview = None;
                        browser.delete_preview = None;
                    }
                    if tab.cluster.pending.take().is_some() {
                        tab.redraw_cluster();
                    }
                }
            }
            // anything else is of the query, or of the selection if the tab has cells to select
            _ => {
                return self.get_active_mut().is_some_and(|tab| {
                    tab.edit(action)
                        || tab.grid.as_mut().is_some_and(|grid| grid.select(action))
                        || tab.browser.as_mut().is_some_and(|browser| browser.act(action))
                });
            }
        }
        true
    }

    /// Move the cursor over the active tab's grid
    ///
    /// # Arguments
    ///
    /// * `down` - The rows to move down by, or up if negative
    /// * `right` - The columns to move right by, or left if negative
    fn move_cursor(&mut self, down: i64, right: isize) {
        // a bucket's tree has whole entries and no cells, so it is only moved down and up
        if let Some(browser) = self.get_active_mut().and_then(|tab| tab.browser.as_mut()) {
            browser.move_cursor(isize::try_from(down).unwrap_or(isize::MAX));
            return;
        }
        // text has no cells to move over, and a scan's next page is asked for as the cursor nears the last row there is
        self.jump(|grid| grid.move_cursor(down, right));
    }

    /// Move the cursor over the active tab's grid some way of its own, asking its scan for the next page if that
    /// says it came near the end
    ///
    /// # Arguments
    ///
    /// * `go` - What moves it
    fn jump(&mut self, go: impl FnOnce(&mut Grid) -> bool) {
        let Some(tab) = self.get_active_mut() else { return };
        if tab.grid.as_mut().is_some_and(go) {
            tab.scan.more();
            let id = tab.id;
            self.read_on_beside(id);
        }
    }

    /// Ask the scan whose rows are scrolled along with a tab's for its next page, if there is one
    ///
    /// It is asked by the move that asked the tab's own, and by no page.
    ///
    /// # Arguments
    ///
    /// * `id` - The tab that was moved in
    fn read_on_beside(&mut self, id: Uuid) {
        let Some(pair) = self.paired.filter(|pair| pair.contains(&id)) else { return };
        if let Some(tab) = self.tabs.iter_mut().find(|tab| tab.id != id && pair.contains(&tab.id)) {
            tab.scan.more();
        }
    }

    /// Scroll what the active tab shows, held to its bounds
    ///
    /// # Arguments
    ///
    /// * `dy` - The lines or rows to scroll down by, or up if negative
    /// * `dx` - The columns of the screen to scroll text right by, a grid moving one of its own columns
    pub fn scroll(&mut self, dy: i16, dx: i16) {
        self.scroll_tab(self.active, (self.viewport_width, self.viewport_height), dy, dx);
    }

    /// Scroll what a tab shows, held to its bounds
    ///
    /// # Arguments
    ///
    /// * `at` - The tab's place among the tabs
    /// * `room` - The columns and the rows of the screen its pane has inside its border
    /// * `dy` - The lines or rows to scroll down by, or up if negative
    /// * `dx` - The columns of the screen to scroll text right by, a grid moving one of its own columns
    pub(crate) fn scroll_tab(&mut self, at: usize, room: (u16, u16), dy: i16, dx: i16) {
        let (vw, vh) = room;
        let Some(tab) = self.tabs.get_mut(at) else {
            return;
        };
        // a preview is over the rows, and scrolls in their place, stopping at its last line as it is drawn
        if tab.rows_preview.is_some() || tab.script_preview.is_some() {
            tab.preview_scroll = tab.preview_scroll.saturating_add_signed(isize::from(dy));
            return;
        }
        // and so are the files about to be uploaded
        if let Some(preview) = tab.browser.as_mut().and_then(|browser| browser.upload_preview.as_mut()) {
            preview.scroll(isize::from(dy));
            return;
        }
        // or deleted
        if let Some(preview) = tab.browser.as_mut().and_then(|browser| browser.delete_preview.as_mut()) {
            preview.scroll(isize::from(dy));
            return;
        }
        // and so is a row being filled in, whose fields are moved over
        if let Some(form) = &mut tab.form {
            form.step(isize::from(dy.signum()));
            return;
        }
        // the figures' help page scrolls, and their charts are moved over
        if let Some(stats) = &mut tab.stats {
            stats.scroll(dy);
            return;
        }
        // and the cursor over what is running
        if let Some(operations) = &mut tab.operations {
            operations.scroll(isize::from(dy));
            return;
        }
        // a log's window moves over its lines, and right as far as the widest of those it shows
        if let Some(log) = &mut tab.log {
            log.scroll(dy, vh);
            let max_x = log.width(vh).saturating_sub(vw);
            tab.scroll_x = tab.scroll_x.saturating_add_signed(dx).min(max_x);
            return;
        }
        // a grid moves its window over its rows
        if let Some(grid) = &mut tab.grid {
            // a cursor sent to the end was carried off it by this
            tab.scan.following = false;
            // a scan's next page is asked for as the window nears the end of what there is
            if grid.scroll(i64::from(dy), isize::from(dx.signum())) {
                tab.scan.more();
                let id = tab.id;
                self.read_on_beside(id);
            }
            return;
        }
        // and a bucket's tree moves its own over its entries
        if let Some(browser) = &mut tab.browser {
            browser.scroll(isize::from(dy));
            return;
        }
        // count the text's lines however many: a count cut to 16 bits wrapped past 65,535 and sent the
        // view back up (item 480)
        let line_count = tab.content.lines().count();
        let max_line_width = tab.content.lines().map(UnicodeWidthStr::width).max().unwrap_or(0);
        // max scroll is content size minus viewport, floored at 0; a line wider than 16 bits counts as as
        // wide as they go
        let max_y = line_count.saturating_sub(usize::from(vh));
        let max_x = u16::try_from(max_line_width).unwrap_or(u16::MAX).saturating_sub(vw);
        // apply delta and clamp
        tab.scroll_y = tab.scroll_y.saturating_add_signed(isize::from(dy)).min(max_y);
        tab.scroll_x = tab.scroll_x.saturating_add_signed(dx).min(max_x);
    }

    /// Move the active tab's latency level on: each kind's default, then critical, standard and bulk (F173)
    pub fn cycle_latency(&mut self) {
        // the active tab's level, past the last back to each kind's default
        if let Some(active_tab) = self.get_active_mut() {
            active_tab.latency = match active_tab.latency {
                None => Some(LatencyLevel::Critical),
                Some(LatencyLevel::Critical) => Some(LatencyLevel::Standard),
                Some(LatencyLevel::Standard) => Some(LatencyLevel::Bulk),
                Some(LatencyLevel::Bulk) => None,
            };
        }
    }

    /// Clear the query on our active tab
    pub fn clear_query(&mut self) {
        // get our currently active tab
        if let Some(active_tab) = self.get_active_mut() {
            // it can be undone
            if !active_tab.query.is_empty() {
                active_tab.undo.record(&active_tab.query, active_tab.query_cursor);
            }
            // clear our query string
            active_tab.query.clear();
            // reset our cursor to 0
            active_tab.query_cursor = 0;
            // there is nothing left to complete
            active_tab.completion.clear();
            // and nothing left for an error to be about
            active_tab.clear_error();
        }
    }
}
