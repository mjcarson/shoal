//! The tab bar component for shoalctl
//!
//! This module provides a clickable tab bar that allows users to switch
//! between different views in the application.

use crossterm::event::{KeyCode, KeyEvent, KeyModifiers};
use kanal::AsyncSender;
use ratatui::{
    Frame,
    layout::Rect,
    style::{Color, Modifier, Style},
    text::{Line, Span},
    widgets::{Block, Borders, Paragraph},
};
use shoal::shared::levels::LatencyLevel;
use shoal::shared::queries::parser;
use shoal::{client::Shoal, traits::QuerySupport};
use std::collections::VecDeque;
use std::marker::PhantomData;
use std::sync::Arc;
use unicode_width::UnicodeWidthStr;
use uuid::Uuid;

use crate::AppEvent;
use shoaladm::cluster::{ClusterAction, ClusterModel, Follow};

mod completion;
mod content;
mod error;
mod query_bar;
mod table;

pub use completion::{CompletionMenu, CompletionState};
pub use table::format_ascii_table;
pub use content::TabContent;
pub use error::{ErrorBar, QueryError};
pub use query_bar::{QueryLayout, QueryRow, TabQueryBar, layout_query};

/// What a tab is for
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TabKind {
    /// Queries against the schema, which is what every tab was before F50
    Query,
    /// The cluster's state and the operations run on it
    /// ([F50](../../../docs/src/features/cluster-operations.md))
    Cluster,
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
    /// The lines the follow-up last rendered, drawn under the model
    pub outcome: Vec<String>,
    /// Whether the poller should keep going; cleared when the tab closes
    pub alive: Arc<std::sync::atomic::AtomicBool>,
}

/// A scan a query tab is showing, a page at a time
/// ([F146](../../../docs/src/features/shql-scan.md))
///
/// The scan runs on a task of its own, which asks for one page, sends it to the app, and then
/// waits until the view has asked for another. The tab says it wants one by raising `wanted`,
/// and stops the scan by clearing `alive`: the task drops its scan, which cancels the pages it
/// has in flight.
///
/// **It keeps its latest [`SCAN_VIEW_ROWS`] rows, and draws each once**
/// ([O177](../../../docs/src/appendix/optimizations.md#o177-small-copies-a-chunk-and-a-row-in-a-scans-answer-and-shoalctl-formats-every-row-again-at-each-page)).
/// A page's rows are drawn as they come, at columns as wide as every row so far needs; a page that widens a
/// column draws the rows kept again, at most the cap, and the earliest rows are let go past it. So a page
/// costs the view its own rows and a bounded copy, however long the scan is scrolled.
#[derive(Debug, Clone, Default)]
pub struct ScanView {
    /// Whether the scan's task should keep going; cleared when the tab closes or runs another
    /// query. It is also what tells one scan's pages from the scan before it
    pub alive: Arc<std::sync::atomic::AtomicBool>,
    /// How many pages the view has asked for
    pub wanted: Arc<std::sync::atomic::AtomicU64>,
    /// The name of each column: a table's fields, or an aggregate's headings as its statement spelled them
    pub headers: Vec<String>,
    /// The rows it keeps, the latest [`SCAN_VIEW_ROWS`] handed out, as they were handed out
    pub rows: VecDeque<Vec<String>>,
    /// Each kept row drawn, its line and the separator under it, at `widths`
    drawn: VecDeque<String>,
    /// Each column's width, the row number's first: what every row handed out so far needs, only ever grown
    widths: Vec<usize>,
    /// The rows handed out before the first it keeps, let go
    pub dropped: u64,
    /// How many times it has drawn a row: a page's own rows, and every row kept again when a page widens a column
    pub formatted: u64,
    /// Whether the scan has ended
    pub done: bool,
}

/// The most rows a scan's view keeps, its earliest let go as later pages come
/// ([O177](../../../docs/src/appendix/optimizations.md#o177-small-copies-a-chunk-and-a-row-in-a-scans-answer-and-shoalctl-formats-every-row-again-at-each-page)):
/// about 20,000 lines, a row and the separator under it, as decided with the user (2026-12-03)
pub const SCAN_VIEW_ROWS: usize = 10_000;

impl ScanView {
    /// A view of a scan just started, of columns of these names and no rows yet
    ///
    /// # Arguments
    ///
    /// * `headers` - The name of each column
    #[must_use]
    pub fn started(headers: Vec<String>) -> Self {
        ScanView {
            alive: Arc::new(std::sync::atomic::AtomicBool::new(true)),
            headers,
            ..ScanView::default()
        }
    }

    /// Take a page of the scan's rows under those before it: each drawn once, every row kept drawn again only
    /// if the page widens a column, and the earliest let go past [`SCAN_VIEW_ROWS`]
    ///
    /// Returns the lines the view lost above the rows it still shows, which a tab moves its scroll back by so
    /// the rows on its screen stay where they are.
    ///
    /// # Arguments
    ///
    /// * `page` - The page's rows, a value a column
    pub fn push_page(&mut self, page: Vec<Vec<String>>) -> usize {
        // the widths every row so far and this page need, the row number's by the scan's count
        let total = self.dropped + (self.rows.len() + page.len()) as u64;
        let headers: Vec<&str> = self.headers.iter().map(String::as_str).collect();
        let mut widths = if self.widths.is_empty() { table::widths_of(&headers, &[]) } else { self.widths.clone() };
        widths[0] = widths[0].max(table::digits(total));
        for row in &page {
            for (at, value) in row.iter().enumerate() {
                if let Some(width) = widths.get_mut(at + 1) {
                    *width = (*width).max(value.len());
                }
            }
        }
        // a page that widens a column draws every row kept again, at most the cap of them
        if widths != self.widths {
            self.widths = widths;
            let separator = table::separator(&self.widths);
            let first = self.dropped;
            self.drawn = self
                .rows
                .iter()
                .enumerate()
                .map(|(at, row)| table::row_lines(first + at as u64 + 1, row, &self.widths, &separator))
                .collect();
            self.formatted += self.rows.len() as u64;
        }
        // each of its own rows drawn once, numbered from the scan's first
        let separator = table::separator(&self.widths);
        let mut number = self.dropped + self.rows.len() as u64;
        for row in page {
            number += 1;
            self.drawn.push_back(table::row_lines(number, &row, &self.widths, &separator));
            self.formatted += 1;
            self.rows.push_back(row);
        }
        // the earliest let go past the cap, two lines each above the rows still shown
        let noted = self.dropped > 0;
        let mut lost = 0;
        while self.rows.len() > SCAN_VIEW_ROWS {
            self.rows.pop_front();
            self.drawn.pop_front();
            self.dropped += 1;
            lost += 2;
        }
        // less the line saying so, which is above them the first time any are let go
        if !noted && self.dropped > 0 {
            lost -= 1;
        }
        lost
    }

    /// What a tab showing the scan draws: its head, a line saying how many earlier rows it let go, the rows it
    /// keeps, and how many it has handed out and whether more would come
    ///
    /// Nothing is drawn here but its head and its last line; the rows were drawn as they came.
    pub fn content(&self) -> String {
        // the head at the widths its rows were drawn at, or at its headers' alone before any came
        let headers: Vec<&str> = self.headers.iter().map(String::as_str).collect();
        let widths = if self.widths.is_empty() { table::widths_of(&headers, &[]) } else { self.widths.clone() };
        let separator = table::separator(&widths);
        let drawn: usize = self.drawn.iter().map(String::len).sum();
        let mut content = String::with_capacity(drawn + 4 * separator.len() + 128);
        content.push_str(&table::head(&headers, &widths, &separator));
        // the rows let go, said above those kept
        if self.dropped > 0 {
            content.push_str(&format!("-- the first {} rows are no longer kept --\n", self.dropped));
        }
        for row in &self.drawn {
            content.push_str(row);
        }
        // and every row it handed out, kept or not
        let total = self.dropped + self.rows.len() as u64;
        if self.done {
            content.push_str(&format!("-- {total} rows, the scan has ended --"));
        } else {
            content.push_str(&format!("-- {total} rows so far, scroll down for the next page --"));
        }
        content
    }

    /// Stop the scan, if one is running
    pub fn stop(&self) {
        self.alive.store(false, std::sync::atomic::Ordering::SeqCst);
    }

    /// Ask the scan for another page
    pub fn more(&self) {
        self.wanted.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
    }

    /// Whether a scan is running and has more to hand out
    pub fn running(&self) -> bool {
        !self.done && self.alive.load(std::sync::atomic::Ordering::SeqCst)
    }
}

/// A scan about to start, asked at a latency level if one was named (F173)
///
/// # Arguments
///
/// * `builder` - The scan
/// * `latency` - The level, if any
fn leveled<S: QuerySupport, T>(
    builder: shoal::client::scans::ScanBuilder<'_, S, T>,
    latency: Option<LatencyLevel>,
) -> shoal::client::scans::ScanBuilder<'_, S, T> {
    // a level named, or the builder as it was
    match latency {
        Some(level) => builder.latency(level),
        None => builder,
    }
}

/// How long a scan's task waits between looks at whether its view wants another page
const SCAN_VIEW_POLL: std::time::Duration = std::time::Duration::from_millis(50);

/// Run a tab's scan: a page, then another each time the view asks, until it ends or is stopped
///
/// # Arguments
///
/// * `shoal` - The client to scan through
/// * `tab_id` - The tab the pages are shown in
/// * `scan` - The scan, as SHQL parsed it
/// * `view` - The tab's view of it: whether it is still wanted, and how many pages are
/// * `app_tx` - Where the pages go
/// * `latency` - The latency level its pages ask for, if any (F173)
async fn run_scan<S>(
    shoal: Arc<Shoal<S>>,
    tab_id: Uuid,
    scan: shoal::shared::queries::ShqlScan,
    view: ScanView,
    app_tx: AsyncSender<AppEvent<S>>,
    latency: Option<LatencyLevel>,
) where
    S: QuerySupport + Send + Sync + 'static,
{
    // one page of the scan sent to the app
    let send = |rows: Result<Vec<Vec<String>>, String>, done: bool| {
        let (app_tx, alive) = (app_tx.clone(), view.alive.clone());
        async move {
            app_tx
                .send(AppEvent::ScanPage {
                    tab_id,
                    alive,
                    rows,
                    done,
                })
                .await
                .is_ok()
        }
    };
    // an aggregate is folded whole and drawn as one row of its total (F156)
    if let Some(aggregate) = scan.aggregate.clone() {
        let total = match leveled(shoal.aggregate_shql(scan), latency).start().await {
            Ok(mut running) => running.total().await,
            Err(error) => Err(error),
        };
        match total {
            Ok(total) => send(Ok(vec![aggregate.row(&total)]), true).await,
            Err(error) => send(Err(format!("{error:?}")), true).await,
        };
        return;
    }
    let running = match leveled(shoal.scan_shql(scan), latency).start().await {
        Ok(running) => running,
        Err(error) => {
            send(Err(format!("{error:?}")), true).await;
            return;
        }
    };
    show_pages(running, &view, send).await;
}

/// Run a tab's listing of a bucket: a page of its objects, then another each time the view asks,
/// until it ends or is stopped ([F160](../../../docs/src/features/shql-list.md))
///
/// # Arguments
///
/// * `shoal` - The client to list through
/// * `tab_id` - The tab the pages are shown in
/// * `list` - The listing, as SHQL parsed it
/// * `view` - The tab's view of it: whether it is still wanted, and how many pages are
/// * `app_tx` - Where the pages go
/// * `latency` - The latency level its pages ask for, if any (F173)
async fn run_list<S>(
    shoal: Arc<Shoal<S>>,
    tab_id: Uuid,
    list: shoal::shared::queries::ShqlList,
    view: ScanView,
    app_tx: AsyncSender<AppEvent<S>>,
    latency: Option<LatencyLevel>,
) where
    S: QuerySupport + Send + Sync + 'static,
{
    // one page of the listing sent to the app, as a scan's is
    let send = |rows: Result<Vec<Vec<String>>, String>, done: bool| {
        let (app_tx, alive) = (app_tx.clone(), view.alive.clone());
        async move {
            app_tx
                .send(AppEvent::ScanPage {
                    tab_id,
                    alive,
                    rows,
                    done,
                })
                .await
                .is_ok()
        }
    };
    let running = match leveled(shoal.list_shql(list), latency).start().await {
        Ok(running) => running,
        Err(error) => {
            send(Err(format!("{error:?}")), true).await;
            return;
        }
    };
    show_pages(running, &view, send).await;
}

/// The entries or rows a page of an ordered SCAN shows at once (F169)
const ORDERED_VIEW_PAGE: usize = 200;

/// Read an ordered SCAN a page at a time for a tab, as a scan's are (F169)
///
/// # Arguments
///
/// * `shoal` - The client
/// * `tab_id` - The tab
/// * `query` - The statement, bound again on this task
/// * `view` - The tab's view of it
/// * `app_tx` - Where its pages go
/// * `latency` - The latency level its pages ask for: the statement's own or the tab's, if any (F173)
async fn run_ordered<S>(
    shoal: Arc<Shoal<S>>,
    tab_id: Uuid,
    query: String,
    view: ScanView,
    app_tx: AsyncSender<AppEvent<S>>,
    latency: Option<LatencyLevel>,
) where
    S: QuerySupport + Send + Sync + 'static,
{
    // one page of the scan sent to the app, as a scan's is
    let send = |rows: Result<Vec<Vec<String>>, String>, done: bool| {
        let (app_tx, alive) = (app_tx.clone(), view.alive.clone());
        async move {
            app_tx
                .send(AppEvent::ScanPage {
                    tab_id,
                    alive,
                    rows,
                    done,
                })
                .await
                .is_ok()
        }
    };
    let started = match shoal.ordered_text(&query) {
        Ok((ordered, _)) => match latency {
            Some(level) => ordered.latency(level).start().await,
            None => ordered.start().await,
        },
        Err(error) => Err(error),
    };
    let mut running = match started {
        Ok(running) => running,
        Err(error) => {
            send(Err(format!("{error:?}")), true).await;
            return;
        }
    };
    // a page, then another each time the view asks, until it ends or is stopped
    let mut served = 0u64;
    loop {
        match running.next_page(ORDERED_VIEW_PAGE).await {
            None => {
                send(Ok(Vec::new()), true).await;
                return;
            }
            Some(Err(error)) => {
                send(Err(format!("{error:?}")), true).await;
                return;
            }
            Some(Ok(rows)) => {
                if !send(Ok(rows), false).await {
                    return;
                }
                served += 1;
            }
        }
        loop {
            if !view.alive.load(std::sync::atomic::Ordering::SeqCst) {
                return;
            }
            if view.wanted.load(std::sync::atomic::Ordering::SeqCst) >= served {
                break;
            }
            tokio::time::sleep(SCAN_VIEW_POLL).await;
        }
    }
}

/// Show a running scan's or listing's pages: one, then another each time the view asks, until it ends
/// or is stopped; a stopped one is dropped here, which cancels the pages it has in flight
///
/// # Arguments
///
/// * `running` - The scan, started
/// * `view` - The tab's view of it
/// * `send` - What sends a page to the app, false once nobody takes them
async fn show_pages<S, F, Fut>(
    mut running: shoal::client::scans::Scan<'_, S, Vec<String>>,
    view: &ScanView,
    send: F,
) where
    S: QuerySupport + Send + Sync + 'static,
    F: Fn(Result<Vec<Vec<String>>, String>, bool) -> Fut,
    Fut: std::future::Future<Output = bool>,
{
    // the first page is asked for by the query itself
    let mut served = 0u64;
    loop {
        match running.next_page().await {
            None => {
                send(Ok(Vec::new()), true).await;
                return;
            }
            Some(Err(error)) => {
                send(Err(format!("{error:?}")), true).await;
                return;
            }
            Some(Ok(rows)) => {
                // a page of no rows is not worth a scroll: the next is asked for at once
                let empty = rows.is_empty();
                if !empty {
                    if !send(Ok(rows), false).await {
                        return;
                    }
                    served += 1;
                }
            }
        }
        // wait until the view asks for more; a stopped scan is dropped here, which cancels the
        // pages it has in flight
        loop {
            if !view.alive.load(std::sync::atomic::Ordering::SeqCst) {
                return;
            }
            if served == 0 || view.wanted.load(std::sync::atomic::Ordering::SeqCst) >= served {
                break;
            }
            tokio::time::sleep(SCAN_VIEW_POLL).await;
        }
    }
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
    /// The scan this tab shows, when its query was one
    pub scan: ScanView,
    /// The display label for this tab
    pub label: String,
    /// The content to display (query results or messages)
    pub content: String,
    /// The error to display under the query, which is cleared by any edit to it
    pub error: Option<QueryError>,
    /// This query string for this tab
    pub query: String,
    /// The cursor position within the query text
    pub query_cursor: usize,
    /// The latency level this tab's queries ask for, or each kind's default; a query's own `AT <level>` wins
    /// ([F173](../../../docs/src/features/latency-levels-on-the-wire.md))
    pub latency: Option<LatencyLevel>,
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
    /// Show a page of this tab's scan under the pages before it, the rows on its screen kept where they are as
    /// its view lets its earliest go, or the refusal that ended the scan under the rows it handed out
    /// ([O177](../../../docs/src/appendix/optimizations.md#o177-small-copies-a-chunk-and-a-row-in-a-scans-answer-and-shoalctl-formats-every-row-again-at-each-page))
    ///
    /// # Arguments
    ///
    /// * `rows` - The page's rows, or the refusal that ended the scan
    /// * `done` - Whether the scan has ended
    pub fn show_scan_page(&mut self, rows: Result<Vec<Vec<String>>, String>, done: bool) {
        self.scan.done = done;
        match rows {
            Ok(rows) => {
                // the lines let go were above those on the screen, so the screen moves back by them
                let lost = self.scan.push_page(rows);
                self.scroll_y = self.scroll_y.saturating_sub(lost);
                self.error = None;
            }
            // the rows handed out so far stay, under the refusal that ended the scan
            Err(error) => self.error = Some(QueryError::plain(format!("Error: {error}"))),
        }
        // its head and last line drawn again, around the rows drawn as they came
        self.content = self.scan.content();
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
    /// Create a new tab with a generated UUID and the given label
    ///
    /// # Arguments
    ///
    /// * `label` - The display label for this tab
    pub fn new<L: Into<String>>(label: L) -> Self {
        Self {
            id: Uuid::new_v4(),
            kind: TabKind::Query,
            cluster: ClusterState::default(),
            scan: ScanView::default(),
            label: label.into(),
            content: String::new(),
            error: None,
            query: String::new(),
            query_cursor: 0,
            latency: None,
            completion: CompletionState::default(),
            scroll_y: 0,
            scroll_x: 0,
            phantom: PhantomData,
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

    /// Forget the error shown under the query
    ///
    /// This is called by every edit to the query and by none of the cursor moves, because an
    /// error describes the query it was parsed from. Moving the cursor leaves that query alone,
    /// so the error is still true; changing a character of it means the error is about a query
    /// that no longer exists, and the span it carries no longer points at what it named.
    fn clear_error(&mut self) {
        self.error = None;
    }

    /// Insert a character at the current cursor position
    ///
    /// # Arguments
    ///
    /// * `c` - The character to insert
    pub fn insert_char(&mut self, c: char) {
        self.query.insert(self.query_cursor, c);
        self.query_cursor += c.len_utf8();
        // the query this error was about has just been edited
        self.clear_error();
    }

    /// Delete the character before the cursor (backspace)
    pub fn delete_char_before(&mut self) {
        // find the character behind the cursor, if there is one
        if let Some(start) = self.prev_boundary() {
            self.query.remove(start);
            self.query_cursor = start;
            // the query this error was about has just been edited
            self.clear_error();
        }
    }

    /// Delete the character at the cursor (delete)
    pub fn delete_char_at(&mut self) {
        // there is only a character to delete if the cursor isn't at the end
        if self.query_cursor < self.query.len() {
            self.query.remove(self.query_cursor);
            // the query this error was about has just been edited
            self.clear_error();
        }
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
        // ask the client what could be typed at our cursor
        let completions = parser::suggest::<S>(&self.query, self.query_cursor);
        // hand those to the menu, which decides whether they are worth showing
        self.completion.refresh(completions, forced);
    }

    /// Handle a key aimed at the completion menu
    ///
    /// These are the keys helix binds its own completion menu to. Enter is only taken when the
    /// menu is open, which leaves it free to submit the query the rest of the time.
    ///
    /// # Arguments
    ///
    /// * `key` - The key that was pressed
    ///
    /// # Returns
    ///
    /// Whether the menu consumed this key
    pub fn handle_completion_key(&mut self, key: KeyEvent) -> bool {
        // whether this key was pressed with control held down
        let control = key.modifiers.contains(KeyModifiers::CONTROL);
        match key.code {
            // ask for completions even when there is no word to trigger on
            KeyCode::Char(' ') if control => self.refresh_completions(true),
            // move down the menu
            KeyCode::Tab | KeyCode::Down => self.completion.move_down(),
            KeyCode::Char('n') if control => self.completion.move_down(),
            // move up the menu
            KeyCode::BackTab | KeyCode::Up => self.completion.move_up(),
            KeyCode::Char('p') if control => self.completion.move_up(),
            // close the menu
            KeyCode::Char('c') if control => self.completion.close(),
            // accept whatever is selected, but only while the menu is open
            KeyCode::Enter if self.completion.is_open() => self.accept_completion(),
            // this key isn't ours
            _ => return false,
        }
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
        self.query.replace_range(start..end, &text);
        self.query_cursor = start + text.len();
        // the query this error was about has just been edited
        self.clear_error();
        // the word we were completing is gone, so build the menu for whatever comes next
        self.refresh_completions(false);
    }

    /// Try to submit the current query
    pub async fn submit_query(
        &mut self,
        shoal: &Arc<Shoal<S>>,
        app_tx: &mut AsyncSender<AppEvent<S>>,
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
            self.submit_action(shoal, app_tx);
            return;
        }
        // whatever this tab was scanning, it is scanning no longer
        self.scan.stop();
        // the level a statement names before itself, `AT CRITICAL ..`, over the tab's own (F173)
        let (named, statement) = match parser::latency_prefix(&self.query) {
            Ok((named, statement)) => (named, statement.to_owned()),
            Err(e) => {
                self.error = Some(QueryError::parse(&e));
                return;
            }
        };
        let latency = named.or(self.latency);
        // a refusal of the statement after the level, pointed at where it is in the whole query
        let refused = |e: shoal::client::ShqlParseError, query: &str| parser::within(e, query, &statement);
        // a LIST is a statement of its own, a bucket's objects shown a page at a time as a scan's rows
        // are (F160)
        if parser::is_list(&statement) {
            let list = match shoal::shared::queries::ShqlList::parse::<S>(&statement) {
                Ok(list) => list,
                Err(e) => {
                    self.error = Some(QueryError::parse(&refused(e, &self.query)));
                    return;
                }
            };
            // a view of its own, so a page of the scan before it is told apart and dropped
            self.scan = ScanView::started(
                shoal::shared::queries::ShqlList::HEADERS.iter().map(ToString::to_string).collect(),
            );
            self.content = format!("listing {}...", list.bucket_name);
            self.error = None;
            self.scroll_y = 0;
            tokio::task::spawn(run_list::<S>(
                shoal.clone(),
                self.id,
                list,
                self.scan.clone(),
                app_tx.clone(),
                latency,
            ));
            return;
        }
        // an ordered SCAN of a declared order, its entries or rows shown a page at a time as a scan's (F169);
        // its text keeps its level, which the client's own parse splits off
        if parser::is_ordered_scan(&statement) {
            let (ordered, headers) = match shoal.ordered_text(&self.query) {
                Ok(ordered) => ordered,
                Err(shoal::Errors::ShqlParse(e)) => {
                    self.error = Some(QueryError::parse(&e));
                    return;
                }
                Err(e) => {
                    self.error = Some(QueryError::parse(&shoal::client::ShqlParseError::new(
                        format!("{e:?}"),
                        0,
                        self.query.len(),
                        &self.query,
                    )));
                    return;
                }
            };
            drop(ordered);
            self.scan = ScanView::started(headers.iter().map(ToString::to_string).collect());
            self.content = "reading in order...".to_owned();
            self.error = None;
            self.scroll_y = 0;
            tokio::task::spawn(run_ordered::<S>(
                shoal.clone(),
                self.id,
                self.query.clone(),
                self.scan.clone(),
                app_tx.clone(),
                latency,
            ));
            return;
        }
        // a SCAN is a statement of its own, shown a page at a time
        if parser::is_scan(&statement) {
            let scan = match S::parse_scan(&statement) {
                Ok(scan) => scan,
                Err(e) => {
                    self.error = Some(QueryError::parse(&refused(e, &self.query)));
                    return;
                }
            };
            // a view of its own, so a page of the scan before it is told apart and dropped
            // an aggregate's columns are its statement's, a scan's of rows its table's fields (F156)
            self.scan = ScanView::started(match &scan.aggregate {
                Some(aggregate) => aggregate.headings.clone(),
                None => scan.headers.iter().map(ToString::to_string).collect(),
            });
            self.content = format!("scanning {}...", scan.table_name);
            self.error = None;
            self.scroll_y = 0;
            tokio::task::spawn(run_scan::<S>(
                shoal.clone(),
                self.id,
                scan,
                self.scan.clone(),
                app_tx.clone(),
                latency,
            ));
            return;
        }
        // try to parse our query
        let query = match S::parse(&statement) {
            Ok(q) => q,
            Err(e) => {
                // show the parse error in the UI and leave the query for the user to fix, with
                // the span kept apart from the message so the query box can underline it
                self.error = Some(QueryError::parse(&refused(e, &self.query)));
                return;
            }
        };
        // Get the table name from the query
        let table_name = S::query_table_name(&query);
        // Get the current tab ID
        let tab = self.id;
        // clone our shoal client
        let shoal = shoal.clone();
        // clone our event sender channel
        let app_tx = app_tx.clone();
        // start a task to execute this query
        tokio::task::spawn(async move {
            query_bar::run::<S>(shoal, tab, table_name, query, app_tx, latency).await
        })
        .await
        .unwrap();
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
        tokio::task::spawn(async move {
            // the leader's client, once a poll has found it, for the figures only it holds
            let mut leader = None;
            while alive.load(std::sync::atomic::Ordering::SeqCst) {
                // a read needs no principal, so the leader is dialed as nobody
                let dial = |addr: String| async move {
                    Shoal::<S>::new(addr.as_str())
                        .await
                        .map(Arc::new)
                        .map_err(|error| format!("{error:?}"))
                };
                let model = shoaladm::cluster::poll_with_stats::<S, _, _>(&shoal, &mut leader, dial).await;
                if app_tx
                    .send(AppEvent::ClusterFrame { tab_id: id, model })
                    .await
                    .is_err()
                {
                    break;
                }
                tokio::time::sleep(std::time::Duration::from_secs(1)).await;
            }
        });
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
    fn submit_action(&mut self, shoal: &Arc<Shoal<S>>, app_tx: &mut AsyncSender<AppEvent<S>>)
    where
        S: 'static,
        S::QueryKinds: Send,
        S::ResponseKinds: Send,
    {
        let line = self.query.trim().to_string();
        if line == "help" {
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
        // the first Enter on a mutation previews it; the second, on the same line, sends it
        if action.is_mutation() && self.cluster.pending.as_ref() != Some(&action) {
            self.cluster.pending = Some(action);
            self.cluster.outcome.clear();
            self.redraw_cluster();
            return;
        }
        self.cluster.pending = None;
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
        tokio::task::spawn(async move {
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
        });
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
    pub fn render<S: QuerySupport + Send + Sync>(
        &mut self,
        frame: &mut Frame,
        area: Rect,
        tabs: &TabState<S>,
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
            // add padding around the label
            let label = format!(" {} ", tab.label);
            let label_len = label.width() as u16;
            // track this tab's position
            self.tab_positions.push((x, x + label_len, index));
            // style based on selection
            let style = if index == tabs.active {
                Style::default()
                    .fg(Color::Black)
                    .bg(Color::Blue)
                    .add_modifier(Modifier::BOLD)
            } else {
                Style::default().fg(Color::White).bg(Color::DarkGray)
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
            Style::default()
                .fg(Color::Black)
                .bg(Color::Green)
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
        TabState {
            tabs: vec![Tab::new("¯\\_(ツ)_/¯")],
            active: 0,
            viewport_height: 0,
            viewport_width: 0,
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

    /// Add a new tab and make it active
    pub fn add_tab(&mut self) {
        // add a new generic tab
        self.tabs.push(Tab::new("New Tab"));
        // set this new tab as active
        self.active = self.tabs.len() - 1;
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

    /// Close our currently active tab
    pub fn close_active_tab(&mut self) -> bool {
        // a cluster tab's poller stops with it, and so does a scan a query tab is showing
        if let Some(tab) = self.tabs.get(self.active) {
            tab.cluster
                .alive
                .store(false, std::sync::atomic::Ordering::SeqCst);
            tab.scan.stop();
        }
        // remove our current tab
        self.tabs.remove(self.active);
        // if we have no more tabs left then exit
        if self.tabs.is_empty() {
            // we have no more tabs so flag that we should exit
            return true;
        }
        // get the largest valid tab index
        let largest = self.tabs.len() - 1;
        // find the available tab to make active
        if self.active < largest {
            // set the tab after us as the new active tab
            self.active += 1
        } else {
            // set the tab before us as the new active tab
            self.active -= 1
        }
        // we still have tabs so no need to exit
        false
    }

    /// Move to the next tab in the tab order
    ///
    /// Wraps around from the last tab to the first.
    fn next(&mut self) {
        if self.tabs.is_empty() {
            return;
        }
        self.active = (self.active + 1) % self.tabs.len();
    }

    /// Move to the previous tab in the tab order
    ///
    /// Wraps around from the first tab to the last.
    fn prev(&mut self) {
        if self.tabs.is_empty() {
            return;
        }
        self.active = if self.active == 0 {
            self.tabs.len() - 1
        } else {
            self.active - 1
        };
    }

    /// Handle key input when the query box is focused
    ///
    /// The completion menu takes the keys helix binds it to — tab, the arrows, and control n
    /// and p move through it, and enter accepts whatever is selected. Enter only submits the
    /// query when the menu is closed.
    ///
    /// # Arguments
    ///
    /// * `key` - The key that was pressed
    /// * `shoal` - A client to shoal to submit queries with
    /// * `app_tx` - The channel to send query results back over
    pub async fn handle_query_input(
        &mut self,
        key: KeyEvent,
        shoal: &Arc<Shoal<S>>,
        app_tx: &mut AsyncSender<AppEvent<S>>,
    ) where
        S: 'static,
        S::QueryKinds: Send,
        S::ResponseKinds: Send,
    {
        // get the currently active tab
        let Some(active_tab) = self.get_active_mut() else {
            return;
        };
        // let the completion menu take the keys it is bound to first
        if active_tab.handle_completion_key(key) {
            return;
        }
        match key.code {
            // type characters, which always gives the menu another chance to open
            KeyCode::Char(c) => {
                active_tab.insert_char(c);
                active_tab.completion.undismiss();
                active_tab.refresh_completions(false);
            }
            // delete character before cursor
            KeyCode::Backspace => {
                active_tab.delete_char_before();
                active_tab.refresh_completions(false);
            }
            // delete character at cursor
            KeyCode::Delete => {
                active_tab.delete_char_at();
                active_tab.refresh_completions(false);
            }
            // move cursor left
            KeyCode::Left => {
                active_tab.move_cursor_left();
                active_tab.refresh_completions(false);
            }
            // move cursor right
            KeyCode::Right => {
                active_tab.move_cursor_right();
                active_tab.refresh_completions(false);
            }
            // move cursor to start
            KeyCode::Home => {
                active_tab.query_cursor = 0;
                active_tab.refresh_completions(false);
            }
            // move cursor to end
            KeyCode::End => {
                active_tab.query_cursor = active_tab.query.len();
                active_tab.refresh_completions(false);
            }
            // submit this query, since an open menu would have taken this key already
            KeyCode::Enter => active_tab.submit_query(shoal, app_tx).await,
            _ => {}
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

    /// Scroll the active tab's content, clamped to content bounds
    pub fn scroll(&mut self, dy: i16, dx: i16) {
        let vh = self.viewport_height;
        let vw = self.viewport_width;
        if let Some(tab) = self.get_active_mut() {
            if tab.content.is_empty() {
                return;
            }
            // compute content dimensions, its lines however many: a count cut to 16 bits wrapped past
            // 65,535 and sent the view back up (item 480)
            let line_count = tab.content.lines().count();
            let max_line_width = tab.content.lines().map(UnicodeWidthStr::width).max().unwrap_or(0);
            // max scroll is content size minus viewport, floored at 0; a line wider than 16 bits counts as as
            // wide as they go
            let max_y = line_count.saturating_sub(usize::from(vh));
            let max_x = u16::try_from(max_line_width).unwrap_or(u16::MAX).saturating_sub(vw);
            // apply delta and clamp
            tab.scroll_y = tab.scroll_y.saturating_add_signed(isize::from(dy)).min(max_y);
            tab.scroll_x = tab.scroll_x.saturating_add_signed(dx).min(max_x);
            // a scan's next page is asked for as the view reaches the end of what it has
            if dy > 0 && tab.scroll_y >= max_y && tab.scan.running() {
                tab.scan.more();
            }
        }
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
