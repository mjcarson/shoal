//! The tab content component for shoalctl
//!
//! This module provides the content area that displays information
//! based on the currently selected tab.

use ratatui::{
    Frame,
    layout::{Constraint, Layout, Rect},
    text::Line,
    widgets::{Block, Borders, Paragraph, Wrap},
};
use shoal::shared::queries::parser::{ParsedInsert, ParsedWrite};
use shoal::traits::QuerySupport;
use unicode_width::{UnicodeWidthChar, UnicodeWidthStr};

use super::{ExportPrompt, Sourced, Tab, count, grouped};
use crate::guard::WriteKind;
use crate::imports::Checked;
use crate::theme::{Role, Theme};

/// Fold a line to a width, after a space where there is one to fold after
///
/// # Arguments
///
/// * `line` - The line
/// * `width` - The width, of one column at least
fn fold(line: &str, width: usize) -> Vec<Line<'static>> {
    let mut folded = Vec::new();
    let mut row = String::new();
    for next in line.chars() {
        // a line that is full goes on after its last word, or mid-word where that word is all there is
        if row.width() + next.width().unwrap_or(0) > width && !row.is_empty() {
            let rest = match row.rfind(' ') {
                Some(space) if next != ' ' => row.split_off(space + 1),
                _ => String::new(),
            };
            folded.push(Line::from(std::mem::replace(&mut row, rest)));
        }
        row.push(next);
    }
    folded.push(Line::from(row));
    folded
}

/// Say what becomes of a row an insert finds already there
///
/// # Arguments
///
/// * `insert` - The insert
fn when_taken(insert: &ParsedInsert) -> String {
    let table = &insert.table.name;
    match insert.if_absent {
        true => format!("refused if a row of {table} already has this key"),
        false => format!("a row of {table} with the same key is replaced, unless IF NOT EXISTS ends the statement"),
    }
}

/// Say what becomes of a row that has changed since it was shown and is about to be deleted
///
/// # Arguments
///
/// * `writes` - The deletes, each of one row of the same table
fn when_changed<S: QuerySupport>(writes: &[ParsedWrite]) -> String {
    let deletes = || {
        writes.iter().filter_map(|write| match write {
            ParsedWrite::Delete(delete) => Some(delete),
            ParsedWrite::Insert(_) | ParsedWrite::Update(_) => None,
        })
    };
    let columns = deletes().next().and_then(|delete| S::table_columns(&delete.table.name)).unwrap_or_default();
    // each field that some delete neither names its row by nor is held to
    let unheld: Vec<&str> = columns
        .iter()
        .map(|info| info.name)
        .filter(|name| deletes().any(|delete| delete.key.iter().chain(&delete.condition).all(|field| field.name != *name)))
        .collect();
    // whether any is held to something
    let held = deletes().any(|delete| !delete.condition.is_empty());
    match (unheld.is_empty(), held) {
        (true, true) => "refused if any field of its row has changed since it was shown".to_owned(),
        (true, false) => "a row of this table is its key alone, so there is nothing else to hold its delete to".to_owned(),
        (false, true) => format!(
            "a change to {} since is lost, as it is not shown or could not be read, or is a NaN, which equals nothing; refused \
             if a field its IF names has changed",
            unheld.join(" and ")
        ),
        (false, false) => {
            format!(
                "a change to {} since is lost, as it is not shown or could not be read, or is a NaN, which equals nothing",
                unheld.join(" and ")
            )
        }
    }
}

/// The content area component
///
/// Displays content based on the currently selected tab.
#[derive(Debug, Clone)]
pub struct TabContent {
    /// What the pane's border is drawn as
    border: Role,
    /// Whether a pane says whose it is, as it does where there are several
    named: bool,
}

impl TabContent {
    /// Create a new tab content component
    ///
    /// # Returns
    ///
    /// A new TabContent instance
    pub fn new() -> Self {
        Self {
            border: Role::Focus,
            named: false,
        }
    }

    /// Draw the pane's border as something else, as a session that can write does
    ///
    /// # Arguments
    ///
    /// * `border` - What it is drawn as
    #[must_use]
    pub fn bordered(mut self, border: Role) -> Self {
        self.border = border;
        self
    }

    /// Draw the next pane as one of several, whose title starts with its tab's label, or as the only one
    ///
    /// # Arguments
    ///
    /// * `several` - Whether there are others
    pub fn among(&mut self, several: bool) {
        self.named = several;
    }

    /// A tab's title, after its label where the panes say whose they are
    ///
    /// # Arguments
    ///
    /// * `tab` - The tab
    /// * `title` - Its title
    fn title_of<S: QuerySupport + Send + Sync>(&self, tab: &Tab<S>, title: String) -> String {
        if self.named { format!("{} · {title}", tab.label) } else { title }
    }

    /// Render the content area to the frame
    ///
    /// Displays the content of the currently selected tab.
    /// Shows a placeholder message if no tab is selected or content is empty.
    ///
    /// Rows are left where they are when a query fails, since the query being fixed is usually
    /// the one that produced them and comparing the two is the point. What they must not do is
    /// go on claiming to answer the query in the box, so the pane says they are stale instead.
    ///
    /// # Arguments
    ///
    /// * `frame` - The frame to render to
    /// * `area` - The area to render the content in
    /// * `selected` - The currently selected tab, or None if no tabs exist
    /// * `theme` - What it is drawn in
    pub fn render<S: QuerySupport + Send + Sync>(
        &self,
        frame: &mut Frame,
        area: Rect,
        selected: Option<&mut Tab<S>>,
        theme: &Theme,
    ) {
        if let Some(tab) = selected {
            // a log tab shows neither rows nor text of its own
            if let Some(log) = &tab.log {
                log.draw(frame, area, self.border, tab.scroll_x, theme);
                return;
            }
            // nor does a stats tab
            if let Some(stats) = &mut tab.stats {
                stats.draw(frame, area, self.border, theme);
                return;
            }
            // nor one of what the cluster is running (F176)
            if let Some(operations) = &mut tab.operations {
                operations.draw(frame, area, self.border, theme);
                return;
            }
            // a previewed write is drawn over whatever is shown, which comes back once it is sent or forgotten
            if let Some(write) = &tab.preview {
                self.render_preview(frame, area, write, theme);
                return;
            }
            // and so is a script that writes
            if let Some(sourced) = &tab.script_preview {
                tab.preview_scroll = self.render_script(frame, area, sourced, tab.preview_scroll, theme);
                return;
            }
            // and the writes of its rows
            if let Some(writes) = &tab.rows_preview {
                tab.preview_scroll = self.render_writes::<S>(frame, area, writes, tab.preview_scroll, theme);
                return;
            }
            // a row being filled in is over the rows it will take the place of
            if let Some(form) = &tab.form {
                form.draw(frame, area, self.border, theme);
                return;
            }
            // the title says whose the rows are, and what the tab is waiting for
            let (title, paging) = (self.title_of(tab, tab.title()), tab.paging());
            // where its rows are exported to is typed under them
            let mut area = area;
            if let Some(prompt) = &tab.export_prompt {
                let heights = [Constraint::Fill(1), Constraint::Length(ExportPrompt::HEIGHT)];
                let [rows, under] = Layout::vertical(heights).areas(area);
                prompt.draw(frame, under, theme);
                area = rows;
            }
            // an answer's rows are drawn as a grid of cells
            if let Some(grid) = &mut tab.grid {
                grid.draw(frame, area, &title, &paging, &tab.scan.progress, self.border, theme);
                return;
            }
            // and a bucket's objects as a directory of its tree
            if let Some(browser) = &mut tab.browser {
                browser.draw(frame, area, &title, &tab.scan.progress, self.border, theme);
                return;
            }
            self.render_text(frame, area, Some(tab), theme);
            return;
        }
        self.render_text::<S>(frame, area, None, theme);
    }

    /// Draw a write about to be sent, as the statement it parsed to
    ///
    /// # Arguments
    ///
    /// * `frame` - The frame to render to
    /// * `area` - The area to render the content in
    /// * `write` - The write
    /// * `theme` - What it is drawn in
    fn render_preview(&self, frame: &mut Frame, area: Rect, write: &ParsedWrite, theme: &Theme) {
        // the keys go first, so a long statement never pushes them out of the pane
        let mut lines = vec![Line::from("--- preview: Enter submits, Esc forgets ---"), Line::default()];
        // say what becomes of a row an insert finds already there
        if let ParsedWrite::Insert(insert) = write {
            let said = when_taken(insert);
            lines.extend([Line::from(said), Line::default()]);
        }
        // a string in the statement may hold lines of its own
        lines.extend(write.to_string().lines().map(|line| Line::from(line.to_owned())));
        let content = Paragraph::new(lines)
            .block(
                Block::default()
                    .borders(Borders::ALL)
                    .title("Preview")
                    .border_style(theme.fg(self.border)),
            )
            .style(theme.fg(Role::Text))
            .wrap(Wrap { trim: false });
        // render the content widget
        frame.render_widget(content, area);
    }

    /// Draw the writes of a tab's rows about to be sent, returning how far down they are scrolled
    ///
    /// # Arguments
    ///
    /// * `frame` - The frame to render to
    /// * `area` - The area to render the content in
    /// * `writes` - The writes, one a row and all of one kind
    /// * `scroll` - How far down to scroll them, held to their last line
    /// * `theme` - What it is drawn in
    fn render_writes<S: QuerySupport>(
        &self,
        frame: &mut Frame,
        area: Rect,
        writes: &[ParsedWrite],
        scroll: usize,
        theme: &Theme,
    ) -> usize {
        let done = match writes.first() {
            Some(ParsedWrite::Insert(_)) => "inserted",
            Some(ParsedWrite::Delete(_)) => "deleted",
            Some(ParsedWrite::Update(_)) | None => "updated",
        };
        // how many there are goes first, since a long list of them does not fit
        let count = match writes.len() {
            1 => format!("1 row is {done}"),
            rows => format!("{rows} rows are {done}, each on its own: some may land where others are refused"),
        };
        // each field an update sets without being held to what it was shown holding
        let mut unheld: Vec<&str> = Vec::new();
        for write in writes {
            let ParsedWrite::Update(update) = write else { continue };
            for set in &update.set {
                let held = update.condition.iter().any(|field| field.name == set.name);
                if !held && !unheld.contains(&set.name.as_str()) {
                    unheld.push(&set.name);
                }
            }
        }
        let said = match writes.first() {
            Some(ParsedWrite::Insert(insert)) => when_taken(insert),
            Some(ParsedWrite::Delete(_)) => when_changed::<S>(writes),
            _ if unheld.is_empty() => {
                "refused if a field its IF names has changed; any other field is left as it is".to_owned()
            }
            _ => format!(
                "what {} was shown holding could not be read, or is a NaN, which equals nothing, so a change to it since is \
                 written over; refused if a field its IF names has changed",
                unheld.join(" and ")
            ),
        };
        let mut lines =
            vec!["--- preview: Enter submits, Esc forgets ---".to_owned(), String::new(), count, said];
        for write in writes {
            lines.push(String::new());
            // a string in a statement may hold lines of its own
            lines.extend(write.to_string().lines().map(str::to_owned));
        }
        self.render_folded(frame, area, &lines, scroll, theme)
    }

    /// Draw a script about to be sent, returning how far down it is scrolled
    ///
    /// # Arguments
    ///
    /// * `frame` - The frame to render to
    /// * `area` - The area to render the content in
    /// * `sourced` - The script
    /// * `scroll` - How far down to scroll it, held to its last line
    /// * `theme` - What it is drawn in
    fn render_script(&self, frame: &mut Frame, area: Rect, sourced: &Sourced, scroll: usize, theme: &Theme) -> usize {
        let pieces = sourced.script.pieces();
        let (all, writes) = (count(pieces.len() as u64, "statement"), sourced.script.writes());
        let s = if writes == 1 { "s" } else { "" };
        const ASKS: &str = "--- preview: Enter submits, Esc forgets ---";
        // an import is said by its file, and its statement is in the box above
        if sourced.script.kind() == WriteKind::Import {
            let mut lines = vec![ASKS.to_owned(), String::new()];
            lines.extend(sourced.script.import(0).map(Checked::lines).unwrap_or_default());
            return self.render_folded(frame, area, &lines, scroll, theme);
        }
        let mut lines = vec![
            ASKS.to_owned(),
            String::new(),
            format!("{} has {all}, {} of which write{s}: they run in order", sourced.name, grouped(writes as u64)),
            "it stops at the first that fails, and what ran before that stays done".to_owned(),
        ];
        for (at, piece) in pieces.iter().enumerate() {
            // a statement may be written over several lines
            lines.extend([String::new(), format!("line {}:", piece.line)]);
            lines.extend(piece.text.lines().map(|line| line.trim_end().to_owned()));
            // and what an import would send is only in its file
            let import = sourced.script.import(at).map(Checked::lines).unwrap_or_default();
            lines.extend(import.into_iter().map(|line| format!("  {line}")));
        }
        self.render_folded(frame, area, &lines, scroll, theme)
    }

    /// Draw the lines of a preview folded to the pane, returning how far down they are scrolled
    ///
    /// # Arguments
    ///
    /// * `frame` - The frame to render to
    /// * `area` - The area to render the content in
    /// * `lines` - The lines
    /// * `scroll` - How far down to scroll them, held to their last line
    /// * `theme` - What it is drawn in
    fn render_folded(&self, frame: &mut Frame, area: Rect, lines: &[String], scroll: usize, theme: &Theme) -> usize {
        // fold each to the pane here, so how many lines that makes is known
        let (width, height) = (area.width.saturating_sub(2).max(1), area.height.saturating_sub(2));
        let mut lines: Vec<Line> = lines.iter().flat_map(|line| fold(line, usize::from(width))).collect();
        // stop with the last line at the pane's foot
        let furthest = lines.len().saturating_sub(usize::from(height));
        let scroll = scroll.min(furthest);
        // and lay out the lines on screen alone, however many there are
        lines.drain(..scroll);
        lines.truncate(usize::from(height));
        let block = Block::default()
            .borders(Borders::ALL)
            .title("Preview")
            .border_style(theme.fg(self.border));
        let content = Paragraph::new(lines).style(theme.fg(Role::Text)).block(block);
        frame.render_widget(content, area);
        scroll
    }

    /// Draw a tab's text, or a placeholder where it has none
    ///
    /// # Arguments
    ///
    /// * `frame` - The frame to render to
    /// * `area` - The area to render the content in
    /// * `selected` - The currently selected tab, or None if no tabs exist
    /// * `theme` - What it is drawn in
    fn render_text<S: QuerySupport + Send + Sync>(&self, frame: &mut Frame, area: Rect, selected: Option<&Tab<S>>, theme: &Theme) {
        // get the content and scroll offsets
        let (text, scroll_y, scroll_x) = match selected {
            Some(tab) if !tab.content.is_empty() => {
                (tab.content.as_str(), tab.scroll_y, tab.scroll_x)
            }
            Some(_) => ("Enter a query and press Enter to see results", 0, 0),
            None => ("No tab selected", 0, 0),
        };
        // say whose this is, and what the tab is waiting for; a tab showing nothing has nothing to be stale
        let title = match selected {
            Some(tab) if !tab.content.is_empty() => tab.title(),
            _ => "Results".to_owned(),
        };
        let title = match selected {
            Some(tab) => self.title_of(tab, title),
            None => title,
        };
        // only the lines the pane shows, inside its border: so a line past any count is reached, and no line
        // past those is laid out each frame (item 480)
        let shown = usize::from(area.height.saturating_sub(2));
        let window: Vec<Line> = text.lines().skip(scroll_y).take(shown).map(Line::from).collect();
        // build a paragraph with the tab's content
        let content = Paragraph::new(window)
            .block(
                Block::default()
                    .borders(Borders::ALL)
                    .title(title)
                    .border_style(theme.fg(self.border)),
            )
            .style(theme.fg(Role::Text))
            .scroll((0, scroll_x));
        // render the content widget
        frame.render_widget(content, area);
    }
}
