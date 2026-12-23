//! The schema's sidebar: every table and bucket the client was built with, and what each table holds
//!
//! All of it comes from [`QuerySupport`], so the server is asked nothing and it cannot disagree with the binder. A table a
//! bucket generated is never listed, since no query reaches one.

use ratatui::{
    Frame,
    layout::Rect,
    style::{Color, Modifier, Style},
    text::{Line, Span},
    widgets::{Block, Borders, Paragraph},
};
use shoal::shared::queries::parser::{ColumnInfo, ColumnRole};
use shoal::traits::QuerySupport;

use super::TypedText;
use crate::keymap::Action;

/// The lines the sidebar draws around its entries: its borders, its filter and its foot
const CHROME: u16 = 5;

/// How far below the top of the sidebar its first entry is drawn, under its border and its filter
const HEAD: u16 = 2;

/// The keys the sidebar's foot names, as the keymap writes them
#[derive(Debug, Clone, Default)]
pub struct SidebarKeys {
    /// The key that opens what is under the cursor
    pub open: Option<String>,
    /// The key that unfolds a table
    pub unfold: Option<String>,
    /// The key that clears the filter, then leaves
    pub leave: Option<String>,
}

/// The statement an entry is opened with
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Opened {
    /// The name of the table or the bucket, which its tab is called by
    pub label: String,
    /// The statement
    pub query: String,
    /// Where the cursor goes in it, in bytes
    pub cursor: usize,
    /// Whether it is whole, and so is run, rather than waiting for a value only the user has
    pub runs: bool,
}

/// What an entry of the schema is
#[derive(Debug, Clone)]
enum Kind {
    /// A table, and what is listed under it
    Table {
        /// Its columns, in the order they are declared
        columns: Vec<ColumnInfo>,
        /// The names of its projections
        projections: Vec<&'static str>,
    },
    /// A bucket
    Bucket,
}

/// A table or a bucket of the schema
#[derive(Debug, Clone)]
struct Entry {
    /// Its name
    name: &'static str,
    /// What it is
    kind: Kind,
    /// Whether what is under it is shown
    unfolded: bool,
}

/// Which line of an entry one is
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Part {
    /// The entry itself
    Head,
    /// A column, by its place
    Column(usize),
    /// A projection, by its place
    Projection(usize),
    /// The order the table declares
    Order,
}

/// The names of the columns that place a declared order's partitions
///
/// # Arguments
///
/// * `columns` - The table's columns
fn places(columns: &[ColumnInfo]) -> Vec<&'static str> {
    columns.iter().filter(|info| info.has_role(ColumnRole::Place)).map(|info| info.name).collect()
}

/// A column's type and its roles, as they are drawn
///
/// # Arguments
///
/// * `info` - The column
pub(crate) fn described(info: &ColumnInfo) -> String {
    let roles: Vec<String> = info.roles.iter().map(ToString::to_string).collect();
    let optional = if info.optional { "?" } else { "" };
    // a column with no role ends at its type
    format!("{}{optional}  {}", info.type_name, roles.join(", ")).trim_end().to_owned()
}

/// The order a table declares: what places its partitions, then what orders them
///
/// # Arguments
///
/// * `columns` - The table's columns
fn order(columns: &[ColumnInfo]) -> String {
    let mut by = Vec::new();
    for info in columns {
        // the greatest first is said, as SQL says it
        if info.has_role(ColumnRole::Order { descending: true }) {
            by.push(format!("{} desc", info.name));
        } else if info.has_role(ColumnRole::Order { descending: false }) {
            by.push(info.name.to_owned());
        }
    }
    format!("order: {} → {}", places(columns).join(", "), by.join(", "))
}

impl Entry {
    /// Whether the name on one of this entry's lines holds a filter
    ///
    /// # Arguments
    ///
    /// * `part` - Which line
    /// * `filter` - The filter, in lowercase
    fn holds(&self, part: Part, filter: &str) -> bool {
        let name = match (&self.kind, part) {
            (_, Part::Head) => self.name,
            (Kind::Table { columns, .. }, Part::Column(at)) => columns[at].name,
            (Kind::Table { projections, .. }, Part::Projection(at)) => projections[at],
            // an order has no name but its columns'
            (_, Part::Order) | (Kind::Bucket, _) => return false,
        };
        name.to_lowercase().contains(filter)
    }

    /// The lines under this entry, shown or not
    fn parts(&self) -> Vec<Part> {
        let Kind::Table { columns, projections } = &self.kind else {
            return Vec::new();
        };
        let mut parts: Vec<Part> = (0..columns.len()).map(Part::Column).collect();
        parts.extend((0..projections.len()).map(Part::Projection));
        // a table that places its partitions declares an order
        if !places(columns).is_empty() {
            parts.push(Part::Order);
        }
        parts
    }

    /// The text of one of this entry's lines
    ///
    /// # Arguments
    ///
    /// * `part` - Which line
    /// * `open` - Whether the lines under it are shown
    fn text(&self, part: Part, open: bool) -> String {
        match (&self.kind, part) {
            (Kind::Table { columns, .. }, Part::Column(at)) => {
                // the types are drawn under each other
                let widest = columns.iter().map(|info| info.name.chars().count()).max().unwrap_or(0);
                let info = &columns[at];
                format!("   {:widest$}  {}", info.name, described(info))
            }
            (Kind::Table { projections, .. }, Part::Projection(at)) => format!("   projection {}", projections[at]),
            (Kind::Table { columns, .. }, Part::Order) => format!("   {}", order(columns)),
            (Kind::Table { .. }, Part::Head) => format!("{} {}", if open { "▾" } else { "▸" }, self.name),
            (Kind::Bucket, _) => format!("  {} (bucket)", self.name),
        }
    }
}

/// The schema's tables and buckets, a filter over them, and the cursor
#[derive(Debug, Clone)]
pub struct Sidebar {
    /// Every table a client may query, then every bucket, each in the schema's order
    entries: Vec<Entry>,
    /// The filter typed so far
    filter: TypedText,
    /// The line the cursor is on, of those shown
    cursor: usize,
    /// The first line drawn
    top: usize,
    /// How many lines were drawn last
    height: usize,
}

impl Sidebar {
    /// List the schema a client was built with
    #[must_use]
    pub fn of<S: QuerySupport>() -> Self {
        // a bucket's own tables are reached through the bucket alone
        let generated = S::generated_tables();
        let tables = S::table_names().iter().copied().filter(|name| generated.iter().all(|(table, _)| table != name));
        let mut entries: Vec<Entry> = tables
            .map(|name| Entry {
                name,
                kind: Kind::Table {
                    columns: S::table_columns(name).unwrap_or_default(),
                    projections: S::projection_names()
                        .iter()
                        .filter(|(_, table)| *table == name)
                        .map(|(projection, _)| *projection)
                        .collect(),
                },
                unfolded: false,
            })
            .collect();
        entries.extend(S::bucket_names().iter().map(|name| Entry { name, kind: Kind::Bucket, unfolded: false }));
        Self { entries, filter: TypedText::default(), cursor: 0, top: 0, height: 0 }
    }

    /// The lines shown: each one's entry by its place, which line of it it is, and whether the entry is open
    ///
    /// What a filter finds by its own name is first, so that it is what is opened, and a table found by names under it
    /// alone shows those.
    fn lines(&self) -> Vec<(usize, Part, bool)> {
        let filter = self.filter.text().to_lowercase();
        let (mut named, mut inside) = (Vec::new(), Vec::new());
        for (at, entry) in self.entries.iter().enumerate() {
            let own = entry.holds(Part::Head, &filter);
            let mut parts = entry.parts();
            // a table the user unfolded shows all it holds, and any other nothing but what was found
            let found = parts.iter().any(|part| entry.holds(*part, &filter));
            if !own && !found {
                continue;
            }
            if !entry.unfolded {
                parts.retain(|part| !own && entry.holds(*part, &filter));
            }
            let open = !parts.is_empty();
            let lines = if own { &mut named } else { &mut inside };
            lines.push((at, Part::Head, open));
            lines.extend(parts.into_iter().map(|part| (at, part, open)));
        }
        named.append(&mut inside);
        named
    }

    /// The text of each line shown, whole
    #[must_use]
    pub fn listed(&self) -> Vec<String> {
        self.lines().into_iter().map(|(at, part, open)| self.entries[at].text(part, open)).collect()
    }

    /// The line the cursor is on, of those [`Sidebar::listed`] gives
    #[must_use]
    pub fn cursor(&self) -> usize {
        self.cursor
    }

    /// The filter typed so far
    #[must_use]
    pub fn filter(&self) -> &str {
        self.filter.text()
    }

    /// Type a character into the filter
    ///
    /// # Arguments
    ///
    /// * `c` - The character
    pub fn type_char(&mut self, c: char) {
        self.filter.type_char(c);
        self.cursor = 0;
    }

    /// Move the cursor, held to the lines there are
    ///
    /// # Arguments
    ///
    /// * `down` - The lines to move down by, or up if negative
    pub fn move_cursor(&mut self, down: isize) {
        let last = self.lines().len().saturating_sub(1);
        self.cursor = self.cursor.saturating_add_signed(down).min(last);
    }

    /// Put the cursor on the line drawn at a row of the screen, if one is
    ///
    /// # Arguments
    ///
    /// * `area` - Where the sidebar is drawn
    /// * `y` - The row
    pub fn click(&mut self, area: Rect, y: u16) {
        let Some(row) = y.checked_sub(area.y.saturating_add(HEAD)).map(usize::from) else {
            return;
        };
        // the foot is under the lines, and is none of them
        if row < self.height && self.top + row < self.lines().len() {
            self.cursor = self.top + row;
        }
    }

    /// Do what an action does here, returning whether it does anything
    ///
    /// # Arguments
    ///
    /// * `action` - The action to do
    pub fn act(&mut self, action: Action) -> bool {
        match action {
            Action::MoveDown => self.move_cursor(1),
            Action::MoveUp => self.move_cursor(-1),
            Action::UnfoldEntry => self.fold(true),
            Action::FoldEntry => self.fold(false),
            Action::DeleteBefore => {
                // other lines are shown only if something was deleted
                if self.filter.edit(action) == Some(true) {
                    self.cursor = 0;
                }
            }
            // with nothing to clear, this is the UI's, which leaves the sidebar
            Action::ClearFilter if !self.filter.text().is_empty() => {
                self.filter = TypedText::default();
                self.cursor = 0;
            }
            _ => return false,
        }
        true
    }

    /// Show or hide what is under the entry the cursor is in, the cursor left on the entry once it is hidden
    ///
    /// # Arguments
    ///
    /// * `unfolded` - Whether to show it
    fn fold(&mut self, unfolded: bool) {
        let lines = self.lines();
        let Some((at, ..)) = lines.get(self.cursor).copied() else {
            return;
        };
        self.entries[at].unfolded = unfolded;
        if !unfolded {
            self.cursor = lines.iter().position(|(entry, ..)| *entry == at).unwrap_or(0);
        }
    }

    /// The statement that opens what the cursor is on, if it is on anything
    ///
    /// A table, or a column or a projection of it, is scanned and a bucket listed. A declared order is read under a
    /// value that only the user has, so its statement stops where the first goes.
    #[must_use]
    pub fn under_cursor(&self) -> Option<Opened> {
        let (at, part, _) = self.lines().get(self.cursor).copied()?;
        let Entry { name, kind, .. } = &self.entries[at];
        let label = (*name).to_owned();
        let whole = |query: String| Opened { label: label.clone(), cursor: query.len(), query, runs: true };
        Some(match (kind, part) {
            (Kind::Bucket, _) => whole(format!("LIST {name}")),
            (Kind::Table { columns, .. }, Part::Order) => {
                // each field that places a partition has to be named, the first written into first
                let places: Vec<String> = places(columns).iter().map(|place| format!("{place} = ")).collect();
                let head = format!("SCAN {name} UNDER ");
                let cursor = head.len() + places.first().map_or(0, String::len);
                Opened { query: format!("{head}{}", places.join(", ")), label, cursor, runs: false }
            }
            (Kind::Table { .. }, _) => whole(format!("SCAN {name}")),
        })
    }

    /// What the foot says of the line under the cursor, which may be wider than the sidebar
    fn detail(&self) -> String {
        let Some((at, part, _)) = self.lines().get(self.cursor).copied() else {
            return "nothing has this name".to_owned();
        };
        match (&self.entries[at].kind, part) {
            (Kind::Table { columns, .. }, Part::Column(column)) => described(&columns[column]),
            (Kind::Table { columns, .. }, Part::Order) => order(columns),
            // the statement says the rest
            _ => self.under_cursor().map(|opened| opened.query).unwrap_or_default(),
        }
    }

    /// Draw the sidebar
    ///
    /// # Arguments
    ///
    /// * `frame` - The frame to draw to
    /// * `area` - Where to draw it
    /// * `border` - The colour of its border while it is focused
    /// * `focused` - Whether it is
    /// * `keys` - The keys its foot names
    pub fn draw(&mut self, frame: &mut Frame, area: Rect, border: Color, focused: bool, keys: &SidebarKeys) {
        let dim = Style::default().fg(Color::DarkGray);
        // move the window no further than keeps the cursor in it
        self.height = usize::from(area.height.saturating_sub(CHROME));
        self.top = self.top.min(self.cursor);
        if self.cursor >= self.top + self.height {
            self.top = (self.cursor + 1).saturating_sub(self.height);
        }
        // the filter, or how to have one
        let mut lines = vec![match (self.filter.text(), focused) {
            ("", true) => Line::styled("type to filter", dim),
            ("", false) => Line::default(),
            (filter, _) => Line::from(vec![Span::styled("filter: ", dim), Span::raw(filter.to_owned())]),
        }];
        // the lines in the window, a table's or a bucket's own standing out
        let shown = self.lines();
        for (row, (at, part, open)) in shown.iter().enumerate().skip(self.top).take(self.height) {
            let style = match part {
                Part::Head => Style::default().fg(Color::White).add_modifier(Modifier::BOLD),
                Part::Column(_) => Style::default().fg(Color::White),
                Part::Projection(_) | Part::Order => Style::default().fg(Color::Cyan),
            };
            // the cursor is the grid's while the sidebar has the keys, and faint while it does not
            let style = match (row == self.cursor, focused) {
                (true, true) => style.fg(Color::Black).bg(Color::Cyan),
                (true, false) => style.bg(Color::DarkGray),
                (false, _) => style,
            };
            lines.push(Line::styled(self.entries[*at].text(*part, *open), style));
        }
        // the foot is kept at the foot, however few lines there are
        lines.resize(self.height + 1, Line::default());
        lines.push(Line::raw(self.detail()));
        let named = [(&keys.open, "opens"), (&keys.unfold, "more"), (&keys.leave, "out")];
        let said: Vec<String> =
            named.iter().filter_map(|(key, does)| Some(format!("{} {does}", key.as_ref()?))).collect();
        lines.push(Line::styled(said.join(", "), dim));
        let block = Block::default()
            .borders(Borders::ALL)
            .title("Schema")
            .border_style(if focused { Style::default().fg(border) } else { dim });
        frame.render_widget(Paragraph::new(lines).block(block), area);
    }
}
