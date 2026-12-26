//! Rows shown whole, a field a line: the one under the grid's cursor in a pane beside it, or every one in its place
//!
//! # Invariants
//!
//! **A frame costs what it shows.** A row is laid out as it comes on screen and kept only while it is there, so neither
//! view lays out the rows an answer holds, however many.
//!
//! **A row's layout is kept under its grid's revision**, which moves with any change to the text of a row held. What is
//! staged or typed over a value is laid out anew each frame.
//!
//! **No value is left out.** One that cannot be read back is drawn as it arrived.

use ratatui::{
    Frame,
    layout::Rect,
    style::Modifier,
    text::{Line, Span},
    widgets::{Block, Borders, Paragraph},
};
use serde::{Deserialize, Serialize};
use shoal::shared::queries::parser::Literal;
use std::collections::BTreeMap;
use unicode_width::UnicodeWidthStr;

use super::edits::read_debug;
use crate::theme::{Role, Theme};
use super::grid::{
    CellKind, Column, Grid, Shape, Written, cell_style, cut, delete_style, draw_editor, drawn_chars, edit_style, pad,
    read_value, value_text,
};
use super::laid::{Tokens, coloured, drawn_lines, fold_words, is_json, json};
use super::progress::count;

/// The widest the fields' names are drawn
const NAME_WIDTH: usize = 24;

/// What is left empty between a field's name, its value and its type
const GAP: usize = 2;

/// The narrowest a value starts beside its field's type, rather than on the line under it
const BESIDE_TYPE: usize = 12;

/// How a tab shows its rows
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum RowsAs {
    /// As a grid of cells
    #[default]
    Grid,
    /// As a grid, with the row under the cursor whole in a pane beside it
    Detail,
    /// Every one whole, a field a line
    Expanded,
    /// As a grid, with the values of the cursor's column counted in a pane beside it
    Histogram,
    /// As a grid, with where the cursor's row is held and where the pages came from in a pane beside it
    Route,
}

/// The room a pane has for the parts of a field
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct Room {
    /// The width of the names
    name: usize,
    /// The width of the values and of what is said of their fields, together
    value: usize,
}

impl Room {
    /// Share a pane's width between the names of some columns and their values
    ///
    /// # Arguments
    ///
    /// * `columns` - The columns
    /// * `width` - The pane's width inside its border
    fn of(columns: &[Column], width: usize) -> Self {
        // a value has two thirds of a narrow pane at least
        let widest = columns.iter().map(|column| column.name.width()).max().unwrap_or(0);
        let name = widest.min(NAME_WIDTH).min(width / 3).max(1);
        Room { name, value: width.saturating_sub(name + GAP).max(1) }
    }

    /// The width a value has on its first line, beside what is said of its field
    ///
    /// # Arguments
    ///
    /// * `described` - What is said of the field
    fn beside(self, described: &str) -> usize {
        match described.width() {
            0 => self.value,
            taken => self.value.saturating_sub(taken + GAP),
        }
    }
}

/// A field's value, laid out
#[derive(Debug, Clone)]
struct LaidField {
    /// What it is
    kind: CellKind,
    /// Its text as it is drawn
    text: String,
    /// The parts of that with a colour, if it is JSON
    tokens: Tokens,
    /// Where each of its lines begins and ends
    folds: Vec<(usize, usize)>,
    /// Whether it starts on the line under its field's name
    under: bool,
}

impl LaidField {
    /// Lay out a value's text beside what is said of its field, or under that where it would be cut in two by it
    ///
    /// # Arguments
    ///
    /// * `kind` - What the value is
    /// * `text` - Its text as it is drawn
    /// * `tokens` - The parts of it with a colour
    /// * `room` - The room there is
    /// * `described` - What is said of its field
    fn new(kind: CellKind, text: String, tokens: Tokens, room: Room, described: &str) -> Self {
        let first = room.beside(described);
        let wide = text.lines().next().unwrap_or_default().width();
        // a value that fits a line of its own is given one, rather than two that each have a part of it
        let under = wide > first && (first < BESIDE_TYPE || wide <= room.value);
        let first = if under { room.value } else { first.max(1) };
        let folds = fold_words(&text, first, room.value);
        LaidField { kind, text, tokens, folds, under }
    }

    /// Lay out a string: a document a value a line, and any other text by its own lines
    ///
    /// # Arguments
    ///
    /// * `text` - The string
    /// * `room` - The room there is
    /// * `described` - What is said of its field
    fn string(text: &str, room: Room, described: &str) -> Self {
        let (text, tokens) = match text.trim_start().starts_with(['{', '[']) && is_json(text, true) {
            true => json(text),
            false => (drawn_lines(text), Tokens::new()),
        };
        Self::new(CellKind::Text, text, tokens, room, described)
    }

    /// Lay out a list or a map: on one line as it is written where that has room, or else a value a line
    ///
    /// # Arguments
    ///
    /// * `written` - What it is written as
    /// * `value` - The list or the map
    /// * `room` - The room there is
    /// * `described` - What is said of its field
    fn items(written: String, value: &Literal, room: Room, described: &str) -> Self {
        let (text, tokens) = match written.width() <= room.value {
            true => (written, Tokens::new()),
            false => json(&value.to_json()),
        };
        Self::new(CellKind::Text, text, tokens, room, described)
    }

    /// Lay out a value as it arrived
    ///
    /// # Arguments
    ///
    /// * `raw` - The value
    /// * `written` - How its column's values are written
    /// * `room` - The room there is
    /// * `described` - What is said of its field
    fn arrived(raw: &str, written: Written, room: Room, described: &str) -> Self {
        let (kind, text, quoted) = read_value(raw, written);
        // only debug text is read for what it holds, a bare one being text whatever it looks like
        let read = (written == Written::Debug).then(|| read_debug(raw)).flatten();
        match read {
            Some(Literal::String(read)) if quoted => Self::string(&read, room, described),
            Some(read @ (Literal::List(_) | Literal::Map(_))) => {
                Self::items(drawn_chars(text, false).collect(), &read, room, described)
            }
            // a number, a null, a word, or what cannot be read, such as a struct
            _ => Self::new(kind, drawn_chars(text, quoted).collect(), Tokens::new(), room, described),
        }
    }

    /// Lay out a value staged for a cell
    ///
    /// # Arguments
    ///
    /// * `value` - The value
    /// * `room` - The room there is
    /// * `described` - What is said of its field
    fn staged(value: &Literal, room: Room, described: &str) -> Self {
        let (kind, text) = value_text(value);
        match value {
            Literal::String(text) => Self::string(text, room, described),
            Literal::List(_) | Literal::Map(_) => Self::items(text, value, room, described),
            _ => Self::new(kind, text, Tokens::new(), room, described),
        }
    }

    /// How many lines the field takes
    fn height(&self) -> usize {
        self.folds.len() + usize::from(self.under)
    }
}

/// A row laid out a field a line for a pane of some width
#[derive(Debug, Clone)]
struct LaidRow {
    /// The row's number
    number: u64,
    /// Its place among the rows as they are drawn
    place: u64,
    /// The grid's revision it was laid out at
    revision: u64,
    /// The room it was laid out in
    room: Room,
    /// Its values as they arrived
    fields: Vec<LaidField>,
    /// The values staged over those, by their columns' places
    staged: Vec<(usize, LaidField)>,
    /// The column being typed in and whether its text is under its name, if one is and it is typed in here
    typing: Option<(usize, bool)>,
}

impl LaidRow {
    /// Lay out a row of a grid, going on from the last layout of it where that still holds
    ///
    /// Returns the layout and whether the row was formatted for it, or none for a row the grid does not hold.
    ///
    /// # Arguments
    ///
    /// * `last` - The last layout, of this row or another
    /// * `grid` - The grid
    /// * `place` - The row's place
    /// * `width` - The pane's width inside its border
    /// * `typed_here` - Whether a cell being edited is typed in here
    fn of(last: Option<Self>, grid: &Grid, place: u64, width: usize, typed_here: bool) -> Option<(Self, bool)> {
        let number = grid.number_at(place);
        let row = grid.row(number)?;
        let room = Room::of(&grid.columns, width);
        let holds = |laid: &Self| laid.number == number && laid.revision == grid.revision && laid.room == room;
        let (mut laid, formatted) = match last.filter(holds) {
            Some(laid) => (laid, false),
            None => {
                let value = |at: usize| row.get(at).map_or("", String::as_str);
                let lay = |(at, column): (usize, &Column)| {
                    LaidField::arrived(value(at), column.written, room, &column.described)
                };
                let fields = grid.columns.iter().enumerate().map(lay).collect();
                (LaidRow { number, place, revision: grid.revision, room, fields, staged: Vec::new(), typing: None }, true)
            }
        };
        laid.place = place;
        // what is staged or typed over them is short, and may be new since the last frame
        let staged = |(at, column): (usize, &Column)| {
            let edit = grid.edits.at(number, at)?;
            Some((at, LaidField::staged(edit.value(), room, &column.described)))
        };
        laid.staged = grid.columns.iter().enumerate().filter_map(staged).collect();
        let editor = grid.editor.as_ref().filter(|editor| typed_here && editor.cell().0 == number);
        laid.typing = editor.map(|editor| {
            let at = editor.cell().1;
            (at, room.beside(&grid.columns[at].described) < BESIDE_TYPE)
        });
        Some((laid, formatted))
    }

    /// The layout of what a field shows
    ///
    /// # Arguments
    ///
    /// * `at` - The column's place
    fn field(&self, at: usize) -> &LaidField {
        self.staged.iter().find(|(column, _)| *column == at).map_or(&self.fields[at], |(_, field)| field)
    }

    /// How many lines a field takes
    ///
    /// # Arguments
    ///
    /// * `at` - The column's place
    fn height_of(&self, at: usize) -> usize {
        match self.typing {
            // a value being typed is one line, scrolled along as it is
            Some((column, under)) if column == at => 1 + usize::from(under),
            _ => self.field(at).height(),
        }
    }

    /// The lines before a field's first
    ///
    /// # Arguments
    ///
    /// * `at` - The column's place
    fn before(&self, at: usize) -> usize {
        (0..at.min(self.fields.len())).map(|at| self.height_of(at)).sum()
    }

    /// How many lines the row takes
    fn height(&self) -> usize {
        self.before(self.fields.len())
    }

    /// The column whose field a line is of, the last one past the row's end
    ///
    /// # Arguments
    ///
    /// * `line` - The line's number in the row
    fn field_at(&self, line: usize) -> usize {
        let mut end = 0;
        let within = |at: &usize| {
            end += self.height_of(*at);
            line < end
        };
        (0..self.fields.len()).find(within).unwrap_or(self.fields.len().saturating_sub(1))
    }

    /// Build some of the row's lines, and none but those
    ///
    /// # Arguments
    ///
    /// * `grid` - The grid the row is of
    /// * `from` - The number of the first line
    /// * `most` - The most lines to build
    /// * `theme` - What it is drawn in
    fn lines(&self, grid: &Grid, from: usize, most: usize, theme: &Theme) -> Vec<Line<'static>> {
        let mut lines = Vec::new();
        let mut start = 0;
        for at in 0..self.fields.len() {
            let height = self.height_of(at);
            // the part of this field that is within the lines asked for
            let shown = from.saturating_sub(start)..height.min((from + most).saturating_sub(start));
            lines.extend(shown.map(|line| self.line(grid, at, line, theme)));
            start += height;
            if start >= from + most {
                break;
            }
        }
        lines
    }

    /// Build one line of a field
    ///
    /// # Arguments
    ///
    /// * `grid` - The grid the row is of
    /// * `at` - The column's place
    /// * `line` - The line's number in the field
    /// * `theme` - What it is drawn in
    fn line(&self, grid: &Grid, at: usize, line: usize, theme: &Theme) -> Line<'static> {
        let column = &grid.columns[at];
        // the name is on the first line alone, and is what says that the cursor is on the field
        let name = match line {
            0 => cut(&column.name, false, self.room.name),
            _ => String::new(),
        };
        let style = match line == 0 && grid.cursor() == (self.number, at) {
            true => theme.on(Role::OnCursor, Role::Cursor),
            false => theme.fg(Role::Header).add_modifier(Modifier::BOLD),
        };
        let mut spans = vec![Span::styled(pad(name, self.room.name, false), style), Span::raw(" ".repeat(GAP))];
        let typing = self.typing.filter(|(typed, _)| *typed == at);
        let under = typing.map_or_else(|| self.field(at).under, |(_, under)| under);
        // the part of the value on this line, if any is
        let mut used = 0;
        if let Some(fold) = line.checked_sub(usize::from(under)) {
            let value = match (typing, &grid.editor) {
                (Some(_), Some(editor)) => {
                    let room = if under { self.room.value } else { self.room.beside(&column.described) };
                    draw_editor(editor.typed(), room, theme)
                }
                _ => self.value(grid, at, fold, theme),
            };
            used = value.iter().map(Span::width).sum();
            spans.extend(value);
        }
        // the type and the roles are at the right of the first line, cut where the pane has no room for them
        let room = self.room.value.saturating_sub(used);
        if line == 0 && room > 0 {
            spans.push(Span::styled(pad(cut(&column.described, false, room), room, true), theme.fg(Role::Muted)));
        }
        Line::from(spans)
    }

    /// Build a line of a field's value
    ///
    /// # Arguments
    ///
    /// * `grid` - The grid the row is of
    /// * `at` - The column's place
    /// * `fold` - The line's number in the value
    /// * `theme` - What it is drawn in
    fn value(&self, grid: &Grid, at: usize, fold: usize, theme: &Theme) -> Vec<Span<'static>> {
        let field = self.field(at);
        let (from, to) = field.folds[fold];
        let selected = grid
            .selection()
            .is_some_and(|picked| picked.shape != Shape::Cell && picked.rows.contains(&self.place) && picked.columns.contains(&at));
        let (edit, delete) = (grid.edits.at(self.number, at), grid.deletes.at(self.number));
        let marked = grid.marked_cell(self.number, at, theme);
        // a document keeps its colours unless something is said of its cell
        if !field.tokens.is_empty() && edit.is_none() && delete.is_none() && !selected && marked.is_none() {
            return coloured(&field.text, &field.tokens, from, to, theme);
        }
        let arrived = || {
            let style = cell_style(field.kind, false, selected, theme);
            marked.map_or(style, |marked| style.patch(marked))
        };
        let style = edit.map_or_else(arrived, |edit| edit_style(edit, false, theme));
        // a space the line had no room for is left off it
        let text = &field.text[from..to];
        let text = if text.width() > self.room.value { text.trim_end_matches(' ') } else { text };
        vec![Span::styled(text.to_owned(), delete_style(style, delete, theme))]
    }
}

/// The pane that shows the row under a grid's cursor
#[derive(Debug, Clone, Default)]
pub(super) struct Detail {
    /// How many lines down it is scrolled
    scroll: usize,
    /// How many lines of the row the last frame had room for
    height: usize,
    /// Where it was drawn last
    pub(super) area: Rect,
    /// The cell the cursor was on when it was
    seen: Option<(u64, usize)>,
    /// The row it showed
    laid: Option<LaidRow>,
}

impl Detail {
    /// Scroll the pane, held to its last line as it is drawn
    ///
    /// # Arguments
    ///
    /// * `down` - The lines to scroll down by, or up if negative
    pub(super) fn scroll(&mut self, down: isize) {
        self.scroll = self.scroll.saturating_add_signed(down);
    }

    /// Half a screen of the pane, in lines
    pub(super) fn half(&self) -> usize {
        (self.height / 2).max(1)
    }

    /// The column whose field was drawn on a row of the screen, if one was
    ///
    /// # Arguments
    ///
    /// * `y` - The row of the screen, which is within the pane
    pub(super) fn field_at(&self, y: u16) -> Option<usize> {
        let laid = self.laid.as_ref()?;
        // the border is over the first line, and the foot under the last
        let line = usize::from(y).checked_sub(usize::from(self.area.y) + 1).filter(|line| *line < self.height)?;
        let line = self.scroll + line;
        (line < laid.height()).then(|| laid.field_at(line))
    }

    /// Draw the row under the grid's cursor
    ///
    /// # Arguments
    ///
    /// * `grid` - The grid
    /// * `frame` - The frame to draw to
    /// * `area` - The pane to draw in
    /// * `border` - What the pane's border is drawn as
    /// * `theme` - What it is drawn in
    pub(super) fn draw(&mut self, grid: &Grid, frame: &mut Frame, area: Rect, border: Role, theme: &Theme) {
        self.area = area;
        let width = usize::from(area.width.saturating_sub(2));
        // the border takes a line a side, and how far down it is one more
        self.height = usize::from(area.height.saturating_sub(3));
        let cursor = grid.cursor();
        let (number, at) = cursor;
        self.laid = LaidRow::of(self.laid.take(), grid, grid.cursor_place().0, width, false).map(|(laid, _)| laid);
        let mut lines = Vec::new();
        let mut title = "Row".to_owned();
        if let Some(laid) = &self.laid {
            title = format!("Row {number}");
            // another row is read from its start
            if self.seen.is_none_or(|(row, _)| row != number) {
                self.scroll = 0;
            }
            // and a field the cursor was moved to is brought into view, if none of it is
            if self.seen != Some(cursor) {
                let (start, height) = (laid.before(at), laid.height_of(at));
                if start + height <= self.scroll {
                    self.scroll = start;
                } else if start >= self.scroll + self.height {
                    self.scroll = (start + height).saturating_sub(self.height).min(start);
                }
            }
            let total = laid.height();
            self.scroll = self.scroll.min(total.saturating_sub(self.height));
            lines = laid.lines(grid, self.scroll, self.height, theme);
            // kept at the foot of the pane, however few lines there are
            let last = self.scroll + lines.len();
            lines.resize(self.height, Line::default());
            let foot = match lines.len() < total {
                true => format!("lines {} to {last} of {total}", self.scroll + 1),
                false => count(total as u64, "line"),
            };
            lines.push(Line::styled(foot, theme.fg(Role::Muted)));
        }
        self.seen = Some(cursor);
        let block = Block::default().borders(Borders::ALL).title(title).border_style(theme.fg(border));
        frame.render_widget(Paragraph::new(lines).block(block), area);
    }
}

/// A line of the expanded rows
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Default)]
struct Place {
    /// The place of the row it is of
    row: u64,
    /// Its number among that row's, whose heading is the first
    line: usize,
}

/// Every row of a grid, a field a line
///
/// The window is named by the line at its top, and is laid out from there down.
#[derive(Debug, Clone, Default)]
pub(super) struct Expanded {
    /// The line at the top of the window
    top: Place,
    /// How many lines the last frame had room for
    height: usize,
    /// The lines to scroll down by in the next frame, or up if negative
    scroll: isize,
    /// The cell the cursor was on in the last frame, none where the rows were not shown so in it
    seen: Option<(u64, usize)>,
    /// The rows on screen by their places, laid out
    laid: BTreeMap<u64, LaidRow>,
}

/// What a frame of the expanded rows showed
pub(super) struct Window {
    /// Its lines
    pub(super) lines: Vec<Line<'static>>,
    /// How many rows it shows any of
    pub(super) rows: usize,
    /// How many rows were laid out for it
    pub(super) formatted: u64,
    /// The cell to carry the cursor to, if a scroll left its field off the screen, which is then to be drawn there
    pub(super) carried: Option<(u64, usize)>,
}

impl Expanded {
    /// Scroll the rows in the next frame, held to their ends as it is drawn
    ///
    /// # Arguments
    ///
    /// * `down` - The lines to scroll down by, or up if negative
    pub(super) fn scroll(&mut self, down: isize) {
        self.scroll = self.scroll.saturating_add(down);
    }

    /// Half a screen, in lines
    pub(super) fn half(&self) -> usize {
        (self.height / 2).max(1)
    }

    /// Start the next frame at the cursor's row, wherever the window was
    pub(super) fn find_cursor(&mut self) {
        self.seen = None;
    }

    /// A row laid out, and how many lines it takes with its heading; none for a row the grid does not hold
    ///
    /// # Arguments
    ///
    /// * `grid` - The grid
    /// * `place` - The row's place
    /// * `width` - The width of the pane inside its border
    /// * `formatted` - Counts the rows laid out anew
    fn row(&mut self, grid: &Grid, place: u64, width: usize, formatted: &mut u64) -> Option<(&LaidRow, usize)> {
        let (laid, new) = LaidRow::of(self.laid.remove(&place), grid, place, width, true)?;
        *formatted += u64::from(new);
        let height = laid.height() + 1;
        Some((self.laid.entry(place).or_insert(laid), height))
    }

    /// The place some lines above another, or the first there is
    ///
    /// # Arguments
    ///
    /// * `grid` - The grid
    /// * `from` - The place to go up from
    /// * `by` - How many lines
    /// * `width` - The width of the pane inside its border
    /// * `formatted` - Counts the rows laid out anew
    fn above(&mut self, grid: &Grid, from: Place, by: usize, width: usize, formatted: &mut u64) -> Place {
        let (mut place, mut left) = (from, by);
        while left > place.line {
            left -= place.line;
            // on from the end of the row before
            let Some((_, height)) = place.row.checked_sub(1).and_then(|row| self.row(grid, row, width, formatted)) else {
                return Place { row: place.row, line: 0 };
            };
            place = Place { row: place.row - 1, line: height };
        }
        Place { line: place.line - left, ..place }
    }

    /// The place some lines below another, or past the last there is
    ///
    /// # Arguments
    ///
    /// * `grid` - The grid
    /// * `from` - The place to go down from
    /// * `by` - How many lines
    /// * `width` - The width of the pane inside its border
    /// * `formatted` - Counts the rows laid out anew
    fn below(&mut self, grid: &Grid, from: Place, by: usize, width: usize, formatted: &mut u64) -> Place {
        let mut place = Place { line: from.line + by, ..from };
        while let Some((_, height)) = self.row(grid, place.row, width, formatted) {
            if place.line < height {
                break;
            }
            place = Place { row: place.row + 1, line: place.line - height };
        }
        place
    }

    /// The place of the row and that of the column whose field, or whose row's heading, the last frame drew on a line
    ///
    /// # Arguments
    ///
    /// * `line` - The line, from the first drawn
    pub(super) fn at(&self, line: usize) -> Option<(u64, usize)> {
        let line = Some(line).filter(|line| *line < self.height)?;
        // what is on screen is kept laid out, so it is counted down from the top without the grid
        let mut left = self.top.line + line;
        let mut place = self.top.row;
        loop {
            let laid = self.laid.get(&place)?;
            // a heading is a line over its row, and stands for the first field
            if left <= laid.height() {
                return Some((place, laid.field_at(left.saturating_sub(1))));
            }
            left -= laid.height() + 1;
            place += 1;
        }
    }

    /// Lay out the rows a frame shows
    ///
    /// # Arguments
    ///
    /// * `grid` - The grid
    /// * `width` - The width of the pane inside its border
    /// * `height` - The lines there is room for
    /// * `theme` - What it is drawn in
    pub(super) fn window(&mut self, grid: &Grid, width: usize, height: usize, theme: &Theme) -> Window {
        self.height = height;
        let mut formatted = 0;
        let mut shown = Window { lines: Vec::new(), rows: 0, formatted: 0, carried: None };
        let cursor = grid.cursor_place();
        let moved = self.seen != Some(cursor);
        let scroll = std::mem::take(&mut self.scroll);
        if grid.rows.is_empty() || height == 0 {
            return shown;
        }
        // the window stays on its line, unless its row was let go or is now shorter
        let (first, last) = (grid.first(), grid.last());
        if self.top.row < first || self.top.row > last {
            self.top = Place { row: self.top.row.clamp(first, last), line: 0 };
        }
        if let Some((_, lines)) = self.row(grid, self.top.row, width, &mut formatted) {
            self.top.line = self.top.line.min(lines - 1);
        }
        // the lines of the cursor's field, its row's heading with its first
        let mut field = (Place { row: cursor.0, line: 0 }, 1);
        let mut whole = 0;
        if let Some((laid, lines)) = self.row(grid, cursor.0, width, &mut formatted) {
            let (before, tall) = (laid.before(cursor.1), laid.height_of(cursor.1));
            whole = lines;
            field = match cursor.1 {
                0 => (Place { row: cursor.0, line: 0 }, tall + 1),
                _ => (Place { row: cursor.0, line: before + 1 }, tall),
            };
        }
        // where the field and the window end
        let (start, tall) = field;
        let ends = Place { line: start.line + tall, ..start };
        let end = self.below(grid, self.top, height, width, &mut formatted);
        if self.seen.is_none() {
            // rows only now shown so start at the cursor's, or at its field where that is past a screen of it
            let near = start.line + tall <= height;
            self.top = if near { Place { row: cursor.0, line: 0 } } else { start };
        } else if moved || (scroll == 0 && (ends <= self.top || start >= end)) {
            // the row moved to is brought into view whole, or its field where the row is taller than that, or the field from
            // its first line where that is too
            let (start, tall) = if whole <= height { (Place { row: cursor.0, line: 0 }, whole) } else { field };
            let ends = Place { line: start.line + tall, ..start };
            if start < self.top || tall >= height {
                self.top = start;
            } else if self.below(grid, start, tall - 1, width, &mut formatted) >= end {
                self.top = self.above(grid, ends, height, width, &mut formatted);
            }
        } else if scroll < 0 {
            self.top = self.above(grid, self.top, scroll.unsigned_abs(), width, &mut formatted);
        } else if scroll > 0 {
            self.top = self.below(grid, self.top, scroll.unsigned_abs(), width, &mut formatted);
        }
        // the last line there is stops at the window's foot, and is only looked for where the window reaches it
        if self.below(grid, self.top, height, width, &mut formatted).row > last {
            let foot = Place { row: last + 1, line: 0 };
            let furthest = self.above(grid, foot, height, width, &mut formatted);
            self.top = self.top.min(furthest);
        }
        // a scroll that left the cursor's field off the screen carries it to the nearest one on it
        if !moved && scroll != 0 {
            let end = self.below(grid, self.top, height, width, &mut formatted);
            let nearest = if ends <= self.top {
                Some(self.top)
            } else if start >= end {
                Some(self.above(grid, end, 1, width, &mut formatted))
            } else {
                None
            };
            shown.carried = nearest.and_then(|place| {
                let (laid, _) = self.row(grid, place.row, width, &mut formatted)?;
                Some((place.row, laid.field_at(place.line.saturating_sub(1))))
            });
        }
        // then the lines from the top down, each row's under its heading
        let mut place = self.top;
        while shown.lines.len() < height {
            let mut left = height - shown.lines.len();
            let Some((laid, _)) = self.row(grid, place.row, width, &mut formatted) else { break };
            if place.line == 0 {
                shown.lines.push(heading(grid, grid.number_at(place.row), width, theme));
                left -= 1;
            }
            shown.lines.extend(laid.lines(grid, place.line.saturating_sub(1), left, theme));
            shown.rows += 1;
            place = Place { row: place.row + 1, line: 0 };
        }
        // only what is on screen is kept laid out
        let on_screen = self.top.row..place.row;
        self.laid.retain(|place, _| on_screen.contains(place));
        self.seen = Some(shown.carried.unwrap_or(cursor));
        shown.formatted = formatted;
        shown
    }
}

/// The line over an expanded row: its number, across the pane
///
/// # Arguments
///
/// * `grid` - The grid the row is of
/// * `number` - The row's number
/// * `width` - The width of the pane inside its border
/// * `theme` - What it is drawn in
fn heading(grid: &Grid, number: u64, width: usize, theme: &Theme) -> Line<'static> {
    // what the row is beside another result, or since the last run of a watched query, goes after its number, where there is anything to say of it
    let mark = grid.mark(number).filter(|mark| *mark != ' ').map(|mark| format!("{mark} ")).unwrap_or_default();
    let named = format!("── row {number} {mark}");
    let rule = "─".repeat(width.saturating_sub(named.width()));
    Line::styled(named + &rule, delete_style(theme.fg(Role::Muted), grid.deletes.at(number), theme))
}
