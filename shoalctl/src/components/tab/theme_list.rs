//! The list of the themes, drawn under the query box
//!
//! What is typed is matched against each one's name and what it is. **The UI is drawn in the theme under the cursor while the list is
//! open**, which the app sees to by asking [`ThemeList::found`] as each frame begins: so however the list is closed, what is drawn next
//! is in the theme that was kept, and nothing has to be put back.
//!
//! A user's own themes are after those that come with the UI, each with what is wrong with its file under the list while the cursor is on it.

use ratatui::{
    Frame,
    layout::Rect,
    style::Style,
    text::{Line, Span},
    widgets::{Block, Borders, Clear, Paragraph},
};
use unicode_width::UnicodeWidthStr;

use super::TypedText;
use super::grid::{cut, pad};
use super::history_search::{NARROWEST, ROWS, fitted};
use crate::history::ranked;
use crate::keymap::Action;
use crate::theme::{Builtin, Choice, Role, Theme, Themes};

/// The rows the list takes beside those of its themes: its borders, what is typed, and what is said of the one under the cursor
const AROUND: usize = 4;

/// How many of the mistakes of a theme's file are told at once
const TOLD: usize = 4;

/// What is typed after
const SEARCH: &str = "search: ";

/// The keys the list names, as the user has them bound
#[derive(Debug, Clone, Default)]
pub struct ThemeKeys {
    /// Keeps the theme under the cursor
    pub keep: Option<String>,
    /// Goes back to the one there was
    pub close: Option<String>,
}

/// A theme as the list has it
#[derive(Debug, Clone)]
struct Entry {
    /// The theme
    choice: Choice,
    /// What it is, in a few words
    told: String,
    /// What is wrong with its file, if it is one of the user's own
    mistakes: Vec<String>,
    /// Whether there is anything to draw it in
    drawable: bool,
}

/// The themes, open over whatever is under the query box
#[derive(Debug, Clone)]
pub struct ThemeList {
    /// The theme that is kept unless another is
    kept: Choice,
    /// What is typed
    typed: TypedText,
    /// Every theme, those that come with the UI first
    all: Vec<Entry>,
    /// The place in `all` of each that matches what is typed, best first
    found: Vec<usize>,
    /// The place in `found` of the one under the cursor
    cursor: usize,
    /// The place in `found` of the first that is drawn
    top: usize,
}

/// Every theme there is, those that come with the UI first
///
/// # Arguments
///
/// * `themes` - The user's own
fn entries(themes: &Themes) -> Vec<Entry> {
    let builtin = Builtin::ALL.map(|theme| Entry { choice: theme.into(), told: theme.told().to_owned(), mistakes: Vec::new(), drawable: true });
    let own = themes.all().iter().map(|own| Entry {
        choice: Choice::Own(own.name().to_owned()),
        told: own.told(),
        mistakes: own.mistakes().to_vec(),
        drawable: own.drawable(),
    });
    builtin.into_iter().chain(own).collect()
}

impl ThemeList {
    /// Open the list with the cursor on the theme there is
    ///
    /// # Arguments
    ///
    /// * `kept` - That theme
    /// * `themes` - The user's own themes
    #[must_use]
    pub fn new(kept: &Choice, themes: &Themes) -> Self {
        let mut list = ThemeList { kept: kept.clone(), typed: TypedText::default(), all: entries(themes), found: Vec::new(), cursor: 0, top: 0 };
        list.search();
        list
    }

    /// The theme under the cursor, if any matches what is typed and there is anything to draw it in
    #[must_use]
    pub fn found(&self) -> Option<Choice> {
        self.under().filter(|entry| entry.drawable).map(|entry| entry.choice.clone())
    }

    /// The entry under the cursor, if any matches what is typed
    fn under(&self) -> Option<&Entry> {
        self.found.get(self.cursor).map(|place| &self.all[*place])
    }

    /// Take up the user's own themes as they were read again, the cursor staying on the theme it is on
    ///
    /// # Arguments
    ///
    /// * `themes` - Those themes
    pub fn renew(&mut self, themes: &Themes) {
        let on = self.under().map(|entry| entry.choice.clone());
        self.all = entries(themes);
        self.search();
        // one whose file is gone leaves the cursor where a search puts it
        if let Some(at) = self.found.iter().position(|place| Some(&self.all[*place].choice) == on.as_ref()) {
            self.cursor = at;
        }
    }

    /// A theme's name and what it is, as they are matched and drawn
    ///
    /// # Arguments
    ///
    /// * `entry` - The theme
    fn text(&self, entry: &Entry) -> String {
        // the names are lined up, which what each is then is too
        let widest = self.all.iter().map(|entry| entry.choice.name().width()).max().unwrap_or(0);
        format!("{}  {}", pad(entry.choice.name().to_owned(), widest, false), entry.told)
    }

    /// Move the cursor, held to the themes found
    ///
    /// # Arguments
    ///
    /// * `down` - The themes to move down by, or up if negative
    pub fn step(&mut self, down: isize) {
        self.cursor = self.cursor.saturating_add_signed(down).min(self.found.len().saturating_sub(1));
    }

    /// Type a character, and search again
    ///
    /// # Arguments
    ///
    /// * `c` - The character
    pub fn type_char(&mut self, c: char) {
        self.typed.type_char(c);
        self.search();
    }

    /// Do what an action does to what is typed, returning whether it is an action of text
    ///
    /// # Arguments
    ///
    /// * `action` - The action to do
    pub fn edit(&mut self, action: Action) -> bool {
        let edited = self.typed.edit(action);
        // moving the cursor in it finds nothing else
        if edited == Some(true) {
            self.search();
        }
        edited.is_some()
    }

    /// Find the themes that match what is typed, the best of them under the cursor, or the one there is where nothing is typed
    fn search(&mut self) {
        let texts: Vec<(usize, String)> = self.all.iter().map(|entry| self.text(entry)).enumerate().collect();
        let found = ranked(self.typed.text(), texts.iter(), |(_, text)| text);
        self.found = found.into_iter().map(|(place, _)| *place).collect();
        let kept = self.found.iter().position(|place| self.all[*place].choice == self.kept);
        self.cursor = kept.filter(|_| self.typed.text().trim().is_empty()).unwrap_or(0);
        self.top = 0;
    }

    /// Draw the list under the query box, over whatever is there
    ///
    /// # Arguments
    ///
    /// * `frame` - The frame to draw on
    /// * `query` - Where the query box is
    /// * `keys` - The keys to name
    /// * `theme` - What it is drawn in
    pub fn draw(&mut self, frame: &mut Frame, query: Rect, keys: &ThemeKeys, theme: &Theme) {
        // as tall as what it found, as far as the screen goes
        let under = Rect { y: query.bottom(), height: frame.area().bottom().saturating_sub(query.bottom()), ..query };
        // and what is wrong with the theme under the cursor, which the themes make room for
        let wrong = self.wrong();
        let around = AROUND + wrong.len();
        let rows = self.found.len().clamp(1, ROWS).min(usize::from(under.height).saturating_sub(around));
        let area = Rect { height: under.height.min(u16::try_from(rows + around).unwrap_or(u16::MAX)), ..under };
        // the window follows the cursor
        self.top = self.top.clamp((self.cursor + 1).saturating_sub(rows.max(1)), self.cursor);
        let title = format!(" Themes ({} found) ", self.found.len());
        let block = Block::default()
            .borders(Borders::ALL)
            .border_style(theme.fg(Role::Focus))
            .title(cut(&title, false, usize::from(area.width).saturating_sub(2)));
        let inner = block.inner(area);
        let width = usize::from(inner.width);
        let mut lines = vec![Line::from(vec![Span::styled(SEARCH, theme.fg(Role::Muted)), Span::raw(self.typed.text().to_owned())])];
        let shown = self.found.iter().enumerate().skip(self.top).take(rows);
        lines.extend(shown.map(|(at, found)| self.row(&self.all[*found], at == self.cursor, width, theme)));
        // with none to show, the row there is says so
        if self.found.is_empty() {
            lines.push(Line::styled("no theme matches this", theme.fg(Role::Muted)));
        }
        lines.extend(wrong.iter().map(|mistake| Line::styled(cut(mistake, false, width), theme.fg(Role::Error))));
        let (foot, role) = self.foot(keys, theme);
        lines.push(Line::styled(cut(&foot, false, width), theme.fg(role)));
        frame.render_widget(Clear, area);
        frame.render_widget(Paragraph::new(lines).block(block), area);
        // the cursor is where the next character goes, or at the edge once that is past it
        let before = SEARCH.len() + self.typed.text()[..self.typed.cursor()].width();
        let column = u16::try_from(before).unwrap_or(u16::MAX).min(inner.width.saturating_sub(1));
        if inner.height > 0 {
            frame.set_cursor_position((inner.x + column, inner.y));
        }
    }

    /// Say what is wrong with the file of the theme under the cursor, a line a mistake
    fn wrong(&self) -> Vec<String> {
        let mistakes = self.under().map(|entry| entry.mistakes.as_slice()).unwrap_or_default();
        // an error of the file's own layout may be of several lines
        let line = |mistake: &String| format!("✗ {}", mistake.split_whitespace().collect::<Vec<_>>().join(" "));
        let mut wrong: Vec<String> = mistakes.iter().take(TOLD).map(line).collect();
        if mistakes.len() > TOLD {
            wrong.push(format!("  and {} more, which the log has once it is kept", mistakes.len() - TOLD));
        }
        wrong
    }

    /// Say what can be done with the theme under the cursor, or that none is seen, and what it is said as
    ///
    /// # Arguments
    ///
    /// * `keys` - The keys to name
    /// * `theme` - What the UI is drawn in
    fn foot(&self, keys: &ThemeKeys, theme: &Theme) -> (String, Role) {
        if theme.colourless() {
            return ("`NO_COLOR` is set, so no theme is drawn in colour".to_owned(), Role::Warning);
        }
        let Some(found) = self.found() else {
            // one that cannot be drawn is not one that nothing matches
            let why = if self.under().is_some() { "it cannot be drawn until its file is right" } else { "" };
            return (why.to_owned(), Role::Muted);
        };
        // an action with no key bound to it is not offered
        let offer = |key: &Option<String>, does: &str| key.as_ref().map(|key| format!("{key} {does}"));
        let lasting = format!("`theme: {}` in the config keeps it for good", found.name());
        let offers = [offer(&keys.keep, "keeps it for this session"), offer(&keys.close, "goes back"), Some(lasting)];
        (offers.into_iter().flatten().collect::<Vec<_>>().join(", "), Role::Muted)
    }

    /// Draw one theme as a line: its name and what it is with what matched in bold, and whether it is the one there is
    ///
    /// # Arguments
    ///
    /// * `entry` - The theme
    /// * `chosen` - Whether the cursor is on it
    /// * `width` - The columns there are
    /// * `theme` - What it is drawn in
    fn row(&self, entry: &Entry, chosen: bool, width: usize, theme: &Theme) -> Line<'static> {
        let said = if entry.choice == self.kept { "  in use" } else { "        " };
        let said = if width >= NARROWEST + said.width() { said } else { "" };
        let base = if chosen { theme.on(Role::Text, Role::Chosen) } else { Style::default() };
        let mut spans = fitted(self.typed.text(), &self.text(entry), width - said.width(), base, theme);
        // one with mistakes is seen without the cursor on it
        if !entry.mistakes.is_empty() && !chosen {
            spans.iter_mut().for_each(|span| span.style = span.style.fg(theme.colour(Role::Error)));
        }
        spans.push(Span::styled(said, if chosen { base } else { base.fg(theme.colour(Role::Muted)) }));
        Line::from(spans)
    }
}
