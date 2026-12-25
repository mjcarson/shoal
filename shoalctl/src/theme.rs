//! The colours the UI is drawn in, each by what it means
//!
//! What draws names a [`Role`] and asks the [`Theme`] it is handed for its colour, never a colour itself, which a test here holds every
//! file to. So how the UI looks is one table.
//!
//! The app holds the one theme and hands it to all it draws, each frame. **Nothing kept from one frame to the next holds a colour**, or
//! it would be in the old theme's after another was taken up: keep what a thing is, and style it as it is drawn.
//!
//! Two things that mean something else are two roles even where they are one colour today, so that a theme can part them.
//!
//! The themes there are is [`Builtin`]'s to say, and a user's own are [`Themes`]', each of them a [`Choice`]. How many colours the terminal has is [`Depth`]'s. A theme is brought to that depth
//! once, as it is taken up, and what draws never asks.
//!
//! **What was drawn in no colour gets the theme's at the end of the frame**, by [`Theme::settle`], so a theme with a background of its own
//! needs nothing of what draws.

mod builtin;
mod depth;
mod own;

pub use builtin::Builtin;
pub use depth::Depth;
pub use own::{Choice, DIRECTORY, LOOK, Own, Themes, watch};

use ratatui::buffer::Buffer;
use ratatui::layout::Rect;
use ratatui::style::{Color, Modifier, Style};

/// What a colour is for
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum Role {
    /// What is behind everything, which is the terminal's own where a theme has none
    Background,
    /// What is read: a value, a query, a line of text
    Text,
    /// What is said beside it: a hint, a type, a count, a rule between two columns
    Muted,
    /// The border of what has the keys
    Focus,
    /// The border of what has not
    Border,
    /// What is behind the keys that could come next, and behind the completions
    Overlay,
    /// The border of those keys and of a menu, and the bar the completions scroll by
    OverlayBorder,
    /// A name over or beside what it names: a column, a field, a label
    Header,
    /// What is behind the cell, the row or the entry the cursor is on
    Cursor,
    /// The text the cursor is on, and that under the cursor of what is typed
    OnCursor,
    /// What is behind a selected cell, and the entry the cursor was left on
    Selection,
    /// A null or a hint on that, which its own colour would be lost on
    OnSelection,
    /// What is behind the chosen entry of a list that is open
    Chosen,
    /// The letters of an entry that what was typed matched
    Match,
    /// A key that could come next
    Keys,
    /// What failed, was refused or cannot be
    Error,
    /// What is to be looked at before going on, or did not end as it was to
    Warning,
    /// What went as it was to
    Success,
    /// A value being typed, and the border of a box that asks for one
    Typed,
    /// What is behind the mode's name while keys are actions
    NormalMode,
    /// What is behind it while they are typed
    InsertMode,
    /// The text of a mode's name, and of a tab that is shown or has ended
    OnBadge,
    /// What is behind the name of the tab that is shown
    ActiveTab,
    /// What is behind the name of each other
    OtherTab,
    /// What is behind the button that opens one
    NewTab,
    /// What a `SET` left the session with
    Setting,
    /// The transfers that run, as the status bar counts them
    Transfer,
    /// A value there is none of
    Null,
    /// A cell a watched query's last runs changed, and a row they added
    Changed,
    /// The bars of the values a watched cell had
    Trail,
    /// A cell or a row that is not in the result compared with
    Differs,
    /// An edit that has not landed
    Staged,
    /// An edit or a delete that was refused
    Refused,
    /// An object that is marked
    Marked,
    /// A directory of a bucket
    Directory,
    /// The characters beside the bytes of an object
    Characters,
    /// The bars of a histogram
    Bar,
    /// A key of a JSON object
    JsonKey,
    /// A string in JSON
    JsonText,
    /// A number in JSON
    JsonNumber,
    /// `true`, `false` and `null` in JSON
    JsonLiteral,
    /// A field of a table's partition key
    PartitionKey,
    /// A field of its sort key
    SortKey,
    /// A field a query may filter by
    Filter,
    /// A word of SHQL's or of shoalctl's own in a query
    Keyword,
    /// A literal in one
    Value,
    /// An operator, a bracket or a separator in one
    Punctuation,
    /// A word in one where a field is to be named, that the table has no field of
    Unknown,
    /// What marks a session that can write
    Writes,
}

impl Role {
    /// Every role, in the order they are declared in
    pub const ALL: [Role; 49] = [
        Role::Background,
        Role::Text,
        Role::Muted,
        Role::Focus,
        Role::Border,
        Role::Overlay,
        Role::OverlayBorder,
        Role::Header,
        Role::Cursor,
        Role::OnCursor,
        Role::Selection,
        Role::OnSelection,
        Role::Chosen,
        Role::Match,
        Role::Keys,
        Role::Error,
        Role::Warning,
        Role::Success,
        Role::Typed,
        Role::NormalMode,
        Role::InsertMode,
        Role::OnBadge,
        Role::ActiveTab,
        Role::OtherTab,
        Role::NewTab,
        Role::Setting,
        Role::Transfer,
        Role::Null,
        Role::Changed,
        Role::Trail,
        Role::Differs,
        Role::Staged,
        Role::Refused,
        Role::Marked,
        Role::Directory,
        Role::Characters,
        Role::Bar,
        Role::JsonKey,
        Role::JsonText,
        Role::JsonNumber,
        Role::JsonLiteral,
        Role::PartitionKey,
        Role::SortKey,
        Role::Filter,
        Role::Keyword,
        Role::Value,
        Role::Punctuation,
        Role::Unknown,
        Role::Writes,
    ];

    /// The role's name, as a file or a message has it
    #[must_use]
    pub fn name(self) -> &'static str {
        match self {
            Role::Background => "background",
            Role::Text => "text",
            Role::Muted => "muted",
            Role::Focus => "focus",
            Role::Border => "border",
            Role::Overlay => "overlay",
            Role::OverlayBorder => "overlay_border",
            Role::Header => "header",
            Role::Cursor => "cursor",
            Role::OnCursor => "on_cursor",
            Role::Selection => "selection",
            Role::OnSelection => "on_selection",
            Role::Chosen => "chosen",
            Role::Match => "match",
            Role::Keys => "keys",
            Role::Error => "error",
            Role::Warning => "warning",
            Role::Success => "success",
            Role::Typed => "typed",
            Role::NormalMode => "normal_mode",
            Role::InsertMode => "insert_mode",
            Role::OnBadge => "on_badge",
            Role::ActiveTab => "active_tab",
            Role::OtherTab => "other_tab",
            Role::NewTab => "new_tab",
            Role::Setting => "setting",
            Role::Transfer => "transfer",
            Role::Null => "null",
            Role::Changed => "changed",
            Role::Trail => "trail",
            Role::Differs => "differs",
            Role::Staged => "staged",
            Role::Refused => "refused",
            Role::Marked => "marked",
            Role::Directory => "directory",
            Role::Characters => "characters",
            Role::Bar => "bar",
            Role::JsonKey => "json_key",
            Role::JsonText => "json_text",
            Role::JsonNumber => "json_number",
            Role::JsonLiteral => "json_literal",
            Role::PartitionKey => "partition_key",
            Role::SortKey => "sort_key",
            Role::Filter => "filter",
            Role::Keyword => "keyword",
            Role::Value => "value",
            Role::Punctuation => "punctuation",
            Role::Unknown => "unknown",
            Role::Writes => "writes",
        }
    }

    /// Find one by its name
    ///
    /// # Arguments
    ///
    /// * `name` - The name
    #[must_use]
    pub fn named(name: &str) -> Option<Self> {
        Self::ALL.into_iter().find(|role| role.name() == name)
    }

    /// The colour it has in the theme the UI starts with
    fn usual(self) -> Color {
        match self {
            Role::Background => Color::Reset,
            Role::Text => Color::White,
            Role::Muted => Color::DarkGray,
            Role::Focus => Color::Cyan,
            Role::Border => Color::DarkGray,
            Role::Overlay => Color::Rgb(60, 60, 60),
            Role::OverlayBorder => Color::Gray,
            Role::Header => Color::Cyan,
            Role::Cursor => Color::Cyan,
            Role::OnCursor => Color::Black,
            Role::Selection => Color::DarkGray,
            Role::OnSelection => Color::Gray,
            Role::Chosen => Color::Rgb(90, 90, 120),
            Role::Match => Color::Yellow,
            Role::Keys => Color::Yellow,
            Role::Error => Color::Red,
            Role::Warning => Color::Yellow,
            Role::Success => Color::Green,
            Role::Typed => Color::Yellow,
            Role::NormalMode => Color::Blue,
            Role::InsertMode => Color::Green,
            Role::OnBadge => Color::Black,
            Role::ActiveTab => Color::Blue,
            Role::OtherTab => Color::DarkGray,
            Role::NewTab => Color::Green,
            Role::Setting => Color::Magenta,
            Role::Transfer => Color::Cyan,
            Role::Null => Color::DarkGray,
            Role::Changed => Color::Green,
            Role::Trail => Color::Green,
            Role::Differs => Color::Magenta,
            Role::Staged => Color::Yellow,
            Role::Refused => Color::Red,
            Role::Marked => Color::Yellow,
            Role::Directory => Color::Blue,
            Role::Characters => Color::Green,
            Role::Bar => Color::Cyan,
            Role::JsonKey => Color::Cyan,
            Role::JsonText => Color::Green,
            Role::JsonNumber => Color::Yellow,
            Role::JsonLiteral => Color::Magenta,
            Role::PartitionKey => Color::Yellow,
            Role::SortKey => Color::Cyan,
            Role::Filter => Color::Green,
            Role::Keyword => Color::Magenta,
            // the terminal's plain blue is hard to read on black
            Role::Value => Color::LightBlue,
            Role::Punctuation => Color::DarkGray,
            Role::Unknown => Color::Red,
            Role::Writes => Color::Magenta,
        }
    }
}

/// A colour for each role
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Theme {
    /// The colours, each at its role's place
    colours: [Color; Role::ALL.len()],
    /// What the terminal's own sixteen are drawn as, in the order it numbers them, or as they are if there is none
    terminal: Option<[Color; 16]>,
    /// Whether nothing is drawn in colour, so that what one would tell apart is told by bold and reverse
    colourless: bool,
}

impl Default for Theme {
    /// The colours for a dark terminal, which are its own sixteen but for what is behind an overlay and a chosen entry
    fn default() -> Self {
        Self { colours: Role::ALL.map(Role::usual), terminal: None, colourless: false }
    }
}

impl Theme {
    /// The colour of a role
    ///
    /// # Arguments
    ///
    /// * `role` - The role
    #[must_use]
    pub fn colour(&self, role: Role) -> Color {
        self.colours[role as usize]
    }

    /// Whether nothing is drawn in colour
    #[must_use]
    pub fn colourless(&self) -> bool {
        self.colourless
    }

    /// Text in the colour of a role
    ///
    /// # Arguments
    ///
    /// * `role` - The text's role
    #[must_use]
    pub fn fg(&self, role: Role) -> Style {
        let style = Style::new().fg(self.colour(role));
        // with no colour, what stands out by one is bold: what has the keys, a name, a match, a key and a query's keywords
        let stands_out = matches!(role, Role::Focus | Role::Writes | Role::Typed | Role::Header | Role::Match | Role::Keys | Role::Keyword);
        if self.colourless && stands_out { style.add_modifier(Modifier::BOLD) } else { style }
    }

    /// Text in the colour of one role on that of another
    ///
    /// # Arguments
    ///
    /// * `text` - The text's role
    /// * `behind` - The role of what is behind it
    #[must_use]
    pub fn on(&self, text: Role, behind: Role) -> Style {
        self.behind(Style::new().fg(self.colour(text)), behind)
    }

    /// A style with the colour of a role behind it
    ///
    /// # Arguments
    ///
    /// * `style` - The style
    /// * `role` - The role of what is behind it
    #[must_use]
    pub fn behind(&self, style: Style, role: Role) -> Style {
        let style = style.bg(self.colour(role));
        match role {
            _ if !self.colourless => style,
            // what is only set off from the rest has a border, or a neighbour that is marked
            Role::Background | Role::Overlay | Role::OtherTab => style,
            // the cursor is told from what is selected around it
            Role::Selection => style.add_modifier(Modifier::REVERSED),
            _ => style.add_modifier(Modifier::REVERSED | Modifier::BOLD),
        }
    }

    /// Give what was drawn in no colour the theme's own text and background, once everything of a frame is drawn
    ///
    /// # Arguments
    ///
    /// * `buffer` - What was drawn
    pub fn settle(&self, buffer: &mut Buffer) {
        let (text, background) = (self.colour(Role::Text), self.colour(Role::Background));
        // the terminal's own background has the terminal's own text on it
        if background == Color::Reset && !self.colourless {
            return;
        }
        for cell in &mut buffer.content {
            // with no colour both are none, whatever something drew in one
            if self.colourless || cell.fg == Color::Reset {
                cell.fg = text;
            }
            if self.colourless || cell.bg == Color::Reset {
                cell.bg = background;
            }
        }
    }

    /// Draw what was drawn in the terminal's own sixteen colours in the theme's, for what knows of no theme
    ///
    /// # Arguments
    ///
    /// * `buffer` - What was drawn
    /// * `area` - Where that is
    pub fn translate(&self, buffer: &mut Buffer, area: Rect) {
        let own = |colour: Color| match (self.terminal, depth::place(colour)) {
            (Some(terminal), Some(place)) => terminal[place],
            _ => colour,
        };
        for at in area.intersection(buffer.area).positions() {
            let cell = &mut buffer[at];
            // a bar of colour is told by reverse where there is none
            if self.colourless && cell.bg != Color::Reset {
                cell.modifier |= Modifier::REVERSED;
            }
            (cell.fg, cell.bg) = (own(cell.fg), own(cell.bg));
        }
    }

    /// The same theme with another colour for a role
    ///
    /// # Arguments
    ///
    /// * `role` - The role
    /// * `colour` - Its colour
    #[must_use]
    pub fn with(mut self, role: Role, colour: Color) -> Self {
        self.colours[role as usize] = colour;
        self
    }

    /// The same theme as it is drawn: with the user's own for what marks a session that can write, in the colours the terminal has
    ///
    /// # Arguments
    ///
    /// * `accent` - The user's own, if their settings name one
    /// * `depth` - How many colours the terminal has
    #[must_use]
    pub fn worn(self, accent: Option<Color>, depth: Depth) -> Self {
        let theme = match accent {
            Some(accent) => self.with(Role::Writes, accent),
            None => self,
        };
        theme.at(depth)
    }
}

#[cfg(test)]
mod tests {
    use super::{Builtin, Depth, Role, Theme};
    use ratatui::buffer::Buffer;
    use ratatui::layout::Rect;
    use ratatui::style::{Color, Modifier};
    use std::collections::HashSet;
    use std::path::{Path, PathBuf};

    /// The files that may name a colour: the theme's, the two the `accent` setting is read and kept in, and the tests of images' pixels
    const MAY: [&str; 7] = ["theme.rs", "theme/builtin.rs", "theme/depth.rs", "theme/own.rs", "guard.rs", "settings.rs", "images.rs"];

    /// The methods ratatui has for a colour by name, each also with `on_` before it
    const NAMED: [&str; 16] = [
        "black", "red", "green", "yellow", "blue", "magenta", "cyan", "gray", "dark_gray", "light_red", "light_green", "light_yellow",
        "light_blue", "light_magenta", "light_cyan", "white",
    ];

    /// Every source file under a directory
    ///
    /// # Arguments
    ///
    /// * `directory` - The directory
    fn sources(directory: &Path) -> Vec<PathBuf> {
        let entries = std::fs::read_dir(directory).expect("the source is there").map(|entry| entry.expect("an entry").path());
        entries.flat_map(|path| if path.is_dir() { sources(&path) } else { vec![path] }).collect()
    }

    /// Whether a line of source names a colour, by ratatui's type or by a method of a colour's name
    ///
    /// # Arguments
    ///
    /// * `line` - The line
    fn names_a_colour(line: &str) -> bool {
        // what a comment says draws nothing
        let code = line.split("//").next().unwrap_or_default();
        let mut words = code.split(|c: char| !c.is_alphanumeric() && c != '_');
        let typed = words.any(|word| word == "Color");
        typed || NAMED.iter().any(|name| code.contains(&format!(".{name}()")) || code.contains(&format!(".on_{name}()")))
    }

    /// No component names a colour but by its role, nor does anything else that draws
    #[test]
    fn only_a_theme_names_a_colour() {
        let root = Path::new(env!("CARGO_MANIFEST_DIR")).join("src");
        let files = sources(&root);
        // the components are read, not only what is beside them
        assert!(files.iter().filter(|path| path.starts_with(root.join("components"))).count() > 30);
        let mut named = Vec::new();
        for path in files {
            let within = path.strip_prefix(&root).expect("it is under the source");
            if MAY.iter().any(|may| within == Path::new(may)) {
                continue;
            }
            let source = std::fs::read_to_string(&path).expect("the source is read");
            let lines = source.lines().enumerate().filter(|(_, line)| names_a_colour(line));
            named.extend(lines.map(|(at, line)| format!("src/{}:{}: {}", within.display(), at + 1, line.trim())));
        }
        assert!(named.is_empty(), "a colour is named by its role, from a theme:\n{}", named.join("\n"));
    }

    /// What is looked for is found, and what only reads like it is not
    #[test]
    fn a_colour_is_told_by_its_name() {
        for named in ["fg(Color::Red)", "border: Color,", "\"a\".red()", "line.on_dark_gray()"] {
            assert!(names_a_colour(named), "{named}");
        }
        for not in ["// a Color", "theme.colour(role)", "is_red()", "Colorful"] {
            assert!(!names_a_colour(not), "{not}");
        }
    }

    /// Each role has a place and a name of its own
    #[test]
    fn a_role_is_none_other() {
        for (at, role) in Role::ALL.into_iter().enumerate() {
            assert_eq!(role as usize, at, "{}", role.name());
        }
        assert_eq!(Role::ALL.map(Role::name).into_iter().collect::<HashSet<_>>().len(), Role::ALL.len());
    }

    /// What is drawn in no colour is given the theme's, and what is drawn in the terminal's sixteen its own of them, where asked to
    #[test]
    fn what_knows_of_no_theme_is_drawn_in_it() {
        let area = Rect::new(0, 0, 3, 1);
        let drawn = || {
            let mut buffer = Buffer::empty(area);
            buffer[(0, 0)].set_fg(Color::Cyan);
            buffer[(1, 0)].set_fg(Color::Black).set_bg(Color::LightRed);
            buffer
        };
        let nord = Builtin::Nord.theme();
        let (text, background) = (nord.colour(Role::Text), nord.colour(Role::Background));
        let mut buffer = drawn();
        nord.translate(&mut buffer, area);
        nord.settle(&mut buffer);
        assert_eq!((buffer[(0, 0)].fg, buffer[(0, 0)].bg), (nord.colour(Role::Header), background));
        assert_eq!(buffer[(1, 0)].fg, background);
        assert!(matches!(buffer[(1, 0)].bg, Color::Rgb(..)) && buffer[(1, 0)].bg != background);
        assert_eq!((buffer[(2, 0)].fg, buffer[(2, 0)].bg), (text, background));
        // the default is the terminal's own, and leaves both as they are
        let mut buffer = drawn();
        Theme::default().translate(&mut buffer, area);
        Theme::default().settle(&mut buffer);
        assert_eq!(buffer, drawn());
        // with no colour a bar of one is reversed
        let mut buffer = drawn();
        let none = Theme::default().at(Depth::None);
        none.translate(&mut buffer, area);
        none.settle(&mut buffer);
        assert!(buffer.content.iter().all(|cell| (cell.fg, cell.bg) == (Color::Reset, Color::Reset)));
        assert_eq!([0, 1, 2].map(|x| buffer[(x, 0)].modifier.contains(Modifier::REVERSED)), [false, true, false]);
    }

    /// A theme with another colour for a role has every other role's as it was
    #[test]
    fn one_role_is_changed_alone() {
        let changed = Theme::default().with(Role::Writes, Color::Rgb(1, 2, 3));
        for role in Role::ALL {
            let wanted = if role == Role::Writes { Color::Rgb(1, 2, 3) } else { Theme::default().colour(role) };
            assert_eq!(changed.colour(role), wanted, "{}", role.name());
        }
    }
}
