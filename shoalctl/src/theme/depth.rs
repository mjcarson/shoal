//! How many colours a terminal has, and a theme brought to them
//!
//! A colour the terminal has no more of is drawn in the nearest it has. **At 256 the first sixteen are never chosen**, since a user's
//! terminal has colours of its own for them, and a theme's grey may be anything there. At sixteen there is nothing else, so there a
//! colour is the nearest that can still be read against what it is drawn on.

use ratatui::style::Color;

use super::{Role, Theme};

/// The sixteen colours a terminal names, in the order it numbers them
const NAMED: [Color; 16] = [
    Color::Black,
    Color::Red,
    Color::Green,
    Color::Yellow,
    Color::Blue,
    Color::Magenta,
    Color::Cyan,
    Color::Gray,
    Color::DarkGray,
    Color::LightRed,
    Color::LightGreen,
    Color::LightYellow,
    Color::LightBlue,
    Color::LightMagenta,
    Color::LightCyan,
    Color::White,
];

/// What xterm draws those as, which a user's terminal may not
const USUAL: [[u8; 3]; 16] = [
    [0, 0, 0],
    [205, 0, 0],
    [0, 205, 0],
    [205, 205, 0],
    [0, 0, 238],
    [205, 0, 205],
    [0, 205, 205],
    [229, 229, 229],
    [127, 127, 127],
    [255, 0, 0],
    [0, 255, 0],
    [255, 255, 0],
    [92, 92, 255],
    [255, 0, 255],
    [0, 255, 255],
    [255, 255, 255],
];

/// The levels each part of a colour has in the cube of 216 that the 256 have
const LEVELS: [u8; 6] = [0, 95, 135, 175, 215, 255];

/// The least contrast that text to be read has with what is behind it, as WCAG's AA asks
pub(super) const READ: f64 = 4.5;

/// The least that what is only to be seen has, such as a hint or a border
pub(super) const SEEN: f64 = 3.0;

/// How many colours a terminal has
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub enum Depth {
    /// None are to be drawn, as `NO_COLOR` asks
    None,
    /// The sixteen it names
    Sixteen,
    /// Those and 240 more, by their number
    Indexed,
    /// Any, by its red, green and blue
    #[default]
    True,
}

impl Depth {
    /// How many the terminal this runs in has, as its environment says
    #[must_use]
    pub fn of_terminal() -> Self {
        let said = |name| std::env::var(name).unwrap_or_default();
        Self::of(&said("NO_COLOR"), &said("COLORTERM"), &said("TERM"))
    }

    /// How many a terminal has, by what three variables say, each empty where it is not set
    ///
    /// # Arguments
    ///
    /// * `no_color` - `NO_COLOR`, which asks for none whatever it is set to
    /// * `colorterm` - `COLORTERM`
    /// * `term` - `TERM`
    #[must_use]
    pub fn of(no_color: &str, colorterm: &str, term: &str) -> Self {
        if !no_color.is_empty() {
            return Depth::None;
        }
        if ["truecolor", "24bit"].iter().any(|name| colorterm.contains(name)) || term.ends_with("-direct") {
            return Depth::True;
        }
        // one that says nothing of either is not to be sent what it may not read
        if [colorterm, term].iter().any(|said| said.contains("256color")) { Depth::Indexed } else { Depth::Sixteen }
    }
}

/// The place of a colour among the terminal's sixteen, if it is one of them
///
/// # Arguments
///
/// * `colour` - The colour
pub(super) fn place(colour: Color) -> Option<usize> {
    match colour {
        Color::Indexed(index) => Some(usize::from(index)).filter(|place| *place < NAMED.len()),
        _ => NAMED.iter().position(|named| *named == colour),
    }
}

/// The red, green and blue of a colour, as xterm draws one that is named, and none for the terminal's own
///
/// # Arguments
///
/// * `colour` - The colour
pub(super) fn parts(colour: Color) -> Option<[u8; 3]> {
    match colour {
        Color::Rgb(red, green, blue) => Some([red, green, blue]),
        // the last 24 are greys, and those before them the cube
        Color::Indexed(index @ 232..) => Some([8 + 10 * (index - 232); 3]),
        Color::Indexed(index @ 16..) => {
            let at = usize::from(index - 16);
            Some([LEVELS[at / 36], LEVELS[at / 6 % 6], LEVELS[at % 6]])
        }
        _ => place(colour).map(|place| USUAL[place]),
    }
}

/// How far one colour is from another
///
/// # Arguments
///
/// * `one` - The one
/// * `other` - The other
fn distance(one: [u8; 3], other: [u8; 3]) -> u32 {
    one.iter().zip(other).map(|(one, other)| u32::from(one.abs_diff(other)).pow(2)).sum()
}

/// How light a colour is, from 0 to 1, as WCAG reckons it
///
/// # Arguments
///
/// * `parts` - Its red, green and blue
fn luminance(parts: [u8; 3]) -> f64 {
    let [red, green, blue] = parts.map(|part| {
        let part = f64::from(part) / 255.0;
        if part <= 0.04045 { part / 12.92 } else { ((part + 0.055) / 1.055).powf(2.4) }
    });
    0.2126 * red + 0.7152 * green + 0.0722 * blue
}

/// The contrast of two colours, from 1 for one colour twice to 21 for black and white
///
/// The terminal's own is taken to be black, as a dark terminal's is.
///
/// # Arguments
///
/// * `one` - The one
/// * `other` - The other
pub(super) fn contrast(one: Color, other: Color) -> f64 {
    let [one, other] = [one, other].map(|colour| luminance(parts(colour).unwrap_or([0; 3])) + 0.05);
    one.max(other) / one.min(other)
}

/// The nearest of the 256 to a colour, but for the sixteen that are the user's
///
/// # Arguments
///
/// * `colour` - The colour
fn indexed(colour: Color) -> Color {
    let Color::Rgb(red, green, blue) = colour else { return colour };
    let far = |index: &u8| parts(Color::Indexed(*index)).map_or(u32::MAX, |parts| distance(parts, [red, green, blue]));
    (16..=u8::MAX).min_by_key(far).map_or(colour, Color::Indexed)
}

/// The nearest of the sixteen to a colour that has a contrast with each of some others, or that with the most if none has
///
/// # Arguments
///
/// * `colour` - The colour, which is left as it is if it is one of them already
/// * `against` - The others
/// * `least` - The contrast
/// * `taken` - Those it is not to be, since it is to be told from them
fn sixteenth(colour: Color, against: &[Color], least: f64, taken: &[Color]) -> Color {
    let Some(wanted) = parts(colour).filter(|_| place(colour).is_none()) else { return colour };
    let worst = |named: Color| against.iter().map(|other| contrast(named, *other)).fold(f64::INFINITY, f64::min);
    let far = |named: &Color| parts(*named).map_or(u32::MAX, |parts| distance(parts, wanted));
    let free = NAMED.into_iter().filter(|named| !taken.contains(named));
    let clear = free.clone().filter(|named| worst(*named) >= least).min_by_key(far);
    clear.or_else(|| free.max_by(|one, other| worst(*one).total_cmp(&worst(*other)))).unwrap_or(colour)
}

impl Theme {
    /// The same theme in the colours a terminal has
    ///
    /// # Arguments
    ///
    /// * `depth` - How many those are
    #[must_use]
    pub fn at(mut self, depth: Depth) -> Self {
        match depth {
            Depth::True => {}
            Depth::Indexed => {
                self.colours = self.colours.map(indexed);
                self.terminal = self.terminal.map(|terminal| terminal.map(indexed));
            }
            Depth::Sixteen => self.name(),
            Depth::None => {
                self.colours = [Color::Reset; Role::ALL.len()];
                self.terminal = Some([Color::Reset; NAMED.len()]);
                self.colourless = true;
            }
        }
        self
    }

    /// Bring every role to one of the sixteen, each still read against what it is drawn on
    fn name(&mut self) {
        // everything is drawn on the background, and the text on whatever is behind it
        let background = sixteenth(self.colour(Role::Background), &[], SEEN, &[]);
        let text = sixteenth(self.colour(Role::Text), &[background], READ, &[]);
        let overlay = sixteenth(self.colour(Role::Overlay), &[text], READ, &[]);
        // what marks an entry is not to be the colour of those it is among, nor the cursor's that of what is selected around it.
        // the terminal's own background is most often black, and red is what went wrong
        let own = if background == Color::Reset { Color::Black } else { background };
        let among = [background, overlay, own, Color::Red, Color::LightRed];
        let marks = [Role::Chosen, Role::Selection, Role::OtherTab].map(|role| sixteenth(self.colour(role), &[text], READ, &among));
        let cursor = sixteenth(self.colour(Role::Cursor), &[background], SEEN, &[&among[..], &marks[..]].concat());
        for role in Role::ALL {
            let colour = self.colour(role);
            self.colours[role as usize] = match role {
                Role::Background => background,
                Role::Text => text,
                Role::Overlay => overlay,
                Role::Chosen => marks[0],
                Role::Selection => marks[1],
                Role::OtherTab => marks[2],
                Role::Cursor => cursor,
                Role::OnCursor | Role::OnBadge | Role::OnSelection => colour,
                _ => sixteenth(colour, &[background], SEEN, &[]),
            };
        }
        // what is on another colour than the background goes by that, once it is known
        let badges = [Role::NormalMode, Role::InsertMode, Role::ActiveTab, Role::NewTab, Role::Writes, Role::Success, Role::Warning, Role::Error];
        let cursors = [Role::Cursor, Role::Staged, Role::Refused, Role::Typed];
        for (role, behind) in [(Role::OnBadge, &badges[..]), (Role::OnCursor, &cursors[..]), (Role::OnSelection, &[Role::Selection][..])] {
            let behind: Vec<Color> = behind.iter().map(|role| self.colour(*role)).collect();
            self.colours[role as usize] = sixteenth(self.colour(role), &behind, READ, &[]);
        }
        self.terminal = self.terminal.map(|terminal| {
            let mut named = terminal.map(|colour| sixteenth(colour, &[background], SEEN, &[]));
            // the first is the background's own, which is drawn on the others
            named[0] = background;
            named
        });
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::theme::Builtin;
    use ratatui::style::Modifier;

    /// What each of the three variables says of a terminal, the first that says anything deciding
    #[test]
    fn a_terminals_depth_is_read_from_its_environment() {
        let said = [
            (("", "truecolor", "xterm-256color"), Depth::True),
            (("", "24bit", ""), Depth::True),
            (("", "", "xterm-direct"), Depth::True),
            (("", "", "xterm-256color"), Depth::Indexed),
            (("", "", "tmux-256color"), Depth::Indexed),
            (("", "yes", "linux"), Depth::Sixteen),
            (("", "", "xterm"), Depth::Sixteen),
            (("", "", ""), Depth::Sixteen),
            // whatever it is set to, but not where it is empty
            (("1", "truecolor", "xterm-256color"), Depth::None),
            (("0", "", "xterm"), Depth::None),
        ];
        for ((no_color, colorterm, term), depth) in said {
            assert_eq!(Depth::of(no_color, colorterm, term), depth, "{no_color:?} {colorterm:?} {term:?}");
        }
    }

    /// Colours whose place among the 256 is known are found at it
    #[test]
    fn a_known_colour_is_at_its_index() {
        let known = [((0, 0, 0), 16), ((255, 0, 0), 196), ((95, 135, 175), 67), ((255, 255, 255), 231), ((8, 8, 8), 232), ((238, 238, 238), 255)];
        for ((red, green, blue), index) in known {
            assert_eq!(indexed(Color::Rgb(red, green, blue)), Color::Indexed(index));
            assert_eq!(parts(Color::Indexed(index)), Some([red, green, blue]));
        }
        assert_eq!(contrast(Color::Black, Color::White).round(), 21.0);
    }

    /// On a terminal of 256 colours every role of every theme is the nearest of them, and none of the sixteen the user may have changed
    #[test]
    fn each_role_is_the_nearest_of_256() {
        for theme in Builtin::ALL {
            let (full, brought) = (theme.theme(), theme.theme().at(Depth::Indexed));
            for role in Role::ALL {
                let place = format!("{} in {}", role.name(), theme.name());
                let Color::Rgb(red, green, blue) = full.colour(role) else {
                    // the dark theme's are the terminal's own, which it has at any depth
                    assert_eq!((theme, brought.colour(role)), (Builtin::Dark, full.colour(role)), "{place}");
                    continue;
                };
                let Color::Indexed(index) = brought.colour(role) else { panic!("{place} has no index") };
                assert!(index >= 16, "{place} is one of the user's");
                let far = |index: u8| distance(parts(Color::Indexed(index)).expect("a colour"), [red, green, blue]);
                assert!((16..=255).all(|other| far(other) >= far(index)), "{place} is not the nearest");
            }
        }
    }

    /// At any depth that has colours, what is read is never lost on what is behind it, nor is what marks an entry lost among the others
    #[test]
    fn nothing_is_lost_at_a_lesser_depth() {
        for theme in Builtin::ALL {
            for depth in [Depth::Sixteen, Depth::Indexed] {
                let brought = theme.theme().at(depth);
                let place = format!("{} at {depth:?}", theme.name());
                for behind in [Role::Background, Role::Overlay, Role::Chosen, Role::Selection, Role::OtherTab] {
                    let found = contrast(brought.colour(Role::Text), brought.colour(behind));
                    assert!(found >= SEEN, "text on {} in {place}: {found:.2}", behind.name());
                }
                for (on, behind) in [(Role::OnCursor, Role::Cursor), (Role::OnBadge, Role::ActiveTab), (Role::OnBadge, Role::Error)] {
                    let found = contrast(brought.colour(on), brought.colour(behind));
                    assert!(found >= 2.0, "{} on {} in {place}: {found:.2}", on.name(), behind.name());
                }
                for marks in [Role::Chosen, Role::Selection, Role::Cursor] {
                    assert_ne!(brought.colour(marks), brought.colour(Role::Background), "{} in {place}", marks.name());
                    assert_ne!(brought.colour(marks), brought.colour(Role::Overlay), "{} in {place}", marks.name());
                    // an entry that is chosen is not one that went wrong
                    assert!(![Color::Red, Color::LightRed].contains(&brought.colour(marks)), "{} in {place}", marks.name());
                }
                assert_ne!(brought.colour(Role::Cursor), brought.colour(Role::Selection), "the cursor in {place}");
                if depth == Depth::Sixteen {
                    let named = |role: &Role| brought.colour(*role) == Color::Reset || super::place(brought.colour(*role)).is_some();
                    assert!(Role::ALL.iter().all(named), "{place} has a colour the terminal has not");
                }
            }
        }
    }

    /// With no colour every role is the terminal's own, and the cursor, a selection and what has the keys are each told by a modifier
    #[test]
    fn with_no_colour_the_modifiers_tell() {
        for theme in Builtin::ALL {
            let theme = theme.theme().at(Depth::None);
            for role in Role::ALL {
                assert_eq!(theme.colour(role), Color::Reset, "{}", role.name());
            }
            let told = |style: ratatui::style::Style| style.add_modifier;
            assert_eq!(told(theme.on(Role::OnCursor, Role::Cursor)), Modifier::REVERSED | Modifier::BOLD);
            assert_eq!(told(theme.behind(theme.fg(Role::Text), Role::Selection)), Modifier::REVERSED);
            assert_eq!(told(theme.on(Role::Text, Role::Chosen)), Modifier::REVERSED | Modifier::BOLD);
            for (border, wanted) in [(Role::Focus, Modifier::BOLD), (Role::Writes, Modifier::BOLD), (Role::Border, Modifier::empty())] {
                assert_eq!(told(theme.fg(border)), wanted, "{}", border.name());
            }
        }
        // and with colours nothing is but by them
        assert_eq!(Theme::default().on(Role::OnCursor, Role::Cursor).add_modifier, Modifier::empty());
    }
}
