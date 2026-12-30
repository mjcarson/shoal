//! What a tab is called, and the emoji that tells it from the others at a glance
//!
//! A tab is called after the table or the bucket its query reads, until the user gives it a name.

use uuid::Uuid;

/// What a tab whose query has read nothing yet is called
pub const NEW_QUERY: &str = "New query";

/// What the name of a tab that holds a copy of another's rows ends with
const HELD: &str = " (held)";

/// The animals of the ocean, which are given to tabs before any other
///
/// Each is one code point that is drawn two cells wide by itself, and is of Unicode 12 at the latest, since a terminal that does not
/// know one may draw it as wide as it likes.
pub const OCEAN: &[char] = &['🐙', '🦑', '🦐', '🦞', '🦀', '🐡', '🐠', '🐟', '🐬', '🐳', '🐋', '🦈', '🐚', '🐢', '🐧', '🦦'];

/// The animals given once every one of the ocean is in use, held to what those are
pub const OTHERS: &[char] = &[
    '🦊', '🐼', '🐨', '🐯', '🦁', '🐮', '🐷', '🐸', '🐵', '🦉', '🦆', '🦅', '🐝', '🦋', '🐌', '🐞', '🐺', '🐗', '🐴', '🦄', '🦔', '🦇', '🐍',
    '🦎', '🦖', '🐘', '🦒', '🦓', '🦘', '🦥',
];

/// Pick an emoji at random: one of the ocean that is not in use, or else another that is not, or else any
///
/// # Arguments
///
/// * `used` - Those in use
#[must_use]
pub fn pick(used: &[char]) -> char {
    // the free ones of the first kind that has any
    let free = [OCEAN, OTHERS].into_iter().find_map(|kind| {
        let free: Vec<char> = kind.iter().copied().filter(|emoji| !used.contains(emoji)).collect();
        (!free.is_empty()).then_some(free)
    });
    // with none free two tabs share one, whichever it is
    let from = free.unwrap_or_else(|| [OCEAN, OTHERS].concat());
    // the low bits of a random id are random
    let at = Uuid::new_v4().as_u128() % from.len() as u128;
    from[usize::try_from(at).unwrap_or_default()]
}

/// What a tab is called
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TabName {
    /// The name the user gave it, if they did
    given: Option<String>,
    /// What it is called while they have not
    default: String,
    /// What tells it from the other tabs, if it has one
    emoji: Option<char>,
}

impl TabName {
    /// A name nobody gave, with no emoji
    ///
    /// # Arguments
    ///
    /// * `default` - The name
    #[must_use]
    pub fn new(default: String) -> Self {
        TabName { given: None, default, emoji: None }
    }

    /// The name alone
    #[must_use]
    pub fn plain(&self) -> &str {
        self.given.as_deref().unwrap_or(&self.default)
    }

    /// The name as it is drawn, after its emoji if it has one
    #[must_use]
    pub fn shown(&self) -> String {
        match self.emoji {
            Some(emoji) => format!("{emoji} {}", self.plain()),
            None => self.plain().to_owned(),
        }
    }

    /// The name the user gave, if they did
    #[must_use]
    pub fn given(&self) -> Option<&str> {
        self.given.as_deref()
    }

    /// What it is called where the user gave no name
    #[must_use]
    pub fn default_name(&self) -> &str {
        &self.default
    }

    /// The emoji, if it has one
    #[must_use]
    pub fn emoji(&self) -> Option<char> {
        self.emoji
    }

    /// Whether the name says nothing of the tab
    #[must_use]
    pub fn blank(&self) -> bool {
        self.given.is_none() && self.default == NEW_QUERY
    }

    /// Give it a name, which stays whatever is run after, or take the one given away where this is empty
    ///
    /// # Arguments
    ///
    /// * `name` - The name
    pub fn give(&mut self, name: &str) {
        let name = name.trim();
        self.given = (!name.is_empty()).then(|| name.to_owned());
    }

    /// Say what it is called while the user has given it no name
    ///
    /// # Arguments
    ///
    /// * `default` - The name
    pub fn call(&mut self, default: String) {
        self.default = default;
    }

    /// Have an emoji, or none
    ///
    /// # Arguments
    ///
    /// * `emoji` - The emoji
    pub fn wear(&mut self, emoji: Option<char>) {
        self.emoji = emoji;
    }

    /// What a copy of this tab's rows is called, which is what this is where this is a copy too
    #[must_use]
    pub(super) fn held(&self) -> String {
        format!("{}{HELD}", self.unheld())
    }

    /// The name of the tab whose rows this holds a copy of, or its own where it holds none
    #[must_use]
    pub(super) fn unheld(&self) -> &str {
        // a name the user gave is theirs, however it ends
        self.given.as_deref().unwrap_or_else(|| self.default.trim_end_matches(HELD))
    }
}
