//! Whether a session may write, and the two steps every write takes before it is sent
//!
//! A session can write unless `--read-only` or its settings ([`crate::settings`]) say otherwise. One
//! that can is marked in the writes accent ([`Role::Writes`]), so it is never taken for one that cannot.
//!
//! **Every write shoalctl sends goes through [`enter`]**, whatever it writes: the first `Enter` holds
//! it as a preview, a second on the same one hands it back to be sent, and a read-only session refuses
//! it before either. What sends a write keeps the `Option` its preview is held in, draws it, and
//! empties it when `Esc` forgets it. Nothing here draws or sends anything.
//!
//! A [script](crate::script) named on the command line is the one write nobody previews, since naming it is what a second `Enter` is.
//! It is still held to [`Access::check`], as a whole and before any of it is sent.

use crate::theme::Role;
use ratatui::style::Color;
use shoal::shared::queries::parser::ParsedWrite;
use std::fmt;

/// Whether a session may write
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Access {
    /// It may, and is marked so
    Writes {
        /// The colour its settings mark it in, over the theme's, if they name one
        accent: Option<Color>,
    },
    /// It may not
    ReadOnly {
        /// The setting that made it so, as a refusal names it
        by: String,
    },
}

impl Default for Access {
    /// A session nothing is said of can write
    fn default() -> Self {
        Access::Writes { accent: None }
    }
}

impl Access {
    /// What marks the session, which only one that can write has
    #[must_use]
    pub fn marked(&self) -> Option<Role> {
        match self {
            Access::Writes { .. } => Some(Role::Writes),
            Access::ReadOnly { .. } => None,
        }
    }

    /// The colour the settings mark the session in, over the theme's
    #[must_use]
    pub fn accent(&self) -> Option<Color> {
        match self {
            Access::Writes { accent } => *accent,
            Access::ReadOnly { .. } => None,
        }
    }

    /// Whether a write of a kind may be made
    ///
    /// # Arguments
    ///
    /// * `kind` - What the write is
    ///
    /// # Errors
    ///
    /// When the session is read-only, naming the setting that made it so.
    pub fn check(&self, kind: WriteKind) -> Result<(), Refused> {
        match self {
            Access::Writes { .. } => Ok(()),
            Access::ReadOnly { by } => Err(Refused {
                kind,
                by: by.clone(),
            }),
        }
    }
}

/// What a write is
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum WriteKind {
    /// A row inserted
    Insert,
    /// A row's fields updated
    Update,
    /// A row deleted
    Delete,
    /// An object uploaded
    Upload,
    /// An object deleted
    DeleteObject,
    /// An operation that changes the cluster
    Operation,
    /// A script that holds any write
    Script,
    /// A file's rows inserted
    Import,
}

impl WriteKind {
    /// Every kind of write
    pub const ALL: &'static [WriteKind] = &[
        WriteKind::Insert,
        WriteKind::Update,
        WriteKind::Delete,
        WriteKind::Upload,
        WriteKind::DeleteObject,
        WriteKind::Operation,
        WriteKind::Script,
        WriteKind::Import,
    ];

    /// What a statement of SHQL's writes is
    ///
    /// # Arguments
    ///
    /// * `write` - The statement
    #[must_use]
    pub fn of(write: &ParsedWrite) -> Self {
        match write {
            ParsedWrite::Insert(_) => WriteKind::Insert,
            ParsedWrite::Update(_) => WriteKind::Update,
            ParsedWrite::Delete(_) => WriteKind::Delete,
        }
    }

    /// What a refusal calls it
    #[must_use]
    pub fn name(self) -> &'static str {
        match self {
            WriteKind::Insert => "insert",
            WriteKind::Update => "update",
            WriteKind::Delete => "delete",
            WriteKind::Upload => "upload",
            WriteKind::DeleteObject => "object delete",
            WriteKind::Operation => "operation",
            WriteKind::Script => "script",
            WriteKind::Import => "import",
        }
    }
}

/// A write a read-only session refused
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Refused {
    /// What the write was
    pub kind: WriteKind,
    /// The setting that made the session read-only
    pub by: String,
}

impl fmt::Display for Refused {
    /// Say what was not sent, and what to change for it to be
    ///
    /// # Arguments
    ///
    /// * `f` - Where to write it
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "this session is read-only, so the {} was not sent: {}",
            self.kind.name(),
            self.by
        )
    }
}

impl std::error::Error for Refused {}

/// What is to be done with a write that was entered
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Step<W> {
    /// It is held, to be drawn as a preview
    Previewed,
    /// It was previewed already, and is to be sent
    Send(W),
}

/// Enter a write: held as a preview the first time, and handed back to be sent the second
///
/// A write that is not the one held takes its place, so what is sent is always what was last
/// previewed.
///
/// # Arguments
///
/// * `access` - Whether the session may write
/// * `kind` - What the write is
/// * `held` - The write previewed last, if it is still waiting
/// * `write` - The write entered now
///
/// # Errors
///
/// When the session is read-only, with nothing left held.
pub fn enter<W: PartialEq>(
    access: &Access,
    kind: WriteKind,
    held: &mut Option<W>,
    write: W,
) -> Result<Step<W>, Refused> {
    // whatever was held is sent or replaced, and never outlives a refusal
    let previewed = held.take();
    access.check(kind)?;
    // only the write that was shown is sent
    if previewed.as_ref() == Some(&write) {
        return Ok(Step::Send(write));
    }
    *held = Some(write);
    Ok(Step::Previewed)
}
