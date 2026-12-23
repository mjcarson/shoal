//! The user's own editor, which a query is handed to and taken back from
//!
//! The editor has the terminal for as long as it runs, so the UI lets go of it first and takes it back after, whatever
//! came of the editor. [`App`](crate::app::App) does both through a [`Stage`], and **stops reading the terminal before
//! either**: what reads its events does so on a thread of its own, which would take the keys meant for the editor.

use crossterm::event::{DisableBracketedPaste, DisableMouseCapture, EnableBracketedPaste, EnableMouseCapture};
use crossterm::execute;
use crossterm::terminal::{EnterAlternateScreen, LeaveAlternateScreen, disable_raw_mode, enable_raw_mode};
use std::io::{self, Write, stdout};
use std::process::Command;

/// The editor there is where the user names none
const FALLBACK: &str = "vi";

/// Lets go of the terminal for another program to have, and takes it back
pub trait Stage: Send {
    /// Leave the terminal as a shell would have it
    ///
    /// # Errors
    ///
    /// When the terminal cannot be written to or its mode cannot be set.
    fn leave(&mut self) -> io::Result<()>;

    /// Take the terminal back for the UI to draw on
    ///
    /// # Errors
    ///
    /// When the terminal cannot be written to or its mode cannot be set.
    fn enter(&mut self) -> io::Result<()>;
}

/// The terminal this program runs in
#[derive(Debug, Clone, Copy, Default)]
pub struct Tty;

impl Stage for Tty {
    /// Put back all that the UI set of the terminal
    fn leave(&mut self) -> io::Result<()> {
        execute!(stdout(), DisableMouseCapture, DisableBracketedPaste, LeaveAlternateScreen)?;
        disable_raw_mode()
    }

    /// Set of the terminal all that the UI had
    fn enter(&mut self) -> io::Result<()> {
        enable_raw_mode()?;
        execute!(stdout(), EnterAlternateScreen, EnableMouseCapture, EnableBracketedPaste)
    }
}

/// The user's editor
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Editor {
    /// The command that runs it, as a shell reads it
    command: String,
}

impl Default for Editor {
    /// The editor a user who names none has
    fn default() -> Self {
        Self::new(FALLBACK)
    }
}

impl Editor {
    /// An editor run by a command, which may have arguments of its own
    ///
    /// # Arguments
    ///
    /// * `command` - The command, as a shell reads it
    pub fn new<C: Into<String>>(command: C) -> Self {
        Editor { command: command.into() }
    }

    /// The editor the user's environment names: `$VISUAL`, or else `$EDITOR`, or else `vi`
    #[must_use]
    pub fn from_env() -> Self {
        // one that is set to nothing names none
        ["VISUAL", "EDITOR"]
            .into_iter()
            .filter_map(|name| std::env::var(name).ok())
            .find(|command| !command.trim().is_empty())
            .map_or_else(Self::default, Self::new)
    }

    /// Have the user edit some text, waiting until the editor exits
    ///
    /// This waits for as long as the user takes, so it is never called on the event loop.
    ///
    /// # Arguments
    ///
    /// * `text` - The text to start from
    ///
    /// # Errors
    ///
    /// When the editor cannot be run or says it failed, or what it left cannot be read as text.
    pub fn edit(&self, text: &str) -> Result<String, String> {
        let kept = |error: io::Error| format!("the query could not be handed to an editor: {error}");
        // it is readable by the user alone, since a query holds values, and is removed however this ends
        let mut file = tempfile::Builder::new().prefix("query-").suffix(".shql").tempfile().map_err(kept)?;
        file.write_all(text.as_bytes()).and_then(|()| file.write_all(b"\n")).map_err(kept)?;
        // the command is a shell's to read, and the path is an argument of it whatever is in it
        let status = Command::new("sh")
            .arg("-c")
            .arg(format!("{} \"$@\"", self.command))
            .arg(&self.command)
            .arg(file.path())
            .status()
            .map_err(|error| format!("`{}` could not be run: {error}", self.command))?;
        // which is how a shell says there is no such command
        if status.code() == Some(127) {
            return Err(format!("there is no editor `{}`: name yours in $VISUAL or $EDITOR", self.command));
        }
        if !status.success() {
            return Err(format!("`{}` ended with {status}, so the query was left as it was", self.command));
        }
        // read by its path, since an editor may have put another file in its place
        let left = std::fs::read(file.path()).map_err(|error| format!("the edited query could not be read: {error}"))?;
        let left = String::from_utf8(left).map_err(|_| "the edited query is not UTF-8 text".to_owned())?;
        // an editor ends the last line, which is no part of the query
        Ok(left.replace("\r\n", "\n").trim_end_matches('\n').to_owned())
    }
}
