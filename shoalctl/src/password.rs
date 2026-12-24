//! The password a user logs in with, which is read from the environment or asked for, and never taken as an argument
//!
//! What a command line says is in the shell's history and in every user's `ps`, so no flag takes one.

use crossterm::event::{self, Event, KeyCode, KeyEventKind, KeyModifiers};
use crossterm::terminal::{disable_raw_mode, enable_raw_mode};
use std::ffi::OsString;
use std::fs::File;
use std::io::{IsTerminal, Write, stderr, stdin};

/// The environment variable a password is read from, where it is set
pub const PASSWORD_ENV: &str = "SHOAL_PASSWORD";

/// The password of a user, from the environment if it is there and else asked for on the terminal
///
/// # Arguments
///
/// * `user` - The user
/// * `addr` - The node it is for
///
/// # Errors
///
/// When there is none, and no terminal to ask on or nobody who would say.
pub fn password(user: &str, addr: &str) -> Result<String, String> {
    given(std::env::var_os(PASSWORD_ENV), || ask(user, addr))
}

/// The password the environment holds, or what is answered where it holds none
///
/// # Arguments
///
/// * `held` - What the variable is set to, if it is
/// * `ask` - Asks for one
fn given(held: Option<OsString>, ask: impl FnOnce() -> Result<String, String>) -> Result<String, String> {
    match held.filter(|held| !held.is_empty()) {
        // what it holds is not repeated
        Some(held) => held.into_string().map_err(|_| format!("{PASSWORD_ENV} is not text")),
        None => ask(),
    }
}

/// The terminal with its echo off, put back as this is dropped
struct Unechoed;

impl Drop for Unechoed {
    /// Put the terminal back, whatever ended the reading
    fn drop(&mut self) {
        let _ = disable_raw_mode();
    }
}

/// Ask for a password on the terminal
///
/// The prompt is on stderr, since a script's rows are on stdout, and what is typed is read from the terminal itself where
/// stdin is a script.
///
/// # Arguments
///
/// * `user` - The user it is of
/// * `addr` - The node it is for
fn ask(user: &str, addr: &str) -> Result<String, String> {
    let typed_at = stdin().is_terminal() || File::open("/dev/tty").is_ok();
    if !typed_at || !stderr().is_terminal() {
        return Err(format!("there is no terminal to ask for the password of {user} on: set {PASSWORD_ENV} to it"));
    }
    enable_raw_mode().map_err(|error| format!("the terminal's echo could not be turned off: {error}"))?;
    let _unechoed = Unechoed;
    let events = std::iter::repeat_with(event::read);
    read(&format!("password of {user} at {addr}: "), events, &mut stderr())
}

/// Read a password as it is typed, writing the prompt and the end of its line and nothing else
///
/// # Arguments
///
/// * `prompt` - The prompt
/// * `events` - What is typed
/// * `out` - Where the prompt goes
fn read(
    prompt: &str,
    events: impl IntoIterator<Item = std::io::Result<Event>>,
    out: &mut impl Write,
) -> Result<String, String> {
    let failed = |error: std::io::Error| format!("the password could not be asked for: {error}");
    write!(out, "{prompt}").and_then(|()| out.flush()).map_err(failed)?;
    let mut typed = String::new();
    let mut entered = false;
    for event in events {
        let key = match event.map_err(failed)? {
            Event::Key(key) if key.kind != KeyEventKind::Release => key,
            Event::Paste(pasted) => {
                typed.push_str(&pasted);
                continue;
            }
            _ => continue,
        };
        let ctrl = key.modifiers.contains(KeyModifiers::CONTROL);
        match key.code {
            KeyCode::Enter => {
                entered = true;
                break;
            }
            // a terminal with its echo off sends these as keys, and not as what they do to a program
            KeyCode::Char('c' | 'd') if ctrl => break,
            KeyCode::Char('u') if ctrl => typed.clear(),
            KeyCode::Backspace => {
                typed.pop();
            }
            KeyCode::Char(typing) if !ctrl => typed.push(typing),
            _ => {}
        }
    }
    // the line is left, since Enter moved nothing
    write!(out, "\r\n").and_then(|()| out.flush()).map_err(failed)?;
    if entered { Ok(typed) } else { Err("no password was given".to_owned()) }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crossterm::event::KeyEvent;

    /// What a password typed so comes to, and what was written meanwhile
    ///
    /// # Arguments
    ///
    /// * `typed` - What is typed, `\n` being Enter, `\x08` a backspace and any other control character its key with ctrl
    fn typing(typed: &str) -> (Result<String, String>, String) {
        let keys = typed.chars().map(|typed| {
            let key = match typed {
                '\n' => KeyEvent::new(KeyCode::Enter, KeyModifiers::NONE),
                '\x08' => KeyEvent::new(KeyCode::Backspace, KeyModifiers::NONE),
                control if control.is_control() => {
                    KeyEvent::new(KeyCode::Char((control as u8 + b'`') as char), KeyModifiers::CONTROL)
                }
                typed => KeyEvent::new(KeyCode::Char(typed), KeyModifiers::NONE),
            };
            Ok(Event::Key(key))
        });
        let mut out = Vec::new();
        let read = read("password of admin: ", keys, &mut out);
        (read, String::from_utf8(out).expect("text"))
    }

    /// Nothing of what is typed is written, not even how much of it there is
    #[test]
    fn nothing_typed_is_echoed() {
        let written = "password of admin: \r\n".to_owned();
        assert_eq!(typing("hunter2\n"), (Ok("hunter2".to_owned()), written.clone()));
        // a character taken back, and the whole line
        assert_eq!(typing("hunter3\x082\n"), (Ok("hunter2".to_owned()), written.clone()));
        assert_eq!(typing("wrong\x15hunter2\n"), (Ok("hunter2".to_owned()), written.clone()));
        // ctrl-c, ctrl-d and an end of what is typed each give up, and what was typed is no password
        for given_up in ["hunter2\x03", "hunter2\x04", "hunter2"] {
            assert_eq!(typing(given_up), (Err("no password was given".to_owned()), written.clone()));
        }
    }

    /// The environment's password is taken with nothing asked, and an empty one is none
    #[test]
    fn the_environment_is_read_first() {
        let unasked = || -> Result<String, String> { panic!("it was asked for") };
        assert_eq!(given(Some("hunter2".into()), unasked), Ok("hunter2".to_owned()));
        for none in [None, Some(OsString::new())] {
            assert_eq!(given(none, || Ok("typed".to_owned())), Ok("typed".to_owned()));
        }
    }
}
