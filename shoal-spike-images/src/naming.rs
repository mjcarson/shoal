//! What a terminal calls itself, and the protocol that name can be trusted with
//!
//! The image crate knows WezTerm and Konsole by environment variables alone, which ssh does not carry, and
//! believes every terminal that says it has kitty's protocol. XTVERSION is answered by the terminal itself,
//! so it arrives over ssh, and out of tmux too when the question is passed through.

use ratatui_image::picker::{Capability, Picker, ProtocolType};
use rustix::event::{PollFd, PollFlags, Timespec, poll};
use std::io::Write;
use std::time::{Duration, Instant};

/// Find the name in whatever a terminal answered
///
/// # Arguments
///
/// * `answer` - Everything read since the question
fn parse(answer: &str) -> Option<String> {
    // a name is `ESC P > | name ESC \`
    let from = answer.find("\x1bP>|")? + 4;
    let to = answer[from..].find('\x1b')? + from;
    Some(answer[from..to].to_string())
}

/// Ask the terminal its name, returning nothing if it has none or never answers
///
/// The terminal must be in raw mode, with nothing else reading its input.
///
/// # Arguments
///
/// * `in_tmux` - Whether to ask the terminal tmux is in, rather than tmux
/// * `patience` - How long to wait for the answer
pub fn ask(in_tmux: bool, patience: Duration) -> color_eyre::Result<Option<String>> {
    // the attributes every terminal answers come second, so their answer ends the wait
    let question: &[u8] = if in_tmux {
        b"\x1bPtmux;\x1b\x1b[>q\x1b\x1b[c\x1b\\"
    } else {
        b"\x1b[>q\x1b[c"
    };
    let mut stdout = std::io::stdout();
    stdout.write_all(question)?;
    stdout.flush()?;
    // read past the standard library's buffer, or a poll would miss what it holds
    let stdin = rustix::stdio::stdin();
    let (mut answer, deadline) = (Vec::new(), Instant::now() + patience);
    loop {
        let left = deadline.saturating_duration_since(Instant::now());
        let wait = Timespec::try_from(left)?;
        let mut fds = [PollFd::new(&stdin, PollFlags::IN)];
        if left.is_zero() || poll(&mut fds, Some(&wait))? == 0 {
            break;
        }
        let mut piece = [0u8; 256];
        let read = rustix::io::read(stdin, &mut piece)?;
        answer.extend_from_slice(&piece[..read]);
        // the attributes are `ESC [ ? ... c`
        let text = String::from_utf8_lossy(&answer);
        if read == 0 || text.rfind("\x1b[?").is_some_and(|at| text[at..].contains('c')) {
            break;
        }
    }
    Ok(parse(&String::from_utf8_lossy(&answer)))
}

/// Choose the protocol a terminal of some name can be trusted with
///
/// # Arguments
///
/// * `name` - What the terminal calls itself
/// * `in_zellij` - Whether zellij's variable is set
/// * `picker` - What the image crate detected
pub fn choose(name: Option<&str>, in_zellij: bool, picker: &Picker) -> ProtocolType {
    let name = name.unwrap_or_default().to_lowercase();
    let sixel = picker.capabilities().contains(&Capability::Sixel);
    // zellij says it has every protocol, whatever terminal it is in
    if in_zellij || name.contains("zellij") {
        return ProtocolType::Halfblocks;
    }
    // only these two draw kitty's placeholders
    if name.contains("kitty") || name.contains("ghostty") {
        return picker.protocol_type();
    }
    // these say they have kitty's protocol but not its placeholders, and draw iTerm2's
    if name.contains("wezterm") || name.contains("iterm2") {
        return ProtocolType::Iterm2;
    }
    // Konsole's sixel is known to be wrong, and its kitty has no placeholders
    if name.contains("konsole") || !sixel {
        return ProtocolType::Halfblocks;
    }
    ProtocolType::Sixel
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A name is read from among the other answers, and only once it is whole
    #[test]
    fn a_name_is_parsed() {
        let whole = "\x1bP>|WezTerm 20240203\x1b\\\x1b[?65;4c";
        assert_eq!(parse(whole).as_deref(), Some("WezTerm 20240203"));
        assert_eq!(parse("\x1b[?65;4c"), None);
        assert_eq!(parse("\x1bP>|WezT"), None);
    }

    /// Nothing is drawn by a protocol the terminal never said it has
    #[test]
    fn an_unknown_terminal_gets_half_blocks() {
        let picker = Picker::halfblocks();
        assert_eq!(choose(None, false, &picker), ProtocolType::Halfblocks);
        assert_eq!(choose(Some("Konsole 25.12"), false, &picker), ProtocolType::Halfblocks);
        assert_eq!(choose(Some("WezTerm 2024"), false, &picker), ProtocolType::Iterm2);
        assert_eq!(choose(Some("WezTerm 2024"), true, &picker), ProtocolType::Halfblocks);
    }
}
