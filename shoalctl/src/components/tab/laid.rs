//! Text laid out for a pane: folded to its width, its line ends kept, and JSON a value a line in its colours
//!
//! An object previewed and the fields of a row shown whole are both laid out by these.

use ratatui::layout::{Constraint, Layout, Rect};
use ratatui::text::Span;
use serde::de::IgnoredAny;
use unicode_width::UnicodeWidthChar;

use super::grid::drawn_chars;
use crate::theme::{Role, Theme};

/// How deep JSON is indented, so an indent never outgrows the document it is of
pub(super) const INDENT_DEPTH: usize = 32;

/// The narrowest the results are drawn with something beside them, rather than under them
const BESIDE_WIDTH: u16 = 100;

/// Where each part of a JSON document with a colour begins and ends, in order
pub(super) type Tokens = Vec<(usize, usize, Token)>;

/// What a part of a JSON document is, which its colour says
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum Token {
    /// A field's name
    Key,
    /// A string
    Text,
    /// A number
    Number,
    /// `true`, `false` or `null`
    Literal,
}

impl Token {
    /// What this is drawn as
    fn role(self) -> Role {
        match self {
            Token::Key => Role::JsonKey,
            Token::Text => Role::JsonText,
            Token::Number => Role::JsonNumber,
            Token::Literal => Role::JsonLiteral,
        }
    }
}

/// Halve the results for something to be drawn beside them, or under them where half the width is too narrow for either
///
/// # Arguments
///
/// * `area` - The results' pane
pub(super) fn beside(area: Rect) -> [Rect; 2] {
    let halves = [Constraint::Fill(1), Constraint::Fill(1)];
    match area.width >= BESIDE_WIDTH {
        true => Layout::horizontal(halves).areas(area),
        false => Layout::vertical(halves).areas(area),
    }
}

/// Text as it is drawn: its line ends kept, its tabs as spaces, and whatever else would move the terminal's cursor as
/// its picture
///
/// # Arguments
///
/// * `text` - The text
pub(super) fn drawn_lines(text: &str) -> String {
    let mut drawn = String::with_capacity(text.len());
    for (at, line) in text.split('\n').enumerate() {
        if at > 0 {
            drawn.push('\n');
        }
        let line = line.strip_suffix('\r').unwrap_or(line).replace('\t', "    ");
        drawn.extend(drawn_chars(&line, false));
    }
    drawn
}

/// Lay out a JSON document a value a line, each part as it was written
///
/// It goes over the tokens and builds no value, so a number keeps its digits, a repeated key is there twice, and a
/// document cut short is laid out as far as it goes.
///
/// # Arguments
///
/// * `raw` - The document, or the start of one
pub(super) fn json(raw: &str) -> (String, Tokens) {
    let mut text = String::with_capacity(raw.len() * 2);
    let mut tokens = Vec::new();
    // whether each container that is open is an object
    let mut open: Vec<bool> = Vec::new();
    // whether a string here would be a field's name
    let mut key = false;
    let mut rest = raw.trim_start();
    while let Some(next) = rest.chars().next() {
        let mut taken = next.len_utf8();
        match next {
            '{' | '[' => {
                text.push(next);
                let inside = rest[taken..].trim_start();
                // one with nothing in it stays on its line
                if inside.starts_with(['}', ']']) {
                    text.push(if next == '{' { '}' } else { ']' });
                    taken = rest.len() - inside.len() + 1;
                } else {
                    open.push(next == '{');
                    key = next == '{';
                    indent(&mut text, open.len());
                }
            }
            '}' | ']' => {
                open.pop();
                indent(&mut text, open.len());
                text.push(next);
            }
            ',' => {
                text.push(',');
                key = open.last().copied().unwrap_or(false);
                indent(&mut text, open.len());
            }
            ':' => {
                text.push_str(": ");
                key = false;
            }
            _ => {
                // a string goes on to its quote, and anything else to what ends a value
                taken = if next == '"' {
                    string_end(rest)
                } else {
                    rest.find([',', ':', '}', ']', ' ', '\t', '\r', '\n']).unwrap_or(rest.len())
                };
                let token = match next {
                    '"' if key => Token::Key,
                    '"' => Token::Text,
                    '-' | '0'..='9' => Token::Number,
                    _ => Token::Literal,
                };
                let from = text.len();
                text.extend(drawn_chars(&rest[..taken], false));
                tokens.push((from, text.len(), token));
            }
        }
        rest = rest[taken..].trim_start();
    }
    (text, tokens)
}

/// A line of a JSON document, each part in its colour
///
/// # Arguments
///
/// * `text` - The document, laid out
/// * `tokens` - Its parts with a colour
/// * `from` - Where the line begins in it
/// * `to` - Where the line ends
/// * `theme` - What it is drawn in
pub(super) fn coloured(text: &str, tokens: &Tokens, from: usize, to: usize, theme: &Theme) -> Vec<Span<'static>> {
    let mut from = from;
    let mut spans = Vec::new();
    // from the first part that reaches this line, which may have begun on one before it
    let first = tokens.partition_point(|(_, ends, _)| *ends <= from);
    for (begins, ends, token) in tokens[first..].iter().take_while(|(begins, _, _)| *begins < to) {
        let (begins, ends) = ((*begins).max(from), (*ends).min(to));
        spans.push(Span::raw(text[from..begins].to_owned()));
        spans.push(Span::styled(text[begins..ends].to_owned(), theme.fg(token.role())));
        from = ends;
    }
    spans.push(Span::raw(text[from..to].to_owned()));
    spans
}

/// Start a line of a JSON document at a depth
///
/// # Arguments
///
/// * `text` - The document so far
/// * `depth` - How many containers the line is in
fn indent(text: &mut String, depth: usize) {
    text.push('\n');
    text.extend(std::iter::repeat_n("  ", depth.min(INDENT_DEPTH)));
}

/// Whether text is a JSON document, or may be the start of one where there is more of it
///
/// # Arguments
///
/// * `text` - The text
/// * `whole` - Whether it is all there is
pub(super) fn is_json(text: &str, whole: bool) -> bool {
    if whole {
        return serde_json::from_str::<IgnoredAny>(text).is_ok();
    }
    // a number cut short is no number, so the last one is left out of what is parsed
    let cut = text.trim_end_matches(|c: char| c.is_ascii_digit() || matches!(c, '-' | '+' | '.' | 'e' | 'E'));
    match serde_json::from_str::<IgnoredAny>(cut) {
        Ok(_) => true,
        Err(error) => error.is_eof(),
    }
}

/// Where a JSON string ends, its last quote among it, or the end of the text if it was cut
///
/// # Arguments
///
/// * `text` - Text that begins with the string's first quote
fn string_end(text: &str) -> usize {
    let mut escaped = false;
    for (at, next) in text.char_indices().skip(1) {
        match next {
            _ if escaped => escaped = false,
            '\\' => escaped = true,
            '"' => return at + 1,
            _ => {}
        }
    }
    text.len()
}

/// Where each line of a text begins and ends once it is folded to a width
///
/// # Arguments
///
/// * `text` - The text
/// * `width` - The width, of one column at least
pub(super) fn fold(text: &str, width: usize) -> Vec<(usize, usize)> {
    let mut folds = Vec::new();
    let (mut from, mut used) = (0, 0);
    for (at, next) in text.char_indices() {
        if next == '\n' {
            folds.push((from, at));
            (from, used) = (at + 1, 0);
            continue;
        }
        let wide = next.width().unwrap_or(0);
        // a character wider than the pane still gets a line of its own
        if used + wide > width && at > from {
            folds.push((from, at));
            (from, used) = (at, 0);
        }
        used += wide;
    }
    // a text that ends its last line has no other after it
    if from < text.len() || folds.is_empty() {
        folds.push((from, text.len()));
    }
    folds
}

/// Where each line of a text begins and ends once it is folded to a width after a word, where there is one to fold after
///
/// Every character is in one of the lines, but the line ends. A space that a line has no room for ends it, one wider than
/// the width.
///
/// # Arguments
///
/// * `text` - The text
/// * `first` - The width of its first line, of one column at least and no wider than the others
/// * `width` - The width of the others, of one column at least
pub(super) fn fold_words(text: &str, first: usize, width: usize) -> Vec<(usize, usize)> {
    let mut folds = Vec::new();
    let (mut from, mut used, mut room) = (0, 0, first);
    // where a line could end after its last word, and how much of it is before that
    let mut word: Option<(usize, usize)> = None;
    for (at, next) in text.char_indices() {
        if next == '\n' {
            folds.push((from, at));
            (from, used, room, word) = (at + 1, 0, width, None);
            continue;
        }
        let wide = next.width().unwrap_or(0);
        // a character wider than the pane still gets a line of its own
        if used + wide > room && at > from {
            if next == ' ' {
                folds.push((from, at + 1));
                (from, used, room, word) = (at + 1, 0, width, None);
                continue;
            }
            // the word this is in goes to the next line, unless it is all there is on this one
            let (end, before) = word.take().unwrap_or((at, used));
            folds.push((from, end));
            (from, used, room) = (end, used - before, width);
        }
        used += wide;
        if next == ' ' {
            word = Some((at + 1, used));
        }
    }
    // a text that ends its last line has no other after it
    if from < text.len() || folds.is_empty() {
        folds.push((from, text.len()));
    }
    folds
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The lines a text is folded to after its words
    ///
    /// # Arguments
    ///
    /// * `text` - The text
    /// * `first` - The width of the first line
    /// * `width` - The width of the others
    fn folded(text: &str, first: usize, width: usize) -> Vec<&str> {
        fold_words(text, first, width).into_iter().map(|(from, to)| &text[from..to]).collect()
    }

    /// Text is folded after a word where there is one, its first line narrower, and none of it is lost
    #[test]
    fn a_first_line_is_folded_narrower_than_the_rest() {
        assert_eq!(folded("one two three four", 5, 9), ["one ", "two three ", "four"]);
        // a word no line has room for is cut
        assert_eq!(folded("abcdefghij", 3, 4), ["abc", "defg", "hij"]);
        assert_eq!(folded("a bcdefghij", 4, 4), ["a ", "bcde", "fghi", "j"]);
        // a line's own end is kept, and an empty line with it
        assert_eq!(folded("one\n\ntwo", 9, 9), ["one", "", "two"]);
        assert_eq!(folded("", 5, 5), [""]);
        // a wide character is two columns, and has a line of its own where there is no room for it
        assert_eq!(folded("日本語", 2, 4), ["日", "本語"]);
        assert_eq!(folded("日本", 1, 1), ["日", "本"]);
    }

    /// Folded to any width, a text is whole
    #[test]
    fn a_folded_text_is_whole() {
        let text = "the quick  brown fox — jumps 日本 over   the lazydogwithnospaceatall ";
        for (first, width) in (1..40).flat_map(|width| (1..=width).map(move |first| (first, width))) {
            assert_eq!(folded(text, first, width).concat(), text, "at {first} then {width}");
        }
    }
}
