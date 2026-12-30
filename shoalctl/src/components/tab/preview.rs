//! An object of a bucket's tree previewed: what `stat` says of it, and the first of its bytes
//!
//! # Invariants
//!
//! **A read is of [`PREVIEW_BOUND`] bytes at most, and each takes a key**, but an image's: a part of one can't be drawn, so
//! the rest of it is read once its first bytes say it is one, and is within [`IMAGE_BOUND`](crate::images::IMAGE_BOUND). No other
//! object is read whole because it was opened, and moving over the tree reads nothing.
//!
//! **The bytes on show are of one object at one content version.** The `stat` and every read of it are held to the
//! same, and an object changed between two of them is read again from its start.
//!
//! **What the bytes are is judged by the bytes.** A content type only says what to try: it never has bytes that are not
//! text drawn as text, whose control characters would reach the terminal.

use ratatui::{
    Frame,
    buffer::CellDiffOption,
    layout::{Rect, Size},
    style::{Color, Modifier, Style},
    text::{Line, Span},
    widgets::{Block, Borders, Paragraph},
};
use ratatui_image::Image;
use serde::de::IgnoredAny;
use shoal::client::{Errors, ObjectInfo, Shoal};
use shoal::shared::identity::BucketId;
use shoal::traits::QuerySupport;
use shoaladm::wizard::view::human_bytes;
use std::sync::Arc;
use std::time::{Duration, Instant};
use tokio::task::AbortHandle;
use unicode_width::UnicodeWidthChar;
use uuid::Uuid;

use super::browser::{cut_start, time};
use super::grid::{dim, drawn_chars};
use crate::images::{Drawn, Kind};

/// The most bytes of an object one key reads
pub const PREVIEW_BOUND: u64 = 64 << 10;

/// How often an object that changes between its `stat` and its read is read again
const READ_TRIES: usize = 3;

/// How long after an image's cells were written one is written again, so the terminal has had time to take them first
const NUDGE_AFTER: Duration = Duration::from_millis(80);

/// How deep JSON is indented, so an indent never outgrows the document it is of
const INDENT_DEPTH: usize = 32;

/// The narrowest a pane has room for sixteen bytes a row of hex
const WIDE_HEX: usize = 76;

/// How wide the names of what `stat` answers are drawn
const LABEL_WIDTH: usize = 15;

/// What a part of a JSON document is, which its colour says
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Token {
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
    /// The colour this is drawn in
    fn colour(self) -> Color {
        match self {
            Token::Key => Color::Cyan,
            Token::Text => Color::Green,
            Token::Number => Color::Yellow,
            Token::Literal => Color::Magenta,
        }
    }
}

/// What an object's bytes were judged to be, as it is drawn
#[derive(Debug, Clone, PartialEq, Eq)]
enum Content {
    /// A JSON document, or the start of one
    Json {
        /// The document, a value a line
        text: String,
        /// Where each part with a colour begins and ends, in order
        tokens: Vec<(usize, usize, Token)>,
    },
    /// Text
    Text(String),
    /// An image to be drawn, which is of no use until all of it is read
    Image(Kind),
    /// Anything else
    Hex,
}

impl Content {
    /// Judge what bytes are by what their object says it holds, then by the bytes themselves
    ///
    /// # Arguments
    ///
    /// * `content_type` - The object's media type
    /// * `bytes` - Its first bytes
    /// * `whole` - Whether those are all of it
    fn judge(content_type: &str, bytes: &[u8], whole: bool) -> Self {
        let text = match std::str::from_utf8(bytes) {
            Ok(text) => text,
            // the last character may be cut in two where there is more to read
            Err(error) if !whole && error.error_len().is_none() => {
                std::str::from_utf8(&bytes[..error.valid_up_to()]).unwrap_or_default()
            }
            Err(_) => return Content::Hex,
        };
        // text has no control characters but its whitespace, and the escapes a log is coloured with
        let binary = |c: char| c.is_ascii_control() && !matches!(c, '\t' | '\n' | '\r' | '\u{c}' | '\u{1b}');
        if text.contains(binary) || (text.is_empty() && !bytes.is_empty()) {
            return Content::Hex;
        }
        // a document is what parses as one, and is only tried where it may be one
        let may_be = says_json(content_type) || text.trim_start().starts_with(['{', '[']);
        if may_be && is_json(text, whole) {
            return Content::json(text);
        }
        // what would move the terminal's cursor is drawn as its picture, a line at a time
        let mut drawn = String::with_capacity(text.len());
        for (at, line) in text.split('\n').enumerate() {
            if at > 0 {
                drawn.push('\n');
            }
            let line = line.strip_suffix('\r').unwrap_or(line).replace('\t', "    ");
            drawn.extend(drawn_chars(&line, false));
        }
        Content::Text(drawn)
    }

    /// Lay out a JSON document a value a line, each part as it was written
    ///
    /// It goes over the tokens and builds no value, so a number keeps its digits, a repeated key is there twice, and a
    /// document cut short is laid out as far as it goes.
    ///
    /// # Arguments
    ///
    /// * `raw` - The document, or the start of one
    fn json(raw: &str) -> Self {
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
        Content::Json { text, tokens }
    }

    /// What this is called
    fn name(&self) -> &'static str {
        match self {
            Content::Json { .. } => "JSON",
            Content::Text(_) => "text",
            Content::Image(kind) => kind.name(),
            Content::Hex => "hex",
        }
    }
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

/// Whether a media type is JSON's, or that of something written in it
///
/// # Arguments
///
/// * `content_type` - The media type, with any parameters after it
fn says_json(content_type: &str) -> bool {
    let named = content_type.split(';').next().unwrap_or_default().trim().to_ascii_lowercase();
    named == "application/json" || named == "text/json" || named.ends_with("+json")
}

/// Whether text is a JSON document, or may be the start of one where there is more of it
///
/// # Arguments
///
/// * `text` - The text
/// * `whole` - Whether it is all there is
fn is_json(text: &str, whole: bool) -> bool {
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

/// What was read of an object
#[derive(Debug, Clone)]
pub struct Previewed {
    /// What `stat` answered
    info: ObjectInfo,
    /// Its bytes from its first to the last that was read
    bytes: Arc<Vec<u8>>,
    /// What those are
    content: Content,
    /// Whether it had changed since it was read before, and so was read from its start
    changed: bool,
    /// Why these are an image and yet not drawn, if they are
    undrawn: Option<String>,
}

impl Previewed {
    /// Judge the bytes read of an object
    ///
    /// # Arguments
    ///
    /// * `info` - What `stat` answered
    /// * `bytes` - Its first bytes
    /// * `changed` - Whether it had changed since it was read before
    fn new(info: ObjectInfo, bytes: Vec<u8>, changed: bool) -> Self {
        let whole = bytes.len() as u64 >= info.size;
        let content_type = info.attributes.as_ref().map_or("", |attributes| attributes.content_type.as_str());
        // an image is told by its signature, and one too large is shown as the bytes it is
        let image = Kind::of(&bytes);
        let undrawn = image.and_then(|kind| kind.refusal(info.size, &bytes));
        let content = match image {
            Some(kind) if undrawn.is_none() => Content::Image(kind),
            _ => Content::judge(content_type, &bytes, whole),
        };
        Previewed { info, bytes: Arc::new(bytes), content, changed, undrawn }
    }

    /// The same bytes, of an image that could not be drawn after all
    ///
    /// # Arguments
    ///
    /// * `why` - Why it could not be
    fn refused(&self, why: String) -> Self {
        Previewed { content: Content::Hex, undrawn: Some(why), ..self.clone() }
    }

    /// The image these are, once they are all of it
    fn image(&self) -> Option<Kind> {
        match self.content {
            Content::Image(kind) if !self.more() => Some(kind),
            _ => None,
        }
    }

    /// How many bytes to read after these: all that are left of an image, and a bound of anything else
    fn next_read(&self) -> u64 {
        match self.content {
            Content::Image(_) => self.info.size.saturating_sub(self.bytes.len() as u64),
            _ => PREVIEW_BOUND,
        }
    }

    /// Whether there is more of the object than was read
    fn more(&self) -> bool {
        (self.bytes.len() as u64) < self.info.size
    }

    /// What `stat` answered, a name and a value each
    fn metadata(&self) -> Vec<(&'static str, String)> {
        let info = &self.info;
        let attributes = info.attributes.clone().unwrap_or_default();
        let mut metadata = vec![
            ("size", format!("{} ({} bytes)", human_bytes(info.size), info.size)),
            ("created", format!("{} UTC", time(info.created_ms))),
            ("modified", format!("{} UTC", time(info.modified_ms))),
            ("crc64/nvme", format!("{:016x}", info.checksum)),
            ("etag", info.etag()),
            ("content type", attributes.content_type),
            ("encoding", attributes.content_encoding),
            ("cache control", attributes.cache_control),
        ];
        // a pair a line, and one line that says so where there are none
        for (label, pairs) in [("metadata", attributes.user), ("tag", attributes.tags)] {
            if pairs.is_empty() {
                metadata.push((label, String::new()));
            }
            metadata.extend(pairs.into_iter().map(|(name, value)| (label, format!("{name} = {value}"))));
        }
        metadata
    }
}

/// Why an object could not be read, by the name of its refusal where it has one
///
/// # Arguments
///
/// * `error` - What it was refused with
pub(crate) fn refusal(error: &Errors) -> String {
    match error {
        Errors::Object { outcome, msg, .. } => format!("{outcome:?}: {msg}"),
        Errors::Server { code, msg, .. } => format!("{code:?}: {msg}"),
        error => format!("{error:?}"),
    }
}

/// Read what an object is and the first of its bytes, or the bytes after those that are held
///
/// # Arguments
///
/// * `shoal` - The client to read through
/// * `bucket` - The bucket
/// * `path` - The object's path
/// * `held` - What was read of it before, to read on from
pub(super) async fn read<S>(
    shoal: Arc<Shoal<S>>,
    bucket: BucketId,
    path: String,
    held: Option<Arc<Previewed>>,
) -> Result<Previewed, String>
where
    S: QuerySupport + Send + Sync + 'static,
{
    let objects = shoal.objects(bucket);
    let changed = held.is_some();
    if let Some(held) = held {
        let from = held.bytes.len() as u64;
        let read = objects.read_range(&path, from, held.next_read(), None).await;
        let (info, more) = read.map_err(|error| refusal(&error))?;
        // these go on from those only if they are the same object's, at the same content
        if (info.object, info.content_version) == (held.info.object, held.info.content_version) {
            let bytes = [held.bytes.as_slice(), &more].concat();
            return Ok(Previewed::new(held.info.clone(), bytes, false));
        }
    }
    for _ in 0..READ_TRIES {
        // both at once, since each is a round trip
        let (stat, read) = tokio::join!(objects.stat(&path), objects.read_range(&path, 0, PREVIEW_BOUND, None));
        let info = stat.map_err(|error| refusal(&error))?;
        let (of, bytes) = read.map_err(|error| refusal(&error))?;
        if (info.object, info.content_version) == (of.object, of.content_version) {
            return Ok(Previewed::new(info, bytes, changed));
        }
    }
    Err(format!("the object changed under each of {READ_TRIES} reads of it; open it again"))
}

/// A read or a drawing being waited for, whose task ends once nothing holds this
#[derive(Debug)]
struct Reading {
    /// What ends the task
    task: AbortHandle,
    /// When it was asked for
    since: Instant,
}

impl Drop for Reading {
    /// End the task where it waits, since nobody will take what it reads
    fn drop(&mut self) {
        self.task.abort();
    }
}

/// How what was read is laid out in a pane of some width
#[derive(Debug, Clone)]
struct Laid {
    /// The width
    width: usize,
    /// The lines of what `stat` answered
    metadata: Vec<Line<'static>>,
    /// Where each line of the text begins and ends in it
    folds: Vec<(usize, usize)>,
    /// How many bytes a row of hex has
    hex: usize,
}

impl Laid {
    /// Lay out what was read
    ///
    /// # Arguments
    ///
    /// * `read` - What was read
    /// * `width` - The width, of one column at least
    fn new(read: &Previewed, width: usize) -> Self {
        let mut metadata = Vec::new();
        for (label, value) in read.metadata() {
            let (value, style) = match value.is_empty() {
                true => ("(none)".to_owned(), dim()),
                false => (drawn_chars(&value, false).collect(), Style::default().fg(Color::White)),
            };
            // what a line has no room for goes on under the value, so all of it can be read
            for (at, (from, to)) in fold(&value, width.saturating_sub(LABEL_WIDTH).max(1)).into_iter().enumerate() {
                let label = if at == 0 { label } else { "" };
                let label = Span::styled(format!("{label:<LABEL_WIDTH$}"), Style::default().fg(Color::Cyan));
                metadata.push(Line::from(vec![label, Span::styled(value[from..to].to_owned(), style)]));
            }
        }
        // the bytes are set off from what is said of them
        metadata.push(Line::default());
        let folds = match &read.content {
            Content::Json { text, .. } | Content::Text(text) => fold(text, width),
            // what is said of an image takes the image's place, and never its bytes
            Content::Hex | Content::Image(_) => Vec::new(),
        };
        Laid { width, metadata, folds, hex: if width >= WIDE_HEX { 16 } else { 8 } }
    }

    /// How many lines there are
    ///
    /// # Arguments
    ///
    /// * `read` - What was read, which this is the layout of
    fn lines(&self, read: &Previewed) -> usize {
        let content = match read.content {
            Content::Hex => read.bytes.len().div_ceil(self.hex),
            Content::Image(_) => 0,
            Content::Json { .. } | Content::Text(_) => self.folds.len(),
        };
        self.metadata.len() + content
    }

    /// One of the lines
    ///
    /// # Arguments
    ///
    /// * `read` - What was read, which this is the layout of
    /// * `at` - The line's number
    fn line(&self, read: &Previewed, at: usize) -> Line<'static> {
        // what `stat` answered is over the bytes
        let Some(row) = at.checked_sub(self.metadata.len()) else {
            return self.metadata[at].clone();
        };
        match &read.content {
            Content::Image(_) => Line::default(),
            Content::Hex => {
                let from = row * self.hex;
                let bytes = &read.bytes[from..(from + self.hex).min(read.bytes.len())];
                hex_row(from, bytes, self.hex)
            }
            Content::Text(text) => {
                let (from, to) = self.folds[row];
                Line::from(text[from..to].to_owned())
            }
            Content::Json { text, tokens } => {
                let (mut from, to) = self.folds[row];
                let mut spans = Vec::new();
                // from the first part that reaches this line, which may have begun on one before it
                let first = tokens.partition_point(|(_, ends, _)| *ends <= from);
                for (begins, ends, token) in tokens[first..].iter().take_while(|(begins, _, _)| *begins < to) {
                    let (begins, ends) = ((*begins).max(from), (*ends).min(to));
                    spans.push(Span::raw(text[from..begins].to_owned()));
                    spans.push(Span::styled(text[begins..ends].to_owned(), Style::default().fg(token.colour())));
                    from = ends;
                }
                spans.push(Span::raw(text[from..to].to_owned()));
                Line::from(spans)
            }
        }
    }
}

/// Where each line of a text begins and ends once it is folded to a width
///
/// # Arguments
///
/// * `text` - The text
/// * `width` - The width, of one column at least
fn fold(text: &str, width: usize) -> Vec<(usize, usize)> {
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

/// A row of hex: where it is, its bytes, and those of them that are characters
///
/// # Arguments
///
/// * `at` - Where its first byte is in the object
/// * `bytes` - Its bytes
/// * `per_row` - How many a full row has
fn hex_row(at: usize, bytes: &[u8], per_row: usize) -> Line<'static> {
    let mut hex = String::new();
    for slot in 0..per_row {
        // each eight are set apart, and a short row is padded so its characters line up
        if slot > 0 && slot % 8 == 0 {
            hex.push(' ');
        }
        match bytes.get(slot) {
            Some(byte) => hex.push_str(&format!(" {byte:02x}")),
            None => hex.push_str("   "),
        }
    }
    let shown = |byte: &u8| if byte.is_ascii_graphic() || *byte == b' ' { char::from(*byte) } else { '.' };
    Line::from(vec![
        Span::styled(format!("{at:08x} "), dim()),
        Span::styled(hex, Style::default().fg(Color::White)),
        Span::styled(format!("  {}", bytes.iter().map(shown).collect::<String>()), Style::default().fg(Color::Green)),
    ])
}

/// The keys the last line of an object names, as its keymap writes them
#[derive(Debug, Clone, Default)]
pub struct PreviewKeys {
    /// The key that reads further
    pub reads_further: Option<String>,
    /// The key that scrolls down, which goes from an image to what is said of it
    pub down: Option<String>,
    /// The key that scrolls up, which goes back
    pub up: Option<String>,
}

/// An object opened from a bucket's tree
#[derive(Debug, Clone)]
pub struct Preview {
    /// Its path
    path: String,
    /// What its last read was asked for under, which tells that read's answer from an earlier one's
    sent: Uuid,
    /// The read being waited for, if one is
    reading: Option<Arc<Reading>>,
    /// What was read of it
    read: Option<Arc<Previewed>>,
    /// What to say of the last read, and whether it went wrong
    said: Option<(String, bool)>,
    /// The keys its last line names
    keys: PreviewKeys,
    /// What its image was last asked to be drawn under, which tells that drawing from an earlier one's
    asked: Uuid,
    /// The drawing being waited for and the pane it is for, if one is
    drawing: Option<(Arc<Reading>, Size)>,
    /// Its image, as it was drawn last
    drawn: Option<Arc<Drawn>>,
    /// The pane the last frame had for its image, if it is showing one
    wanted: Option<Size>,
    /// Whether what is said of an image is shown rather than the image
    described: bool,
    /// Whether something is drawn over the results in the next frame
    covered: bool,
    /// Whether the last frame had a place for its image
    shown: bool,
    /// Whether the image's cells may all be new to the terminal in the next frame it is in
    fresh: bool,
    /// When the image's cells were first written, until one of them is written again
    unpainted: Option<Instant>,
    /// How many lines down the pane is
    scroll: usize,
    /// How many lines the last frame had room for
    height: usize,
    /// What was read, laid out for the last frame
    laid: Option<Laid>,
}

impl Preview {
    /// An object none of which was read yet
    ///
    /// # Arguments
    ///
    /// * `path` - Its path
    /// * `keys` - The keys its last line names
    pub(super) fn new(path: String, keys: PreviewKeys) -> Self {
        Preview {
            path,
            sent: Uuid::nil(),
            reading: None,
            read: None,
            said: None,
            keys,
            asked: Uuid::nil(),
            drawing: None,
            drawn: None,
            wanted: None,
            described: false,
            covered: false,
            shown: false,
            fresh: false,
            unpainted: None,
            scroll: 0,
            height: 0,
            laid: None,
        }
    }

    /// The object's path
    #[must_use]
    pub fn path(&self) -> &str {
        &self.path
    }

    /// What was read of it, to read on from
    pub(super) fn held(&self) -> Option<Arc<Previewed>> {
        self.read.clone()
    }

    /// Whether a key has more of it to read, and none of it is being read
    pub(super) fn has_further(&self) -> bool {
        self.reading.is_none() && self.read.as_ref().is_some_and(|read| read.more())
    }

    /// Say a frame is about to be drawn, which this may not be in
    ///
    /// # Arguments
    ///
    /// * `covered` - Whether something is drawn over the results in it
    pub(crate) fn before_frame(&mut self, covered: bool) {
        self.fresh |= !self.shown;
        (self.shown, self.covered) = (false, covered);
    }

    /// Say the terminal was cleared, and whatever image it showed with it
    pub(crate) fn cleared(&mut self) {
        self.fresh = true;
    }

    /// Whether another frame has to follow the last for the terminal to paint the image
    pub(crate) fn wants_a_frame(&self) -> bool {
        self.unpainted.is_some()
    }

    /// Whether the rest of it is to be read with no key pressed: an image of which only a part was
    ///
    /// One that changed under its reads waits for a key, or one that never stops changing would be read forever.
    pub(super) fn wants_rest(&self) -> bool {
        let part = |read: &Arc<Previewed>| matches!(read.content, Content::Image(_)) && !read.changed;
        self.has_further() && self.read.as_ref().is_some_and(part)
    }

    /// The image to draw and the pane to draw it for, unless it is drawn for that already or is being
    pub(super) fn to_draw(&self) -> Option<(Kind, Arc<Vec<u8>>, Size)> {
        let (read, pane) = (self.read.as_ref()?, self.wanted?);
        let drawing = self.drawing.as_ref().map(|(_, pane)| *pane);
        let latest = drawing.or_else(|| self.drawn.as_ref().map(|drawn| drawn.pane));
        (latest != Some(pane)).then_some((read.image()?, read.bytes.clone(), pane))
    }

    /// Wait for a drawing that was started, in place of any that was waited for
    ///
    /// # Arguments
    ///
    /// * `asked` - What it was asked for under
    /// * `pane` - The pane it is for
    /// * `task` - What ends it
    pub(super) fn wait_drawn(&mut self, asked: Uuid, pane: Size, task: AbortHandle) {
        // a pane dragged to another size is waited for since it was first
        let since = self.drawing.as_ref().map_or_else(Instant::now, |(drawing, _)| drawing.since);
        self.asked = asked;
        self.drawing = Some((Arc::new(Reading { task, since }), pane));
    }

    /// Show what a drawing came to, unless it is no longer the one waited for
    ///
    /// # Arguments
    ///
    /// * `asked` - What it was asked for under
    /// * `outcome` - The image, or why it could not be drawn
    pub(super) fn settle_drawn(&mut self, asked: Uuid, outcome: Result<Drawn, String>) {
        if self.asked != asked || self.drawing.take().is_none() {
            return;
        }
        match outcome {
            Ok(drawn) => (self.drawn, self.fresh) = (Some(Arc::new(drawn)), true),
            Err(why) => self.undraw(why),
        }
    }

    /// Show an image as the bytes it is
    ///
    /// # Arguments
    ///
    /// * `why` - Why it is not drawn
    fn undraw(&mut self, why: String) {
        self.read = self.read.take().map(|read| Arc::new(read.refused(why)));
        (self.drawn, self.laid, self.scroll) = (None, None, 0);
    }

    /// Wait for a read that was started
    ///
    /// # Arguments
    ///
    /// * `sent` - What it was asked for under
    /// * `task` - What ends it
    pub(super) fn wait(&mut self, sent: Uuid, task: AbortHandle) {
        self.sent = sent;
        self.reading = Some(Arc::new(Reading { task, since: Instant::now() }));
        self.said = None;
    }

    /// When the read or the drawing being waited for was asked for, and what to say of it, if one is
    #[must_use]
    pub fn reading(&self) -> Option<(Instant, String)> {
        let drawing = self.drawing.as_ref().map(|(drawing, _)| (drawing, "drawing"));
        let (reading, doing) = self.reading.as_ref().map(|reading| (reading, "reading")).or(drawing)?;
        // its name alone, or the whole path where that ends in a `/`
        let name = self.path.rsplit('/').next().filter(|name| !name.is_empty()).unwrap_or(&self.path);
        let name: String = drawn_chars(name, false).collect();
        Some((reading.since, format!("{doing} {name}...")))
    }

    /// Stop waiting for a read or a drawing, returning whether there was one
    pub(super) fn stop(&mut self) -> bool {
        // an image nobody waits for is its bytes, or the next frame would ask for it again
        if self.drawing.take().is_some() {
            self.undraw("the drawing was cancelled".to_owned());
            return true;
        }
        let stopped = self.reading.take().is_some();
        if stopped {
            self.said = Some(("the read was cancelled".to_owned(), false));
        }
        stopped
    }

    /// Show what a read came to, unless it is no longer the one waited for
    ///
    /// # Arguments
    ///
    /// * `sent` - What it was asked for under
    /// * `outcome` - What was read, or why nothing was
    pub(super) fn settle(&mut self, sent: Uuid, outcome: Result<Previewed, String>) {
        if self.sent != sent || self.reading.take().is_none() {
            return;
        }
        match outcome {
            Ok(read) => {
                // what was being looked at is not there any more once the object has changed
                if read.changed {
                    self.scroll = 0;
                    self.drawn = None;
                    self.said = Some(("it changed, so it was read again from its start".to_owned(), false));
                }
                self.read = Some(Arc::new(read));
                self.laid = None;
            }
            // what was read before stays, over why there is no more of it
            Err(why) => self.said = Some((why, true)),
        }
    }

    /// Scroll by half of the pane, what is said of an image being under it
    ///
    /// # Arguments
    ///
    /// * `down` - Whether to go down
    pub(super) fn scroll(&mut self, down: bool) {
        // an image is drawn whole or not at all, so one gives its place up in one step
        let image = self.read.as_ref().is_some_and(|read| read.image().is_some());
        if image && self.described != down && (down || self.scroll == 0) {
            (self.described, self.scroll) = (down, 0);
            return;
        }
        let by = (self.height / 2).max(1);
        // held to the last line as it is drawn
        self.scroll = if down { self.scroll.saturating_add(by) } else { self.scroll.saturating_sub(by) };
    }

    /// The last line: how much was read and what it is, or what came of the last read
    fn foot(&self) -> (String, Style) {
        if let Some((said, wrong)) = &self.said {
            return (said.clone(), Style::default().fg(if *wrong { Color::Red } else { Color::Yellow }));
        }
        let Some(read) = &self.read else {
            return ("reading...".to_owned(), dim());
        };
        let kind = read.content.name();
        if let Content::Image(kind) = read.content {
            return (self.image_foot(read, kind), dim());
        }
        let said = if read.info.size == 0 {
            "it is empty".to_owned()
        } else if read.more() {
            let key = self.keys.reads_further.as_deref().unwrap_or("read_further");
            let (held, size) = (human_bytes(read.bytes.len() as u64), human_bytes(read.info.size));
            format!("{kind}, {held} of {size}, {key} reads further")
        } else {
            format!("{kind}, all of it")
        };
        // why an image is not drawn goes before what is shown of it
        match &read.undrawn {
            Some(why) => (format!("{why}; {said}"), Style::default().fg(Color::Yellow)),
            None => (said, dim()),
        }
    }

    /// The last line of an image: how large it is and the key to what is said of it, or how much of it there is
    ///
    /// # Arguments
    ///
    /// * `read` - What was read of it
    /// * `kind` - What it is
    fn image_foot(&self, read: &Previewed, kind: Kind) -> String {
        if read.more() {
            let (held, size) = (human_bytes(read.bytes.len() as u64), human_bytes(read.info.size));
            let key = self.keys.reads_further.as_deref().unwrap_or("read_further");
            let rest = if self.reading.is_some() { "reading the rest".to_owned() } else { format!("{key} reads the rest") };
            return format!("{}, {held} of {size}, {rest}", kind.name());
        }
        // as it is looked at once that is known, which its header may not say
        let pixels = self.drawn.as_ref().map(|drawn| drawn.pixels).or_else(|| kind.pixels(&read.bytes));
        let pixels = pixels.map_or_else(String::new, |(width, height)| format!(", {width} by {height} pixels"));
        let size = human_bytes(read.info.size);
        let key = match self.described {
            true => format!("{} shows it", self.keys.up.as_deref().unwrap_or("preview_up")),
            false => format!("{} shows what is said of it", self.keys.down.as_deref().unwrap_or("preview_down")),
        };
        format!("{}{pixels}, {size}, {key}", kind.name())
    }

    /// Draw the image in the pane, or say it is being drawn, and note the room there is for it
    ///
    /// # Arguments
    ///
    /// * `frame` - The frame to draw to
    /// * `area` - The room there is for it
    fn draw_image(&mut self, frame: &mut Frame, area: Rect) {
        self.wanted = (area.width > 0 && area.height > 0).then_some(area.as_size());
        self.shown = true;
        // what is over a small image may leave none of its cells
        self.fresh |= self.covered;
        match &self.drawn {
            // the cells over such an image are not drawn again once what covered them is gone, so it is left out until then
            Some(drawn) if self.covered && drawn.under_cells() => {}
            // one drawn for a larger pane is left out until it is drawn for this one
            Some(drawn) => frame.render_widget(Image::new(&drawn.protocol), area),
            None => frame.render_widget(Paragraph::new(Line::styled("drawing...", dim())), area),
        }
        self.nudge(frame, area);
    }

    /// Write one of the image's cells again a while after they were all written, for a terminal that paints it only then
    ///
    /// kitty was seen to leave an image unpainted until the next thing was written, which with no key pressed is never.
    ///
    /// # Arguments
    ///
    /// * `frame` - The frame the image was drawn to
    /// * `area` - The room there is for it
    fn nudge(&mut self, frame: &mut Frame, area: Rect) {
        if self.covered || !self.drawn.as_ref().is_some_and(|drawn| drawn.needs_a_nudge()) {
            self.unpainted = None;
        } else if std::mem::take(&mut self.fresh) {
            self.unpainted = Some(Instant::now());
        } else if self.unpainted.is_some_and(|since| since.elapsed() >= NUDGE_AFTER)
            && let Some(cell) = frame.buffer_mut().cell_mut(area.as_position())
        {
            cell.set_diff_option(CellDiffOption::AlwaysUpdate);
            self.unpainted = None;
        }
    }

    /// Draw the object: its path, what `stat` answered with its bytes under it, and how much of it that is
    ///
    /// # Arguments
    ///
    /// * `frame` - The frame to draw to
    /// * `area` - The pane to draw in
    /// * `border` - The colour of the pane's border
    pub(super) fn draw(&mut self, frame: &mut Frame, area: Rect, border: Color) {
        let width = usize::from(area.width.saturating_sub(2)).max(1);
        let room = usize::from(area.height.saturating_sub(2));
        // a refusal is read whole, over as many of the last lines as it takes
        let (foot, style) = self.foot();
        let foot: String = drawn_chars(&foot, false).collect();
        let folds = fold(&foot, width);
        self.height = room.saturating_sub(folds.len());
        let mut lines = Vec::new();
        (self.wanted, self.unpainted) = (None, self.unpainted.filter(|_| !self.described));
        let image = !self.described && self.read.as_ref().is_some_and(|read| read.image().is_some());
        if let Some(read) = self.read.as_ref().filter(|_| !image) {
            // laid out again only for another width, or once more was read
            let laid = match self.laid.take() {
                Some(laid) if laid.width == width => laid,
                _ => Laid::new(read, width),
            };
            let count = laid.lines(read);
            self.scroll = self.scroll.min(count.saturating_sub(self.height));
            // and no line is built but those on screen
            let shown = self.scroll..count.min(self.scroll + self.height);
            lines.extend(shown.map(|at| laid.line(read, at)));
            self.laid = Some(laid);
        }
        // kept at the foot of the pane, however few lines there are
        lines.resize(self.height, Line::default());
        lines.extend(folds.into_iter().map(|(from, to)| Line::styled(foot[from..to].to_owned(), style)));
        let title = Span::styled(cut_start(&self.path, width), Style::default().add_modifier(Modifier::BOLD));
        let block = Block::default().borders(Borders::ALL).title(title).border_style(Style::default().fg(border));
        let inner = block.inner(area);
        frame.render_widget(Paragraph::new(lines).block(block), area);
        // an image is over the empty lines, its own room being all but the last
        if image {
            let height = u16::try_from(self.height).unwrap_or(inner.height);
            self.draw_image(frame, Rect { height, ..inner });
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The text a JSON document is laid out as, if it is judged one
    ///
    /// # Arguments
    ///
    /// * `raw` - The document
    /// * `whole` - Whether it is all of it
    fn laid_out(raw: &str, whole: bool) -> Option<String> {
        match Content::judge("", raw.as_bytes(), whole) {
            Content::Json { text, .. } => Some(text),
            _ => None,
        }
    }

    /// A document is laid out a value a line, its numbers, repeated keys and escapes as they were written
    #[test]
    fn json_is_laid_out_as_it_was_written() {
        let raw = r#"{"a":1.10e5,"a":[],"b":{ },"c":[true,null,"x, \"y\": {"],"d":12345678901234567890123}"#;
        let expected = [
            "{",
            r#"  "a": 1.10e5,"#,
            r#"  "a": [],"#,
            r#"  "b": {},"#,
            r#"  "c": ["#,
            "    true,",
            "    null,",
            r#"    "x, \"y\": {""#,
            "  ],",
            r#"  "d": 12345678901234567890123"#,
            "}",
        ];
        assert_eq!(laid_out(raw, true), Some(expected.join("\n")));
        // each part's colour is of that part, a name told from a string
        let Content::Json { text, tokens } = Content::json(raw) else { panic!("not JSON") };
        let parts: Vec<_> = tokens.iter().take(2).map(|(from, to, token)| (&text[*from..*to], *token)).collect();
        assert_eq!(parts, [(r#""a""#, Token::Key), ("1.10e5", Token::Number)]);
    }

    /// A document cut anywhere is still JSON where there is more of it, and is not where there is none
    #[test]
    fn a_cut_document_is_json_only_while_there_is_more() {
        let raw = r#"{"a":-1.5e+3,"é":[true,false,null,"x\u00e9\n"],"b":{"c":0}}"#;
        for at in 1..raw.len() {
            let cut = &raw.as_bytes()[..at];
            assert!(matches!(Content::judge("", cut, false), Content::Json { .. }), "cut at {at}");
            assert!(!matches!(Content::judge("", cut, true), Content::Json { .. }), "whole at {at}");
        }
        // what was never JSON is not made so by being cut
        assert_eq!(laid_out("{not json", false), None);
        assert_eq!(laid_out("[section]\nname = 1", false), None);
    }

    /// A document nested as deep as its bytes allow is laid out in memory near its own size
    #[test]
    fn a_deep_document_does_not_outgrow_itself() {
        let raw = "[".repeat(PREVIEW_BOUND as usize);
        let text = laid_out(&raw, false).expect("the start of a document");
        assert!(text.len() <= raw.len() * (2 + INDENT_DEPTH * 2), "{} bytes", text.len());
    }

    /// The bytes say what they are, whatever the object says of them
    #[test]
    fn a_content_type_never_overrides_the_bytes() {
        let judged = |content_type: &str, bytes: &[u8]| Content::judge(content_type, bytes, true).name();
        assert_eq!(judged("application/json; charset=utf-8", b"12"), "JSON");
        assert_eq!(judged("application/geo+json", b"\"x\""), "JSON");
        assert_eq!(judged("text/plain", b"12"), "text");
        assert_eq!(judged("application/json", b"{oops"), "text");
        assert_eq!(judged("text/plain", b"\xff\xfe"), "hex");
        assert_eq!(judged("text/plain", b"a\0b"), "hex");
        assert_eq!(judged("image/png", "héllo\n".as_bytes()), "text");
        // half a character is text only where the rest of it is still to be read
        let half = &"aé".as_bytes()[..2];
        assert_eq!(Content::judge("", half, false), Content::Text("a".to_owned()));
        assert_eq!(judged("", half), "hex");
        // an escape is drawn as its picture, and never sent to the terminal
        let drawn = Content::Text("\u{241b}[31mred\n    x".to_owned());
        assert_eq!(Content::judge("", b"\x1b[31mred\r\n\tx", true), drawn);
    }
}
