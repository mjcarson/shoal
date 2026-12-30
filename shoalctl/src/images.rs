//! Images drawn in the terminal: what the terminal can be trusted with, and an image decoded and scaled to a pane
//!
//! `ratatui-image` draws well in every protocol, but believes whatever a terminal says of itself, and zellij, WezTerm and
//! Konsole say more than they can draw. So the terminal is asked its name first, and [`choose`] goes by that (X45, reef's
//! page `future-work/shoalctl/images.md`).
//!
//! # Invariants
//!
//! **[`Images::detect`] runs in raw mode, before anything else reads the terminal's input.** Its answers arrive as input,
//! and whatever reads them first has them.
//!
//! **An answer that comes too late is never a key press.** [`Late`] takes it out of the UI's events.
//!
//! **An image is held to its pixels as well as its bytes**, before any of it is decoded, and one is decoded at a time, since
//! each may take [`DECODE_BOUND`].

use image::metadata::Orientation;
use image::{DynamicImage, GenericImageView, ImageDecoder, ImageFormat, ImageReader, Limits, Rgba, RgbaImage, imageops};
use ratatui::layout::Size;
use ratatui_image::Resize;
use ratatui_image::picker::cap_parser::QueryStdioOptions;
use ratatui_image::picker::{Capability, Picker, ProtocolType};
use ratatui_image::protocol::Protocol;
use shoaladm::wizard::view::human_bytes;
use std::fmt;
use std::io::Cursor;
use std::sync::Arc;
use std::time::{Duration, Instant};
use tokio::sync::Semaphore;
use tracing::{Level, event};

use crate::keymap::Late;
use crate::theme::Depth;

/// The most bytes an object may have for its image to be read, all of which that takes
pub const IMAGE_BOUND: u64 = 16 << 20;

/// The most pixels an image may have to be decoded
pub const PIXEL_BOUND: u64 = 128_000_000;

/// The most memory an image may take once it is decoded: the most pixels, at four bytes each
const DECODE_BOUND: u64 = PIXEL_BOUND * 4;

/// How long each of the two questions a terminal is asked waits for its answer
const PATIENCE: Duration = Duration::from_secs(2);

/// A format of image that is drawn
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Kind {
    /// A PNG
    Png,
    /// A JPEG
    Jpeg,
}

impl Kind {
    /// What image some bytes are the start of, by their signature
    ///
    /// # Arguments
    ///
    /// * `bytes` - An object's first bytes
    pub(crate) fn of(bytes: &[u8]) -> Option<Self> {
        if bytes.starts_with(b"\x89PNG\r\n\x1a\n") {
            Some(Kind::Png)
        } else if bytes.starts_with(&[0xff, 0xd8, 0xff]) {
            Some(Kind::Jpeg)
        } else {
            None
        }
    }

    /// What this is called
    pub(crate) fn name(self) -> &'static str {
        match self {
            Kind::Png => "PNG",
            Kind::Jpeg => "JPEG",
        }
    }

    /// The decoder's name for this
    fn format(self) -> ImageFormat {
        match self {
            Kind::Png => ImageFormat::Png,
            Kind::Jpeg => ImageFormat::Jpeg,
        }
    }

    /// How many pixels wide and high an image says it is, if its header is among the bytes
    ///
    /// # Arguments
    ///
    /// * `bytes` - The image's first bytes
    pub(crate) fn pixels(self, bytes: &[u8]) -> Option<(u32, u32)> {
        match self {
            // a PNG's first chunk begins with both, whatever is after it
            Kind::Png => {
                let side = |at: usize| Some(u32::from_be_bytes(bytes.get(at..at + 4)?.try_into().ok()?));
                Some((side(16)?, side(20)?))
            }
            Kind::Jpeg => ImageReader::with_format(Cursor::new(bytes), self.format()).into_dimensions().ok(),
        }
    }

    /// Why an image is too large to be drawn, if it is
    ///
    /// # Arguments
    ///
    /// * `size` - How many bytes its object has
    /// * `bytes` - The first of them
    pub(crate) fn refusal(self, size: u64, bytes: &[u8]) -> Option<String> {
        if size > IMAGE_BOUND {
            let (size, bound) = (human_bytes(size), human_bytes(IMAGE_BOUND));
            return Some(format!("a {} of {size} is not drawn, since at most {bound} is", self.name()));
        }
        self.pixels(bytes).and_then(|pixels| self.too_many(pixels))
    }

    /// Why an image of so many pixels is not decoded, if it is not
    ///
    /// # Arguments
    ///
    /// * `pixels` - How many wide and high it is
    fn too_many(self, (width, height): (u32, u32)) -> Option<String> {
        (u64::from(width) * u64::from(height) > PIXEL_BOUND).then(|| {
            let bound = PIXEL_BOUND / 1_000_000;
            format!("a {} of {width} by {height} pixels is not drawn, since at most {bound} million are", self.name())
        })
    }
}

/// An image scaled to a pane and written in the terminal's protocol
pub struct Drawn {
    /// The pane it was scaled to
    pub(crate) pane: Size,
    /// How many pixels wide and high it is, as it is looked at
    pub(crate) pixels: (u32, u32),
    /// What is drawn
    pub(crate) protocol: Protocol,
}

impl Drawn {
    /// Whether this is drawn under the cells rather than in them, so what is drawn over a part of it stays there
    pub(crate) fn under_cells(&self) -> bool {
        matches!(self.protocol, Protocol::Sixel(_) | Protocol::ITerm2(_))
    }

    /// Whether the terminal may leave this unpainted until something is written after it, as kitty does
    pub(crate) fn needs_a_nudge(&self) -> bool {
        matches!(self.protocol, Protocol::Kitty(_))
    }
}

impl fmt::Debug for Drawn {
    /// Write what was drawn, without its bytes
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Drawn").field("pane", &self.pane).field("pixels", &self.pixels).finish_non_exhaustive()
    }
}

/// How images are drawn in the terminal the UI is in
#[derive(Clone)]
pub struct Images {
    /// The protocol, the size of a cell and the background, or half blocks if there is none
    picker: Option<Picker>,
    /// Whether the terminal still owes an answer, having been given up on
    owed: bool,
    /// Whether nothing is to be drawn in colour
    colourless: bool,
    /// Held while an image is decoded, so one is at a time
    turn: Arc<Semaphore>,
}

impl Default for Images {
    /// Draw in half blocks, which every terminal has
    fn default() -> Self {
        Images { picker: None, owed: false, colourless: false, turn: Arc::new(Semaphore::new(1)) }
    }
}

impl From<Picker> for Images {
    /// Draw as a picker says to
    ///
    /// # Arguments
    ///
    /// * `picker` - The protocol and the size of a cell
    fn from(picker: Picker) -> Self {
        Images { picker: Some(picker), ..Images::default() }
    }
}

impl Images {
    /// Say the terminal was given up on, so whatever it still answers is taken out of the UI's keys
    #[must_use]
    pub fn owing(mut self) -> Self {
        self.owed = true;
        self
    }

    /// Draw none in half blocks where nothing is to be drawn in colour, since they are nothing else
    ///
    /// # Arguments
    ///
    /// * `depth` - How many colours the terminal has
    #[must_use]
    pub fn at(mut self, depth: Depth) -> Self {
        self.colourless = depth == Depth::None;
        self
    }

    /// Ask the terminal what it is and what it can draw
    ///
    /// Call this in raw mode, before anything else reads the terminal's input. It takes a round trip or two, and
    /// [`PATIENCE`] in a terminal that answers nothing. In tmux it turns `allow-passthrough` on for the pane.
    #[must_use]
    pub fn detect() -> Self {
        // zellij says it has every protocol, and even its cells' size is not to be believed
        if std::env::var_os("ZELLIJ").is_some() {
            return Images::default();
        }
        let started = Instant::now();
        let options = QueryStdioOptions {
            timeout_ms: PATIENCE.as_millis() as i32,
            terminal_background_color_osc: true,
            ..QueryStdioOptions::default()
        };
        let mut picker = match Picker::from_query_stdio_with_options(options) {
            Ok(picker) => picker,
            Err(error) => {
                event!(Level::WARN, msg = "the terminal could not be asked what it draws", error = %error);
                return Images::default();
            }
        };
        let gave_up = |started: Instant| started.elapsed() + Duration::from_millis(50) >= PATIENCE;
        // one that did not say how large its cells are has half blocks alone, whatever its name
        if picker.capabilities().is_empty() {
            picker.set_protocol_type(ProtocolType::Halfblocks);
            return Images { owed: gave_up(started), ..Images::from(picker) };
        }
        let asked = Instant::now();
        let name = ask(picker.tmux_detected()).unwrap_or_else(|error| {
            event!(Level::WARN, msg = "the terminal could not be asked its name", error = %error);
            None
        });
        let owed = name.is_none() && gave_up(asked);
        // a zellij this side of an ssh is known by its name alone
        if is_zellij(name.as_deref()) {
            return Images { owed, ..Images::default() };
        }
        let sixel = picker.capabilities().contains(&Capability::Sixel);
        let protocol = choose(name.as_deref(), picker.protocol_type(), sixel);
        event!(Level::DEBUG, msg = "images are drawn", name = ?name, detected = ?picker.protocol_type(), protocol = ?protocol);
        picker.set_protocol_type(protocol);
        Images { owed, ..Images::from(picker) }
    }

    /// What takes the answers the terminal still owes out of the UI's events, if it owes any
    pub(crate) fn late(&self) -> Option<Late> {
        self.owed.then(Late::default)
    }

    /// Decode an image and scale it to a pane, off the UI's thread and in its turn
    ///
    /// # Arguments
    ///
    /// * `kind` - What it is
    /// * `bytes` - All of its object
    /// * `pane` - The room there is for it, in cells
    pub(crate) async fn draw(self, kind: Kind, bytes: Arc<Vec<u8>>, pane: Size) -> Result<Drawn, String> {
        // a protocol sends a picture, where half blocks are coloured text
        let blocks = self.picker.as_ref().is_none_or(|picker| picker.protocol_type() == ProtocolType::Halfblocks);
        if self.colourless && blocks {
            return Err(format!("this {} is not drawn: this terminal has only half blocks for it, and `NO_COLOR` is set", kind.name()));
        }
        let turn = self.turn.acquire_owned().await.map_err(|error| error.to_string())?;
        let picker = self.picker;
        // the turn goes with the work, which goes on once nobody waits for it
        let drawing = tokio::task::spawn_blocking(move || {
            let _turn = turn;
            // made here, since in tmux it runs a program
            draw(&picker.unwrap_or_else(Picker::halfblocks), kind, &bytes, pane)
        });
        match drawing.await {
            Ok(drawn) => drawn.map_err(|why| format!("this {} could not be drawn: {why}", kind.name())),
            Err(_) => Err(format!("this {} could not be drawn: its decoder panicked", kind.name())),
        }
    }
}

/// Decode an image, scale it to a pane and write it in a protocol
///
/// # Arguments
///
/// * `picker` - The protocol, the size of a cell and the background
/// * `kind` - What it is
/// * `bytes` - All of its object
/// * `pane` - The room there is for it, in cells
fn draw(picker: &Picker, kind: Kind, bytes: &[u8], pane: Size) -> Result<Drawn, String> {
    // hold the decoder to its memory, and the image to its pixels before one of them is decoded
    let mut limits = Limits::no_limits();
    limits.max_alloc = Some(DECODE_BOUND);
    let mut reader = ImageReader::with_format(Cursor::new(bytes), kind.format());
    reader.limits(limits);
    let mut decoder = reader.into_decoder().map_err(|error| error.to_string())?;
    let (width, height) = decoder.dimensions();
    if let Some(why) = kind.too_many((width, height)) {
        return Err(why);
    }
    if decoder.total_bytes() > DECODE_BOUND {
        return Err(format!("it takes more than {} decoded", human_bytes(DECODE_BOUND)));
    }
    // a camera held on its side says so, and leaves the pixels as they were
    let turned = decoder.orientation().unwrap_or(Orientation::NoTransforms);
    let sideways = matches!(
        turned,
        Orientation::Rotate90 | Orientation::Rotate270 | Orientation::Rotate90FlipH | Orientation::Rotate270FlipH
    );
    let pixels = if sideways { (height, width) } else { (width, height) };
    let image = DynamicImage::from_decoder(decoder).map_err(|error| error.to_string())?;
    // the room there is, in pixels
    let font = picker.font_size();
    let (cell_width, cell_height) = (u32::from(font.width.max(1)), u32::from(font.height.max(1)));
    let room = (u32::from(pane.width) * cell_width, u32::from(pane.height) * cell_height);
    // turned once it is small, so no second copy of every pixel is made
    let (across, down) = if sideways { (room.1, room.0) } else { room };
    let mut image = if image.width() > across || image.height() > down {
        image.resize(across, down, imageops::FilterType::Triangle)
    } else {
        image
    };
    image.apply_orientation(turned);
    // laid over the terminal's own background, in whole cells so nothing scales it again
    let (wide, high) = image.dimensions();
    let cells = (wide.div_ceil(cell_width) * cell_width, high.div_ceil(cell_height) * cell_height);
    let background = picker.capabilities().iter().find_map(|capability| match capability {
        Capability::Background(r, g, b) => Some(Rgba([*r, *g, *b, u8::MAX])),
        _ => None,
    });
    let mut whole = RgbaImage::from_pixel(cells.0, cells.1, background.unwrap_or(Rgba([0; 4])));
    imageops::overlay(&mut whole, &image.into_rgba8(), 0, 0);
    let protocol = picker.new_protocol(whole.into(), pane, Resize::Fit(None)).map_err(|error| error.to_string())?;
    Ok(Drawn { pane, pixels, protocol })
}

/// Whether a terminal's name is zellij's
///
/// # Arguments
///
/// * `name` - What the terminal calls itself
fn is_zellij(name: Option<&str>) -> bool {
    name.is_some_and(|name| name.to_lowercase().contains("zellij"))
}

/// Choose the protocol a terminal of some name can be trusted with
///
/// # Arguments
///
/// * `name` - What the terminal calls itself, if it has a name
/// * `detected` - The protocol the drawing crate detected
/// * `sixel` - Whether the terminal says it has sixel
fn choose(name: Option<&str>, detected: ProtocolType, sixel: bool) -> ProtocolType {
    let name = name.unwrap_or_default().to_lowercase();
    // zellij says it has every protocol, Konsole's sixel is known to be wrong and its kitty has no placeholders
    if name.contains("zellij") || name.contains("konsole") {
        ProtocolType::Halfblocks
    // only these two draw kitty's placeholders
    } else if name.contains("kitty") || name.contains("ghostty") {
        detected
    // these say they have kitty's protocol but not its placeholders, and draw iTerm2's
    } else if name.contains("wezterm") || name.contains("iterm2") {
        ProtocolType::Iterm2
    } else if sixel {
        ProtocolType::Sixel
    } else {
        ProtocolType::Halfblocks
    }
}

/// Find a terminal's name in whatever it answered
///
/// # Arguments
///
/// * `answer` - Everything read since the question
fn parse(answer: &str) -> Option<String> {
    // a name is `ESC P > | name ESC \`
    let from = answer.find("\x1bP>|")? + 4;
    let to = answer[from..].find('\x1b')? + from;
    Some(answer[from..to].to_owned())
}

/// Ask the terminal its name, returning nothing if it has none or never answers
///
/// # Arguments
///
/// * `in_tmux` - Whether to ask the terminal tmux is in, rather than tmux
#[cfg(unix)]
fn ask(in_tmux: bool) -> std::io::Result<Option<String>> {
    use rustix::event::{PollFd, PollFlags, Timespec, poll};
    use std::io::Write;

    // the attributes every terminal answers come second, so their answer ends the wait
    let question: &[u8] =
        if in_tmux { b"\x1bPtmux;\x1b\x1b[>q\x1b\x1b[c\x1b\\" } else { b"\x1b[>q\x1b[c" };
    let mut stdout = std::io::stdout();
    stdout.write_all(question)?;
    stdout.flush()?;
    // read past the standard library's buffer, or a poll would miss what it holds
    let stdin = rustix::stdio::stdin();
    let (mut answer, deadline) = (Vec::new(), Instant::now() + PATIENCE);
    loop {
        let left = deadline.saturating_duration_since(Instant::now());
        let wait = Timespec::try_from(left).map_err(std::io::Error::other)?;
        let mut fds = [PollFd::new(&stdin, PollFlags::IN)];
        if left.is_zero() {
            break;
        }
        match poll(&mut fds, Some(&wait)) {
            Ok(0) => break,
            Ok(_) => {}
            // a signal, such as a resize's, is no answer
            Err(rustix::io::Errno::INTR) => continue,
            Err(error) => return Err(error.into()),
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

/// Ask the terminal its name, which is only known how to where it is a unix terminal
///
/// # Arguments
///
/// * `_in_tmux` - Whether to ask the terminal tmux is in, rather than tmux
#[cfg(not(unix))]
fn ask(_in_tmux: bool) -> std::io::Result<Option<String>> {
    Ok(None)
}

#[cfg(test)]
mod tests {
    use super::*;
    use image::{GenericImage, RgbImage};
    use ratatui::buffer::Buffer;
    use ratatui::layout::Rect;
    use ratatui::style::Color;
    use ratatui::widgets::Widget;

    /// Every protocol a terminal may be detected to have
    const PROTOCOLS: [ProtocolType; 4] =
        [ProtocolType::Halfblocks, ProtocolType::Sixel, ProtocolType::Kitty, ProtocolType::Iterm2];

    /// A terminal that says more than it can draw gets half blocks, whatever was detected of it, and one that is known gets
    /// the protocol it draws
    #[test]
    fn a_protocol_is_chosen_by_the_name() {
        for detected in PROTOCOLS {
            for sixel in [false, true] {
                for name in ["Zellij(0.45.1)", "Konsole 25.12.3"] {
                    assert_eq!(choose(Some(name), detected, sixel), ProtocolType::Halfblocks, "{name}");
                }
                for name in ["WezTerm 20240203-110809", "iTerm2 3.6"] {
                    assert_eq!(choose(Some(name), detected, sixel), ProtocolType::Iterm2, "{name}");
                }
                for name in ["kitty(0.45.0)", "ghostty 1.3.0"] {
                    assert_eq!(choose(Some(name), detected, sixel), detected, "{name}");
                }
            }
            // one nobody knows, or with no name, is believed about sixel alone
            for name in [None, Some("foot(1.25.0)"), Some("tmux 3.6a")] {
                assert_eq!(choose(name, detected, false), ProtocolType::Halfblocks, "{name:?}");
                assert_eq!(choose(name, detected, true), ProtocolType::Sixel, "{name:?}");
            }
        }
        assert!(is_zellij(Some("Zellij(0.45.1)")) && !is_zellij(None));
    }

    /// A name is read from among the other answers, and only once it is whole
    #[test]
    fn a_name_is_parsed() {
        assert_eq!(parse("\x1bP>|WezTerm 20240203\x1b\\\x1b[?65;4c").as_deref(), Some("WezTerm 20240203"));
        assert_eq!(parse("\x1b[?65;4c"), None);
        assert_eq!(parse("\x1bP>|WezT"), None);
    }

    /// An image with a colour of its own in each corner: red, green, blue and yellow
    ///
    /// # Arguments
    ///
    /// * `width` - How many pixels wide it is
    /// * `height` - How many pixels high it is
    fn corners(width: u32, height: u32) -> RgbImage {
        RgbImage::from_fn(width, height, |x, y| match (x < width / 2, y < height / 2) {
            (true, true) => image::Rgb([220, 30, 30]),
            (false, true) => image::Rgb([30, 200, 30]),
            (true, false) => image::Rgb([30, 60, 220]),
            (false, false) => image::Rgb([230, 210, 30]),
        })
    }

    /// An image as an object's bytes
    ///
    /// # Arguments
    ///
    /// * `image` - The image
    /// * `kind` - What to write it as
    fn encoded(image: impl Into<DynamicImage>, kind: Kind) -> Vec<u8> {
        let mut bytes = Cursor::new(Vec::new());
        image.into().write_to(&mut bytes, kind.format()).expect("an image in memory");
        bytes.into_inner()
    }

    /// The colours half blocks drew an image's corners in, a cell in from its edge: the top's, then the bottom's
    ///
    /// # Arguments
    ///
    /// * `drawn` - What was drawn
    fn corner_colours(drawn: &Drawn) -> [Color; 4] {
        let area = Rect::from((ratatui::layout::Position::ORIGIN, drawn.pane));
        let mut buffer = Buffer::empty(area);
        ratatui_image::Image::new(&drawn.protocol).render(area, &mut buffer);
        let size = drawn.protocol.size();
        let (right, bottom) = (size.width - 2, size.height - 2);
        [(1, 1), (right, 1), (1, bottom), (right, bottom)].map(|at| buffer[at].bg)
    }

    /// Whether a colour is near another, which a JPEG's is
    ///
    /// # Arguments
    ///
    /// * `found` - The colour
    /// * `wanted` - The other
    fn near(found: Color, wanted: [u8; 3]) -> bool {
        matches!(found, Color::Rgb(r, g, b) if [r, g, b].iter().zip(wanted).all(|(a, b)| a.abs_diff(b) < 24))
    }

    /// Both formats are drawn by every protocol, whole, in proportion and within the pane
    #[test]
    fn each_format_is_drawn_by_each_protocol() {
        for kind in [Kind::Png, Kind::Jpeg] {
            let bytes = encoded(corners(1_000, 500), kind);
            assert_eq!((Kind::of(&bytes), kind.pixels(&bytes)), (Some(kind), Some((1_000, 500))));
            for protocol in PROTOCOLS {
                let mut picker = Picker::halfblocks();
                picker.set_protocol_type(protocol);
                let drawn = draw(&picker, kind, &bytes, Size::new(40, 30)).expect("it is drawn");
                // twice as wide as high, in cells twice as high as wide
                assert_eq!((drawn.pixels, drawn.protocol.size()), ((1_000, 500), Size::new(40, 10)));
                assert_eq!(drawn.under_cells(), matches!(protocol, ProtocolType::Sixel | ProtocolType::Iterm2));
            }
            let drawn = draw(&Picker::halfblocks(), kind, &bytes, Size::new(40, 30)).expect("it is drawn");
            let wanted = [[220, 30, 30], [30, 200, 30], [30, 60, 220], [230, 210, 30]];
            let found = corner_colours(&drawn);
            assert!(found.iter().zip(wanted).all(|(found, wanted)| near(*found, wanted)), "{found:?}");
        }
    }

    /// With no colour half blocks are refused, saying why, and a protocol that sends the picture is not
    #[tokio::test]
    async fn half_blocks_need_colour() {
        let bytes = Arc::new(encoded(corners(80, 40), Kind::Png));
        for protocol in PROTOCOLS {
            let mut picker = Picker::halfblocks();
            picker.set_protocol_type(protocol);
            let images = Images::from(picker).at(Depth::None);
            let drawn = images.draw(Kind::Png, bytes.clone(), Size::new(20, 10)).await;
            assert_eq!(drawn.is_err(), protocol == ProtocolType::Halfblocks, "{protocol:?}");
        }
        let refused = Images::default().at(Depth::None).draw(Kind::Png, bytes.clone(), Size::new(20, 10)).await;
        assert!(refused.expect_err("it is refused").contains("NO_COLOR"));
        assert!(Images::default().at(Depth::Sixteen).draw(Kind::Png, bytes, Size::new(20, 10)).await.is_ok());
    }

    /// A photo taken on its side is drawn upright
    #[test]
    fn a_turned_jpeg_is_drawn_upright() {
        let bytes = encoded(corners(400, 200), Kind::Jpeg);
        // an EXIF segment that says a quarter turn clockwise is to be made, put after the start of the image
        let mut exif = b"\xff\xe1\x00\x22Exif\0\0MM\0\x2a\0\0\0\x08\0\x01".to_vec();
        exif.extend_from_slice(b"\x01\x12\0\x03\0\0\0\x01\0\x06\0\0\0\0\0\0");
        let turned = [&bytes[..2], &exif, &bytes[2..]].concat();
        let drawn = draw(&Picker::halfblocks(), Kind::Jpeg, &turned, Size::new(20, 30)).expect("it is drawn");
        assert_eq!((drawn.pixels, drawn.protocol.size()), ((200, 400), Size::new(20, 20)));
        // what was at the bottom left is at the top left
        let wanted = [[30, 60, 220], [220, 30, 30], [230, 210, 30], [30, 200, 30]];
        let found = corner_colours(&drawn);
        assert!(found.iter().zip(wanted).all(|(found, wanted)| near(*found, wanted)), "{found:?}");
    }

    /// A small image is drawn at its own size, and one a pixel wide in a cell
    #[test]
    fn an_image_is_never_made_larger() {
        let size = |width, height| {
            let bytes = encoded(corners(width, height), Kind::Png);
            draw(&Picker::halfblocks(), Kind::Png, &bytes, Size::new(40, 30)).expect("it is drawn").protocol.size()
        };
        assert_eq!(size(95, 41), Size::new(10, 3));
        assert_eq!(size(1, 1), Size::new(1, 1));
        assert_eq!(size(4, 5_000), Size::new(1, 30));
    }

    /// An image past a bound is refused by its size and by its pixels, from its first bytes alone
    #[test]
    fn a_bound_is_judged_by_the_first_bytes() {
        let mut bytes = encoded(corners(8, 8), Kind::Png);
        assert_eq!(Kind::Png.refusal(IMAGE_BOUND, &bytes), None);
        let large = Kind::Png.refusal(IMAGE_BOUND + (4 << 20), &bytes).expect("too large");
        assert_eq!(large, "a PNG of 20.0 MiB is not drawn, since at most 16.0 MiB is");
        // a header that says there are far more pixels than there are bytes for
        bytes[16..24].copy_from_slice(&[0, 0, 0x4e, 0x20, 0, 0, 0x4e, 0x20]);
        let many = Kind::Png.refusal(1_000, &bytes).expect("too many");
        assert_eq!(many, "a PNG of 20000 by 20000 pixels is not drawn, since at most 128 million are");
        assert!(draw(&Picker::halfblocks(), Kind::Png, &bytes, Size::new(4, 4)).is_err());
        // a cut one is no image, and bytes of anything else are none
        let mut jpeg = encoded(corners(80, 80), Kind::Jpeg);
        jpeg.truncate(40);
        assert!(draw(&Picker::halfblocks(), Kind::Jpeg, &jpeg, Size::new(4, 4)).is_err());
        assert_eq!(Kind::of(b"GIF89a"), None);
    }

    /// Transparent pixels are drawn over nothing rather than refused, and a large one is still scaled
    #[test]
    fn transparency_is_kept() {
        let mut image = DynamicImage::new_rgba8(900, 900);
        image.put_pixel(0, 0, Rgba([255; 4]));
        let bytes = encoded(image, Kind::Png);
        let drawn = draw(&Picker::halfblocks(), Kind::Png, &bytes, Size::new(10, 10)).expect("it is drawn");
        assert_eq!(drawn.protocol.size(), Size::new(10, 5));
    }
}
