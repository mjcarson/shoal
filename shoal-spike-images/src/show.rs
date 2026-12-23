//! An image drawn in this terminal a stage at a time, as shoalctl's preview would draw it

use clap::{Args, ValueEnum};
use color_eyre::eyre::bail;
use crossterm::event::{self, Event};
use image::DynamicImage;
use ratatui::backend::CrosstermBackend;
use ratatui::layout::{Constraint, Layout, Rect, Size};
use ratatui::style::{Style, Stylize};
use ratatui::widgets::{Block, List, Paragraph};
use ratatui::{Frame, Terminal};
use ratatui_image::picker::cap_parser::QueryStdioOptions;
use ratatui_image::picker::{Picker, ProtocolType};
use ratatui_image::protocol::Protocol;
use ratatui_image::{FilterType, Image, Resize};
use serde::Serialize;
use std::io::{Stdout, stdout};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant};

use crate::counting::Counting;
use crate::naming;

/// How long the lab has to answer a stage before the spike gives up
const LAB_PATIENCE: Duration = Duration::from_secs(60);

/// The protocol to draw with, whatever was detected
#[derive(Clone, Copy, ValueEnum)]
pub enum Forced {
    /// Two coloured halves a cell
    Halfblocks,
    /// Sixel
    Sixel,
    /// kitty's
    Kitty,
    /// iTerm2's
    Iterm2,
}

impl From<Forced> for ProtocolType {
    /// Name the crate's protocol
    ///
    /// # Arguments
    ///
    /// * `forced` - The protocol asked for
    fn from(forced: Forced) -> Self {
        match forced {
            Forced::Halfblocks => ProtocolType::Halfblocks,
            Forced::Sixel => ProtocolType::Sixel,
            Forced::Kitty => ProtocolType::Kitty,
            Forced::Iterm2 => ProtocolType::Iterm2,
        }
    }
}

/// What to show, and how
#[derive(Args)]
pub struct ShowArgs {
    /// The image to draw
    file: PathBuf,
    /// Draw with this protocol rather than the one detected
    #[arg(long)]
    protocol: Option<Forced>,
    /// Choose the protocol by the terminal's own name, rather than as the image crate does
    #[arg(long)]
    named: bool,
    /// How long to wait for the terminal's answers
    #[arg(long, default_value_t = 2000)]
    timeout_ms: i32,
    /// A folder to say each stage in, waiting for `<stage>.ack`; without one a key moves on
    #[arg(long)]
    sync: Option<PathBuf>,
    /// Where the record goes as JSON
    #[arg(long)]
    out: Option<PathBuf>,
}

/// What one stage drew
#[derive(Serialize)]
struct Stage {
    /// The stage's name
    name: &'static str,
    /// How many bytes were written to the terminal
    bytes: u64,
    /// How long the draw took, the terminal's reading of it included
    draw_ms: f64,
}

/// What one run found
#[derive(Serialize, Default)]
struct Record {
    /// The environment detection reads
    env: Vec<(String, String)>,
    /// The protocol detected
    detected: String,
    /// What the terminal calls itself, if it was asked
    name: Option<String>,
    /// How long asking its name took
    name_ms: f64,
    /// The protocol drawn with
    drawn: String,
    /// Everything the terminal said it could do
    capabilities: String,
    /// The font's size in pixels
    font: (u16, u16),
    /// The screen's size in cells
    screen: (u16, u16),
    /// How long detection took
    detect_ms: f64,
    /// What reached the UI's own events after detection, which nobody typed
    strays: Vec<String>,
    /// Each stage drawn
    stages: Vec<Stage>,
}

/// A terminal whose writes are counted
type Counted = Terminal<CrosstermBackend<Counting<Stdout>>>;

/// How the screen is laid out at a stage
#[derive(Clone, Copy)]
struct View<'a> {
    /// The image, if the pane is open
    image: Option<&'a Protocol>,
    /// The share of the screen the list takes
    share: u16,
    /// The row under the cursor
    cursor: usize,
}

/// The two panes of the screen
///
/// # Arguments
///
/// * `area` - The whole screen
/// * `share` - The share of it the list takes
fn panes(area: Rect, share: u16) -> [Rect; 2] {
    // the image is under the list on a narrow screen, as shoalctl's preview is
    let split = [Constraint::Percentage(share), Constraint::Fill(1)];
    if area.width < 100 {
        Layout::vertical(split).areas(area)
    } else {
        Layout::horizontal(split).areas(area)
    }
}

/// Draw the screen
///
/// # Arguments
///
/// * `frame` - The frame to draw in
/// * `view` - What to draw
fn draw(frame: &mut Frame, view: View) {
    let [left, right] = panes(frame.area(), view.share);
    // the list every stage has, long enough to fill any screen
    let rows = (0..200).map(|row| {
        let line = format!("posters/{row:04}.png  {:>9} bytes", row * 7919);
        if row == view.cursor { line.reversed() } else { line.into() }
    });
    let list = List::new(rows).block(Block::bordered().title("Posters"));
    match view.image {
        Some(image) => {
            // the pane's border shows whether an image spills out of it
            let block = Block::bordered().title("Preview").border_style(Style::new().cyan());
            let inner = block.inner(right);
            frame.render_widget(list, left);
            frame.render_widget(block, right);
            frame.render_widget(Image::new(image), inner);
        }
        None => {
            // text over everything the image covered, half of it blank
            frame.render_widget(list, left);
            let text = "the pane is closed\n\n".repeat(100);
            frame.render_widget(Paragraph::new(text), right);
        }
    }
}

/// Scale and encode an image for a pane
///
/// # Arguments
///
/// * `picker` - What was detected
/// * `image` - The image to encode
/// * `screen` - The whole screen
/// * `share` - The share of it the list takes
fn encode(picker: &Picker, image: &DynamicImage, screen: Rect, share: u16) -> color_eyre::Result<Protocol> {
    // what is left inside the pane's border
    let inner = Block::bordered().inner(panes(screen, share)[1]);
    let size = Size::new(inner.width, inner.height);
    let resize = Resize::Fit(Some(FilterType::Triangle));
    Ok(picker.new_protocol(image.clone(), size, resize)?)
}

/// Collect whatever reaches the UI's events until they are quiet
///
/// # Arguments
///
/// * `quiet` - How long without an event is quiet
fn strays(quiet: Duration) -> color_eyre::Result<Vec<String>> {
    let mut found = Vec::new();
    // nobody types in the lab, so an event is an answer that came too late
    while event::poll(quiet)? {
        found.push(format!("{:?}", event::read()?));
    }
    Ok(found)
}

/// Wait until a stage has been looked at
///
/// # Arguments
///
/// * `sync` - The folder the lab watches, if it is running this
/// * `name` - The stage
fn hold(sync: Option<&Path>, name: &str) -> color_eyre::Result<()> {
    match sync {
        Some(dir) => {
            // say the stage is drawn, then wait for the lab's screenshot
            std::fs::write(dir.join(format!("{name}.ready")), "")?;
            let ack = dir.join(format!("{name}.ack"));
            let started = Instant::now();
            while !ack.exists() {
                if started.elapsed() > LAB_PATIENCE {
                    bail!("the lab never answered {name}");
                }
                std::thread::sleep(Duration::from_millis(20));
            }
        }
        // a person moves on with a key
        None => while !matches!(event::read()?, Event::Key(_)) {},
    }
    Ok(())
}

/// Draw one stage and record what it wrote
///
/// # Arguments
///
/// * `terminal` - The terminal to draw in
/// * `count` - The bytes written to it
/// * `name` - The stage
/// * `view` - What to draw
fn stage(terminal: &mut Counted, count: &Arc<AtomicU64>, name: &'static str, view: View) -> color_eyre::Result<Stage> {
    let (before, started) = (count.load(Ordering::Relaxed), Instant::now());
    terminal.draw(|frame| draw(frame, view))?;
    Ok(Stage {
        name,
        bytes: count.load(Ordering::Relaxed) - before,
        draw_ms: started.elapsed().as_secs_f64() * 1e3,
    })
}

/// Detect this terminal and draw every stage
///
/// # Arguments
///
/// * `args` - What to show, and how
/// * `record` - Where to put what was found
fn stages(args: &ShowArgs, record: &mut Record) -> color_eyre::Result<()> {
    // detect before anything reads an event, since both read stdin
    let started = Instant::now();
    let mut picker = Picker::from_query_stdio_with_options(QueryStdioOptions {
        timeout_ms: args.timeout_ms,
        ..Default::default()
    })?;
    record.detect_ms = started.elapsed().as_secs_f64() * 1e3;
    record.detected = format!("{:?}", picker.protocol_type());
    record.capabilities = format!("{:?}", picker.capabilities());
    record.font = (picker.font_size().width, picker.font_size().height);
    // ask its name once tmux passes the question on, which the image crate's detection sees to
    if args.named {
        let started = Instant::now();
        let patience = Duration::from_millis(args.timeout_ms as u64);
        record.name = naming::ask(picker.tmux_detected(), patience)?;
        record.name_ms = started.elapsed().as_secs_f64() * 1e3;
        let in_zellij = std::env::var_os("ZELLIJ").is_some();
        picker.set_protocol_type(naming::choose(record.name.as_deref(), in_zellij, &picker));
    }
    // draw with what was asked for, if anything was
    if let Some(forced) = args.protocol {
        picker.set_protocol_type(forced.into());
    }
    record.drawn = format!("{:?}", picker.protocol_type());
    // an answer that missed detection arrives as a key press
    record.strays = strays(Duration::from_millis(1500))?;
    // count everything written from here
    let image = image::open(&args.file)?;
    let (writer, count) = Counting::new(stdout());
    let mut terminal = Terminal::new(CrosstermBackend::new(writer))?;
    let size = terminal.size()?;
    let screen = Rect::new(0, 0, size.width, size.height);
    record.screen = (size.width, size.height);
    // the image at both sizes it is drawn at
    let wide = encode(&picker, &image, screen, 50)?;
    let narrow = encode(&picker, &image, screen, 70)?;
    // draw it, draw it again, move the cursor beside it, narrow its pane, and close it
    let views = [
        ("1-open", View { image: Some(&wide), share: 50, cursor: 0 }),
        ("2-same", View { image: Some(&wide), share: 50, cursor: 0 }),
        ("3-moved", View { image: Some(&wide), share: 50, cursor: 3 }),
        ("4-narrow", View { image: Some(&narrow), share: 70, cursor: 3 }),
        ("5-closed", View { image: None, share: 50, cursor: 3 }),
    ];
    for (name, view) in views {
        record.stages.push(stage(&mut terminal, &count, name, view)?);
        hold(args.sync.as_deref(), name)?;
    }
    Ok(())
}

/// Show an image in this terminal, a stage at a time
///
/// # Arguments
///
/// * `args` - What to show, and how
pub fn run(args: &ShowArgs) -> color_eyre::Result<()> {
    // what detection reads from the environment
    let names = [
        "TERM", "TERM_PROGRAM", "COLORTERM", "TMUX", "ZELLIJ", "KITTY_WINDOW_ID", "WEZTERM_EXECUTABLE",
        "KONSOLE_VERSION", "LC_TERMINAL", "SSH_CONNECTION",
    ];
    let mut record = Record {
        env: names
            .iter()
            .filter_map(|name| Some((name.to_string(), std::env::var(name).ok()?)))
            .collect(),
        ..Default::default()
    };
    // the same order shoalctl would take: the terminal, then detection, then the UI
    ratatui::init();
    let result = stages(args, &mut record);
    ratatui::restore();
    // keep the record of a run that failed too
    let json = serde_json::to_string_pretty(&record)?;
    match &args.out {
        Some(path) => std::fs::write(path, json)?,
        None => println!("{json}"),
    }
    result
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::images;
    use ratatui::backend::TestBackend;
    use ratatui::style::Color;

    /// Half blocks draw the image's own colours, each corner in its place
    #[test]
    fn half_blocks_draw_each_corner() {
        let picker = Picker::halfblocks();
        let image = DynamicImage::ImageRgb8(images::photo(800, 600));
        let screen = Rect::new(0, 0, 120, 40);
        let protocol = encode(&picker, &image, screen, 50).unwrap();
        // draw it as a stage would
        let mut terminal = Terminal::new(TestBackend::new(120, 40)).unwrap();
        let view = View { image: Some(&protocol), share: 50, cursor: 0 };
        terminal.draw(|frame| draw(frame, view)).unwrap();
        // find the image inside the pane's border
        let inner = Block::bordered().inner(panes(screen, 50)[1]);
        let size = protocol.size();
        let buffer = terminal.backend().buffer();
        let colour = |x: u16, y: u16| buffer[(inner.x + x, inner.y + y)].fg;
        // the corner each colour belongs to, a cell in from the edge
        let (right, bottom) = (size.width - 2, size.height - 2);
        let near = |found: Color, wanted: [u8; 3]| match found {
            Color::Rgb(r, g, b) => [r, g, b].iter().zip(wanted).all(|(a, b)| a.abs_diff(b) < 24),
            _ => false,
        };
        assert!(near(colour(1, 1), [220, 30, 30]));
        assert!(near(colour(right, 1), [30, 200, 30]));
        assert!(near(colour(1, bottom), [30, 60, 220]));
        assert!(near(colour(right, bottom), [230, 210, 30]));
    }
}
