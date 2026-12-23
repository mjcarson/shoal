//! What an image costs shoalctl itself, with no terminal reading it

use image::DynamicImage;
use ratatui::backend::CrosstermBackend;
use ratatui::layout::{Rect, Size};
use ratatui::{Terminal, TerminalOptions, Viewport};
use ratatui_image::picker::{Picker, ProtocolType};
use ratatui_image::protocol::Protocol;
use ratatui_image::protocol::kitty::Kitty;
use ratatui_image::{FilterType, FontSize, Image, Resize};
use std::path::Path;
use std::sync::atomic::Ordering;
use std::time::Instant;

use crate::counting::Counting;

/// The font every figure is taken at, in pixels
const FONT: FontSize = FontSize::new(10, 20);

/// The insides of a preview's pane: under the tree at 80x24, and beside it at 200x50
const PANES: [(&str, Size); 2] = [
    ("80x24", Size::new(78, 10)),
    ("200x50", Size::new(98, 46)),
];

/// Every way of drawing, by name, kitty's with and without its compression
const WAYS: [&str; 5] = ["halfblocks", "sixel", "iterm2", "kitty", "kitty-zlib"];

/// Describe some rounds as their median, least and most
///
/// # Arguments
///
/// * `rounds` - Each round's milliseconds
fn spread(rounds: &mut [f64]) -> String {
    rounds.sort_by(f64::total_cmp);
    let (low, high) = (rounds[0], rounds[rounds.len() - 1]);
    format!("{:.2} [{low:.2}, {high:.2}]", rounds[rounds.len() / 2])
}

/// Time some rounds of one step, in milliseconds
///
/// # Arguments
///
/// * `rounds` - How many rounds to take
/// * `step` - The step to time
fn timed<T>(rounds: usize, mut step: impl FnMut() -> T) -> Vec<f64> {
    (0..rounds)
        .map(|_| {
            let started = Instant::now();
            // drop what it made only once the clock has stopped
            let made = std::hint::black_box(step());
            let took = started.elapsed().as_secs_f64() * 1e3;
            drop(made);
            took
        })
        .collect()
}

/// Encode an image already scaled to its cells
///
/// # Arguments
///
/// * `way` - The way to draw it
/// * `image` - The scaled image
/// * `size` - The cells it covers
fn encode(way: &str, image: DynamicImage, size: Size) -> color_eyre::Result<Protocol> {
    // the picker can't be told a terminal inflates, so its compressed form is built by hand
    if way == "kitty-zlib" {
        return Ok(Protocol::Kitty(Kitty::new(image, size, 7, false, true, false)?));
    }
    // detection would need a terminal, and this has none
    #[allow(deprecated)]
    let mut picker = Picker::from_fontsize(FONT);
    picker.set_protocol_type(match way {
        "halfblocks" => ProtocolType::Halfblocks,
        "sixel" => ProtocolType::Sixel,
        "iterm2" => ProtocolType::Iterm2,
        _ => ProtocolType::Kitty,
    });
    Ok(picker.new_protocol(image, size, Resize::Fit(None))?)
}

/// Draw a protocol twice, returning each draw's milliseconds and bytes
///
/// # Arguments
///
/// * `protocol` - The encoded image
fn draw_twice(protocol: &Protocol) -> color_eyre::Result<[(f64, u64); 2]> {
    let (writer, count) = Counting::new(std::io::sink());
    // a fixed viewport, since there is no terminal to ask its size
    let size = protocol.size();
    let options = TerminalOptions {
        viewport: Viewport::Fixed(Rect::new(0, 0, size.width, size.height)),
    };
    let mut terminal = Terminal::with_options(CrosstermBackend::new(writer), options)?;
    let mut draws = [(0.0, 0); 2];
    for draw in &mut draws {
        let (before, started) = (count.load(Ordering::Relaxed), Instant::now());
        terminal.draw(|frame| frame.render_widget(Image::new(protocol), frame.area()))?;
        *draw = (
            started.elapsed().as_secs_f64() * 1e3,
            count.load(Ordering::Relaxed) - before,
        );
    }
    Ok(draws)
}

/// Time an image's decode, scale, encode and draw for every protocol
///
/// # Arguments
///
/// * `file` - The image to time
/// * `rounds` - How many rounds to take of each figure
pub fn run(file: &Path, rounds: usize) -> color_eyre::Result<()> {
    // the bytes are read once, since shoalctl's come off a socket
    let bytes = std::fs::read(file)?;
    let image = image::load_from_memory(&bytes)?;
    println!(
        "{}: {} bytes, {}x{}, {rounds} rounds, ms as median [low, high]\n",
        file.display(),
        bytes.len(),
        image.width(),
        image.height()
    );
    // the decode is the same whatever draws it
    let mut decode = timed(rounds, || image::load_from_memory(&bytes));
    println!("decode: {}\n", spread(&mut decode));
    println!("| screen | way | scale | encode | first draw | drawn again | first bytes | again bytes |");
    println!("|---|---|---|---|---|---|---|---|");
    for (screen, pane) in PANES {
        // scale it to the pane as the UI would, by a filter that keeps text legible
        let resize = Resize::Fit(Some(FilterType::Triangle));
        let size = resize.size_for(&image, FONT, pane);
        let scaled = resize.resize(&image, FONT, size, None);
        let mut scale = timed(rounds, || resize.resize(&image, FONT, size, None));
        let scale = spread(&mut scale);
        for way in WAYS {
            // the copy each encode takes is made outside its clock
            let mut copies = vec![scaled.clone(); rounds];
            let mut encodes = timed(rounds, || encode(way, copies.pop().unwrap(), size));
            // kitty sends its image once a protocol, so each round's draw needs a new one
            let (mut first, mut again, mut sent) = (Vec::new(), Vec::new(), [0, 0]);
            for _ in 0..rounds {
                let draws = draw_twice(&encode(way, scaled.clone(), size)?)?;
                first.push(draws[0].0);
                again.push(draws[1].0);
                sent = [draws[0].1, draws[1].1];
            }
            println!(
                "| {screen} | {way} | {scale} | {} | {} | {} | {} | {} |",
                spread(&mut encodes),
                spread(&mut first),
                spread(&mut again),
                sent[0],
                sent[1]
            );
        }
    }
    Ok(())
}
