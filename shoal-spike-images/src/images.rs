//! The seeded images the spike is fed
//!
//! Each holds a red, a green, a blue and a yellow corner and a white disc in its middle, so a
//! screenshot shows whether an image was cropped, stretched, or drawn in the wrong colours.

use color_eyre::eyre::ensure;
use image::codecs::jpeg::JpegEncoder;
use image::{DynamicImage, ImageFormat, Rgb, RgbImage};
use std::io::Cursor;
use std::path::Path;

/// The size the record's PNGs aim for
pub const TARGET: usize = 4 << 20;

/// The largest image the preview will read, which the user chose from X45's figures
pub const LARGEST: usize = 16 << 20;

/// A small seeded generator, so every host makes the same images
struct Seeded(u64);

impl Seeded {
    /// Get the next number
    fn next(&mut self) -> u64 {
        // xorshift64
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        self.0
    }
}

/// The mark a pixel is part of, if it is in a corner or the disc
///
/// # Arguments
///
/// * `x` - The pixel's column
/// * `y` - The pixel's row
/// * `width` - The image's width
/// * `height` - The image's height
fn mark(x: u32, y: u32, width: u32, height: u32) -> Option<Rgb<u8>> {
    // a corner is an eighth of the image's height on each side
    let side = height / 8;
    let (left, right) = (x < side, x >= width - side);
    let (top, bottom) = (y < side, y >= height - side);
    // the disc's radius is a sixth of the height
    let (dx, dy) = (x.abs_diff(width / 2), y.abs_diff(height / 2));
    match (top, bottom, left, right) {
        (true, _, true, _) => Some(Rgb([220, 30, 30])),
        (true, _, _, true) => Some(Rgb([30, 200, 30])),
        (_, true, true, _) => Some(Rgb([30, 60, 220])),
        (_, true, _, true) => Some(Rgb([230, 210, 30])),
        _ if dx * dx + dy * dy < (height / 6).pow(2) => Some(Rgb([255, 255, 255])),
        _ => None,
    }
}

/// Draw something with a photograph's cost: smooth colour under a sensor's noise
///
/// # Arguments
///
/// * `width` - How wide to draw it
/// * `height` - How tall to draw it
pub fn photo(width: u32, height: u32) -> RgbImage {
    let mut seeded = Seeded(0x5348_4f41_4c58_3435);
    RgbImage::from_fn(width, height, |x, y| {
        // keep the marks clean
        if let Some(pixel) = mark(x, y, width, height) {
            return pixel;
        }
        // a slow gradient, with five bits of noise on each channel
        let noise = seeded.next();
        let base = [x * 180 / width, y * 180 / height, 180 - x * 180 / width];
        let channel = |at: usize| (base[at] + ((noise >> (at * 8)) & 31) as u32) as u8;
        Rgb([channel(0), channel(1), channel(2)])
    })
}

/// Draw something with a screenshot's cost: flat ground under small runs of dark marks
///
/// # Arguments
///
/// * `width` - How wide to draw it
/// * `height` - How tall to draw it
pub fn screenshot(width: u32, height: u32) -> RgbImage {
    let mut seeded = Seeded(0x5348_4f41_4c58_3435);
    // each glyph is an 8 by 16 cell, holding one of a few hundred shapes
    let columns = width / 8 + 1;
    let glyphs: Vec<u64> = (0..columns * (height / 16 + 1))
        .map(|_| seeded.next() % 300)
        .collect();
    RgbImage::from_fn(width, height, |x, y| {
        // keep the marks clean
        if let Some(pixel) = mark(x, y, width, height) {
            return pixel;
        }
        // two cells of three are blank, as a page of text is
        let glyph = glyphs[(y / 16 * columns + x / 8) as usize];
        let shape = glyph.wrapping_mul(0x9e37_79b9_7f4a_7c15);
        let inked = glyph < 100 && (shape >> ((y % 16 / 2) * 8 + x % 8)) & 1 == 1;
        if inked {
            Rgb([40, 44, 52])
        } else {
            Rgb([246, 246, 240])
        }
    })
}

/// Encode an image as a PNG
///
/// # Arguments
///
/// * `image` - The image to encode
pub fn png(image: RgbImage) -> color_eyre::Result<Vec<u8>> {
    let mut bytes = Vec::new();
    DynamicImage::ImageRgb8(image).write_to(&mut Cursor::new(&mut bytes), ImageFormat::Png)?;
    Ok(bytes)
}

/// Draw at the 4:3 size whose PNG comes nearest a size in bytes
///
/// # Arguments
///
/// * `draw` - What draws the image
/// * `width` - The width to try first
/// * `target` - The bytes to aim for
fn near_target(draw: fn(u32, u32) -> RgbImage, width: u32, target: usize) -> color_eyre::Result<Vec<u8>> {
    let mut width = width;
    let mut bytes = png(draw(width, width * 3 / 4))?;
    // a PNG's size follows its pixels, so scaling by the miss lands close in a few tries
    for _ in 0..5 {
        if bytes.len().abs_diff(target) < target / 50 {
            break;
        }
        width = (f64::from(width) * (target as f64 / bytes.len() as f64).sqrt()) as u32 / 4 * 4;
        bytes = png(draw(width, width * 3 / 4))?;
    }
    // never let a figure be called 4 MiB when it isn't
    ensure!(
        bytes.len().abs_diff(target) < target / 50,
        "no size came within 2% of the target: {} bytes",
        bytes.len()
    );
    Ok(bytes)
}

/// Make the photograph's PNG
///
/// # Arguments
///
/// * `target` - The bytes to aim for
pub fn photo_png(target: usize) -> color_eyre::Result<Vec<u8>> {
    near_target(photo, 1600, target)
}

/// Make the screenshot's PNG
///
/// # Arguments
///
/// * `target` - The bytes to aim for
pub fn screenshot_png(target: usize) -> color_eyre::Result<Vec<u8>> {
    near_target(screenshot, 6000, target)
}

/// Write every image into a folder
///
/// # Arguments
///
/// * `dir` - The folder to write them in
pub fn write_all(dir: &Path) -> color_eyre::Result<()> {
    std::fs::create_dir_all(dir)?;
    // the PNGs, and the photograph again as a JPEG of the same pixels
    let photo = photo_png(TARGET)?;
    let pixels = image::load_from_memory(&photo)?;
    let mut jpeg = Vec::new();
    pixels.write_with_encoder(JpegEncoder::new_with_quality(&mut jpeg, 90))?;
    // write each and say what it is
    for (name, bytes) in [
        ("photo.png", photo),
        ("screenshot.png", screenshot_png(TARGET)?),
        ("photo-16.png", photo_png(LARGEST)?),
        ("screenshot-16.png", screenshot_png(LARGEST)?),
        ("photo.jpg", jpeg),
    ] {
        let image = image::load_from_memory(&bytes)?;
        println!("{name}: {} bytes, {}x{}", bytes.len(), image.width(), image.height());
        std::fs::write(dir.join(name), bytes)?;
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Each PNG is the size the record calls it, and decodes again
    #[test]
    fn a_png_is_the_size_claimed() {
        for bytes in [photo_png(TARGET).unwrap(), screenshot_png(TARGET).unwrap()] {
            assert!(bytes.len().abs_diff(TARGET) < TARGET / 50);
            assert!(image::load_from_memory(&bytes).is_ok());
        }
    }

    /// The images are the same each time they are made
    #[test]
    fn an_image_is_seeded() {
        assert_eq!(photo(200, 150), photo(200, 150));
        assert_eq!(screenshot(200, 150), screenshot(200, 150));
    }
}
