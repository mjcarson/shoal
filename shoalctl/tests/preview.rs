//! Tests for an object of a bucket's tree previewed: how little of it is read, what its bytes are drawn as, and what
//! `stat` says of it
//!
//! These run a whole [`App`] over a stub node that answers object operations and keeps each it was sent, so how many bytes
//! a preview asks for is read off the wire. The same is done on a node in
//! `examples/tmdb_dataset/tests/shoalctl_preview.rs`.

use crossterm::event::{Event, KeyCode, KeyEvent, KeyModifiers};
use image::{DynamicImage, ImageFormat, Rgb, RgbImage};
use ratatui::buffer::CellDiffOption;
use ratatui::style::Color;
use ratatui_image::picker::{Picker, ProtocolType};
use shoal::shared::objects::Attributes;
use shoal::shared::protocol::object::{ObjectOpKind, ObjectOutcome};
use shoalctl::components::{ListingState, PREVIEW_BOUND};
use shoalctl::images::{IMAGE_BOUND, Images};
use shoalctl::keymap::Preset;
use std::io::Cursor;
use std::time::Duration;

mod stub;

use stub::{Held, Screen};

/// A gibibyte object is read no further than the bound a key, and not at all as the cursor moves
#[tokio::test]
async fn a_gibibyte_object_is_read_a_bound_a_key() {
    for (preset, further) in [(Preset::Vim, "f"), (Preset::Plain, " f")] {
        let large = Held { bytes: vec![1], size: 1 << 30, version: 1, ..Held::default() };
        let objects = vec![("a", large), ("b", Held::of("", b"b")), ("c", Held::of("", b"c"))];
        let mut screen = Screen::browsing(preset, (160, 40), objects).await;
        // moving over the tree reads nothing, and neither does the key that reads further with nothing open
        screen.press(KeyCode::Down);
        screen.press(KeyCode::Up);
        screen.keys(further);
        assert!(screen.requests().is_empty());
        screen.open().await;
        let first = [(ObjectOpKind::Stat, 0, 0), (ObjectOpKind::Read, 0, PREVIEW_BOUND)];
        assert_eq!(screen.requests(), first);
        let key = if preset == Preset::Vim { "f" } else { "space f" };
        let foot = screen.object().pop().expect("a last line");
        assert_eq!(foot, format!("hex, 64.0 KiB of 1.0 GiB, {key} reads further"));
        // nor does it with an object open, which stays the one that was opened
        screen.press(KeyCode::Down);
        screen.press(KeyCode::Down);
        assert_eq!(screen.requests(), first);
        assert_eq!(screen.object()[0], "a");
        // a key reads as much again, from where that ended
        screen.keys(further);
        screen.answered().await;
        assert_eq!(screen.requests()[2..], [(ObjectOpKind::Read, PREVIEW_BOUND, PREVIEW_BOUND)]);
        assert!(screen.object().pop().expect("a last line").starts_with("hex, 128.0 KiB of 1.0 GiB"));
    }
}

/// JSON is laid out a value a line, text drawn as it is and anything else as hex with its offsets
#[tokio::test]
async fn bytes_are_drawn_as_what_they_are() {
    let binary: Vec<u8> = (0..=255).collect();
    let objects = vec![
        ("a.json", Held::of("application/json", br#"{"title":"Heat","year":1995,"cast":["Pacino"]}"#)),
        ("b.txt", Held::of("text/plain", "caf\u{e9}\r\n\x1b[31mred\n".as_bytes())),
        ("c.bin", Held::of("text/plain", &binary)),
        ("d", Held::of("", b"")),
    ];
    let mut screen = Screen::browsing(Preset::Vim, (160, 60), objects).await;
    // what is under what `stat` answered, which ends in an empty line
    let content = |lines: Vec<String>| {
        let from = lines.iter().position(String::is_empty).expect("a line apart") + 1;
        lines[from..].iter().filter(|line| !line.is_empty()).cloned().collect::<Vec<_>>()
    };
    screen.open().await;
    let json = ["{", r#"  "title": "Heat","#, r#"  "year": 1995,"#, r#"  "cast": ["#, r#"    "Pacino""#, "  ]", "}"];
    let drawn = content(screen.object());
    assert_eq!(drawn[..7], json);
    assert_eq!(drawn[7..], ["JSON, all of it"]);
    // a name, a string and a number are told apart by their colours
    let buffer = screen.terminal.backend().buffer().clone();
    let line = (0..60).find(|y| (0..160).map(|x| buffer[(x, *y)].symbol()).collect::<String>().contains(r#""title": "#));
    let line = line.expect("the title's line");
    assert_eq!(buffer[(84, line)].fg, Color::Cyan);
    assert_eq!(buffer[(94, line)].fg, Color::Green);
    assert_eq!(buffer[(91, line + 1)].fg, Color::Yellow);
    // an escape is drawn as its picture
    screen.press(KeyCode::Down);
    screen.open().await;
    assert_eq!(content(screen.object()), ["caf\u{e9}", "\u{241b}[31mred", "text, all of it"]);
    // each row of hex says where it is
    screen.press(KeyCode::Down);
    screen.open().await;
    let drawn = content(screen.object());
    assert_eq!(drawn.len(), 17);
    assert_eq!(drawn[0], "00000000  00 01 02 03 04 05 06 07  08 09 0a 0b 0c 0d 0e 0f  ................");
    assert_eq!(drawn[4], "00000040  40 41 42 43 44 45 46 47  48 49 4a 4b 4c 4d 4e 4f  @ABCDEFGHIJKLMNO");
    assert_eq!(drawn[16], "hex, all of it");
    // and an object of nothing says so
    screen.press(KeyCode::Down);
    screen.open().await;
    assert_eq!(content(screen.object()), ["it is empty"]);
}

/// JSON and text longer than the bound are still drawn as what they are, though the bound cuts them anywhere
#[tokio::test]
async fn what_the_bound_cuts_is_still_told() {
    // two bytes a character after one, so the bound falls inside one
    let text = format!("x{}", "\u{e9}".repeat(PREVIEW_BOUND as usize));
    let json = format!("[{}0]", "12345,".repeat(PREVIEW_BOUND as usize));
    let objects = vec![("a", Held::of("", text.as_bytes())), ("b", Held::of("", json.as_bytes()))];
    let mut screen = Screen::browsing(Preset::Vim, (160, 40), objects).await;
    screen.open().await;
    assert!(screen.object().pop().expect("a last line").starts_with("text, 64.0 KiB of "));
    // the character cut in two is whole once more is read
    screen.keys("f");
    screen.answered().await;
    assert!(screen.object().pop().expect("a last line").starts_with("text, 128.0 KiB of "));
    screen.keys("f");
    screen.answered().await;
    assert_eq!(screen.object().pop().as_deref(), Some("text, all of it"));
    // with all of it read, the key reads nothing more
    let asked = screen.requests().len();
    screen.keys("f");
    assert_eq!(screen.app.tabs.tabs[0].elapsed(), None);
    assert_eq!(screen.requests().len(), asked);
    screen.press(KeyCode::Down);
    screen.open().await;
    assert!(screen.object().pop().expect("a last line").starts_with("JSON, 64.0 KiB of "));
}

/// Everything `stat` answers is drawn, a pair of metadata and a tag a line each, and what there is none of says so
#[tokio::test]
async fn each_attribute_stat_answers_is_drawn() {
    let attributes = Attributes {
        content_type: "text/plain".to_owned(),
        content_encoding: "identity".to_owned(),
        cache_control: "max-age=60".to_owned(),
        user: vec![("author".to_owned(), "mann".to_owned()), ("cut".to_owned(), "final".to_owned())],
        tags: vec![("genre".to_owned(), "crime".to_owned())],
    };
    let full = Held { attributes, checksum: Some(0x0123_4567_89ab_cdef), ..Held::of("", b"some text") };
    let objects = vec![("films/heat.txt", full), ("none", Held::of("", b"x"))];
    let mut screen = Screen::browsing(Preset::Vim, (160, 40), objects).await;
    // the first opens its directory, and the second the object in it
    screen.press(KeyCode::Enter);
    assert!(screen.requests().is_empty(), "a directory was read");
    screen.open().await;
    let lines = screen.object();
    let expected = [
        "films/heat.txt",
        "size           9 B (9 bytes)",
        "created        1970-01-01 00:00:01 UTC",
        "modified       1970-01-01 00:01:01 UTC",
        "crc64/nvme     0123456789abcdef",
        "etag           00000000000000000000000000000007-1",
        "content type   text/plain",
        "encoding       identity",
        "cache control  max-age=60",
        "metadata       author = mann",
        "metadata       cut = final",
        "tag            genre = crime",
        "",
        "some text",
    ];
    assert_eq!(lines[..expected.len()], expected);
    screen.keys("hj");
    screen.open().await;
    let lines = screen.object();
    assert_eq!(lines[0], "none");
    for label in ["content type   (none)", "encoding       (none)", "metadata       (none)", "tag            (none)"] {
        assert!(lines.iter().any(|line| line == label), "{label}: {lines:?}");
    }
}

/// The bytes on show are of one version: an object changed since is read again from its start, saying so, and one that
/// never stops changing is given up on
#[tokio::test]
async fn an_object_that_changes_is_read_again() {
    let long = |byte: u8| Held::of("", &vec![byte; 100_000]);
    let mut screen = Screen::browsing(Preset::Vim, (160, 40), vec![("a", long(b'a'))]).await;
    screen.open().await;
    screen.node.lock().unwrap().objects.insert("a".to_owned(), Held { version: 2, ..long(b'b') });
    screen.keys("f");
    screen.answered().await;
    let lines = screen.object();
    assert_eq!(lines.last().map(String::as_str), Some("it changed, so it was read again from its start"));
    let text = lines.iter().filter(|line| line.len() > 60);
    assert!(text.clone().count() > 5 && text.clone().all(|line| line.chars().all(|c| c == 'b')), "{lines:?}");
    // its stat is never of what is read
    screen.node.lock().unwrap().changing = true;
    let before = screen.requests().len();
    screen.open().await;
    assert_eq!(screen.requests().len() - before, 6);
    let lines = screen.object();
    assert!(lines.last().expect("a last line").starts_with("the object changed under each of 3 reads"), "{lines:?}");
}

/// A refusal is shown by its name in the object's place, and one of a later part under what was read before it
#[tokio::test]
async fn a_refusal_is_shown_by_name() {
    let objects = vec![("a", Held::of("", &vec![b'a'; 100_000])), ("b", Held::of("", b"b"))];
    let mut screen = Screen::browsing(Preset::Vim, (160, 40), objects).await;
    screen.open().await;
    screen.node.lock().unwrap().refuses = Some(ObjectOutcome::Gone);
    screen.keys("f");
    screen.answered().await;
    let lines = screen.object();
    assert_eq!(lines.last().map(String::as_str), Some("Gone: no object is at a"));
    assert!(lines.iter().any(|line| line.starts_with("aaaa")), "{lines:?}");
    // the tree is as it was, and its cursor moves on to another
    screen.node.lock().unwrap().refuses = Some(ObjectOutcome::NotFound);
    screen.press(KeyCode::Down);
    screen.open().await;
    let lines = screen.object();
    assert_eq!((lines[0].as_str(), lines.last().map(String::as_str)), ("b", Some("NotFound: no object is at b")));
    assert_eq!(screen.app.tabs.tabs[0].error, None);
}

/// A read is waited for in the title, stopped by the cancel key and by closing the object, and an answer to one that was
/// replaced is not shown
#[tokio::test]
async fn a_read_is_stopped_and_a_late_answer_dropped() {
    let objects = vec![("a", Held::of("", b"first")), ("b", Held::of("", b"second"))];
    let mut screen = Screen::browsing(Preset::Vim, (160, 40), objects).await;
    screen.node.lock().unwrap().silent = true;
    screen.press(KeyCode::Enter);
    screen.asked(2).await;
    assert!(screen.drawn().join("\n").contains("Results (reading a... "));
    // the key stops the read alone, and the object can be opened again
    screen.app.handle_event(Event::Key(KeyEvent::new(KeyCode::Char('c'), KeyModifiers::CONTROL)));
    assert_eq!(screen.app.tabs.tabs[0].elapsed(), None);
    assert_eq!(screen.object().last().map(String::as_str), Some("the read was cancelled"));
    assert_eq!(screen.app.tabs.tabs[0].browser.as_ref().map(|tree| tree.state), Some(ListingState::Done));
    // closing it stops the read too, and gives the tree its room back
    screen.press(KeyCode::Enter);
    screen.asked(4).await;
    screen.press(KeyCode::Esc);
    assert_eq!(screen.app.tabs.tabs[0].elapsed(), None);
    assert!(screen.app.tabs.tabs[0].browser.as_ref().is_some_and(|tree| tree.preview.is_none()));
    // an answer already posted when another object was opened is not that one's
    screen.node.lock().unwrap().silent = false;
    screen.press(KeyCode::Enter);
    screen.asked(6).await;
    tokio::time::sleep(Duration::from_millis(200)).await;
    screen.press(KeyCode::Down);
    screen.open().await;
    let lines = screen.object();
    assert_eq!(lines[0], "b");
    assert!(lines.iter().any(|line| line == "second") && !lines.iter().any(|line| line == "first"), "{lines:?}");
}

/// The object is beside the tree on a wide screen and under it on a narrow one, and is scrolled to its last line and no
/// further
#[tokio::test]
async fn an_object_is_scrolled_beside_or_under_its_tree() {
    let text: String = (0..200).map(|line| format!("line {line}\n")).collect();
    for (preset, size) in [(Preset::Vim, (160, 40)), (Preset::Plain, (90, 40))] {
        let mut screen = Screen::browsing(preset, size, vec![("a.txt", Held::of("", text.as_bytes()))]).await;
        screen.open().await;
        let lines = screen.drawn();
        let tree = lines.iter().position(|line| line.contains("Posters/")).expect("the tree is drawn");
        let object = lines.iter().position(|line| line.contains("content type   ")).expect("the object is drawn");
        // beside it they share the lines, and under it they do not
        assert_eq!(object < tree + 15, size.0 == 160, "{}", lines.join("\n"));
        assert!(!lines.iter().any(|line| line.contains("line 199")));
        (0..60).for_each(|_| {
            screen.press(KeyCode::PageDown);
            screen.drawn();
        });
        assert!(screen.drawn().iter().any(|line| line.contains("line 199")));
        // one page up is seen at once, so it went no further than the end
        screen.press(KeyCode::PageUp);
        assert!(!screen.drawn().iter().any(|line| line.contains("line 199")));
    }
}

/// An image of noise in four colours, a quarter each, which takes about three bytes a pixel as a PNG
///
/// # Arguments
///
/// * `width` - How many pixels wide it is
/// * `height` - How many pixels high it is
/// * `format` - What to write it as
fn picture(width: u32, height: u32, format: ImageFormat) -> Vec<u8> {
    let mut seed = 0x9e37_79b9_7f4a_7c15_u64;
    let image = RgbImage::from_fn(width, height, |x, y| {
        // the same noise every time
        seed ^= seed << 13;
        seed ^= seed >> 7;
        seed ^= seed << 17;
        let noise = (seed % 32) as u8;
        match (x < width / 2, y < height / 2) {
            (true, true) => Rgb([200 + noise, noise, noise]),
            (false, true) => Rgb([noise, 200 + noise, noise]),
            (true, false) => Rgb([noise, noise, 200 + noise]),
            (false, false) => Rgb([200 + noise, 200 + noise, noise]),
        }
    });
    let mut bytes = Cursor::new(Vec::new());
    DynamicImage::from(image).write_to(&mut bytes, format).expect("an image in memory");
    bytes.into_inner()
}

/// The colours of the cells of an object beside its tree, a colour once
///
/// # Arguments
///
/// * `screen` - The screen, as it was drawn last
fn colours(screen: &Screen) -> Vec<Color> {
    let buffer = screen.terminal.backend().buffer();
    let half = buffer.area.width / 2;
    let mut found = Vec::new();
    for (x, y) in (0..buffer.area.height).flat_map(|y| (half..buffer.area.width).map(move |x| (x, y))) {
        // the image's colours are the only ones that are not the palette's
        for colour in [buffer[(x, y)].fg, buffer[(x, y)].bg] {
            if matches!(colour, Color::Rgb(..)) && !found.contains(&colour) {
                found.push(colour);
            }
        }
    }
    found
}

/// Whether an image's four colours are all on the screen
///
/// # Arguments
///
/// * `screen` - The screen, as it was drawn last
fn is_drawn(screen: &Screen) -> bool {
    let found = colours(screen);
    let has = |wanted: [bool; 3]| {
        found.iter().any(|colour| matches!(colour, Color::Rgb(r, g, b) if [*r > 128, *g > 128, *b > 128] == wanted))
    };
    has([true, false, false]) && has([false, true, false]) && has([false, false, true]) && has([true, true, false])
}

/// A PNG and a JPEG are read whole with one key and drawn, what is said of each being a key away
#[tokio::test]
async fn an_image_is_read_whole_and_drawn() {
    for (preset, down, up) in [(Preset::Vim, "J", "K"), (Preset::Plain, "pagedown", "pageup")] {
        let (png, jpeg) = (picture(400, 300, ImageFormat::Png), picture(400, 300, ImageFormat::Jpeg));
        let (size, small) = (png.len() as u64, jpeg.len() as u64);
        assert!(size > PREVIEW_BOUND);
        // what an object says it holds is not what it is judged by
        let objects = vec![("a.png", Held::of("text/plain", &png)), ("b.jpg", Held::of("", &jpeg))];
        let mut screen = Screen::browsing(preset, (160, 40), objects).await;
        screen.open().await;
        let asked = [
            (ObjectOpKind::Stat, 0, 0),
            (ObjectOpKind::Read, 0, PREVIEW_BOUND),
            (ObjectOpKind::Read, PREVIEW_BOUND, size - PREVIEW_BOUND),
        ];
        assert_eq!(screen.requests(), asked);
        let foot = screen.object().pop().expect("a last line");
        assert!(foot.starts_with("PNG, 400 by 300 pixels, "), "{foot}");
        assert!(foot.ends_with(&format!("{down} shows what is said of it")), "{foot}");
        assert!(is_drawn(&screen), "{:?}", colours(&screen));
        // one step down is what `stat` said, and one back up the image, with nothing read again
        screen.press(KeyCode::PageDown);
        let lines = screen.object();
        assert!(lines.iter().any(|line| line == "content type   text/plain"), "{lines:?}");
        assert!(lines.last().expect("a last line").ends_with(&format!("{up} shows it")), "{lines:?}");
        assert!(colours(&screen).is_empty());
        screen.press(KeyCode::PageUp);
        assert!(!screen.object().iter().any(|line| line.starts_with("content type")));
        assert!(is_drawn(&screen));
        assert_eq!(screen.requests(), asked);
        // and the other format
        screen.press(KeyCode::Down);
        screen.open().await;
        let foot = screen.object().pop().expect("a last line");
        assert!(foot.starts_with("JPEG, 400 by 300 pixels, "), "{foot}");
        assert!(is_drawn(&screen));
        let read: u64 = screen.requests()[2..].iter().map(|(_, _, length)| length).sum();
        assert!(read <= size + PREVIEW_BOUND.max(small) + small, "{read}");
        // closing it leaves none of it
        screen.press(KeyCode::Esc);
        screen.drawn();
        assert!(colours(&screen).is_empty());
    }
}

/// An image past a bound, of bytes or of pixels, is refused by name with no more of it read than any other object
#[tokio::test]
async fn an_image_past_a_bound_is_refused_unread() {
    let png = picture(400, 300, ImageFormat::Png);
    let large = Held { size: IMAGE_BOUND + (1 << 20), ..Held::of("image/png", &png) };
    // the header alone says how many pixels there are
    let mut many = png.clone();
    many[16..24].copy_from_slice(&[0, 0, 0x4e, 0x20, 0, 0, 0x4e, 0x20]);
    let objects = vec![("a", large), ("b", Held::of("image/png", &many))];
    let mut screen = Screen::browsing(Preset::Vim, (200, 40), objects).await;
    let first = [(ObjectOpKind::Stat, 0, 0), (ObjectOpKind::Read, 0, PREVIEW_BOUND)];
    for why in [
        "a PNG of 17.0 MiB is not drawn, since at most 16.0 MiB is; hex, 64.0 KiB of 17.0 MiB",
        "a PNG of 20000 by 20000 pixels is not drawn, since at most 128 million are; hex, 64.0 KiB of",
    ] {
        screen.open().await;
        assert_eq!(screen.requests(), first);
        let lines = screen.object();
        assert!(lines.join(" ").contains(why), "{lines:?}");
        assert!(lines.iter().any(|line| line.starts_with("00000000  89 50 4e 47")), "{lines:?}");
        assert!(colours(&screen).is_empty());
        screen.node.lock().unwrap().asked.clear();
        screen.press(KeyCode::Down);
    }
}

/// An image that can't be decoded is shown as the bytes it is, saying why
#[tokio::test]
async fn a_broken_image_is_shown_as_hex() {
    let mut png = picture(400, 300, ImageFormat::Png);
    let middle = png.len() / 2;
    png[middle..middle + 64].fill(0);
    let mut screen = Screen::browsing(Preset::Vim, (160, 40), vec![("a", Held::of("", &png))]).await;
    screen.open().await;
    let lines = screen.object();
    assert!(lines.join(" ").contains("this PNG could not be drawn: "), "{lines:?}");
    assert!(lines.iter().any(|line| line.starts_with("00000000  89 50 4e 47")), "{lines:?}");
    assert_eq!(screen.app.tabs.tabs[0].elapsed(), None);
}

/// An image is drawn again for a pane of another size, and for the last of several it was given meanwhile
#[tokio::test]
async fn an_image_follows_its_pane() {
    let png = picture(2_000, 1_500, ImageFormat::Jpeg);
    let mut screen = Screen::browsing(Preset::Vim, (160, 40), vec![("a", Held::of("", &png))]).await;
    screen.open().await;
    // the cells of the image, which are its colours'
    let cells = |screen: &Screen| {
        let buffer = screen.terminal.backend().buffer();
        buffer.content.iter().filter(|cell| matches!(cell.bg, Color::Rgb(..))).count()
    };
    let before = cells(&screen);
    let asked = screen.requests().len();
    for width in [150, 130, 120] {
        screen.terminal.backend_mut().resize(width, 40);
        screen.app.events().send(shoalctl::AppEvent::Terminal(Event::Resize(width, 40))).await.expect("the UI is there");
        screen.app.step(&mut screen.terminal).await.expect("failed to draw");
    }
    screen.answered().await;
    let after = cells(&screen);
    assert!(is_drawn(&screen) && after < before * 3 / 4, "{after} of {before} cells");
    assert_eq!(screen.requests().len(), asked);
}

/// The rest of an image that changed after its start was read is not put after that start, and waits for a key
#[tokio::test]
async fn an_image_that_changes_is_not_pieced_together() {
    let png = picture(400, 300, ImageFormat::Png);
    let mut screen = Screen::browsing(Preset::Vim, (160, 40), vec![("a", Held::of("", &png))]).await;
    // its start is answered, and it is another by the time the rest is asked for
    screen.press(KeyCode::Enter);
    screen.asked(2).await;
    let later = picture(500, 300, ImageFormat::Png);
    screen.node.lock().unwrap().objects.insert("a".to_owned(), Held { version: 2, ..Held::of("", &later) });
    screen.answered().await;
    let lines = screen.object();
    assert_eq!(lines.last().map(String::as_str), Some("it changed, so it was read again from its start"));
    assert!(colours(&screen).is_empty());
    // the start, the rest, and the start again: no more without a key
    assert_eq!(screen.requests().len(), 5);
    screen.keys("f");
    screen.answered().await;
    assert!(is_drawn(&screen));
    assert!(screen.object().pop().expect("a last line").starts_with("PNG, 500 by 300 pixels"));
}

/// What a terminal answers once it was given up on is no key press, and the keys around it are pressed
#[tokio::test]
async fn a_late_answer_presses_nothing() {
    let objects = vec![("a", Held::of("", b"a")), ("b", Held::of("", b"b"))];
    let press = |screen: &mut Screen, code: char, modifiers: KeyModifiers| {
        screen.app.handle_event(Event::Key(KeyEvent::new(KeyCode::Char(code), modifiers)));
    };
    // kitty's answer as X45 saw it arrive, its name, and its background, whose keys would sort, move, find and open
    for (start, rest) in [('_', "Gi=31;OK"), ('P', ">|kitty(0.45.0)"), (']', "11;rgb:1e1e/1e1e/2e2e")] {
        for typing in [false, true] {
            let mut screen = Screen::browsing(Preset::Vim, (160, 40), objects.clone()).await;
            screen.app = screen.app.drawing(Images::default().owing());
            screen.app.query_focused = typing;
            let before = (screen.drawn(), screen.app.tabs.tabs[0].query.clone());
            press(&mut screen, start, KeyModifiers::ALT);
            screen.keys(rest);
            press(&mut screen, '\\', KeyModifiers::ALT);
            assert_eq!((screen.drawn(), screen.app.tabs.tabs[0].query.clone()), before, "{rest}");
            assert!(screen.requests().is_empty());
            // a key pressed after it is
            screen.keys("j");
            assert_ne!((screen.drawn(), screen.app.tabs.tabs[0].query.clone()), before, "{rest}");
        }
    }
}

/// The cancel key stops an image being read, and one being drawn, and neither starts again by itself
#[tokio::test]
async fn an_image_is_cancelled() {
    let cancel = Event::Key(KeyEvent::new(KeyCode::Char('c'), KeyModifiers::CONTROL));
    let png = picture(400, 300, ImageFormat::Png);
    let mut screen = Screen::browsing(Preset::Vim, (160, 40), vec![("a", Held::of("", &png))]).await;
    // step until its start was read, and the rest is asked for of a node that no longer answers
    screen.press(KeyCode::Enter);
    screen.asked(2).await;
    screen.node.lock().unwrap().silent = true;
    screen.asked_while_stepping(3).await;
    screen.app.handle_event(cancel.clone());
    let lines = screen.object();
    assert_eq!(lines.last().map(String::as_str), Some("the read was cancelled"));
    assert_eq!(screen.app.tabs.tabs[0].elapsed(), None);
    // the key that reads further reads the rest of it
    screen.node.lock().unwrap().silent = false;
    screen.keys("f");
    while !screen.drawn().join("\n").contains("Results (drawing a... ") {
        screen.app.step(&mut screen.terminal).await.expect("failed to draw");
    }
    screen.app.handle_event(cancel);
    assert_eq!(screen.app.tabs.tabs[0].elapsed(), None);
    let lines = screen.object();
    assert!(lines.last().expect("a last line").starts_with("the drawing was cancelled; hex, all of it"), "{lines:?}");
    assert!(colours(&screen).is_empty());
}

/// An image drawn under the cells is left out while keys are listed over it and drawn again after, or what was listed
/// would stay on it, and one drawn in the cells stays
#[tokio::test]
async fn a_popup_leaves_nothing_on_an_image() {
    let png = picture(400, 300, ImageFormat::Png);
    for (protocol, stays) in [
        (ProtocolType::Sixel, false),
        (ProtocolType::Iterm2, false),
        (ProtocolType::Kitty, true),
        (ProtocolType::Halfblocks, true),
    ] {
        let mut screen = Screen::browsing(Preset::Vim, (160, 40), vec![("a", Held::of("", &png))]).await;
        let mut picker = Picker::halfblocks();
        picker.set_protocol_type(protocol);
        screen.app = screen.app.drawing(Images::from(picker));
        // the one cell that holds a sixel or an iTerm2 image, or every cell of the others
        let shown = |screen: &mut Screen| {
            screen.drawn();
            let buffer = screen.terminal.backend().buffer();
            let of_image = |symbol: &str| symbol.len() > 200 || symbol.contains('\u{10eeee}') || "▀▄".contains(symbol);
            buffer.content.iter().filter(|cell| of_image(cell.symbol())).count()
        };
        screen.open().await;
        let open = shown(&mut screen);
        assert!(open > 0, "{protocol:?}");
        screen.keys(" ");
        assert_eq!(shown(&mut screen) > 0, stays, "{protocol:?}");
        screen.press(KeyCode::Esc);
        assert_eq!(shown(&mut screen), open, "{protocol:?}");
        assert!(screen.app.tabs.tabs[0].browser.as_ref().is_some_and(|tree| tree.preview.is_some()));
    }
}

/// kitty paints an image only once something is written after it, so one of its cells is written again shortly after each
/// frame it appears in, with no key pressed, and an image that stays has nothing written
#[tokio::test]
async fn an_image_is_written_to_again_so_kitty_paints_it() {
    let png = picture(400, 300, ImageFormat::Png);
    for protocol in [ProtocolType::Kitty, ProtocolType::Sixel] {
        let mut screen = Screen::browsing(Preset::Vim, (160, 40), vec![("a", Held::of("", &png))]).await;
        let mut picker = Picker::halfblocks();
        picker.set_protocol_type(protocol);
        screen.app = screen.app.drawing(Images::from(picker));
        screen.open().await;
        // opened, back from what is said of it, back from another tab, uncovered, and on a screen that was cleared
        let ways: [&[KeyCode]; 4] = [
            &[],
            &[KeyCode::Char('J'), KeyCode::Char('K')],
            &[KeyCode::Char(' '), KeyCode::Char('t'), KeyCode::Esc, KeyCode::Esc, KeyCode::Char('g'), KeyCode::Char('p')],
            &[KeyCode::Char(' '), KeyCode::Esc],
        ];
        let resize = Event::Resize(160, 40);
        let presses = |way: &[KeyCode]| way.iter().map(|code| Event::Key(KeyEvent::from(*code))).collect::<Vec<_>>();
        for way in ways.into_iter().map(presses).chain([vec![resize]]) {
            for event in &way {
                screen.app.events().send(shoalctl::AppEvent::Terminal(event.clone())).await.expect("the UI is there");
                screen.app.step(&mut screen.terminal).await.expect("failed to draw");
            }
            // step until the UI has no more to draw by itself
            let mut again = 0;
            let quiet = Duration::from_millis(400);
            while let Ok(stepped) = tokio::time::timeout(quiet, screen.app.step(&mut screen.terminal)).await {
                stepped.expect("failed to draw");
                let cells = &screen.terminal.backend().buffer().content;
                again += cells.iter().filter(|cell| cell.diff_option == CellDiffOption::AlwaysUpdate).count();
            }
            assert_eq!(again, usize::from(protocol == ProtocolType::Kitty), "{protocol:?} after {way:?}");
            // written over, so the next way starts with none
            screen.terminal.clear().expect("a screen in memory");
        }
    }
}
