//! Tests for a row shown whole: in the pane beside the grid, and every row so in its place
//!
//! Most drive a tab the way the key handler does and draw it to an in memory terminal. Those that edit or scroll with the
//! wheel drive the whole UI, over the stub node the edits' own tests are of.

mod films;

use crossterm::event::{Event, KeyCode, KeyEvent, KeyModifiers, MouseEvent, MouseEventKind};
use deepsize2::DeepSizeOf;
use ratatui::Terminal;
use ratatui::backend::TestBackend;
use ratatui::buffer::Buffer;
use ratatui::layout::Rect;
use ratatui::style::{Color, Modifier};
use rkyv::{Archive, Deserialize, Serialize};
use shoal::shared::queries::ShqlScan;
use shoal::traits::QuerySupport;
use shoal::{ShoalProjection, ShoalUnsortedTable};
use shoalctl::components::{Shape, TabContent, TabState};
use shoalctl::keymap::{Action, Context, Keymap, Resolved};
use shoalctl::theme::Theme;
use std::sync::atomic::Ordering;

/// Where a film was made, which debug text no literal reads writes it as
#[derive(Debug, Archive, Serialize, Deserialize, Clone, PartialEq, DeepSizeOf, serde::Deserialize, serde::Serialize)]
#[rkyv(derive(Debug))]
pub struct Made {
    /// The country
    pub country: String,
}

/// A film, with a field of each kind that is laid out its own way
#[derive(Debug, Archive, Serialize, Deserialize, Clone, ShoalUnsortedTable, PartialEq, DeepSizeOf)]
#[rkyv(derive(Debug))]
#[shoal_table(db = "DetailDb")]
pub struct Film {
    /// The partition key for this film
    #[shoal(partition)]
    pub id: u64,
    /// The title of this film
    #[shoal(filter, update)]
    pub title: String,
    /// What the film is about
    pub overview: String,
    /// The film's genres
    pub genres: Vec<String>,
    /// The film's score, if it has one
    pub score: Option<f64>,
}

/// A film's score without the rest of it
#[derive(Debug, Archive, Serialize, Deserialize, Clone, ShoalProjection, PartialEq, DeepSizeOf)]
#[rkyv(derive(Debug))]
#[shoal_projection(table = "Film")]
pub struct FilmScore {
    /// The score alone
    pub score: Option<f64>,
}

/// The database the tabs speak to
#[shoal::db(client)]
pub struct DetailDb {
    /// The films
    #[shoal(projections(FilmScore))]
    pub films: PersistentUnsortedTable<Film, FileSystem>,
}

/// The names of a film's fields
const FIELDS: [&str; 5] = ["id", "title", "overview", "genres", "score"];

/// A row of films as its table hands it out
///
/// # Arguments
///
/// * `id` - The film's id
/// * `title` - Its title
/// * `overview` - What it is about
fn film(id: u64, title: &str, overview: &str) -> Vec<String> {
    let genres = format!("{:?}", ["Drama", "Crime"]);
    vec![id.to_string(), format!("{title:?}"), format!("{overview:?}"), genres, "Some(8.4)".to_owned()]
}

/// Tabs whose active one shows these films
///
/// # Arguments
///
/// * `rows` - The films' rows
fn showing(rows: Vec<Vec<String>>) -> TabState<DetailDbClient> {
    let mut state = TabState::default();
    state.tabs[0].show_rows("Film", &FIELDS, rows);
    state
}

/// Draw the active tab's results to a terminal of a size
///
/// # Arguments
///
/// * `state` - The tabs
/// * `size` - The terminal's width and height
fn draw(state: &mut TabState<DetailDbClient>, size: (u16, u16)) -> Buffer {
    let mut terminal = Terminal::new(TestBackend::new(size.0, size.1)).expect("failed to build a terminal");
    let active = state.active;
    terminal
        .draw(|frame| TabContent::new().render(frame, Rect::new(0, 0, size.0, size.1), state.tabs.get_mut(active), &Theme::default()))
        .expect("failed to draw the results");
    terminal.backend().buffer().clone()
}

/// The lines drawn from a column of the screen on, without the borders' sides or trailing blanks
///
/// # Arguments
///
/// * `buffer` - What was drawn
/// * `left` - The first column
fn lines(buffer: &Buffer, left: u16) -> Vec<String> {
    let area = buffer.area;
    let line = |y| (left..area.width).map(|x| buffer[(x, y)].symbol()).collect::<String>();
    (0..area.height).map(|y| line(y).trim_matches('│').trim_end().to_owned()).collect()
}

/// The lines of the pane beside the grid on a screen 120 wide
///
/// # Arguments
///
/// * `state` - The tabs
/// * `height` - The screen's height
fn pane(state: &mut TabState<DetailDbClient>, height: u16) -> Vec<String> {
    lines(&draw(state, (120, height)), 60)
}

/// The lines of the rows on a screen 60 wide, inside their border
///
/// # Arguments
///
/// * `state` - The tabs
/// * `height` - The screen's height
fn expanded(state: &mut TabState<DetailDbClient>, height: u16) -> Vec<String> {
    let mut drawn = lines(&draw(state, (60, height)), 0);
    drawn.pop();
    drawn.remove(0);
    drawn
}

/// Press keys over the active tab's rows, as the vim preset binds them
///
/// # Arguments
///
/// * `state` - The tabs
/// * `keys` - The characters pressed, in order
fn press(state: &mut TabState<DetailDbClient>, keys: &str) {
    for key in keys.chars() {
        let pressed = KeyEvent::new(KeyCode::Char(key), KeyModifiers::NONE);
        match Keymap::default().resolve(&[Context::Grid], &mut Vec::new(), pressed) {
            Resolved::Action(action) => assert!(state.act(action), "{key:?} did nothing"),
            other => panic!("{key:?} is {other:?}"),
        }
    }
}

/// The cell the active tab's cursor is on
///
/// # Arguments
///
/// * `state` - The tabs
fn at(state: &TabState<DetailDbClient>) -> (u64, usize) {
    state.tabs[state.active].grid.as_ref().expect("the tab shows rows").cursor()
}

/// The pane shows the row under the cursor, each field with its type and its roles, and is put away by its key
#[test]
fn the_pane_follows_the_cursors_row_with_roles_and_types() {
    let mut state = showing(vec![film(7, "Heat", "A thief"), film(550, "Fight \"Club\"", "A clerk")]);
    // there is no pane until it is asked for
    assert!(!lines(&draw(&mut state, (120, 12)), 0)[0].contains("Row 1"));
    press(&mut state, "r");
    let drawn = pane(&mut state, 12);
    assert!(drawn[0].starts_with("┌Row 1─"), "{drawn:#?}");
    let expected = [
        ("id", "7", "u64  partition"),
        ("title", "Heat", "String  filter, update"),
        ("overview", "A thief", "String"),
        ("genres", "[\"Drama\", \"Crime\"]", "Vec<String>"),
        ("score", "8.4", "f64?"),
    ];
    for (line, (name, value, described)) in drawn[1..].iter().zip(expected) {
        assert!(line.starts_with(&format!("{name:<8}  {value} ")), "{line:?} is not {name}'s {value}");
        assert!(line.ends_with(&format!(" {described}")), "{line:?} does not say {described}");
    }
    assert_eq!(drawn[10], "5 lines");
    // down a row, it shows that one, its string unescaped
    press(&mut state, "j");
    let drawn = pane(&mut state, 12);
    assert!(drawn[0].starts_with("┌Row 2─") && drawn[2].starts_with("title     Fight \"Club\" "), "{drawn:#?}");
    // the field the cursor is on is said by its name's colours
    press(&mut state, "l");
    let buffer = draw(&mut state, (120, 12));
    assert_eq!((buffer[(61, 2)].bg, buffer[(61, 1)].bg), (Color::Cyan, Color::Reset));
    // a narrower screen has it under the grid
    let drawn = lines(&draw(&mut state, (80, 20)), 0);
    assert!(drawn[10].starts_with("┌Row 2─"), "{drawn:#?}");
    // and its key puts it away
    press(&mut state, "r");
    assert!(!lines(&draw(&mut state, (120, 12)), 0).concat().contains("Row 2"));

    // a projection's fields are its table's
    state.tabs[0].show_rows("Film", &["score"], vec![vec!["None".to_owned()]]);
    press(&mut state, "r");
    let drawn = pane(&mut state, 12);
    assert!(drawn[1].starts_with("score  NULL ") && drawn[1].ends_with(" f64?"), "{drawn:#?}");
    // and an aggregate's total is of no field
    let scan: ShqlScan = <DetailDbClient as QuerySupport>::parse_scan("SCAN COUNT(*) FROM Film").expect("it binds");
    state.tabs[0].open_scan(&scan);
    state.tabs[0].show_scan_page(Ok(vec![vec!["12".to_owned()]]), true);
    let drawn = pane(&mut state, 12);
    assert!(drawn[1].ends_with("  12"), "{drawn:#?}");
}

/// A value of 64 KiB is in the pane from its first character to its last, a screen of it at a time
#[test]
fn a_value_of_64_kib_is_read_to_its_end_in_the_pane() {
    // no part of it is another's, so that a line drawn twice or left out is seen
    let mut long: String = (0u32..).map(|word| format!("{word:x}.")).scan(0, |len, word| {
        *len += word.len();
        (*len < (64 << 10) + 8).then_some(word)
    }).collect();
    long.truncate(64 << 10);
    assert_eq!(long.len(), 64 << 10);
    let mut state = showing(vec![film(1, "Long", &long), film(2, "Short", "A clerk")]);
    press(&mut state, "r");
    let mut read = String::new();
    let mut next = 1;
    for _ in 0..1_000 {
        let drawn = pane(&mut state, 30);
        // its foot says which lines these are
        let foot = drawn[28].clone();
        let said: Vec<usize> = foot.split(' ').filter_map(|word| word.parse().ok()).collect();
        let [from, to, total] = said[..] else { panic!("the pane's foot says {foot:?}") };
        assert!(from <= next, "lines {next} to {from} were never drawn");
        for (at, line) in (from..=to).zip(&drawn[1..]).filter(|(at, _)| *at >= next) {
            // the id and the title are over it, and the genres and the score under it
            let value = line.get(10..).unwrap_or_default().split(' ').next().unwrap_or_default();
            if at > 2 && at <= total - 2 {
                read.push_str(value);
            }
        }
        next = to + 1;
        if to == total {
            break;
        }
        press(&mut state, "J");
    }
    assert_eq!(read.len(), long.len());
    assert!(read == long, "the value was not drawn as it is");
    // scrolled on, it stays at its end, and up goes back at once
    let end = pane(&mut state, 30);
    press(&mut state, "JJ");
    assert_eq!(pane(&mut state, 30), end);
    press(&mut state, "K");
    assert_ne!(pane(&mut state, 30), end);
    // another row is read from its start, and so is this one again
    press(&mut state, "j");
    assert!(pane(&mut state, 30)[1].starts_with("id        2 "));
    press(&mut state, "k");
    assert!(pane(&mut state, 30)[1].starts_with("id        1 "));
}

/// Expanded, every row is there a field a line, under its number, from the first to the last
#[test]
fn the_expanded_view_draws_every_row_a_field_a_line() {
    let rows = (1..=50).map(|id| film(id, &format!("title {id}"), &format!("about {id}"))).collect();
    let mut state = showing(rows);
    press(&mut state, "R");
    let drawn = expanded(&mut state, 14);
    assert!(drawn[0].starts_with("── row 1 ───"), "{drawn:#?}");
    assert!(drawn[2].starts_with("title     title 1 ") && drawn[2].ends_with(" String  filter, update"), "{drawn:#?}");
    assert!(drawn[6].starts_with("── row 2 ───"), "{drawn:#?}");
    assert_eq!(drawn[11], "50 rows");
    // read to the end by its lines, each of which is seen in its place
    let mut seen: Vec<String> = Vec::new();
    for _ in 0..200 {
        let drawn = expanded(&mut state, 14);
        let window = &drawn[..11];
        // on from what was seen of it
        let known = (0..=window.len()).rev().find(|known| seen.ends_with(&window[..*known])).unwrap_or(0);
        assert!(seen.is_empty() || known > 0, "lines were skipped before {window:#?}");
        seen.extend_from_slice(&window[known..]);
        if known == window.len() {
            break;
        }
        press(&mut state, "J");
    }
    assert_eq!(seen.len(), 50 * 6);
    for (row, lines) in (1..=50).zip(seen.chunks(6)) {
        let starts = [
            format!("── row {row} ─"),
            format!("id        {row} "),
            format!("title     title {row} "),
            format!("overview  about {row} "),
            "genres    [\"Drama\", \"Crime\"] ".to_owned(),
            "score     8.4 ".to_owned(),
        ];
        for (line, start) in lines.iter().zip(starts) {
            assert!(line.starts_with(&start), "{line:?} is not {start:?}");
        }
    }
    // the cursor was carried along
    assert!(at(&state).0 >= 48, "{:?}", at(&state));
    // its key goes back to the cells, and so does esc
    press(&mut state, "R");
    assert!(expanded(&mut state, 14)[0].contains(" │ id │"), "{:#?}", expanded(&mut state, 14));
    press(&mut state, "R");
    state.act(Action::ClearSelection);
    assert!(expanded(&mut state, 14)[0].contains(" │ id │"));
}

/// A document in a string is laid out a value a line, and a list is too where a line has no room for it
#[test]
fn json_and_lists_are_laid_out() {
    let mut row = film(1, "Heat", r#"{"cast":["Pacino","De Niro"],"year":1995}"#);
    row[3] = format!("{:?}", (0..12).map(|genre| format!("genre {genre}")).collect::<Vec<_>>());
    let mut state = showing(vec![row]);
    press(&mut state, "R");
    let drawn = expanded(&mut state, 40);
    let value = |line: &String| line.chars().skip(10).collect::<String>();
    let document = ["{", "  \"cast\": [", "    \"Pacino\",", "    \"De Niro\"", "  ],", "  \"year\": 1995", "}"];
    let laid: Vec<String> = drawn[3..10].iter().map(value).collect();
    assert!(laid[0].starts_with("{ "), "{drawn:#?}");
    assert_eq!(laid[1..], document[1..]);
    // the list, an item a line
    assert!(drawn[10].starts_with("genres    [ "), "{drawn:#?}");
    assert_eq!(value(&drawn[11]), "  \"genre 0\",");
    assert_eq!(value(&drawn[22]), "  \"genre 11\"");
    assert_eq!(value(&drawn[23]), "]");
    // in its colours
    let buffer = draw(&mut state, (60, 40));
    assert_eq!((buffer[(13, 5)].fg, buffer[(15, 6)].fg), (Color::Cyan, Color::Green));
}

/// A string's own lines are lines, folded after a word, and nothing in it reaches the terminal as a control character
#[test]
fn a_strings_lines_are_lines() {
    let overview = "one\ntwo\u{1b}[31m\n\na line of words that is longer than the pane has any room for it to be on";
    let mut state = showing(vec![film(1, "Heat", overview)]);
    press(&mut state, "R");
    let drawn = expanded(&mut state, 20);
    assert!(drawn[3].starts_with("overview  one "), "{drawn:#?}");
    assert_eq!(drawn[4], "          two\u{241b}[31m");
    assert_eq!(drawn[5], "");
    assert_eq!(drawn[6], "          a line of words that is longer than the pane has");
    assert_eq!(drawn[7], "          any room for it to be on");
}

/// A value that cannot be read back is drawn as it arrived, all of it
#[test]
fn a_struct_is_drawn_as_it_arrived() {
    let made = format!("{:?}", Made { country: "France".repeat(12) });
    let mut row = film(1, "Heat", "");
    row[2].clone_from(&made);
    let mut state = showing(vec![row]);
    press(&mut state, "R");
    let drawn = expanded(&mut state, 20);
    let value: String = drawn[3..6].iter().map(|line| line.get(10..).unwrap_or_default()).collect();
    // but for its field's type, at the end of its first line
    let shown = value.replacen("String", "", 1).replace(' ', "");
    assert_eq!(shown, made.replace(' ', ""), "{drawn:#?}");
}

/// A frame of 10,000 expanded rows lays out those on screen, wherever they are
#[test]
fn an_expanded_frame_lays_out_only_the_rows_on_screen() {
    let mut state = showing((1..=10_000).map(|id| film(id, "title", "about")).collect());
    let formatted = |state: &TabState<DetailDbClient>| state.tabs[0].grid.as_ref().unwrap().formatted;
    press(&mut state, "R");
    let before = formatted(&state);
    expanded(&mut state, 30);
    // 27 lines are the first five rows, of six lines each
    let first = formatted(&state) - before;
    assert!((5..=8).contains(&first), "{first} rows were laid out");
    // drawn again, nothing is laid out again
    expanded(&mut state, 30);
    assert_eq!(formatted(&state) - before, first);
    // and the last rows cost as little as the first
    press(&mut state, "G");
    let drawn = expanded(&mut state, 30);
    assert!(drawn.concat().contains("── row 10000 ─"), "{drawn:#?}");
    let last = formatted(&state) - before - first;
    assert!((5..=8).contains(&last), "{last} rows were laid out");
    // which are at the foot of the pane, with nothing under them
    assert!(drawn[26].starts_with("score "), "{drawn:#?}");
    // shown so again from another row, it is that one they start at
    press(&mut state, "Rkkkkkkkkkkkkll");
    assert_eq!(at(&state), (9_988, 2));
    press(&mut state, "R");
    let drawn = expanded(&mut state, 30);
    assert!(drawn[0].starts_with("── row 9988 ─"), "{drawn:#?}");
}

/// Up and down go over the fields and on into the next row, and left and right to the same field of another
#[test]
fn expanded_moves_go_over_fields_then_rows() {
    let mut state = showing((1..=9).map(|id| film(id, "title", "about")).collect());
    press(&mut state, "R");
    expanded(&mut state, 10);
    press(&mut state, "jjjj");
    assert_eq!(at(&state), (1, 4));
    press(&mut state, "j");
    assert_eq!(at(&state), (2, 0));
    press(&mut state, "k");
    assert_eq!(at(&state), (1, 4));
    // the same field of the next row and of the one before, and no further than the first
    press(&mut state, "ll");
    assert_eq!(at(&state), (3, 4));
    press(&mut state, "hhhh");
    assert_eq!(at(&state), (1, 4));
    // the ends stop it at the first field and at the last
    press(&mut state, "kkkkkkkk");
    assert_eq!(at(&state), (1, 0));
    press(&mut state, "llllllllll");
    assert_eq!(at(&state), (9, 0));
    press(&mut state, "jjjjjjjj");
    assert_eq!(at(&state), (9, 4));
    // wherever it goes, its field is on screen
    for keys in ["k", "h", "h", "j", "j", "j", "l", "l", "k", "k", "k", "k", "k", "k", "k"] {
        press(&mut state, keys);
        let buffer = draw(&mut state, (60, 8));
        let marked = (0..8).any(|y| buffer[(1, y)].bg == Color::Cyan);
        assert!(marked, "the field at {:?} is off the screen", at(&state));
    }
    // a selection is of cells still, and esc drops it before it leaves
    press(&mut state, "x");
    let shape = |state: &TabState<DetailDbClient>| state.tabs[0].grid.as_ref().unwrap().selection().unwrap().shape;
    assert_eq!(shape(&state), Shape::Rows);
    state.act(Action::ClearSelection);
    assert_eq!(shape(&state), Shape::Cell);
    assert!(expanded(&mut state, 10).concat().contains("── row"));
}

/// Expanded, a scan is asked for its next page once a move down is within a screen of the last row, and for no more
#[test]
fn an_expanded_scan_asks_for_a_page_near_its_end() {
    let mut state = TabState::<DetailDbClient>::default();
    let scan: ShqlScan = <DetailDbClient as QuerySupport>::parse_scan("SCAN Film").expect("the scan binds");
    state.tabs[0].open_scan(&scan);
    let page = |from: u64| (from..from + 20).map(|id| film(id, "title", "about")).collect::<Vec<_>>();
    state.tabs[0].show_scan_page(Ok(page(1)), false);
    let asked = |state: &TabState<DetailDbClient>| state.tabs[0].scan.wanted.load(Ordering::SeqCst);
    press(&mut state, "R");
    // two rows and a part of a third are on screen, so the last is far off
    let drawn = expanded(&mut state, 18);
    assert!(drawn.concat().contains("20 rows so far"), "{drawn:#?}");
    press(&mut state, "lllll");
    expanded(&mut state, 18);
    assert_eq!(asked(&state), 0);
    // to the row before the last, by rows
    press(&mut state, "llllllllllllll");
    expanded(&mut state, 18);
    assert_eq!((at(&state).0, asked(&state)), (20, 1));
    // its page comes in under the rows, and asks for no other
    state.tabs[0].show_scan_page(Ok(page(21)), false);
    expanded(&mut state, 18);
    assert_eq!((at(&state).0, asked(&state)), (20, 1));
    // up asks for nothing, and scrolling down to the end does
    press(&mut state, "hhhhhhhhhhhhhhhhhhh");
    expanded(&mut state, 18);
    assert_eq!(asked(&state), 1);
    for _ in 0..60 {
        press(&mut state, "J");
        expanded(&mut state, 18);
    }
    assert_eq!(asked(&state), 2);
}

/// How a tab shows its rows outlives a query, a scan and an answer with no rows
#[test]
fn the_view_outlives_a_query() {
    let mut state = showing(vec![film(1, "Heat", "A thief")]);
    press(&mut state, "R");
    state.tabs[0].show_rows("Film", &FIELDS, vec![film(2, "Alien", "A crew")]);
    assert!(expanded(&mut state, 12)[2].starts_with("title     Alien "));
    state.tabs[0].show_text("No rows".to_owned());
    let scan: ShqlScan = <DetailDbClient as QuerySupport>::parse_scan("SCAN Film").expect("the scan binds");
    state.tabs[0].open_scan(&scan);
    state.tabs[0].show_scan_page(Ok(vec![film(3, "Dune", "A desert")]), true);
    assert!(expanded(&mut state, 12)[2].starts_with("title     Dune "));
    // one key goes from this to the other, and an answer of no rows is drawn in both
    press(&mut state, "r");
    assert!(pane(&mut state, 12)[0].starts_with("┌Row 1─"));
    state.tabs[0].show_rows("Film", &FIELDS, Vec::new());
    assert!(pane(&mut state, 12)[0].starts_with("┌Row─"));
    press(&mut state, "RjklhJKG");
    assert_eq!(expanded(&mut state, 12)[9], "0 rows");
    // and another tab shows its own as cells
    state.add_tab();
    let active = state.active;
    state.tabs[active].show_rows("Film", &FIELDS, vec![film(4, "Ran", "A lord")]);
    assert!(expanded(&mut state, 12)[0].contains(" │ id │"));
}

/// Neither view breaks on a pane with no room for it
#[test]
fn a_small_pane_is_drawn() {
    let mut state = showing((1..=5).map(|id| film(id, "日本語 title", "about it all")).collect());
    for key in ["r", "R"] {
        press(&mut state, key);
        for (width, height) in (1..40).flat_map(|width| (1..12).map(move |height| (width, height))) {
            draw(&mut state, (width, height));
            press(&mut state, "jJ");
            draw(&mut state, (width, height));
            press(&mut state, "kK");
        }
    }
}

/// A film of the schema the edits are tested on
///
/// # Arguments
///
/// * `id` - Its id
/// * `overview` - What it is about
fn edited(id: u64, overview: &str) -> films::Film {
    films::Film {
        id,
        title: format!("film {id}"),
        overview: overview.to_owned(),
        score: 7,
        tagline: None,
        runtime: 100,
    }
}

/// What is typed, staged and deleted is seen in the pane and in the expanded rows, as it is in the cells
#[tokio::test]
async fn a_staged_edit_and_a_deleted_row_are_seen_in_both() {
    let mut ui = films::Session::over(&[edited(1, "first"), edited(2, "second")], Vec::new(), false).await;
    ui.press(KeyCode::Char('R'));
    ui.drawn();
    // a value is typed where it is shown
    ui.press(KeyCode::Char('j'));
    ui.press(KeyCode::Char('j'));
    ui.press(KeyCode::Char('i'));
    ui.type_in_place("typed");
    let drawn = ui.drawn();
    assert!(drawn.contains("overview  typed ") && !drawn.contains("first"), "{drawn}");
    ui.press(KeyCode::Enter);
    // and staged there, in its colour
    let drawn = ui.drawn();
    assert!(drawn.contains("overview  typed ") && drawn.contains("1 edit staged"), "{drawn}");
    let yellow = |ui: &films::Session| {
        let buffer = ui.terminal.backend().buffer();
        // the status bar and the rule over it hint keys in that colour, `y` among them
        let over_bar = buffer.content().len() - 2 * usize::from(buffer.area.width);
        buffer.content()[..over_bar].iter().filter(|cell| cell.fg == Color::Yellow && cell.symbol() == "y").count()
    };
    assert_eq!(yellow(&ui), 1);
    // the pane shows it too, beside its cell, which has the cursor's own colours while that is on it
    ui.press(KeyCode::Char('r'));
    ui.press(KeyCode::Char('h'));
    let drawn = ui.drawn();
    assert!(drawn.contains("overview  typed "), "{drawn}");
    assert_eq!(yellow(&ui), 2);
    // and undone, both show what the row holds
    ui.press(KeyCode::Char('u'));
    let drawn = ui.drawn();
    assert!(drawn.contains("overview  first ") && !drawn.contains("typed"), "{drawn}");
    // a deleted row is struck through in either
    let grid = ui.app.tabs.tabs[0].grid.as_mut().expect("the tab shows rows");
    grid.deletes.sent(&[1]);
    grid.deletes.settle(1, &Ok(()));
    for key in [None, Some('R')] {
        key.into_iter().for_each(|key| ui.press(KeyCode::Char(key)));
        ui.drawn();
        let buffer = ui.terminal.backend().buffer();
        let struck: String =
            buffer.content().iter().filter(|cell| cell.modifier.contains(Modifier::CROSSED_OUT)).map(|cell| cell.symbol()).collect();
        assert!(struck.contains("first") && !struck.contains("second"), "{struck}");
    }
    // a row read again after its write is laid out again
    let headers = ["overview".to_owned()];
    ui.app.tabs.tabs[0].grid.as_mut().unwrap().set_row(2, &headers, &["\"again\"".to_owned()]);
    let drawn = ui.drawn();
    assert!(drawn.contains("overview  again ") && !drawn.contains("second"), "{drawn}");
}

/// The wheel scrolls the pane where it is over it, and the rows where it is over them
#[tokio::test]
async fn the_wheel_scrolls_what_is_under_it() {
    let long = (0..200).map(|line| format!("line {line}")).collect::<Vec<_>>().join("\n");
    let mut ui = films::Session::over(&[edited(1, &long), edited(2, "second")], Vec::new(), false).await;
    ui.press(KeyCode::Char('r'));
    assert!(ui.drawn().contains("overview  line 0 "));
    let area = ui.app.tabs.tabs[0].detail_area().expect("the pane is on screen");
    let wheel = |ui: &mut films::Session, row| {
        let (kind, column) = (MouseEventKind::ScrollDown, area.x + 2);
        ui.app.handle_event(Event::Mouse(MouseEvent { kind, column, row, modifiers: KeyModifiers::NONE }));
    };
    wheel(&mut ui, area.y + 1);
    let drawn = ui.drawn();
    assert!(drawn.contains(" line 1 ") && !drawn.contains(" line 0 "), "{drawn}");
    assert_eq!(ui.grid().cursor(), (1, 0));
}
