//! Tests for results in several panes: a copy held beside its source, two scrolled together with their rows aligned by key, and
//! what differs between them marked
//!
//! These drive a whole [`App`] and draw it to an in memory terminal, over the stub node of `films/mod.rs`. What is on a line is
//! read off the screen, so a row beside another's is seen as a user sees it.

use crossterm::event::{Event, KeyCode, KeyModifiers, MouseButton, MouseEvent, MouseEventKind};
use ratatui::Terminal;
use ratatui::backend::TestBackend;
use ratatui::layout::Rect;
use ratatui::style::{Color, Modifier};
use shoalctl::components::{Grid, Paging, SCAN_VIEW_ROWS, ScanView};
use shoalctl::keymap::Action;
use std::sync::atomic::Ordering;
use std::time::Instant;

mod films;

use films::{Film, OVERVIEW, SCORE, Session, film};

/// What each film's id is over its number
const BASE: u64 = 0x5EED_F00D_0000_0000;

/// The columns of a film as an answer names them
const HEADERS: [&str; 6] = ["id", "title", "overview", "score", "tagline", "runtime"];

/// A film's values as an answer writes them
///
/// # Arguments
///
/// * `film` - The film
fn values(film: &Film) -> Vec<String> {
    let text = |text: &str| format!("\"{text}\"");
    vec![film.id.to_string(), text(&film.title), text(&film.overview), film.score.to_string(), "null".to_owned(), film.runtime.to_string()]
}

/// The rows of some films, by their numbers
///
/// # Arguments
///
/// * `numbers` - The films
fn rows(numbers: impl IntoIterator<Item = u64>) -> Vec<Vec<String>> {
    numbers.into_iter().map(|number| values(&film(number, &format!("t{number}")))).collect()
}

/// Show rows of films in the tab with the keys, as an answer to a query run there
///
/// # Arguments
///
/// * `ui` - The UI
/// * `rows` - The rows
fn answer(ui: &mut Session, rows: Vec<Vec<String>>) {
    let active = ui.app.tabs.active;
    ui.app.tabs.tabs[active].show_rows("Film", &HEADERS, rows);
}

/// A UI over some films, drawn on a terminal of some size
///
/// # Arguments
///
/// * `rows` - Their rows
/// * `size` - The size of the terminal
async fn over(rows: Vec<Vec<String>>, size: (u16, u16)) -> Session {
    let mut ui = Session::over(&[film(1, "one")], Vec::new(), true).await;
    answer(&mut ui, rows);
    ui.terminal = Terminal::new(TestBackend::new(size.0, size.1)).expect("a terminal in memory");
    ui.drawn();
    ui
}

/// The grid of a tab
///
/// # Arguments
///
/// * `ui` - The UI
/// * `tab` - The tab's place
fn grid(ui: &Session, tab: usize) -> &Grid {
    ui.app.tabs.tabs[tab].grid.as_ref().expect("the tab shows rows")
}

/// The panes on the screen, from the top and then from the left, each told by its label in its title
///
/// # Arguments
///
/// * `ui` - The UI
fn panes(ui: &mut Session) -> Vec<Rect> {
    ui.drawn();
    let buffer = ui.terminal.backend().buffer();
    let at = |x: u16, y: u16| buffer[(x, y)].symbol();
    let mut found = Vec::new();
    for (y, x) in (0..buffer.area.height).flat_map(|y| (0..buffer.area.width).map(move |x| (y, x))) {
        if at(x, y) != "┌" {
            continue;
        }
        // across to its other corner, and down to the one under it
        let right = (x..buffer.area.width).find(|x| at(*x, y) == "┐").expect("a box has a corner");
        let foot = (y..buffer.area.height).find(|y| at(x, *y) == "└").expect("a box has a foot");
        let title: String = (x..right).map(|x| at(x, y)).collect();
        if title.contains(" · ") {
            found.push(Rect::new(x, y, right - x + 1, foot - y + 1));
        }
    }
    found
}

/// The lines of rows in a pane: what marks each and the number of its film, none for a line with no row
///
/// # Arguments
///
/// * `ui` - The UI
/// * `pane` - The pane
fn lines(ui: &Session, pane: Rect) -> Vec<Option<(char, u64)>> {
    let buffer = ui.terminal.backend().buffer();
    // the headers are over the rows, and the footer is under them
    (pane.y + 2..pane.bottom() - 2)
        .map(|y| {
            let line: String = (pane.x + 1..pane.right() - 1).map(|x| buffer[(x, y)].symbol()).collect();
            let id = line.split([' ', '│']).filter_map(|word| word.parse::<u64>().ok()).find(|id| *id > BASE)?;
            Some((line.chars().next()?, id - BASE))
        })
        .collect()
}

/// The text in a pane, whose footer is under its last row
///
/// # Arguments
///
/// * `ui` - The UI
/// * `pane` - The pane
fn said_in(ui: &Session, pane: Rect) -> String {
    let buffer = ui.terminal.backend().buffer();
    let line = |y: u16| (pane.x + 1..pane.right() - 1).map(|x| buffer[(x, y)].symbol()).collect::<String>() + "\n";
    (pane.y + 1..pane.bottom() - 1).map(line).collect()
}

/// Check that each line on the screen has the same film in both panes, or a film in one alone, and hand back how many have both
///
/// A pane with fewer lines than the other may be that many further down, so that the cursor's line is on the screen in both.
///
/// # Arguments
///
/// * `ui` - The UI
/// * `after` - What was done before this
fn aligned(ui: &mut Session, after: &str) -> usize {
    let shown = panes(ui);
    let [one, other] = shown[..] else { panic!("{} panes after {after}:\n{}", shown.len(), ui.drawn()) };
    let (mut tall, mut short) = (lines(ui, one), lines(ui, other));
    if tall.len() < short.len() {
        std::mem::swap(&mut tall, &mut short);
    }
    // how many lines have the same film in both with one that much further down, none if any has two
    let both = |shift: usize| {
        let pairs = tall.iter().skip(shift).zip(&short).filter_map(|(mine, theirs)| Some((mine.as_ref()?.1, theirs.as_ref()?.1)));
        pairs.map(|(mine, theirs)| (mine == theirs).then_some(())).collect::<Option<Vec<()>>>().map(|same| same.len())
    };
    let found = (0..=tall.len() - short.len()).filter_map(both).max();
    found.unwrap_or_else(|| panic!("two films are on one line after {after}:\n{}", ui.drawn()))
}

/// Turn the wheel over a place, or click there
///
/// # Arguments
///
/// * `ui` - The UI
/// * `kind` - What is done
/// * `at` - Where
fn mouse(ui: &mut Session, kind: MouseEventKind, at: (u16, u16)) {
    ui.app.handle_event(Event::Mouse(MouseEvent { kind, column: at.0, row: at.1, modifiers: KeyModifiers::NONE }));
    ui.drawn();
}

/// Click with the left button
///
/// # Arguments
///
/// * `ui` - The UI
/// * `at` - Where
fn click(ui: &mut Session, at: (u16, u16)) {
    mouse(ui, MouseEventKind::Down(MouseButton::Left), at);
    mouse(ui, MouseEventKind::Up(MouseButton::Left), at);
}

/// Where a film's row is drawn in a pane, if it is
///
/// # Arguments
///
/// * `ui` - The UI
/// * `pane` - The pane
/// * `number` - The film
fn line_of(ui: &Session, pane: Rect, number: u64) -> Option<u16> {
    let at = lines(ui, pane).iter().position(|line| line.is_some_and(|(_, film)| film == number))?;
    Some(pane.y + 2 + u16::try_from(at).unwrap())
}

/// Where some text starts on a line of a pane
///
/// # Arguments
///
/// * `ui` - The UI
/// * `pane` - The pane
/// * `y` - The line
/// * `text` - The text
fn across(ui: &Session, pane: Rect, y: u16, text: &str) -> u16 {
    let buffer = ui.terminal.backend().buffer();
    let starts = |x: u16| (x..pane.right()).map(|x| buffer[(x, y)].symbol()).collect::<String>().starts_with(text);
    (pane.x..pane.right()).find(|x| starts(*x)).unwrap_or_else(|| panic!("{text:?} is not on line {y}"))
}

/// Whether a place on the screen is drawn as what differs is
///
/// # Arguments
///
/// * `ui` - The UI
/// * `at` - The place
fn marked(ui: &Session, at: (u16, u16)) -> bool {
    let cell = &ui.terminal.backend().buffer()[at];
    cell.fg == Color::Magenta && cell.modifier.contains(Modifier::BOLD)
}

/// A row only one result has and a cell whose value differs are marked in both panes, whatever order the rows are in, and
/// nothing is once the compare is stopped
#[tokio::test]
async fn what_differs_between_two_results_is_marked() {
    let mut ui = over(rows(1..=6), (170, 30)).await;
    ui.app.perform(Action::SplitBeside);
    // the third is gone, the seventh came, and the score of the fifth is another
    let mut after = rows([1, 2, 4, 5, 6, 7]);
    after[3][SCORE] = "9".to_owned();
    answer(&mut ui, after);
    ui.app.perform(Action::CompareResults);
    for sorted in [false, true] {
        if sorted {
            ui.app.tabs.tabs[0].grid.as_mut().unwrap().sort_by(0);
            ui.app.tabs.tabs[0].grid.as_mut().unwrap().sort_by(0);
        }
        aligned(&mut ui, "a compare");
        let shown = panes(&mut ui);
        let mut here: Vec<_> = lines(&ui, shown[0]).into_iter().flatten().collect();
        let mut there: Vec<_> = lines(&ui, shown[1]).into_iter().flatten().collect();
        if sorted {
            // the copy goes in the order of the one with the keys
            assert_eq!(here.iter().map(|(_, film)| *film).collect::<Vec<_>>(), [7, 6, 5, 4, 2, 1]);
            here.sort_by_key(|(_, film)| *film);
            there.sort_by_key(|(_, film)| *film);
        }
        assert_eq!(here, [(' ', 1), (' ', 2), (' ', 4), ('≠', 5), (' ', 6), ('+', 7)]);
        assert_eq!(there, [(' ', 1), (' ', 2), ('+', 3), (' ', 4), ('≠', 5), (' ', 6)]);
        // only the one cell is, in both
        for (tab, pane) in shown.into_iter().enumerate() {
            let number = 5 - u64::from(tab == 0);
            assert!(grid(&ui, tab).differs(number, SCORE) && !grid(&ui, tab).differs(number, OVERVIEW));
            let y = line_of(&ui, pane, 5).expect("the fifth is on the screen");
            let score = across(&ui, pane, y, "overview 5") + 10;
            let score = (score..pane.right()).find(|x| ["7", "9"].contains(&ui.terminal.backend().buffer()[(*x, y)].symbol()));
            assert!(marked(&ui, (score.expect("the score is on the screen"), y)), "{}", ui.drawn());
            assert!(!marked(&ui, (across(&ui, pane, y, "overview 5"), y)));
        }
        let shown = panes(&mut ui);
        assert!(said_in(&ui, shown[0]).contains("(held): 1 only here, 1 only there, 1 differs"), "{}", ui.drawn());
    }
    // the same key again stops it
    ui.app.perform(Action::CompareResults);
    let shown = panes(&mut ui);
    assert_eq!((grid(&ui, 0).mark(1), grid(&ui, 1).mark(1)), (None, None));
    assert_eq!(lines(&ui, shown[1]).into_iter().flatten().map(|(_, film)| film).collect::<Vec<_>>(), [1, 2, 3, 4, 5, 6]);
}

/// What differs is marked in rows a field a line too, over each row and at its field
#[tokio::test]
async fn what_differs_is_marked_in_expanded_rows() {
    let mut ui = over(rows(1..=3), (170, 40)).await;
    ui.app.perform(Action::SplitBeside);
    let mut after = rows([1, 2, 4]);
    after[1][OVERVIEW] = "\"another\"".to_owned();
    answer(&mut ui, after);
    ui.app.perform(Action::CompareResults);
    ui.app.perform(Action::ToggleExpanded);
    let shown = panes(&mut ui);
    let said = said_in(&ui, shown[0]);
    assert!(said.contains("── row 1 ──") && said.contains("── row 2 ≠ ──") && said.contains("── row 3 + ──"), "{said}");
    let y = (shown[0].y..shown[0].bottom()).find(|y| said.lines().nth(usize::from(y - shown[0].y)).is_some_and(|line| line.contains("another")));
    // the first line of the text is the pane's second
    let y = y.expect("the overview is on the screen") + 1;
    assert!(marked(&ui, (across(&ui, shown[0], y, "another"), y)), "{}", ui.drawn());
}

/// The film a pane's cursor is on
///
/// # Arguments
///
/// * `ui` - The UI
/// * `tab` - The tab's place
fn cursor_film(ui: &Session, tab: usize) -> u64 {
    let grid = grid(ui, tab);
    let number = usize::try_from(grid.cursor().0).unwrap();
    grid.rows[number - 1][0].parse::<u64>().expect("a film's id is a number") - BASE
}

/// The films of a tab, as they arrived
///
/// # Arguments
///
/// * `ui` - The UI
/// * `tab` - The tab's place
fn films_of(ui: &Session, tab: usize) -> Vec<u64> {
    grid(ui, tab).rows.iter().map(|row| row[0].parse::<u64>().unwrap() - BASE).collect()
}

/// Check that both panes went to a film: on the screen where a pane has it, under its cursor, and an empty line there where not
///
/// # Arguments
///
/// * `ui` - The UI
/// * `film` - The film
/// * `after` - What was done before this
fn went_to(ui: &mut Session, film: u64, after: &str) {
    aligned(ui, after);
    let shown = panes(ui);
    let screen = ui.drawn();
    let active = ui.app.tabs.active;
    let y = shown.iter().find_map(|pane| line_of(ui, *pane, film));
    let y = y.unwrap_or_else(|| panic!("film {film} is not on the screen after {after}:\n{screen}"));
    for (tab, pane) in shown.iter().enumerate() {
        match films_of(ui, tab).contains(&film) {
            true => {
                assert_eq!(cursor_film(ui, tab), film, "pane {tab} after {after}:\n{screen}");
                assert_eq!(line_of(ui, *pane, film), Some(y), "pane {tab} after {after}:\n{screen}");
            }
            false => {
                assert_eq!(lines(ui, *pane)[usize::from(y - pane.y - 2)], None, "pane {tab} after {after}:\n{screen}");
                assert!(tab != active || said_in(ui, *pane).contains("only the other pane has this row"), "{after}:\n{screen}");
            }
        }
    }
}

/// Two results compared, of films in the same order: the held copy has 1 and 2 before the other's first, a run of thirty it
/// lacks and three after its last, the other has 70 and 71 alone, and the scores of 75 and 76 differ
///
/// It hands back the films that differ or are in one alone.
async fn compared() -> (Session, Vec<u64>) {
    let mut ui = over(rows((1..=88).filter(|film| ![70, 71].contains(film))), (170, 24)).await;
    ui.app.perform(Action::SplitBeside);
    let mut after = rows((3..=85).filter(|film| !(30..60).contains(film)));
    let differing: Vec<usize> = [75u64, 76].iter().map(|film| after.iter().position(|row| row[0] == (BASE + film).to_string()).unwrap()).collect();
    differing.into_iter().for_each(|at| after[at][SCORE] = "9".to_owned());
    answer(&mut ui, after);
    ui.app.perform(Action::CompareResults);
    ui.drawn();
    let stops = [1, 2].into_iter().chain(30..60).chain([70, 71, 75, 76, 86, 87, 88]).collect();
    (ui, stops)
}

/// From any row the keys go to the nearest marked line under it or over it, in either pane, and say so where there is none
#[tokio::test]
async fn a_key_goes_to_the_next_difference() {
    for sorted in [false, true] {
        let (mut ui, mut stops) = compared().await;
        let mut order: Vec<u64> = (1..=88).collect();
        if sorted {
            // the greatest id first, in both
            (0..2).for_each(|_| ui.app.tabs.tabs[0].grid.as_mut().unwrap().sort_by(0));
            ui.drawn();
            // rows the copy has alone are under the one they are under there, or first
            order = [1, 2].into_iter().chain(85..=88).chain((60..85).rev()).chain(29..60).chain((3..29).rev()).collect();
            stops = order.iter().copied().filter(|film| stops.contains(film)).collect();
        }
        let place = |film: u64| order.iter().position(|it| *it == film).unwrap();
        // from each row of the one with the keys, both ways
        let count = films_of(&ui, 0).len();
        for row in 0..count {
            for (action, down) in [(Action::NextDifference, true), (Action::PreviousDifference, false)] {
                ui.app.perform(Action::GoToStart);
                ui.app.tabs.tabs[0].grid.as_mut().unwrap().move_cursor(i64::try_from(row).unwrap(), 0);
                ui.drawn();
                let from = cursor_film(&ui, 0);
                ui.app.perform(action);
                let next = match down {
                    true => stops.iter().find(|stop| place(**stop) > place(from)),
                    false => stops.iter().rev().find(|stop| place(**stop) < place(from)),
                };
                match next {
                    Some(next) => went_to(&mut ui, *next, &format!("{action:?} from {from}")),
                    // sorted, the rows end with some that are the same
                    None => {
                        assert!(ui.drawn().contains("nothing further"), "{}", ui.drawn());
                        assert_eq!(cursor_film(&ui, 0), from);
                    }
                }
            }
        }
        // and from each line only the other has, to the last and back to the first
        ui.app.perform(Action::GoToStart);
        ui.drawn();
        // more than are over the first row either way
        (0..4).for_each(|_| ui.app.perform(Action::PreviousDifference));
        ui.drawn();
        ui.app.perform(Action::NextDifference);
        went_to(&mut ui, stops[1], "the second");
        ui.app.perform(Action::PreviousDifference);
        went_to(&mut ui, stops[0], "the first");
        for stop in &stops[1..] {
            ui.app.perform(Action::NextDifference);
            went_to(&mut ui, *stop, &format!("the next, to {stop}"));
        }
        // past the last nothing moves, and it is said
        ui.app.perform(Action::NextDifference);
        assert!(ui.drawn().contains("nothing further down differs in the rows loaded"), "{}", ui.drawn());
        let last = *stops.last().unwrap();
        assert!(panes(&mut ui).iter().any(|pane| line_of(&ui, *pane, last).is_some()));
        for stop in stops.iter().rev().skip(1) {
            ui.app.perform(Action::PreviousDifference);
            went_to(&mut ui, *stop, &format!("the one before, to {stop}"));
        }
        ui.app.perform(Action::PreviousDifference);
        assert!(ui.drawn().contains("nothing further up differs in the rows loaded"), "{}", ui.drawn());
    }
}

/// A line only the other pane has is moved on from as a line: a row down is the one under it, a row up the one over it, and a
/// move across stays on it
#[tokio::test]
async fn a_move_from_an_empty_line_goes_to_the_rows_around_it() {
    for (action, film) in [(Action::MoveDown, 60), (Action::MoveUp, 29)] {
        let (mut ui, _) = compared().await;
        (0..4).for_each(|_| ui.app.perform(Action::NextDifference));
        ui.app.perform(Action::PreviousDifference);
        // 30 is the first of the run, and the cursor began on 3
        while cursor_film(&ui, 1) != 30 {
            ui.app.perform(Action::PreviousDifference);
            ui.drawn();
        }
        let column = grid(&ui, 1).cursor().1;
        ui.app.perform(Action::MoveRight);
        ui.drawn();
        assert_eq!((cursor_film(&ui, 1), grid(&ui, 1).cursor().1), (30, column + 1), "{}", ui.drawn());
        ui.app.perform(action);
        ui.drawn();
        assert_eq!(cursor_film(&ui, 0), film, "{action:?}\n{}", ui.drawn());
    }
}

/// The cursor goes to a column that differs, and stays in its own where that does
#[tokio::test]
async fn a_difference_is_gone_to_in_a_column_that_differs() {
    let mut ui = over(rows(1..=3), (170, 30)).await;
    ui.app.perform(Action::SplitBeside);
    let mut after = rows(1..=3);
    (after[1][OVERVIEW], after[1][SCORE]) = ("\"another\"".to_owned(), "9".to_owned());
    after[2][OVERVIEW] = "\"another\"".to_owned();
    after[2][SCORE] = "9".to_owned();
    answer(&mut ui, after);
    ui.app.perform(Action::CompareResults);
    // the first of those that differ
    ui.app.perform(Action::NextDifference);
    assert_eq!(grid(&ui, 0).cursor(), (2, OVERVIEW));
    // from the score to the score
    ui.app.perform(Action::MoveRight);
    ui.app.perform(Action::NextDifference);
    ui.drawn();
    assert_eq!((grid(&ui, 0).cursor(), grid(&ui, 1).cursor()), ((3, SCORE), (3, SCORE)));
}

/// With nothing compared the keys say so, and in the other pane they go over the same lines
#[tokio::test]
async fn a_difference_needs_a_compare() {
    let (mut ui, stops) = compared().await;
    // the keys as they are bound, in the pane that was gone along with
    ui.app.perform(Action::NextPane);
    ui.press(KeyCode::Char('}'));
    // it is beside the first row of the other, which is under the first two
    went_to(&mut ui, stops[2], "the key in the other pane");
    ui.press(KeyCode::Char('{'));
    went_to(&mut ui, stops[1], "the key back in the other pane");
    // only scrolled together, and then alone
    for action in [Action::ScrollTogether, Action::ScrollTogether] {
        ui.app.perform(action);
        ui.drawn();
        let before = grid(&ui, 1).cursor();
        ui.app.perform(Action::NextDifference);
        assert!(ui.drawn().contains("these rows are compared with no others; D compares them"), "{}", ui.drawn());
        assert_eq!(grid(&ui, 1).cursor(), before);
    }
}

/// Past the last difference of scans that go on, both are asked for a page, and a row that may be in the other is not stopped on
#[tokio::test]
async fn no_difference_further_down_asks_for_more_rows() {
    let mut ui = over(rows(1..=4), (170, 30)).await;
    ui.app.perform(Action::SplitBeside);
    for (tab, last) in [(0, 200), (1, 150)] {
        ui.app.tabs.tabs[tab].scan = ScanView::started();
        ui.app.tabs.tabs[tab].show_scan_page(Ok(rows(5..=last)), false);
    }
    ui.app.perform(Action::CompareResults);
    ui.drawn();
    let wanted = |ui: &Session| [0, 1].map(|tab| ui.app.tabs.tabs[tab].scan.wanted.load(Ordering::SeqCst));
    let before = wanted(&ui);
    ui.app.perform(Action::NextDifference);
    assert!(ui.drawn().contains("nothing further down differs"), "{}", ui.drawn());
    assert_eq!(cursor_film(&ui, 0), 1);
    let after = wanted(&ui);
    assert!(after[0] > before[0] && after[1] > before[1], "{before:?} to {after:?}");
    // the page that comes asks for none
    ui.app.tabs.tabs[1].show_scan_page(Ok(rows(151..=160)), false);
    ui.drawn();
    assert_eq!(wanted(&ui), after);
    // and a move up asks for none either
    ui.app.perform(Action::PreviousDifference);
    ui.drawn();
    assert_eq!(wanted(&ui), after);
}

/// Panes scrolled together have the same key on each line, or a row in one alone, however they are moved over and laid out
#[tokio::test]
async fn panes_scrolled_together_keep_their_rows_aligned_by_key() {
    for (direction, size) in [(Action::SplitBeside, (170, 30)), (Action::SplitBelow, (120, 47)), (Action::SplitBelow, (120, 48))] {
        // each has rows the other lacks, one of them a run longer than a screen
        let mut ui = over(rows((1..=300).filter(|film| film % 7 != 0)), size).await;
        ui.app.perform(direction);
        answer(&mut ui, rows((1..=320).filter(|film| film % 5 != 0 && !(100..160).contains(film))));
        ui.app.perform(Action::ScrollTogether);
        assert!(aligned(&mut ui, "the start") > 3);
        for action in [Action::PageDown, Action::MoveDown, Action::PageDown, Action::PageUp, Action::GoToEnd, Action::PageUp, Action::GoToStart] {
            for step in 0..12 {
                ui.app.perform(action);
                aligned(&mut ui, &format!("{action:?} {step}"));
            }
        }
        // the wheel over either moves both
        let shown = panes(&mut ui);
        for pane in shown {
            let before = lines(&ui, pane);
            for step in 0..60 {
                mouse(&mut ui, MouseEventKind::ScrollDown, (pane.x + 5, pane.y + 5));
                aligned(&mut ui, &format!("the wheel {step}"));
            }
            assert_ne!(lines(&ui, pane), before);
            assert_eq!(ui.app.tabs.active, 0, "the wheel took the keys");
        }
        // and so does the other pane once it has the keys, in its own order
        ui.app.perform(Action::NextPane);
        assert_eq!(ui.app.tabs.active, 1);
        ui.app.tabs.tabs[1].grid.as_mut().unwrap().sort_by(0);
        ui.app.tabs.tabs[1].grid.as_mut().unwrap().sort_by(0);
        assert!(aligned(&mut ui, "a sort") > 0, "{}", ui.drawn());
        for step in 0..12 {
            ui.app.perform(Action::PageDown);
            aligned(&mut ui, &format!("a page of the other {step}"));
        }
        // the cursors are on the same film, wherever both have it
        ui.app.perform(Action::GoToStart);
        ui.app.perform(Action::MoveDown);
        ui.drawn();
        assert_eq!(grid(&ui, 0).row_key(grid(&ui, 0).cursor().0), grid(&ui, 1).row_key(grid(&ui, 1).cursor().0));
        // nothing is marked, since nobody asked
        assert_eq!(grid(&ui, 0).mark(1), None);
    }
}

/// A row missing from a scan that is still read is not said to be in the other alone, until the scan ends; nor is one of a scan
/// that let rows go
#[tokio::test]
async fn a_row_not_loaded_is_not_called_missing() {
    let mut ui = over(rows(1..=4), (170, 30)).await;
    ui.app.perform(Action::SplitBeside);
    // run again as a scan, of which two rows came
    answer(&mut ui, Vec::new());
    ui.app.tabs.tabs[0].scan = ScanView::started();
    ui.app.tabs.tabs[0].show_scan_page(Ok(rows(1..=2)), false);
    assert_eq!(ui.app.tabs.tabs[0].paging(), Paging::Running);
    ui.app.perform(Action::CompareResults);
    let shown = panes(&mut ui);
    assert_eq!(lines(&ui, shown[1]).into_iter().flatten().collect::<Vec<_>>(), [(' ', 1), (' ', 2), ('?', 3), ('?', 4)]);
    assert!(said_in(&ui, shown[0]).contains("2 not loaded here"), "{}", ui.drawn());
    // a copy of it says that it reads no more
    let held = ui.app.tabs.tabs[0].held_copy().expect("rows are shown");
    assert_eq!((held.paging(), held.scan.wanted.load(Ordering::SeqCst)), (Paging::Held, 0));
    // its last page has one of them
    ui.app.tabs.tabs[0].show_scan_page(Ok(rows([3])), true);
    let shown = panes(&mut ui);
    assert_eq!(lines(&ui, shown[1]).into_iter().flatten().collect::<Vec<_>>(), [(' ', 1), (' ', 2), (' ', 3), ('+', 4)]);
    // and rows past the cap may have been there
    let cap = SCAN_VIEW_ROWS as u64;
    let capped = ui.app.tabs.tabs[0].grid.take().unwrap().capped();
    ui.app.tabs.tabs[0].grid = Some(capped);
    ui.app.tabs.tabs[0].show_scan_page(Ok(rows(10..=cap + 10)), true);
    ui.drawn();
    assert!(grid(&ui, 0).dropped > 0);
    assert_eq!(grid(&ui, 1).mark(1), Some('?'));
}

/// A page's arrival asks neither scan for another, and a move down near the end asks both
#[tokio::test]
async fn a_move_asks_both_scans_for_their_next_page() {
    let mut ui = over(rows(1..=4), (170, 30)).await;
    ui.app.perform(Action::SplitBeside);
    for tab in 0..2 {
        ui.app.tabs.tabs[tab].scan = ScanView::started();
        ui.app.tabs.tabs[tab].show_scan_page(Ok(rows(5..=100)), false);
    }
    ui.app.perform(Action::ScrollTogether);
    ui.drawn();
    let wanted = |ui: &Session| [0, 1].map(|tab| ui.app.tabs.tabs[tab].scan.wanted.load(Ordering::SeqCst));
    let before = wanted(&ui);
    ui.app.tabs.tabs[1].show_scan_page(Ok(rows(101..=110)), false);
    ui.drawn();
    ui.app.perform(Action::MoveDown);
    assert_eq!(wanted(&ui), before, "a page or a move far from the end asked for more");
    ui.app.perform(Action::GoToEnd);
    ui.drawn();
    let after = wanted(&ui);
    assert!(after[0] > before[0] && after[1] > before[1], "{before:?} to {after:?}");
}

/// A held copy keeps its rows as its source is run again, and has none of the edits staged there
#[tokio::test]
async fn a_held_copy_is_its_own() {
    let mut ui = over(rows(1..=3), (170, 30)).await;
    ui.edit(2, OVERVIEW, "another");
    ui.app.perform(Action::SplitBeside);
    // the keys stay with the rows that were split, whose edit is still staged
    assert_eq!((ui.app.tabs.active, ui.app.tabs.tabs.len()), (0, 2));
    assert_eq!(ui.updates().len(), 1);
    assert!(grid(&ui, 1).edits.is_empty());
    assert!(ui.app.tabs.tabs[1].name.plain().ends_with(" (held)"));
    // whose own rows are then others
    answer(&mut ui, rows(8..=9));
    assert_eq!((grid(&ui, 0).rows.len(), grid(&ui, 1).rows.len()), (2, 3));
    // a tab with no rows has nothing to hold
    ui.app.perform(Action::NewTab);
    ui.app.perform(Action::LeaveQueryBox);
    ui.drawn();
    ui.app.perform(Action::SplitBelow);
    assert!(ui.app.tabs.tabs.last().unwrap().untouched(), "{}", ui.drawn());
    assert_eq!(panes(&mut ui).len(), 3);
}

/// Results with no rows in common are not compared, and say why; they are scrolled together line by line
#[tokio::test]
async fn results_with_no_key_in_common_are_refused_by_name() {
    let mut ui = over(rows(1..=40), (170, 30)).await;
    // there is nothing to compare with yet
    ui.app.perform(Action::CompareResults);
    assert!(ui.drawn().contains("there is no other pane"), "{}", ui.drawn());
    ui.app.perform(Action::SplitBeside);
    for (table, columns, why) in [("Other", 0, "have no key in common"), ("Film", 1, "without every field of its rows' key")] {
        let others = rows(1..=40).into_iter().map(|row| row[columns..].to_vec()).collect();
        ui.app.tabs.tabs[0].show_rows(table, &HEADERS[columns..], others);
        ui.app.perform(Action::CompareResults);
        let said = ui.drawn();
        assert!(said.contains("not compared") && said.contains(why), "{said}");
        assert_eq!(grid(&ui, 1).mark(1), None);
        // line by line all the same
        ui.app.perform(Action::ScrollTogether);
        let shown = panes(&mut ui);
        assert!(said_in(&ui, shown[0]).contains("line by line"), "{}", ui.drawn());
        (0..2).for_each(|_| ui.app.perform(Action::PageDown));
        ui.drawn();
        assert_eq!(grid(&ui, 0).cursor().0, grid(&ui, 1).cursor().0);
        assert!(grid(&ui, 0).cursor().0 > 20);
        ui.app.perform(Action::ScrollTogether);
    }
    // one that is compared until its query answers with something else says so
    answer(&mut ui, rows(1..=3));
    ui.app.perform(Action::CompareResults);
    ui.drawn();
    assert!(grid(&ui, 0).mark(1).is_some());
    ui.app.tabs.tabs[0].show_rows("Other", &HEADERS, rows(1..=3));
    assert!(ui.drawn().contains("no longer compared"), "{}", ui.drawn());
    assert_eq!(grid(&ui, 1).mark(1), None);
}

/// A click goes to the row drawn where it was, in either pane, and one on a line with no row moves nothing
#[tokio::test]
async fn a_click_goes_to_the_row_drawn_there() {
    let mut ui = over(rows((1..=60).filter(|film| film % 3 != 0)), (170, 30)).await;
    ui.app.perform(Action::SplitBeside);
    answer(&mut ui, rows((1..=60).filter(|film| film % 4 != 0)));
    ui.app.perform(Action::CompareResults);
    ui.app.perform(Action::PageDown);
    let (mut clicked, mut gaps) = (0, 0);
    for side in [0, 1, 0] {
        for line in 0..10 {
            let pane = panes(&mut ui)[side];
            let there = lines(&ui, pane)[line];
            let cursor = grid(&ui, side).cursor();
            let at = (pane.x + 12, pane.y + 2 + u16::try_from(line).unwrap());
            click(&mut ui, at);
            assert_eq!(ui.app.tabs.active, side);
            let now = grid(&ui, side).cursor();
            match there {
                Some((_, film)) => {
                    let key = grid(&ui, side).row_key(now.0).expect("a film has a key");
                    assert!(format!("{key:?}").contains(&(BASE + film).to_string()), "{key:?} for {film}");
                    clicked += 1;
                }
                None => {
                    assert_eq!(now, cursor, "a click on no row moved the cursor");
                    gaps += 1;
                }
            }
            // two at one place would be a double click
            click(&mut ui, (0, 0));
        }
    }
    assert!(clicked > 10 && gaps > 3, "{clicked} rows and {gaps} gaps");
}

/// A tab is in one pane at most, a tab closed takes its pane, a pane closed keeps its tab, and the sidebar comes and goes around
/// them
#[tokio::test]
async fn panes_and_tabs_come_and_go() {
    let mut ui = over(rows(1..=3), (170, 40)).await;
    ui.app.perform(Action::ClosePane);
    assert!(ui.drawn().contains("this is the only pane"));
    ui.app.perform(Action::NewTab);
    ui.app.perform(Action::LeaveQueryBox);
    ui.app.perform(Action::PreviousTab);
    ui.app.perform(Action::SplitBeside);
    ui.drawn();
    ui.app.perform(Action::SplitBelow);
    // the rows, two copies of them, and the empty tab in no pane
    assert_eq!((panes(&mut ui).len(), ui.app.tabs.tabs.len()), (3, 4));
    let ids: Vec<_> = ui.app.tabs.tabs.iter().map(|tab| tab.id).collect();
    // moving between tabs goes only to the one no pane shows
    ui.app.perform(Action::NextTab);
    assert_eq!(ui.app.tabs.active, 3);
    ui.app.perform(Action::NextTab);
    assert_eq!(ui.app.tabs.active, 0);
    // the panes in the order they are laid out in, and back around
    let mut went = Vec::new();
    for _ in 0..3 {
        ui.app.perform(Action::NextPane);
        went.push(ui.app.tabs.active);
    }
    assert_eq!(went, [1, 2, 0]);
    ui.app.perform(Action::PreviousPane);
    assert_eq!(ui.app.tabs.active, 2);
    // the sidebar is beside all of them
    ui.app.perform(Action::ToggleSidebar);
    ui.app.perform(Action::LeaveSidebar);
    let beside = panes(&mut ui);
    assert!(beside.len() == 3 && beside.iter().all(|pane| pane.x > 20), "{}", ui.drawn());
    ui.app.perform(Action::ToggleSidebar);
    let alone = panes(&mut ui);
    assert!(alone.len() == 3 && alone[0].x == 0);
    // a pane is resized against the one beside it
    ui.app.perform(Action::GrowPane);
    assert_ne!(panes(&mut ui), alone);
    // one closed keeps its tab, and goes back to the pane before it
    ui.app.perform(Action::ClosePane);
    assert_eq!((panes(&mut ui).len(), ui.app.tabs.tabs.len(), ui.app.tabs.active), (2, 4, 0));
    // one closed with its tab does not
    ui.app.perform(Action::CloseTab);
    let left: Vec<_> = ui.app.tabs.tabs.iter().map(|tab| tab.id).collect();
    assert_eq!(left, ids[1..]);
    assert_eq!(ui.app.tabs.tabs[ui.app.tabs.active].id, ids[1]);
    // with one pane there is nothing to say whose it is
    assert!(panes(&mut ui).is_empty());
    let before = ui.app.tabs.active;
    ui.app.perform(Action::NextTab);
    assert_ne!(ui.app.tabs.active, before, "a tab in no pane was gone past");
}

/// A tab that leaves its pane ends the compare it was in, and a cell that cannot be staged keeps the keys in its pane
#[tokio::test]
async fn a_compare_ends_with_either_pane() {
    let mut ui = over(rows(1..=3), (170, 30)).await;
    ui.app.perform(Action::SplitBeside);
    ui.app.perform(Action::CompareResults);
    ui.drawn();
    assert_eq!(grid(&ui, 0).mark(1), Some(' '));
    ui.app.perform(Action::NextPane);
    ui.app.perform(Action::ClosePane);
    ui.drawn();
    assert_eq!((grid(&ui, 0).mark(1), grid(&ui, 1).mark(1)), (None, None));
    // a score that is no number
    ui.app.perform(Action::SplitBeside);
    ui.type_in(1, SCORE, "none");
    let other = panes(&mut ui)[1];
    click(&mut ui, (other.x + 12, other.y + 4));
    assert!(ui.app.tabs.active == 0 && ui.app.tabs.tabs[0].editing());
    // and one that is, is staged as they go
    ui.type_in_place("12");
    let other = panes(&mut ui)[1];
    click(&mut ui, (other.x + 12, other.y + 4));
    assert!(ui.app.tabs.active != 0 && ui.updates().len() == 1);
}

/// A pane too small for two is not split, and says so
#[tokio::test]
async fn a_small_pane_is_not_split() {
    let mut ui = over(rows(1..=3), (47, 24)).await;
    ui.app.perform(Action::SplitBeside);
    assert_eq!(ui.app.tabs.tabs.len(), 1);
    assert!(ui.drawn().contains("too small to split"), "{}", ui.drawn());
    // but there is room for one under the other
    ui.app.perform(Action::SplitBelow);
    assert_eq!(panes(&mut ui).len(), 2);
    // the keys as they are bound
    ui.control('w');
    ui.press(KeyCode::Char('w'));
    assert_eq!(ui.app.tabs.active, 1);
    ui.control('w');
    ui.press(KeyCode::Char('q'));
    assert_eq!((panes(&mut ui).len(), ui.app.tabs.active), (0, 0));
}

/// What it takes to match ten thousand rows with ten thousand, which each page of a scan compared does again
#[tokio::test]
#[ignore = "a timing, to be read rather than checked"]
async fn how_long_a_match_takes() {
    let mut ui = over(rows(1..=10_000), (170, 40)).await;
    ui.app.perform(Action::SplitBeside);
    answer(&mut ui, rows(51..=10_050));
    ui.drawn();
    let started = Instant::now();
    ui.drawn();
    let alone = started.elapsed();
    ui.app.perform(Action::CompareResults);
    let started = Instant::now();
    ui.drawn();
    let matched = started.elapsed();
    let started = Instant::now();
    ui.drawn();
    println!("a frame of two panes {alone:?}, with a match {matched:?}, and matched already {:?}", started.elapsed());
}
