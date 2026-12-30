//! Tests for what is copied to the clipboard: a selection as each format, and when nothing is sent
//!
//! These drive a whole [`App`] over the stub node of `films/mod.rs`, its clipboard one that keeps what a terminal would be sent. What was
//! copied is decoded out of that, so nothing here goes by what the UI says it did.

use base64::Engine;
use base64::engine::general_purpose::STANDARD;
use crossterm::event::KeyCode;
use deepsize2::DeepSizeOf;
use rkyv::{Archive, Deserialize, Serialize};
use shoal::ShoalUnsortedTable;
use shoal::shared::queries::UnsortedQuery;
use shoal::shared::queries::parser::ParsedWrite;
use shoal::shared::responses::{GetRows, Response, ResponseAction};
use shoal::traits::{QuerySupport, RkyvSupport};
use shoalctl::app::App;
use shoalctl::clipboard::{Clipboard, ClipboardLimit, CopyAs};
use shoalctl::components::{Grid, Tab};
use shoalctl::keymap::{Action, Keymap, KeysConfig, Preset};
use std::collections::{BTreeMap, BTreeSet};
use std::io::{self, Write};
use std::sync::{Arc, Mutex};
use uuid::Uuid;

mod films;

use films::{EditDbClient, EditDbQueryKinds, Film, ID, OVERVIEW, SCORE, Session, TAGLINE, TITLE, film};

/// A row with a field of each kind of value a literal is written for
#[derive(Debug, Archive, Serialize, Deserialize, Clone, ShoalUnsortedTable, PartialEq, DeepSizeOf)]
#[rkyv(derive(Debug))]
#[shoal_table(db = "MixDb")]
pub struct Mix {
    /// The partition key
    #[shoal(partition)]
    pub id: u64,
    /// Text
    #[shoal(filter)]
    pub name: String,
    /// A number with a point
    pub ratio: f64,
    /// A number below nothing
    pub offset: i64,
    /// Whether it is
    pub seen: bool,
    /// Text that may not be there
    pub note: Option<String>,
    /// A list
    pub tags: Vec<String>,
    /// A set
    pub kinds: BTreeSet<String>,
    /// A map
    pub counts: BTreeMap<String, u32>,
}

/// The schema of the rows with a field of each kind
#[shoal::db(client)]
pub struct MixDb {
    /// The only table in this schema
    pub mix: PersistentUnsortedTable<Mix, FileSystem>,
}

/// A terminal that keeps what it is sent
#[derive(Clone, Default)]
struct Kept(Arc<Mutex<Vec<u8>>>);

impl Write for Kept {
    /// Keep some bytes
    ///
    /// # Arguments
    ///
    /// * `bytes` - The bytes
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        self.0.lock().unwrap().write(bytes)
    }

    /// Nothing waits to be written
    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

impl Kept {
    /// Take the text of the one copy that was sent, or nothing where none was
    fn copied(&self) -> Option<String> {
        let sent = String::from_utf8(std::mem::take(&mut *self.0.lock().unwrap())).expect("a sequence is text");
        if sent.is_empty() {
            return None;
        }
        // to the clipboard, and ended as an OSC is
        let encoded = sent.strip_prefix("\x1b]52;c;").and_then(|rest| rest.strip_suffix("\x1b\\")).expect("one OSC 52");
        Some(String::from_utf8(STANDARD.decode(encoded).expect("base64")).expect("text"))
    }
}

/// A UI over some films, and the terminal its copies are sent to
///
/// # Arguments
///
/// * `films` - The films
/// * `limit` - The longest sequence that terminal is sent
/// * `preset` - The keys
async fn over(films: &[Film], limit: ClipboardLimit, preset: Preset) -> (Session, Kept) {
    let mut ui = Session::over(films, Vec::new(), true).await;
    let kept = Kept::default();
    let keymap = Keymap::new(&KeysConfig { preset: Some(preset), ..KeysConfig::default() }).expect("a preset is refused");
    let app = App::with_keymap(ui.shoal.clone(), keymap).copying_to(Clipboard::new(Box::new(kept.clone()), limit));
    ui.reopen(app);
    ui.drawn();
    (ui, kept)
}

/// Three films whose titles sort the other way to their ids
fn three() -> [Film; 3] {
    [film(1, "Ronin"), film(2, "Heat"), film(3, "Alien")]
}

/// The films some `INSERT`s write, read as a script's statements are and bound to the schema
///
/// # Arguments
///
/// * `text` - The statements, none of whose values has a semicolon that ends a line
fn written(text: &str) -> Vec<Film> {
    let statements = text.split_terminator(";\n");
    let films = statements.map(|statement| {
        assert!(matches!(ParsedWrite::new(statement), Ok(ParsedWrite::Insert(insert)) if !insert.if_absent), "{statement}");
        let EditDbQueryKinds::Film(query) = EditDbClient::parse_write(statement).expect("it binds");
        match query {
            UnsortedQuery::Insert { row, .. } => row,
            other => panic!("{other:?} is no plain insert"),
        }
    });
    films.collect()
}

/// A block is its values alone, a tab between two and a line a row, and the cell under the cursor its bare text
#[tokio::test]
async fn a_block_is_copied_as_its_values_alone() {
    let (mut ui, kept) = over(&three(), ClipboardLimit::default(), Preset::Vim).await;
    ui.go(1, TITLE);
    ui.press(KeyCode::Char('v'));
    ui.press(KeyCode::Down);
    ui.press(KeyCode::Right);
    ui.press(KeyCode::Char('y'));
    assert_eq!(kept.copied().as_deref(), Some("Ronin\toverview 1\nHeat\toverview 2"));
    let shown = ui.drawn();
    assert!(shown.contains("copied 2 columns of 2 rows as TSV, 32 bytes"), "{shown}");
    // the selection stands, to be copied as something else
    assert!(ui.grid().selects());
    ui.press(KeyCode::Esc);
    ui.go(2, TAGLINE);
    ui.press(KeyCode::Char('y'));
    assert_eq!(kept.copied().as_deref(), Some("It's \"on\""));
    assert!(ui.drawn().contains("copied tagline of row 2 as TSV"));
}

/// Rows sorted here are copied as they are drawn, though each keeps its number
#[tokio::test]
async fn sorted_rows_are_copied_in_the_order_drawn() {
    let (mut ui, kept) = over(&three(), ClipboardLimit::default(), Preset::Vim).await;
    ui.go(1, TITLE);
    ui.press(KeyCode::Char('s'));
    ui.app.perform(Action::GoToStart);
    // the first two places, which are the last two rows
    ui.press(KeyCode::Char('v'));
    ui.press(KeyCode::Down);
    ui.press(KeyCode::Char('y'));
    assert_eq!(kept.copied().as_deref(), Some("Alien\nHeat"));
    ui.app.perform(Action::CopyInserts);
    let titles: Vec<String> = written(&kept.copied().expect("it was sent")).into_iter().map(|film| film.title).collect();
    assert_eq!(titles, ["Alien", "Heat"]);
}

/// Whole rows as `INSERT`s write the films they are of, whichever columns are selected
#[tokio::test]
async fn rows_copied_as_inserts_write_the_same_rows() {
    let mut films = three();
    films[0].overview = "it's\ntwo \"lines\";\tand a tab \\ é".to_owned();
    films[1].tagline = None;
    films[2].overview = String::new();
    let (mut ui, kept) = over(&films, ClipboardLimit::default(), Preset::Vim).await;
    ui.go(1, SCORE);
    ui.press(KeyCode::Char('v'));
    ui.press(KeyCode::Down);
    ui.press(KeyCode::Down);
    ui.app.perform(Action::CopyInserts);
    assert_eq!(written(&kept.copied().expect("it was sent")), films);
    assert!(ui.drawn().contains("copied 3 rows as INSERTs"));
}

/// Every kind of value a row holds is written as the literal that is read back as it
#[test]
fn every_kind_of_value_is_written_back() {
    let full = Mix {
        id: u64::MAX,
        name: "None".to_owned(),
        ratio: 1e21,
        offset: i64::MIN,
        seen: true,
        note: Some("null".to_owned()),
        tags: vec!["a, b".to_owned(), "it's".to_owned()],
        kinds: BTreeSet::from(["x".to_owned()]),
        counts: BTreeMap::from([("k: 1".to_owned(), 3)]),
    };
    // an empty set and an empty map are shown alike
    let empty = Mix {
        id: 0,
        name: String::new(),
        ratio: -0.5,
        offset: 0,
        seen: false,
        note: None,
        tags: Vec::new(),
        kinds: BTreeSet::new(),
        counts: BTreeMap::new(),
    };
    let rows = vec![full, empty];
    let got = MixDbResponseKinds::Mix(Response {
        id: Uuid::nil(),
        index: 0,
        data: ResponseAction::Get(Some(GetRows::single(7, rows.clone()))),
        end: true,
    });
    let bytes = RkyvSupport::serialize(&got).expect("an answer archives");
    let archived = <MixDbResponseKinds as RkyvSupport>::access(&bytes).expect("an answer reads back");
    let (headers, shown) = MixDbClient::format_response(archived).expect("a get has rows");
    let mut tab = Tab::<MixDbClient>::new("mix");
    tab.show_rows("Mix", &headers, shown);
    tab.grid.as_mut().expect("it shows rows").select(Action::SelectAll);
    let copied = tab.copied(CopyAs::Inserts).expect("they are written").text;
    let read = copied.split_terminator(";\n").map(|statement| {
        let MixDbQueryKinds::Mix(query) = MixDbClient::parse_write(statement).expect("it binds");
        match query {
            UnsortedQuery::Insert { row, .. } => row,
            other => panic!("{other:?} is no plain insert"),
        }
    });
    assert_eq!(read.collect::<Vec<_>>(), rows, "{copied}");
}

/// A selection past the limit is refused by its size, the limit and the setting, and none of it is sent
#[tokio::test]
async fn a_selection_past_the_limit_is_refused_whole() {
    let mut films = three();
    films[1].overview = "x".repeat(80_000);
    let (mut ui, kept) = over(&films, ClipboardLimit::default(), Preset::Vim).await;
    ui.press(KeyCode::Char('%'));
    for action in [Action::CopyTsv, Action::CopyCsv, Action::CopyJson, Action::CopyInserts] {
        ui.app.perform(action);
        assert_eq!(kept.copied(), None, "{action:?}");
        let note = ui.grid().note.clone().expect("it says so");
        assert!(note.problem, "{note:?}");
        for part in ["3 rows", "bytes", "clipboard_limit", "100,000", "E writes a file"] {
            assert!(note.text.contains(part), "{note:?} says nothing of {part}");
        }
    }
    // what is under it is still sent
    ui.press(KeyCode::Esc);
    ui.go(1, ID);
    ui.press(KeyCode::Char('y'));
    assert_eq!(kept.copied(), Some(films[0].id.to_string()));
    // and all of it where the setting lets it be
    let (mut ui, kept) = over(&films, ClipboardLimit(200_000), Preset::Vim).await;
    ui.press(KeyCode::Char('%'));
    ui.app.perform(Action::CopyInserts);
    assert_eq!(written(&kept.copied().expect("it was sent")), films);
}

/// A row deleted since is left out, and an edit staged is not in what is copied, which is said
#[tokio::test]
async fn deleted_rows_and_staged_edits_are_left_out() {
    let (mut ui, kept) = over(&three(), ClipboardLimit::default(), Preset::Vim).await;
    ui.go(2, ID);
    ui.press(KeyCode::Char('d'));
    ui.press(KeyCode::Enter);
    tokio::time::timeout(films::PATIENCE, async {
        while !ui.grid().deletes.deleted(2) {
            ui.app.step(&mut ui.terminal).await.expect("failed to draw");
        }
    })
    .await
    .expect("the delete was never answered");
    ui.press(KeyCode::Char('y'));
    assert_eq!(kept.copied(), None);
    assert!(ui.drawn().contains("every row selected was deleted"));
    ui.edit(1, OVERVIEW, "typed");
    ui.go(1, OVERVIEW);
    ui.press(KeyCode::Char('C'));
    ui.press(KeyCode::Char('y'));
    assert_eq!(kept.copied().as_deref(), Some("overview 1\noverview 3"));
    assert!(ui.drawn().contains("without the edits staged"));
}

/// Rows that cannot be written whole are refused as `INSERT`s by what they lack, and are still copied as values
#[tokio::test]
async fn rows_that_are_not_whole_are_no_inserts() {
    let (mut ui, kept) = over(&three(), ClipboardLimit::default(), Preset::Vim).await;
    let mut part = Grid::of_rows::<EditDbClient, _>("Film", &["id", "title"]);
    part.push(vec![vec!["1".to_owned(), "\"Heat\"".to_owned()]]);
    let mut total = Grid::of_aggregate(&["COUNT(*)".to_owned()]);
    total.set_total(vec!["3".to_owned()]);
    for (grid, why, value) in [(part, "does not show 'overview'", "1"), (total, "no table's rows", "3")] {
        ui.app.tabs.tabs[0].grid = Some(grid);
        ui.app.perform(Action::CopyInserts);
        assert_eq!(kept.copied(), None);
        let shown = ui.drawn();
        assert!(shown.contains(why), "{shown}");
        ui.press(KeyCode::Char('m'));
        assert!(!ui.app.menu().expect("the menu is open").actions().any(|action| action == Action::CopyInserts));
        ui.press(KeyCode::Esc);
        ui.app.perform(Action::CopyTsv);
        assert_eq!(kept.copied().as_deref(), Some(value));
    }
}

/// Each format is copied from the menu and from the palette, with a key or without, in both presets
#[tokio::test]
async fn the_menu_and_the_palette_copy_each_format() {
    for preset in [Preset::Vim, Preset::Plain] {
        let (mut ui, kept) = over(&three(), ClipboardLimit::default(), preset).await;
        for (action, begins) in [
            (Action::CopyTsv, "Ronin"),
            (Action::CopyCsv, "title\nRonin\n"),
            (Action::CopyJson, "[\n{\"title\":\"Ronin\"}\n]\n"),
            (Action::CopyInserts, "INSERT INTO Film (id, title, "),
        ] {
            ui.go(1, TITLE);
            ui.app.perform(Action::OpenMenu);
            let down = ui.app.menu().expect("the menu is open").actions().position(|item| item == action);
            (0..down.expect("it is offered")).for_each(|_| ui.press(KeyCode::Down));
            ui.press(KeyCode::Enter);
            assert!(kept.copied().expect("the menu copies").starts_with(begins), "{preset:?} {action:?}");
            ui.app.perform(Action::OpenPalette);
            action.description().chars().for_each(|c| ui.press(KeyCode::Char(c)));
            ui.press(KeyCode::Enter);
            assert!(kept.copied().expect("the palette copies").starts_with(begins), "{preset:?} {action:?}");
        }
    }
    // the plain preset's own key
    let (mut ui, kept) = over(&three(), ClipboardLimit::default(), Preset::Plain).await;
    ui.go(3, TITLE);
    ui.press(KeyCode::Char(' '));
    ui.press(KeyCode::Char('y'));
    assert_eq!(kept.copied().as_deref(), Some("Alien"));
}
