//! Tests for rows inserted from a form and deleted from the grid: what a form asks for, what a copy is held to, what
//! is previewed and sent, and what each answer leaves behind
//!
//! These run a whole `App` over the stub node of [`films`]. `examples/tmdb_dataset/tests/shoalctl_edits.rs` inserts and
//! deletes against a real one.

mod films;

use crossterm::event::KeyCode;
use deepsize2::DeepSizeOf;
use films::{EditDbClient, Film, ID, QUIET, RUNTIME, SCORE, Session, TAGLINE, TITLE, film, token};
use ratatui::style::Modifier;
use rkyv::{Archive, Deserialize, Serialize};
use shoal::ShoalUnsortedTable;
use shoal::shared::protocol::read::ReadLevel;
use shoal::traits::{PartitionKeySupport, QuerySupport};
use shoalctl::app::App;
use shoalctl::components::{DeleteState, Tab, TabState};
use shoalctl::guard::Access;
use shoalctl::keymap::{Keymap, KeysConfig, Preset};
use shoalctl::settings::Settings;

impl Session {
    /// The first tab
    fn tab(&self) -> &Tab<EditDbClient> {
        &self.app.tabs.tabs[0]
    }

    /// The field typed in, on a tab with a form open
    fn field(&self) -> &str {
        self.tab().form.as_ref().expect("a row is being filled in").field()
    }

    /// Type characters where the keys are
    ///
    /// # Arguments
    ///
    /// * `text` - The characters
    fn keys(&mut self, text: &str) {
        text.chars().for_each(|c| self.press(KeyCode::Char(c)));
    }

    /// Fill in fields one under another from the one typed in, leaving an empty one alone
    ///
    /// # Arguments
    ///
    /// * `values` - What to type in each
    fn fill(&mut self, values: &[&str]) {
        for (at, value) in values.iter().enumerate() {
            if at > 0 {
                self.press(KeyCode::Tab);
            }
            self.keys(value);
        }
    }

    /// The statements previewed over the rows
    fn previewed(&self) -> Vec<String> {
        self.tab().rows_preview.iter().flatten().map(ToString::to_string).collect()
    }

    /// Run the UI until nothing it sent is waited for, and hand back what it then shows
    async fn answered(&mut self) -> String {
        tokio::time::timeout(films::PATIENCE, async {
            while self.tab().elapsed().is_some() {
                self.app.step(&mut self.terminal).await.expect("failed to draw");
            }
        })
        .await
        .expect("the node never answered");
        self.drawn()
    }

    /// How many inserts and deletes the node was sent
    fn written(&self) -> (usize, usize) {
        let asked = self.node.asked.lock().unwrap();
        (asked.inserts.len(), asked.deletes.len())
    }

    /// Whether the first cell of a row is drawn struck through
    ///
    /// # Arguments
    ///
    /// * `text` - Text only that row has
    fn struck(&mut self, text: &str) -> bool {
        let line = self.drawn().lines().position(|line| line.contains(text)).expect("the row is drawn");
        let buffer = self.terminal.backend().buffer();
        // past the border, the row's number and the divider
        buffer[(7, u16::try_from(line).unwrap())].modifier.contains(Modifier::CROSSED_OUT)
    }
}

/// A form previews nothing until every field that is not optional has a value its type holds, going to the first that
/// has none, and an optional one left alone goes unnamed
#[tokio::test(flavor = "multi_thread")]
async fn the_form_needs_every_field_that_is_not_optional() {
    let mut ui = Session::over(&[film(1, "Heat")], vec![], true).await;
    ui.press(KeyCode::Char('o'));
    let shown = ui.drawn();
    assert!(shown.contains("Insert into Film") && shown.contains("needs a value"), "{shown}");
    // each in turn is gone to and named with its type, whatever was filled in before it
    for (field, takes, value) in [
        ("id", "u64", "9"),
        ("title", "String", "Alien"),
        ("overview", "String", "In space"),
        ("score", "u32", "8"),
        ("runtime", "u16", "117"),
    ] {
        ui.press(KeyCode::Enter);
        let shown = ui.drawn();
        assert!(ui.previewed().is_empty() && ui.field() == field, "{shown}");
        assert!(shown.contains(&format!("{field} needs a value: it takes {takes}")), "{shown}");
        ui.keys(value);
    }
    // a value its type cannot hold is said as it is typed, and is gone to as a missing one is
    ui.keys("0000");
    assert!(ui.drawn().contains("runtime takes u16, which '1170000' is not"));
    ui.press(KeyCode::Up);
    ui.press(KeyCode::Enter);
    assert!(ui.previewed().is_empty() && ui.field() == "runtime");
    (0..4).for_each(|_| ui.press(KeyCode::Backspace));
    // whole, it is previewed, and nothing is sent until the second enter
    ui.press(KeyCode::Enter);
    let insert = "INSERT INTO Film (id, title, overview, score, runtime) VALUES (9, 'Alien', 'In space', 8, 117) IF NOT EXISTS";
    assert_eq!(ui.previewed(), [insert]);
    let shown = ui.drawn();
    assert!(shown.contains("refused if a row of Film already has this key"), "{shown}");
    tokio::time::sleep(QUIET).await;
    assert_eq!(ui.written(), (0, 0));
    ui.press(KeyCode::Enter);
    let shown = ui.answered().await;
    assert!(shown.contains("inserted one row into Film"), "{shown}");
    let row = Film { id: 9, title: "Alien".into(), overview: "In space".into(), score: 8, tagline: None, runtime: 117 };
    assert_eq!(ui.node.asked.lock().unwrap().inserts, [(true, row)]);
}

/// A copy begins as its row and is held to no row having its key, so it is refused until its key is changed, the form
/// kept as it was filled in
#[tokio::test(flavor = "multi_thread")]
async fn a_copied_row_is_if_not_exists() {
    let films = [film(1, "Heat"), film(2, "Ronin")];
    let mut ui = Session::over(&films, films.to_vec(), true).await;
    ui.go(2, SCORE);
    ui.press(KeyCode::Char('O'));
    let shown = ui.drawn();
    assert!(shown.contains("Insert into Film, a copy of row 2") && ui.field() == "id", "{shown}");
    ui.press(KeyCode::Enter);
    let insert = |id: u64| {
        format!(
            "INSERT INTO Film (id, title, overview, score, tagline, runtime) VALUES ({id}, 'Ronin', 'overview 2', 7, \
             'It''s \"on\"', 100) IF NOT EXISTS"
        )
    };
    assert_eq!(ui.previewed(), [insert(films[1].id)]);
    ui.press(KeyCode::Enter);
    let shown = ui.answered().await;
    assert!(shown.contains("the insert was refused, RowExists") && ui.tab().form.is_some(), "{shown}");
    // with another key it goes in, and is shown as it was read back in place of the rows
    (0..30).for_each(|_| ui.press(KeyCode::Backspace));
    ui.keys("9");
    ui.press(KeyCode::Enter);
    assert_eq!(ui.previewed(), [insert(9)]);
    ui.press(KeyCode::Enter);
    let shown = ui.answered().await;
    assert!(ui.tab().form.is_none() && shown.contains("inserted one row into Film"), "{shown}");
    assert_eq!((ui.grid().last(), ui.grid().shown(1, "id")), (1, Some("9")));
    let asked = ui.node.asked.lock().unwrap();
    assert!(asked.inserts.iter().all(|(held, _)| *held));
    // the one read is of the row that went in, at one, held to its insert
    assert_eq!(asked.reads.len(), 1);
    assert_eq!((asked.reads[0].level, &asked.reads[0].tokens[..]), (Some(ReadLevel::One), &[token()][..]));
}

/// A selection of rows is one preview of a delete a row, each by its whole key, and nothing is sent before it is entered
#[tokio::test(flavor = "multi_thread")]
async fn a_selection_of_rows_is_a_delete_a_row() {
    let films = [film(1, "Heat"), film(2, "Ronin"), film(3, "Alien")];
    let mut ui = Session::over(&films, films.to_vec(), true).await;
    ui.go(1, SCORE);
    ui.keys("xxd");
    // each is held to every field shown that is not of its key
    let delete = |film: &Film| {
        format!(
            "DELETE FROM Film WHERE id = {} IF title = '{}' AND overview = '{}' AND score = 7 AND tagline = 'It''s \"on\"' \
             AND runtime = 100",
            film.id, film.title, film.overview
        )
    };
    let deletes = [delete(&films[0]), delete(&films[1])];
    assert_eq!(ui.previewed(), deletes);
    let shown = ui.drawn();
    assert!(shown.contains("2 rows are deleted, each on its own"), "{shown}");
    assert!(shown.contains("refused if any field of its row has changed since it was shown"), "{shown}");
    // forgotten, it is nothing
    ui.press(KeyCode::Esc);
    assert!(ui.previewed().is_empty() && ui.drawn().contains("Heat"));
    ui.press(KeyCode::Char('d'));
    tokio::time::sleep(QUIET).await;
    assert_eq!(ui.written(), (0, 0));
    ui.press(KeyCode::Enter);
    let shown = ui.answered().await;
    assert!(shown.contains("deleted 2 rows"), "{shown}");
    let mut deleted = ui.node.asked.lock().unwrap().deletes.clone();
    deleted.sort_unstable();
    let mut keys = [(true, films[0].get_partition_key()), (true, films[1].get_partition_key())];
    keys.sort_unstable();
    assert_eq!(deleted, keys);
}

/// A field whose value cannot be read back, or that the answer does not show, is left out of a delete's `IF`, and its
/// preview names it
#[tokio::test]
async fn a_delete_names_the_fields_it_is_not_held_to() {
    let mut ui = Session::over(&[film(1, "Heat")], vec![], true).await;
    let headers = ["id", "title", "overview", "score", "tagline"];
    let row = ["1", r#""Heat""#, r#""o""#, "Score { of: 7 }", "None"].map(str::to_owned).to_vec();
    ui.app.tabs.tabs[0].show_rows("Film", &headers, vec![row]);
    ui.press(KeyCode::Char('d'));
    assert_eq!(ui.previewed(), ["DELETE FROM Film WHERE id = 1 IF title = 'Heat' AND overview = 'o' AND tagline = null"]);
    let shown = ui.drawn();
    assert!(shown.contains("a change to score and runtime since is lost, as it is not shown or could not be read"), "{shown}");
}

/// A deleted row stays where it was, struck through and locked, and can be copied to put it back
#[tokio::test(flavor = "multi_thread")]
async fn a_deleted_row_is_struck_and_can_be_copied() {
    let films = [film(1, "Heat"), film(2, "Ronin")];
    let mut ui = Session::over(&films, films.to_vec(), true).await;
    ui.edit(1, SCORE, "8");
    ui.edit(2, SCORE, "9");
    ui.go(1, SCORE);
    ui.press(KeyCode::Char('d'));
    ui.press(KeyCode::Enter);
    ui.answered().await;
    assert!(ui.struck("Heat") && !ui.struck("Ronin"));
    // its edit went with it, and the other row's did not
    assert_eq!((ui.grid().last(), ui.updates().len()), (2, 1));
    // it is neither edited nor deleted again
    ui.press(KeyCode::Char('i'));
    assert!(ui.drawn().contains("row 1 was deleted, so it cannot be edited") && !ui.tab().editing());
    ui.press(KeyCode::Char('d'));
    assert!(ui.drawn().contains("every row selected was deleted already") && ui.previewed().is_empty());
    // of a selection with it, only the row that is left
    ui.keys("%d");
    assert_eq!(ui.previewed().len(), 1);
    ui.press(KeyCode::Esc);
    ui.press(KeyCode::Char('u'));
    // copied with nothing changed, it is put back
    ui.go(1, ID);
    ui.press(KeyCode::Char('O'));
    ui.press(KeyCode::Enter);
    ui.press(KeyCode::Enter);
    let shown = ui.answered().await;
    assert!(shown.contains("inserted one row into Film") && !ui.struck("Heat"), "{shown}");
    assert!(ui.node.rows.lock().unwrap().contains(&films[0]));
}

/// A row that was not deleted says why, beside one that was, and a selection that names no rows is refused
#[tokio::test(flavor = "multi_thread")]
async fn a_row_not_deleted_says_why() {
    let films = [film(1, "Stale"), film(2, "Ronin")];
    let mut ui = Session::over(&films, films.to_vec(), true).await;
    // whole columns are over every row there is
    ui.keys("Cd");
    assert!(ui.drawn().contains("whole columns are selected") && ui.previewed().is_empty());
    ui.press(KeyCode::Esc);
    ui.keys("%d");
    ui.press(KeyCode::Enter);
    let shown = ui.answered().await;
    assert!(shown.contains("deleted 1 of 2 rows; row 1:") && shown.contains("RowMismatch"), "{shown}");
    assert!(matches!(ui.grid().deletes.at(1), Some(DeleteState::Refused(_))) && !ui.struck("Stale"));
    // said again on any of its cells, and on none of another row's
    ui.go(1, RUNTIME);
    assert!(ui.drawn().contains("RowMismatch"));
    ui.go(2, ID);
    assert!(!ui.drawn().contains("RowMismatch"));
    // rows without their whole key, and rows of no table, are named by nothing
    for (table, header, says) in [
        ("Film", "score", "does not show the whole key"),
        ("COUNT(*)", "score", "these are no table's rows"),
    ] {
        ui.app.tabs.tabs[0].show_rows(table, &[header], vec![vec!["7".to_owned()]]);
        ui.press(KeyCode::Char('d'));
        let shown = ui.drawn();
        assert!(shown.contains(says) && ui.previewed().is_empty(), "{shown}");
    }
}

/// A copy of a row whose answer lacks a field, or shows one that cannot be read, asks for it even where it may be null
#[tokio::test]
async fn a_copy_never_drops_a_value_unsaid() {
    let mut ui = Session::over(&[film(1, "Heat")], vec![], true).await;
    let headers = ["id", "title", "overview", "score"];
    let values = ["1", "Title { text: 1 }", "\"o\"", "7"].map(str::to_owned).to_vec();
    ui.app.tabs.tabs[0].show_rows("Film", &headers, vec![values]);
    ui.press(KeyCode::Char('O'));
    for (field, says, value) in [
        ("title", "title holds a value that cannot be written as SHQL in the row it was copied from", "Heat"),
        ("tagline", "tagline is not in the answer the row was copied from", ""),
        ("runtime", "runtime is not in the answer the row was copied from", "100"),
    ] {
        ui.press(KeyCode::Enter);
        let shown = ui.drawn();
        assert!(ui.field() == field && shown.contains(says), "{shown}");
        ui.keys(value);
        // a field that may be null is given none by a key of its own
        if value.is_empty() {
            ui.control('n');
            assert!(ui.drawn().contains("NULL"));
        }
    }
    ui.press(KeyCode::Enter);
    let insert = "INSERT INTO Film (id, title, overview, score, tagline, runtime) VALUES (1, 'Heat', 'o', 7, null, 100) IF NOT EXISTS";
    assert_eq!(ui.previewed(), [insert]);
}

/// Text that is empty is told from no value, null is refused where a field cannot be, and what is typed after a null
/// is a value of its own
#[tokio::test]
async fn an_empty_text_is_a_value() {
    let mut ui = Session::over(&[film(1, "Heat")], vec![], true).await;
    ui.press(KeyCode::Char('o'));
    ui.fill(&["9", "", "o", "7", "", "100"]);
    ui.press(KeyCode::Enter);
    assert!(ui.field() == "title" && ui.drawn().contains("title needs a value: it takes String"));
    // null is not something a title may be
    ui.control('n');
    assert!(ui.drawn().contains("title takes String, and never null"));
    ui.press(KeyCode::Backspace);
    // on to the tagline: null, then typed over
    (0..TAGLINE - TITLE).for_each(|_| ui.press(KeyCode::Down));
    ui.control('n');
    ui.keys("t");
    assert!(ui.drawn().contains("''"));
    ui.press(KeyCode::Enter);
    let insert = "INSERT INTO Film (id, title, overview, score, tagline, runtime) VALUES (9, '', 'o', 7, 't', 100) IF NOT EXISTS";
    assert_eq!(ui.previewed(), [insert]);
}

/// A key lets the insert replace a row, which its preview says, and is one more thing the preview is of
#[tokio::test(flavor = "multi_thread")]
async fn a_key_lets_an_insert_replace_a_row() {
    let films = [film(1, "Heat")];
    let mut ui = Session::over(&films, films.to_vec(), true).await;
    // the row copied is of a scan held to a limit
    let limited = EditDbClient::parse_scan("SCAN Film LIMIT 7").expect("the statement binds");
    let tab = &mut ui.app.tabs.tabs[0];
    let page = tab.grid.take().expect("the films are shown").rows.into();
    tab.open_scan(&limited);
    tab.show_scan_page(Ok(page), true);
    assert_eq!(tab.grid.as_ref().and_then(|grid| grid.limit), Some(7));
    ui.press(KeyCode::Char('O'));
    ui.control('r');
    assert!(ui.drawn().contains("a row that already has this key is replaced"));
    ui.press(KeyCode::Enter);
    let shown = ui.drawn();
    assert!(!ui.previewed()[0].contains("IF NOT EXISTS") && shown.contains("with the same key is replaced"), "{shown}");
    ui.press(KeyCode::Enter);
    let shown = ui.answered().await;
    assert!(shown.contains("inserted one row into Film"), "{shown}");
    assert_eq!(ui.node.asked.lock().unwrap().inserts, [(false, films[0].clone())]);
    // the row read back answers no statement, so the scan's limit is not its
    assert_eq!(ui.tab().grid.as_ref().and_then(|grid| grid.limit), None);
    // the next form begins held again
    ui.press(KeyCode::Char('o'));
    assert!(ui.drawn().contains("IF NOT EXISTS: refused"));
}

/// Closing a form asks twice where anything was typed in it, and a cancel closes it as `Esc` does
#[tokio::test]
async fn a_form_typed_in_is_dropped_on_the_second_press() {
    let mut ui = Session::over(&[film(1, "Heat")], vec![], true).await;
    // with nothing typed there is nothing to ask of
    ui.press(KeyCode::Char('O'));
    ui.press(KeyCode::Esc);
    assert!(ui.tab().form.is_none());
    ui.press(KeyCode::Char('o'));
    ui.keys("9");
    ui.press(KeyCode::Esc);
    assert!(ui.drawn().contains("is dropped if this is pressed again"));
    // anything between the two is a change of mind
    ui.press(KeyCode::Tab);
    ui.press(KeyCode::Esc);
    assert!(ui.tab().form.is_some());
    ui.control('c');
    assert!(ui.tab().form.is_none() && ui.drawn().contains("Heat"));
}

/// Cancelling an insert or deletes that are being sent only stops the wait, and says they may still land
#[tokio::test(flavor = "multi_thread")]
async fn a_cancel_while_sending_keeps_the_form_and_the_rows() {
    let films = [film(1, "Heat")];
    let mut ui = Session::over(&films, vec![], false).await;
    ui.press(KeyCode::Char('O'));
    ui.press(KeyCode::Enter);
    ui.press(KeyCode::Enter);
    assert!(ui.drawn().contains("inserting into Film..."));
    // nothing of it is changed, sent again or closed meanwhile
    for key in [KeyCode::Char('z'), KeyCode::Enter, KeyCode::Esc] {
        ui.press(key);
        assert!(ui.drawn().contains("the insert is being sent") && ui.previewed().is_empty());
    }
    tokio::time::sleep(QUIET).await;
    ui.control('c');
    let shown = ui.drawn();
    assert!(shown.contains("the insert may still be applied") && ui.tab().form.is_some(), "{shown}");
    assert_eq!((ui.written(), ui.tab().elapsed()), ((1, 0), None));
    ui.press(KeyCode::Esc);
    // and so for deletes, under which no row is filled in and no query is run
    ui.press(KeyCode::Char('d'));
    ui.press(KeyCode::Enter);
    ui.press(KeyCode::Char('o'));
    assert!(ui.drawn().contains("the deletes are being sent") && ui.tab().form.is_none());
    ui.app.tabs.tabs[0].query = "SELECT * FROM Film WHERE id = 1".to_owned();
    ui.app.query_focused = true;
    ui.press(KeyCode::Enter);
    assert!(ui.tab().waiting().is_none() && ui.tab().error.is_some());
    ui.app.query_focused = false;
    tokio::time::sleep(QUIET).await;
    ui.control('c');
    assert!(ui.drawn().contains("the deletes may still be applied"));
    assert!(matches!(ui.grid().deletes.at(1), Some(DeleteState::Refused(_))));
    assert_eq!(ui.written(), (1, 1));
}

/// A row is not filled in over staged edits, which it would take the place of, nor is a query run under one
#[tokio::test]
async fn a_form_and_what_it_would_lose_are_kept_apart() {
    let mut ui = Session::over(&[film(1, "Heat")], vec![], true).await;
    ui.edit(1, SCORE, "8");
    for key in ['o', 'O'] {
        ui.press(KeyCode::Char(key));
        assert!(ui.drawn().contains("there are edits staged on these rows") && ui.tab().form.is_none());
    }
    // nor is one opened under a preview, by a key the preview does not take
    ui.keys("wo");
    assert!(ui.tab().form.is_none() && ui.tab().rows_preview.is_some());
    ui.press(KeyCode::Esc);
    ui.keys("uo");
    assert!(ui.tab().form.is_some());
    // text typed in the query box goes there, and runs nothing
    ui.app.query_focused = true;
    ui.keys("SELECT * FROM Film WHERE id = 1");
    ui.app.tabs.tabs[0].completion.close();
    ui.press(KeyCode::Enter);
    assert_eq!(ui.tab().query, "SELECT * FROM Film WHERE id = 1");
    assert!(ui.tab().waiting().is_none() && ui.drawn().contains("a row is being filled in below"));
}

/// A session that may not write fills in no row and previews no delete
#[tokio::test]
async fn a_read_only_session_inserts_and_deletes_nothing() {
    let mut ui = Session::over(&[film(1, "Heat")], vec![], true).await;
    ui.reopen(App::with_settings(ui.shoal.clone(), Settings::default().read_only()));
    for key in ['o', 'O', 'd'] {
        ui.press(KeyCode::Char(key));
        let shown = ui.drawn();
        assert!(shown.contains("`--read-only` was given"), "{key}: {shown}");
        assert!(ui.tab().form.is_none() && ui.tab().rows_preview.is_none());
    }
}

/// The plain preset's keys do the same
#[tokio::test]
async fn the_plain_presets_keys_insert_and_delete() {
    let mut ui = Session::over(&[film(1, "Heat")], vec![], true).await;
    let plain = Keymap::new(&KeysConfig { preset: Some(Preset::Plain), ..KeysConfig::default() }).expect("a preset");
    ui.reopen(App::with_keymap(ui.shoal.clone(), plain));
    for (key, title) in [('n', "Insert into Film─"), ('d', "a copy of row 1")] {
        ui.control(key);
        let shown = ui.drawn();
        assert!(shown.contains(title), "{shown}");
        ui.press(KeyCode::Esc);
    }
    ui.press(KeyCode::Delete);
    assert_eq!(ui.previewed().len(), 1);
}

/// A row of one of the two tables of [`PairDb`]
#[derive(Debug, Archive, Serialize, Deserialize, Clone, ShoalUnsortedTable, PartialEq, DeepSizeOf)]
#[rkyv(derive(Debug))]
#[shoal_table(db = "PairDb")]
pub struct Left {
    /// The partition key
    #[shoal(partition)]
    pub id: u64,
}

/// A row of the other
#[derive(Debug, Archive, Serialize, Deserialize, Clone, ShoalUnsortedTable, PartialEq, DeepSizeOf)]
#[rkyv(derive(Debug))]
#[shoal_table(db = "PairDb")]
pub struct Right {
    /// The partition key
    #[shoal(partition)]
    pub id: u64,
}

/// A schema of two tables, neither of which a form can take for granted
#[shoal::db(client)]
pub struct PairDb {
    /// One table
    pub left: PersistentUnsortedTable<Left, FileSystem>,
    /// And another
    pub right: PersistentUnsortedTable<Right, FileSystem>,
}

/// With no rows a form is of the table the query names, or of the only one there is
#[tokio::test]
async fn a_form_is_of_the_table_shown_or_named() {
    let access = Access::default();
    let mut state = TabState::<PairDbClient>::default();
    let tab = &mut state.tabs[0];
    // nothing says which of two
    tab.insert_row(&access);
    let error = tab.error.take().expect("it is said under the query");
    assert!(tab.form.is_none() && error.message.contains("no table to insert into"), "{error:?}");
    // a query that found nothing names one, as it is spelled and not in part
    for (query, table) in [("SELECT * FROM Right WHERE id = 1", Some("Right")), ("SELECT * FROM Righter", None)] {
        tab.query = query.to_owned();
        tab.insert_row(&access);
        assert_eq!(tab.form.take().as_ref().map(|form| form.table()), table);
    }
    // and the rows shown say it before the query does
    tab.show_rows("Left", &["id"], vec![]);
    tab.query = "SELECT * FROM Right WHERE id = 1".to_owned();
    tab.insert_row(&access);
    assert_eq!(tab.form.as_ref().map(|form| form.table()), Some("Left"));
    // the only table of a schema needs no naming
    let mut state = TabState::<EditDbClient>::default();
    state.tabs[0].insert_row(&access);
    assert_eq!(state.tabs[0].form.as_ref().map(|form| form.table()), Some("Film"));
}
