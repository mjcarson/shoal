//! Tests for a value edited in its cell: what may be edited, what is refused as it is typed, what the edits send,
//! and what each row's answer leaves behind
//!
//! These run a whole [`App`] over a listener that answers an update and a get as a node would, and keeps what each
//! asked, so what an edit reaches a node as is read off the wire. `examples/tmdb_dataset/tests/shoalctl_edits.rs`
//! runs the same edits against a real one.

mod films;

use crossterm::event::KeyCode;
use films::{Film, ID, OVERVIEW, QUIET, RUNTIME, SCORE, Session, TAGLINE, TITLE, film, token};
use shoal::shared::protocol::read::ReadLevel;
use shoalctl::app::{App, Mode};
use shoalctl::keymap::{Keymap, KeysConfig, Preset};
use shoalctl::settings::Settings;

/// A key, a filter and a field with no role are locked, each saying what it is, and the cell is never opened
#[tokio::test]
async fn a_key_cell_is_locked_and_says_its_role() {
    let films = [film(1, "Heat")];
    let mut ui = Session::over(&films, vec![], true).await;
    for (column, says) in [
        (ID, "'id' is locked: it is a partition field of Film"),
        (TITLE, "'title' is locked: role filter in Film"),
        (RUNTIME, "'runtime' is locked: a field with no role in Film"),
    ] {
        ui.go(1, column);
        ui.press(KeyCode::Char('i'));
        let shown = ui.drawn();
        assert!(shown.contains(says), "{shown}");
        assert!(!ui.app.tabs.tabs[0].editing());
    }
    assert!(ui.updates().is_empty());
    // an update field opens, and moving on takes the refusal away
    ui.go(1, SCORE);
    ui.press(KeyCode::Enter);
    let shown = ui.drawn();
    assert!(ui.app.tabs.tabs[0].editing() && shown.contains("editing score, which takes u32"), "{shown}");
    assert!(shown.contains("INSERT"), "{shown}");
    assert_eq!(ui.app.mode, Mode::Normal);
}

/// Rows without their whole key, and rows of no table, cannot be edited and say why
#[tokio::test]
async fn a_row_that_cannot_be_named_is_not_edited() {
    let mut ui = Session::over(&[film(1, "Heat")], vec![], true).await;
    // a projection that left the key out, then a total
    for (table, header, says) in [
        ("Film", "score", "does not show the whole key"),
        ("COUNT(*)", "score", "these are no table's rows"),
    ] {
        ui.app.tabs.tabs[0].show_rows(table, &[header], vec![vec!["7".to_owned()]]);
        ui.press(KeyCode::Char('i'));
        let shown = ui.drawn();
        assert!(shown.contains(says) && !ui.app.tabs.tabs[0].editing(), "{shown}");
    }
    // a filter whose text cannot be read back is never guessed at, since it would hold the row to another value
    ui.app.tabs.tabs[0].show_rows("Film", &["id", "title", "score"], vec![vec![
        "1".to_owned(),
        "Title { text: 1 }".to_owned(),
        "7".to_owned(),
    ]]);
    ui.go(1, 2);
    ui.press(KeyCode::Char('i'));
    let shown = ui.drawn();
    assert!(shown.contains("'title' holds a value that cannot be written as SHQL"), "{shown}");
}

/// A field shown holding what cannot be read back is edited all the same, and the preview says its change is held to
/// nothing (F190)
#[tokio::test]
async fn a_value_that_cannot_be_read_is_named_as_written_over() {
    let mut ui = Session::over(&[film(1, "Heat")], vec![], true).await;
    let row = ["1", r#""Heat""#, "Score { of: 7 }"].map(str::to_owned).to_vec();
    ui.app.tabs.tabs[0].show_rows("Film", &["id", "title", "score"], vec![row]);
    ui.type_in(1, 2, "8");
    ui.press(KeyCode::Enter);
    assert_eq!(ui.updates(), ["UPDATE Film SET score = 8 WHERE id = 1 IF title = 'Heat'"]);
    ui.press(KeyCode::Char('w'));
    let shown = ui.drawn();
    assert!(shown.contains("what score was shown holding could not be read"), "{shown}");
}

/// Text that is no value of its field says the type it takes as it is typed, and is not staged
#[tokio::test]
async fn a_value_of_the_wrong_type_is_refused_as_it_is_typed() {
    let mut ui = Session::over(&[film(1, "Heat")], vec![], true).await;
    ui.type_in(1, SCORE, "8");
    assert!(ui.drawn().contains("editing score, which takes u32"));
    // the next key makes it no number, and says so before anything is entered
    ui.press(KeyCode::Char('x'));
    let shown = ui.drawn();
    assert!(shown.contains("score takes u32, which '8x' is not"), "{shown}");
    ui.press(KeyCode::Enter);
    assert!(ui.app.tabs.tabs[0].editing() && ui.updates().is_empty());
    // a number its type cannot hold, and no value, are refused by it too
    ui.type_in_place("-1");
    assert!(ui.drawn().contains("score takes u32, which '-1' is not"));
    ui.control('n');
    let shown = ui.drawn();
    assert!(shown.contains("score takes u32, and never null"), "{shown}");
    // and put right it is staged
    ui.type_in_place("8");
    ui.press(KeyCode::Enter);
    assert!(!ui.app.tabs.tabs[0].editing());
    assert_eq!(ui.updates().len(), 1);
}

/// What is typed for a string is that string, and no value is chosen by a key of its own
#[tokio::test]
async fn typed_text_is_the_value() {
    let mut ui = Session::over(&[film(1, "Heat")], vec![], true).await;
    let key = film(1, "").id;
    for (typed, literal) in [("550", "'550'"), ("null", "'null'"), ("it's 'on'", "'it''s ''on'''"), ("", "''")] {
        ui.edit(1, TAGLINE, typed);
        let update = format!("UPDATE Film SET tagline = {literal} WHERE id = {key} IF title = 'Heat' AND tagline = 'It''s \"on\"'");
        assert_eq!(ui.updates(), [update]);
    }
    // no value, which the field may hold
    ui.go(1, TAGLINE);
    ui.press(KeyCode::Char('i'));
    ui.control('n');
    assert_eq!(ui.updates(), [format!("UPDATE Film SET tagline = null WHERE id = {key} IF title = 'Heat' AND tagline = 'It''s \"on\"'")]);
    assert!(ui.drawn().contains("NULL"));
    // what it showed to begin with is no edit at all, quotes and all
    ui.edit(1, TAGLINE, "It's \"on\"");
    assert!(ui.updates().is_empty() && ui.grid().edits.is_empty());
    // nor is a cell opened and left, or one whose text is dropped
    ui.go(1, TAGLINE);
    ui.press(KeyCode::Char('i'));
    ui.press(KeyCode::Enter);
    ui.type_in(1, TAGLINE, "dropped");
    ui.press(KeyCode::Esc);
    assert!(ui.grid().edits.is_empty() && !ui.app.tabs.tabs[0].editing());
}

/// Three edits of two rows are two updates in one preview, an undone one is in neither, and what is sent is what
/// was previewed
#[tokio::test(flavor = "multi_thread")]
async fn three_edits_of_two_rows_are_two_updates() {
    let films = [film(1, "Heat"), film(2, "Ronin")];
    let mut ui = Session::over(&films, films.to_vec(), true).await;
    ui.edit(2, OVERVIEW, "a car chase");
    ui.edit(1, SCORE, "8");
    ui.edit(2, SCORE, "9");
    // the last is undone, then made again
    let shown = ui.drawn();
    assert!(shown.contains("a car chase") && shown.contains("3 edits staged"), "{shown}");
    ui.press(KeyCode::Char('u'));
    assert!(ui.drawn().contains("2 edits staged"));
    ui.press(KeyCode::Char('w'));
    let shown = ui.drawn();
    assert!(shown.contains("SET overview = 'a car chase' WHERE") && !shown.contains("score = 9"), "{shown}");
    ui.press(KeyCode::Esc);
    ui.edit(2, SCORE, "9");
    let (heat, ronin) = (films[0].id, films[1].id);
    let updates = [
        format!("UPDATE Film SET overview = 'a car chase', score = 9 WHERE id = {ronin} IF title = 'Ronin' AND overview = 'overview 2' AND score = 7"),
        format!("UPDATE Film SET score = 8 WHERE id = {heat} IF title = 'Heat' AND score = 7"),
    ];
    assert_eq!(ui.updates(), updates);
    // one preview holds both, and sends nothing
    ui.press(KeyCode::Char('w'));
    let shown = ui.drawn();
    assert!(shown.contains("2 rows are updated, each on its own"), "{shown}");
    assert!(shown.contains("any other field is left as it is") && !shown.contains("written over"), "{shown}");
    assert!(updates.iter().all(|update| shown.contains(update)), "{shown}");
    tokio::time::sleep(QUIET).await;
    assert_eq!(ui.sent(), 0);
    // a stray key neither sends it nor reaches the query box
    ui.press(KeyCode::Char('z'));
    assert!(ui.app.tabs.tabs[0].query.is_empty() && ui.app.tabs.tabs[0].rows_preview.is_some());
    ui.press(KeyCode::Enter);
    let shown = ui.settled().await;
    assert_eq!(ui.sent(), 2);
    assert!(shown.contains("updated 2 rows"), "{shown}");
    assert!(ui.grid().edits.is_empty());
}

/// A row is read back at `One` held to the token its update was answered with, and shown as it was read
#[tokio::test(flavor = "multi_thread")]
async fn a_row_is_read_back_at_one_with_its_updates_token() {
    // the node's row differs from what is set, so what is shown is told from what was typed
    let read = Film { overview: "as the node has it".to_owned(), score: 12, ..film(1, "Heat") };
    let mut ui = Session::over(&[film(1, "Heat"), film(2, "Ronin")], vec![read], true).await;
    ui.edit(1, SCORE, "8");
    ui.press(KeyCode::Char('w'));
    ui.press(KeyCode::Enter);
    let shown = ui.settled().await;
    assert!(shown.contains("as the node has it") && shown.contains("updated 1 row"), "{shown}");
    assert_eq!(ui.grid().shown(1, "score"), Some("12"));
    assert_eq!(ui.grid().shown(2, "score"), Some("7"));
    let asked = ui.node.asked.lock().unwrap();
    assert_eq!(asked.updates.len(), 1);
    assert_eq!(asked.reads.len(), 1);
    assert_eq!(asked.reads[0].level, Some(ReadLevel::One));
    assert_eq!(asked.reads[0].tokens, [token()]);
}

/// A refused row keeps its edits and says why, beside one that landed, and a row gone since is told from both
#[tokio::test(flavor = "multi_thread")]
async fn a_refused_row_is_kept_beside_one_that_landed() {
    let films = [film(1, "Stale"), film(2, "Ronin")];
    let mut ui = Session::over(&films, vec![films[1].clone()], true).await;
    ui.edit(1, SCORE, "8");
    ui.edit(2, SCORE, "9");
    ui.press(KeyCode::Char('w'));
    ui.press(KeyCode::Enter);
    let shown = ui.settled().await;
    assert!(shown.contains("updated 1 of 2 rows; row 1:") && shown.contains("RowMismatch"), "{shown}");
    assert_eq!(ui.updates().len(), 1);
    assert_eq!(ui.grid().edits.count(), (1, 1));
    // the reason is said again whenever the cursor is on the cell, and only counted anywhere else
    ui.go(1, SCORE);
    assert!(ui.drawn().contains("RowMismatch"));
    ui.go(2, SCORE);
    let shown = ui.drawn();
    assert!(shown.contains("1 edit staged, 1 not applied") && !shown.contains("RowMismatch"), "{shown}");
    // a row that landed and is not found after has no edit left to send
    let mut ui = Session::over(&[film(3, "Gone")], vec![], true).await;
    ui.edit(1, SCORE, "8");
    ui.press(KeyCode::Char('w'));
    ui.press(KeyCode::Enter);
    let shown = ui.settled().await;
    assert!(shown.contains("was gone when it was read back") && ui.grid().edits.is_empty(), "{shown}");
}

/// Cancelling edits that are being sent only stops the wait: they are kept, saying they may still land
#[tokio::test(flavor = "multi_thread")]
async fn a_cancel_while_sending_keeps_the_edits() {
    let mut ui = Session::over(&[film(1, "Heat")], vec![], false).await;
    ui.edit(1, SCORE, "8");
    ui.press(KeyCode::Char('w'));
    ui.press(KeyCode::Enter);
    assert!(ui.drawn().contains("sending 1 update..."));
    // nothing is edited, undone or sent again under it
    for key in ['i', 'u', 'w'] {
        ui.press(KeyCode::Char(key));
        assert!(ui.drawn().contains("the edits are being sent"), "{key}");
    }
    tokio::time::sleep(QUIET).await;
    ui.control('c');
    assert!(ui.grid().edits.sending().is_none());
    assert_eq!((ui.sent(), ui.updates().len()), (1, 1));
    ui.go(1, SCORE);
    assert!(ui.drawn().contains("may still be applied"));
}

/// A session that may not write opens no cell
#[tokio::test]
async fn a_read_only_session_opens_no_cell() {
    let mut ui = Session::over(&[film(1, "Heat")], vec![], true).await;
    ui.reopen(App::with_settings(ui.shoal.clone(), Settings::default().read_only()));
    ui.go(1, SCORE);
    ui.press(KeyCode::Char('i'));
    let shown = ui.drawn();
    assert!(shown.contains("`--read-only` was given") && !ui.app.tabs.tabs[0].editing(), "{shown}");
}

/// Nothing is run from the query box while edits are staged, since its answer would take their rows
#[tokio::test]
async fn a_query_is_refused_while_edits_are_staged() {
    let mut ui = Session::over(&[film(1, "Heat")], vec![], true).await;
    ui.edit(1, SCORE, "8");
    ui.press(KeyCode::Char(' '));
    ui.press(KeyCode::Char('q'));
    assert!(ui.app.query_focused);
    ui.app.tabs.tabs[0].query = "SELECT * FROM Film WHERE id = 1".to_owned();
    ui.app.tabs.tabs[0].completion.close();
    ui.press(KeyCode::Enter);
    let shown = ui.drawn();
    assert!(shown.contains("there are edits staged on the rows below"), "{shown}");
    assert!(ui.app.tabs.tabs[0].waiting().is_none() && ui.updates().len() == 1);
    // previewing the edits takes the refusal away, since the rows they are of were never replaced
    ui.app.query_focused = false;
    ui.press(KeyCode::Char('w'));
    assert_eq!(ui.app.tabs.tabs[0].error, None);
    ui.press(KeyCode::Esc);
    assert!(!ui.drawn().contains("stale"));
    // once it is undone the query runs
    ui.press(KeyCode::Char('u'));
    ui.app.query_focused = true;
    ui.press(KeyCode::Enter);
    assert!(ui.app.tabs.tabs[0].waiting().is_some(), "{}", ui.drawn());
}

/// The plain preset's keys do the same
#[tokio::test]
async fn the_plain_presets_keys_edit_a_cell() {
    let mut ui = Session::over(&[film(1, "Heat")], vec![], true).await;
    let plain = Keymap::new(&KeysConfig { preset: Some(Preset::Plain), ..KeysConfig::default() }).expect("a preset");
    ui.reopen(App::with_keymap(ui.shoal.clone(), plain));
    ui.go(1, SCORE);
    for open in [KeyCode::F(2), KeyCode::Enter] {
        ui.press(open);
        assert!(ui.app.tabs.tabs[0].editing());
        ui.type_in_place("8");
        ui.press(KeyCode::Enter);
        assert_eq!(ui.updates().len(), 1);
        ui.control('z');
        assert!(ui.updates().is_empty());
    }
    ui.press(KeyCode::Enter);
    ui.type_in_place("8");
    ui.press(KeyCode::Enter);
    ui.control('s');
    assert!(ui.app.tabs.tabs[0].rows_preview.is_some());
}
