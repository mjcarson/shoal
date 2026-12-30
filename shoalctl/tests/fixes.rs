//! Tests for the fix an error offers: what is drawn beside it, and the key that puts it in the query
//!
//! What is offered for which refusal is the binder's, and is tested in `shoal/tests/shql.rs`.

mod films;

use crossterm::event::KeyCode;
use films::{EditDbClient, Session, film};
use shoal::client::ShqlFix;
use shoalctl::app::App;
use shoalctl::components::{PAUSE, Statement, mistake};
use shoalctl::keymap::{Action, Keymap, KeysConfig};
use std::time::Instant;

/// A UI over one film with a query in its box and the keys in it, no menu open
///
/// # Arguments
///
/// * `query` - The query
async fn holding(query: &str) -> Session {
    let mut ui = Session::over(&[film(1, "Heat")], Vec::new(), true).await;
    ui.app.perform(Action::FocusQuery);
    fill(&mut ui, query);
    ui
}

/// Put a query in the box as if it were typed, no menu left open
///
/// # Arguments
///
/// * `ui` - The UI
/// * `query` - The query
fn fill(ui: &mut Session, query: &str) {
    ui.app.perform(Action::ClearQuery);
    let tab = &mut ui.app.tabs.tabs[0];
    query.chars().for_each(|c| tab.insert_char(c));
    tab.completion.close();
}

/// Judge the query as the loop does once the pause after the last key is over
///
/// # Arguments
///
/// * `ui` - The UI
fn judge(ui: &mut Session) {
    let (tab, now) = (&mut ui.app.tabs.tabs[0], Instant::now());
    tab.diagnosis.follow(&tab.query, tab.query_cursor, now);
    tab.diagnosis.timed_out::<EditDbClient>(now + PAUSE);
}

/// How many things of any kind the node was asked
///
/// # Arguments
///
/// * `ui` - The UI
fn asked(ui: &Session) -> usize {
    let asked = ui.node.asked.lock().unwrap();
    asked.updates.len() + asked.inserts.len() + asked.bundles.len() + asked.deletes.len() + asked.reads.len() + asked.gets.len() + asked.waiting
}

/// What the query box holds
///
/// # Arguments
///
/// * `ui` - The UI
fn query(ui: &Session) -> &str {
    &ui.app.tabs.tabs[0].query
}

/// `Enter` draws a refusal's fix under it, a key puts it in the box and another takes it out, and nothing is sent
#[tokio::test(flavor = "multi_thread")]
async fn a_refused_query_is_fixed_by_a_key() {
    let typed = "SELECT * FROM Film WHERE title = 'Heat' LIMIT 5";
    let scan = "SCAN Film WHERE title = 'Heat' LIMIT 5";
    let mut ui = holding(typed).await;
    // nothing is offered before it is refused, and the key does nothing
    assert!(!ui.drawn().contains("tab: "), "{}", ui.drawn());
    ui.press(KeyCode::Tab);
    assert_eq!(query(&ui), typed);
    ui.press(KeyCode::Enter);
    let drawn = ui.drawn();
    assert!(drawn.contains("Missing partition key"), "{drawn}");
    assert!(drawn.contains(&format!("tab: {scan}")), "{drawn}");
    ui.press(KeyCode::Tab);
    assert_eq!(query(&ui), scan);
    // the cursor is still at its end, to type on from
    assert_eq!(ui.app.tabs.tabs[0].query_cursor, scan.len());
    let drawn = ui.drawn();
    assert!(!drawn.contains(" Error ") && !drawn.contains("tab: "), "{drawn}");
    // it is one edit
    ui.control('z');
    assert_eq!(query(&ui), typed);
    // which leaves nothing to put in until the query is refused again
    ui.press(KeyCode::Tab);
    assert_eq!(query(&ui), typed);
    assert_eq!(asked(&ui), 0);
}

/// A mistake found as a query is typed names its fix in the rule under it, and the next is found once it is put in
#[tokio::test(flavor = "multi_thread")]
async fn a_mistake_is_fixed_before_it_is_run() {
    let mut ui = holding("SELECT * FROM Flim WHERE id = 1 AND id = 2").await;
    judge(&mut ui);
    let drawn = ui.drawn();
    assert!(drawn.contains(" Unknown table 'Flim' ─ tab: Film "), "{drawn}");
    ui.press(KeyCode::Tab);
    assert_eq!(query(&ui), "SELECT * FROM Film WHERE id = 1 AND id = 2");
    judge(&mut ui);
    // a long message is cut and its fix is not
    let drawn = ui.drawn();
    assert!(drawn.contains("─ tab: id IN (1, 2) "), "{drawn}");
    ui.press(KeyCode::Tab);
    assert_eq!(query(&ui), "SELECT * FROM Film WHERE id IN (1, 2)");
    judge(&mut ui);
    assert!(!ui.drawn().contains("tab: "), "{}", ui.drawn());
    assert_eq!(asked(&ui), 0);
}

/// An open completion menu keeps its key, and the fix is then named with none
#[tokio::test(flavor = "multi_thread")]
async fn an_open_menu_keeps_its_key() {
    // long enough that the menu opens to the right of the rule's fix
    let mut ui = holding(&format!("SELECT * FROM Flim WHERE id = 1 AND title = '{}' ", "a".repeat(60))).await;
    judge(&mut ui);
    ui.app.perform(Action::ShowCompletions);
    assert!(ui.app.tabs.tabs[0].completion.is_open(), "{}", ui.drawn());
    let held = query(&ui).to_owned();
    let drawn = ui.drawn();
    assert!(drawn.contains("fix: ") && !drawn.contains("tab: "), "{drawn}");
    ui.press(KeyCode::Tab);
    assert_eq!(query(&ui), held);
    // and gives it up as it closes
    ui.press(KeyCode::Esc);
    ui.press(KeyCode::Tab);
    assert_ne!(query(&ui), held);
}

/// The key drawn is the one that is bound
#[tokio::test(flavor = "multi_thread")]
async fn a_key_bound_in_its_place_is_named() {
    let mut ui = Session::over(&[film(1, "Heat")], Vec::new(), true).await;
    let config: KeysConfig = serde_yaml::from_str("bindings: {query_box: {apply_fix: [alt-x]}}").expect("a config");
    ui.reopen(App::with_keymap(ui.shoal.clone(), Keymap::new(&config).expect("a keymap")));
    ui.app.perform(Action::FocusQuery);
    fill(&mut ui, "SCAN Flim ");
    ui.press(KeyCode::Enter);
    let drawn = ui.drawn();
    assert!(drawn.contains("alt-x: SCAN Film"), "{drawn}");
    ui.press(KeyCode::Tab);
    assert_eq!(query(&ui), "SCAN Flim ");
}

/// The cursor stays where it was in the text, or goes after what was put in where that took its place
#[tokio::test(flavor = "multi_thread")]
async fn the_cursor_stays_in_its_place() {
    let typed = "SELECT * FROM Filmm WHERE title = 'é' AND id = 1";
    let right = "SELECT * FROM Film WHERE title = 'é' AND id = 1";
    for (before, after) in [
        (0, 0),
        ("SELECT * ".len(), "SELECT * ".len()),
        ("SELECT * FROM Fil".len(), "SELECT * FROM Film".len()),
        ("SELECT * FROM Filmm".len(), "SELECT * FROM Film".len()),
        ("SELECT * FROM Filmm WHERE title = 'é".len(), "SELECT * FROM Film WHERE title = 'é".len()),
        (typed.len(), right.len()),
    ] {
        let mut ui = holding(typed).await;
        ui.press(KeyCode::Enter);
        ui.app.tabs.tabs[0].query_cursor = before;
        ui.press(KeyCode::Tab);
        assert_eq!((query(&ui), ui.app.tabs.tabs[0].query_cursor), (right, after), "from {before}");
    }
}

/// A statement another is of is fixed where it is, and an `EXPLAIN` is offered no scan, which it does not take
#[test]
fn a_statement_inside_another_is_fixed_in_place() {
    let fixed = |query: &str| {
        let error = Statement::<EditDbClient>::parse(query).err().unwrap_or_else(|| panic!("'{query}' is not refused"));
        error.fix.map(|fix: ShqlFix| fix.apply(query).expect("it is of this query"))
    };
    for (query, right) in [
        ("WATCH 5s SELECT * FROM Film WHERE title = 'é'", Some("WATCH 5s SCAN Film WHERE title = 'é'")),
        ("WATCH  SCAN Flim", Some("WATCH  SCAN Film")),
        (" explain  SELECT * FROM Flim WHERE id = 1;", Some(" explain  SELECT * FROM Film WHERE id = 1;")),
        ("EXPLAIN SELECT * FROM Film WHERE id = 1 AND id = 2", Some("EXPLAIN SELECT * FROM Film WHERE id IN (1, 2)")),
        ("EXPLAIN SELECT * FROM Film WHERE title = 'a'", None),
        ("EXPLAIN SELECT * FROM Film", None),
        ("EXPLAIN UPDATE Film SET score = .5 WHERE id = 1", Some("EXPLAIN UPDATE Film SET score = 0.5 WHERE id = 1")),
        ("WATCH 5s SELECT * FROM Film WHERE id = 5.", Some("WATCH 5s SELECT * FROM Film WHERE id = 5.0")),
        ("IMPORT ./a.csv INTO Flim", Some("IMPORT ./a.csv INTO Film")),
        ("IMPORT ./a.csv INTO", None),
    ] {
        assert_eq!(fixed(query).as_deref(), right, "{query}");
    }
}

/// A fix is of the query it was offered for, and is put in no other
#[test]
fn a_fix_is_of_its_own_query() {
    let query = "SELECT * FROM Flim WHERE id = 1";
    let found = mistake::<EditDbClient>(query, 0).expect("a mistake");
    let (_, fixed) = found.fixed(query).expect("it is offered a fix");
    assert_eq!(fixed, "SELECT * FROM Film WHERE id = 1");
    // of the same length, so that its span alone would not tell them apart
    assert!(found.fixed("SELECT * FROM Flam WHERE id = 1").is_none());
}
