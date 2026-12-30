//! Tests for the mistake a query is said to have as it is typed, before it is run
//!
//! What typing on could still put right is no mistake, which is held to over every beginning of a good statement of each kind.

mod films;

use crossterm::event::{Event, KeyCode, KeyEvent, KeyModifiers};
use deepsize2::DeepSizeOf;
use films::{PATIENCE, Session, film};
use ratatui::style::Modifier;
use rkyv::{Archive, Deserialize, Serialize};
use shoal::{ShoalProjection, ShoalSortedTable, ShoalUnsortedTable};
use shoalctl::AppEvent;
use shoalctl::components::{Diagnosis, PAUSE, Statement, TabKind, mistake};
use std::time::{Duration, Instant};

/// A table of one partition field, with a field of two roles, one of none and one that may be left out
#[derive(Debug, Archive, Serialize, Deserialize, Clone, ShoalUnsortedTable, PartialEq, DeepSizeOf)]
#[rkyv(derive(Debug))]
#[shoal_table(db = "SchemaDb")]
pub struct Film {
    /// The partition key for this film
    #[shoal(partition)]
    pub id: u64,
    /// Its title, which can be filtered on and set
    #[shoal(filter, update)]
    pub title: String,
    /// Whether it was watched
    #[shoal(filter)]
    pub watched: bool,
    /// What is said of it
    #[shoal(update)]
    pub overview: String,
    /// What it was given, which a scan can sum
    #[shoal(aggregate)]
    pub score: f64,
    /// A note, which has no role and may be left out
    pub note: Option<String>,
}

/// A film's title alone, as a scan may hand its rows out
#[derive(Debug, Archive, Serialize, Deserialize, Clone, ShoalProjection, PartialEq, DeepSizeOf)]
#[rkyv(derive(Debug))]
#[shoal_projection(table = "Film")]
pub struct FilmTitle {
    /// The film
    #[shoal(partition)]
    pub id: u64,
    /// Its title
    pub title: String,
}

/// A table whose partition and sort keys are each of two fields
#[derive(Debug, Archive, Serialize, Deserialize, Clone, ShoalSortedTable, PartialEq, DeepSizeOf)]
#[rkyv(derive(Debug))]
#[shoal_table(db = "SchemaDb")]
pub struct Seat {
    /// The cinema the seat is in
    #[shoal(partition)]
    pub cinema: u64,
    /// The screen it is in front of
    #[shoal(partition)]
    pub screen: u32,
    /// The row it is in
    #[shoal(sort)]
    pub row: String,
    /// Its number in that row
    #[shoal(sort)]
    pub number: u32,
    /// Who has it
    #[shoal(filter, update)]
    pub taken_by: Option<String>,
}

/// A table that declares an order of two fields
#[derive(Debug, Archive, Serialize, Deserialize, Clone, ShoalUnsortedTable, PartialEq, DeepSizeOf)]
#[rkyv(derive(Debug))]
#[shoal_table(db = "SchemaDb", spread = 1)]
pub struct Reading {
    /// The sensor, which places its partition
    #[shoal(partition, place)]
    pub sensor: u64,
    /// The day, which orders a sensor's partitions
    #[shoal(partition, order = desc)]
    pub day: u32,
    /// The minute of it, which orders them after that
    #[shoal(partition, order = desc)]
    pub minute: u32,
    /// The reading
    #[shoal(cover)]
    pub value: f64,
}

/// Where a stop is
#[derive(Debug, Clone, PartialEq, Eq, Hash, DeepSizeOf, Archive, Serialize, Deserialize, serde::Serialize, serde::Deserialize)]
#[rkyv(compare(PartialEq), derive(Debug))]
pub struct Place {
    /// The street it is on
    pub street: String,
    /// The number in it
    pub number: u32,
}

/// A table keyed by bytes, with a filter field that is a struct and one that is a list
#[derive(Debug, Archive, Serialize, Deserialize, Clone, ShoalUnsortedTable, PartialEq, DeepSizeOf)]
#[rkyv(derive(Debug))]
#[shoal_table(db = "SchemaDb")]
pub struct Stop {
    /// The code on its sign
    #[shoal(partition)]
    pub code: Vec<u8>,
    /// Where the stop is
    #[shoal(filter)]
    pub place: Place,
    /// The lines that stop there
    #[shoal(filter)]
    pub lines: Vec<u32>,
}

/// Names the bucket the films' posters are in
pub struct Posters;

/// The schema these tests type queries of
#[shoal::db(client)]
pub struct SchemaDb {
    /// The films
    #[shoal(projections(FilmTitle))]
    pub film: PersistentUnsortedTable<Film, FileSystem>,
    /// The seats
    pub seat: PersistentSortedTable<Seat, FileSystem>,
    /// The readings
    pub reading: PersistentUnsortedTable<Reading, FileSystem>,
    /// The stops
    pub stop: PersistentUnsortedTable<Stop, FileSystem>,
    /// The films' posters
    pub posters: Bucket<Posters>,
}

/// The part of a query that is marked with the cursor somewhere in it, and what is said of it
///
/// # Arguments
///
/// * `query` - The query
/// * `cursor` - Where the cursor is
fn marked_at(query: &str, cursor: usize) -> Option<(&str, String)> {
    mistake::<SchemaDbClient>(query, cursor).map(|found| {
        let (start, end) = found.highlight_span(query).expect("a mistake is always one that can be underlined");
        (&query[start..end], found.message)
    })
}

/// The part of a query that is marked with the cursor at its end
///
/// # Arguments
///
/// * `query` - The query
fn marked(query: &str) -> Option<&str> {
    marked_at(query, query.len()).map(|(part, _)| part)
}

/// Statements of every kind, each of which is one that runs
const GOOD: &[&str] = &[
    "SELECT * FROM Film WHERE id = 1",
    "select * from Film where id = 1 or id = 2 limit 10;",
    "SELECT * FROM Film WHERE title = 'WHERE id''s' AND watched = true AND id IN (1, 22)",
    "SELECT * FROM Film\nWHERE id = 1\n  AND title = 'two\nlines'\nLIMIT 5",
    "SELECT * FROM Film WHERE title = 'a' OR title = 'b' AND id = 1 LIMIT 2",
    "SELECT * FROM Seat WHERE cinema = 1 AND screen = 2",
    "SELECT * FROM Seat WHERE taken_by = 'me' AND number IN (1, 2) AND row = 'a' AND cinema = 1 AND screen = 2",
    "SELECT * FROM Seat WHERE screen = 1 AND cinema = 2 AND number = 3 AND row = 'a' LIMIT 4",
    "SELECT * FROM Stop WHERE code = [1, 2] AND place = {'street': 'it''s, a}', 'number': 3} AND lines = [1, 22] LIMIT 4",
    "SELECT * FROM Stop WHERE code IN ([1], [2, 3])",
    "SCAN Stop WHERE lines = [] OR lines = [7]",
    "SCAN Film",
    "SCAN Film WHERE watched = false LIMIT 5",
    "SCAN FilmTitle FROM Film",
    "scan FilmTitle\nfrom Film where watched = true and note is null limit 5;",
    "WATCH 5s SCAN FilmTitle FROM Film",
    "SCAN COUNT(*), AVG(score) FROM Film WHERE title = 'x' GROUP BY watched",
    "SCAN COUNT(*) FROM Film GROUP BY watched, title",
    "SCAN Film WHERE note IS NULL AND watched = true LIMIT 5",
    "scan count(*) from Seat where taken_by is not null group by row;",
    "SELECT COUNT(*) FROM Film WHERE id = 1",
    "select count(*), sum(score), avg(score) from Film where id = 1 or id = 2 and title = 'a';",
    "SELECT COUNT(*) FROM Seat WHERE cinema = 1 AND screen = 2 AND row = 'a' AND number = 3",
    "SCAN COUNT(DISTINCT title), APPROX_COUNT_DISTINCT(title), COUNT(note) FROM Film",
    "SCAN Reading UNDER sensor = 7 FROM day = 2, minute = 3 TO day = 1, minute = 0 ROWS LIMIT 9",
    "INSERT INTO Film (id, title, watched, overview, score, note) VALUES (1, 'a', false, 'b', -1.5, null) IF NOT EXISTS",
    "UPDATE Film SET title = 'a', overview = 'b' WHERE id = 1 IF watched = true AND score = 2.5",
    "UPDATE Film SET overview = 'b' WHERE id = 1 IF score = -2.5e-3 AND watched = true",
    "INSERT INTO Film (id, title, watched, overview, score) VALUES (1, 'a', false, 'b', 1E+9)",
    // a whole number is a float's too, however large
    "UPDATE Film SET overview = 'b' WHERE id = 1 IF score = -170141183460469231731687303715884105728",
    // and so is a word that is a float
    "UPDATE Film SET overview = 'b' WHERE id = 1 IF score = -infinity AND watched = true",
    "UPDATE Film SET overview = 'b' WHERE id = 1 IF score = inf",
    "INSERT INTO Film (id, title, watched, overview, score) VALUES (1, 'a', false, 'b', +INF)",
    "DELETE FROM Film WHERE id = 1 IF score = NaN",
    "DELETE FROM Seat WHERE cinema = 1 AND screen = 2 AND row = 'a' AND number = 3 IF taken_by = null",
    "LIST Posters",
    "LIST Posters LIMIT 100",
    "SHOW LARGEST PARTITIONS OF Film",
    "show largest partitions of Seat limit 1000;",
    "SHOW BUSIEST PARTITIONS OF Film OVER 30s LIMIT 3",
    "WATCH 20s SHOW BUSIEST PARTITIONS OF Film OVER 1m",
    "SOURCE ./movies.shql",
    "SOURCE '/x/it''s two.shql'",
    "IMPORT ./movies.csv INTO Film IF NOT EXISTS",
    "IMPORT 'a b.ndjson' INTO Film",
    "SET",
    "SET LEVEL QUORUM",
    "SET PAGE 500",
    "SET DEADLINE 5s",
    "SET COPIES FOLLOWERS",
    "SET NODE ANY",
    "EXPLAIN SELECT * FROM Film WHERE id = 1",
    "EXPLAIN UPDATE Film SET overview = 'b' WHERE id = 1",
    "WATCH SCAN COUNT(*) FROM Film",
    "WATCH 5s SELECT COUNT(*) FROM Film WHERE id = 1",
    "EXPLAIN SELECT COUNT(*), MAX(score) FROM Film WHERE id = 1",
    "EXPLAIN SELECT * FROM Film WHERE title = 'a' AND id = 1",
    "WATCH 500ms SELECT * FROM Seat WHERE cinema = 1 AND screen = 2",
    "WATCH 5s SELECT * FROM Film WHERE watched = true AND id = 1",
    "WATCH 2m LIST Posters",
];

/// No beginning of a statement that runs is a mistake while it is typed, whatever it still lacks
#[test]
fn no_beginning_of_a_good_statement_is_a_mistake() {
    let mut wrong = Vec::new();
    for query in GOOD {
        if let Err(error) = Statement::<SchemaDbClient>::parse(query) {
            panic!("`{query}` does not run: {}", error.message);
        }
        for (at, _) in query.char_indices().chain([(query.len(), ' ')]) {
            let typed = &query[..at];
            if let Some((part, why)) = marked_at(typed, at) {
                wrong.push(format!("`{typed}` has `{part}` marked: {why}"));
            }
        }
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
}

/// What typing on cannot put right is marked, and that alone
#[test]
fn a_mistake_is_marked_where_it_is() {
    for (query, part) in [
        // a table no schema has, in each kind of statement
        ("SELECT * FROM Flim", "Flim"),
        ("SELECT * FROM Flim WHERE id = 1", "Flim"),
        ("SCAN Flim", "Flim"),
        ("SCAN COUNT(*) FROM Flim", "Flim"),
        ("SELECT COUNT(*) FROM Flim WHERE id = 1", "Flim"),
        ("SCAN Flim UNDER sensor = 1", "Flim"),
        ("UPDATE Flim SET title = 'a' WHERE id = 1", "Flim"),
        // a projection of no such table, one the table has not, and one that is given no FROM at all
        ("SCAN FilmTitle FROM Flim", "Flim"),
        ("SCAN FilmTitel FROM Film", "FilmTitel"),
        ("SCAN FilmTitle FROM Seat", "FilmTitle"),
        ("SCAN FilmTitle WHERE watched = true", "FilmTitle"),
        ("SCAN FilmTitle FRMO", "FRMO"),
        // a field tested for a value it always has, and one tested where only a scan does
        ("SCAN Film WHERE title IS NULL", "title"),
        ("SELECT * FROM Film WHERE id = 1 AND note IS NOT NULL", "note"),
        ("LIST Psoters", "Psoters"),
        ("SHOW LARGEST PARTITIONS OF Flim LIMIT 5", "Flim"),
        ("SHOW LARGEST PARTITIONS OF Film OVER 5s", "OVER"),
        ("SHOW BUSIEST PARTITIONS OF Film OVER 5h LIMIT 3", "5h"),
        ("EXPLAIN SELECT * FROM Flim WHERE id = 1", "Flim"),
        ("WATCH 5s SELECT * FROM Flim WHERE id = 1", "Flim"),
        // the start of a name is one once it is left
        ("SELECT * FROM Fil WHERE id = 1", "Fil"),
        ("SCAN Fil ", "Fil"),
        ("SELECT * FROM Film WHERE id = 1 AN x", "AN x"),
        // a keyword there is none of, where the statement begins and further on
        ("PICK * FROM Film", "PICK"),
        ("PICK * FROM Film WHERE id = 1", "PICK"),
        ("SELECT * FORM Film WHERE id = 1", "FORM"),
        ("EXPLAIN SELECT * FORM Film WHERE id = 1", "FORM"),
        ("WATCH 5s PICK * FROM Film", "PICK"),
        // a table a bucket generated, which no query reaches
        ("SELECT * FROM PostersObjectMeta WHERE id = 1", "PostersObjectMeta"),
        ("SCAN PostersObjectMeta", "PostersObjectMeta"),
        // a field the table has not, or whose role the clause does not take
        ("SELECT * FROM Film WHERE bogus = 1", "bogus"),
        // an integer past its field's type, and one past every type's, each marked whole
        ("SELECT * FROM Film WHERE id = 18446744073709551616", "18446744073709551616"),
        ("SELECT * FROM Film WHERE id = 340282366920938463463374607431768211456", "340282366920938463463374607431768211456"),
        ("SELECT * FROM Film WHERE id = 1 AND overview = 'a'", "overview"),
        ("SELECT * FROM Seat WHERE cinema = 1 AND bogus = 2", "bogus"),
        // a value its field cannot hold, and a comparison there is none of
        ("SELECT * FROM Film WHERE id = 'a'", "'a'"),
        ("SELECT * FROM Film WHERE watched = 1", "1"),
        ("SELECT * FROM Film WHERE id != 1", "!= 1"),
        // a list and a struct whose values are none of their types'
        ("SCAN Stop WHERE lines = ['a']", "['a']"),
        ("SELECT * FROM Stop WHERE code = [1, 256] LIMIT 5", "[1, 256]"),
        ("SELECT * FROM Stop WHERE place = {'street': 'a'} AND code = [1]", "{'street': 'a'}"),
        // a number no digit typed after it makes a float, and one left before it was whole
        ("UPDATE Film SET overview = 'b' WHERE id = 1 IF score = .5", ".5"),
        ("UPDATE Film SET overview = 'b' WHERE id = 1 IF score = 1e400", "1e400"),
        ("UPDATE Film SET overview = 'b' WHERE id = 1 IF score = 5. ", "5."),
        ("UPDATE Film SET overview = 'b' WHERE id = 1 IF score = 1e- AND watched = true", "1e-"),
        ("SELECT * FROM Film WHERE id = 1e9", "1e9"),
        // a float that is a word, given to a field that is none
        ("SELECT * FROM Film WHERE id = -inf", "-inf"),
        ("SELECT * FROM Film WHERE id = 1 AND title = inf LIMIT 5", "inf"),
        ("DELETE FROM Film WHERE id = 1 IF watched = NaN AND score = 1.0", "NaN"),
        // a mistake early in a query of several lines, on its own line alone
        ("SELECT * FROM Film WHERE id != 1\nLIMIT 5", "!= 1"),
        // shoalctl's own statements, once the word is left
        ("SET LEVL ", "LEVL"),
        ("SET LEVL ONE", "LEVL"),
        // the first mistake, where there are two, and one whose rest is yet to be typed
        ("SELECT * FROM Flim WHERE id != 1", "Flim"),
        ("INSERT INTO Flim (id, ", "Flim"),
        ("SELECT * FROM Flim WHERE title = 'open", "Flim"),
        ("WATCH 5x SCAN Film", "5x"),
        ("IMPORT ./a.csv INTO Flim ", "Flim"),
    ] {
        assert_eq!(marked(query), Some(part), "{query}");
    }
}

/// What all of a statement is refused for is left to `Enter`, which has the room to say it, as is a partition key not named yet
#[test]
fn what_no_part_is_to_blame_for_is_not_marked() {
    for query in [
        "SELECT * FROM Film WHERE title = 'a'",
        "  SELECT * FROM Film WHERE title = 'a' LIMIT 5; ",
        "SELECT * FROM Seat WHERE taken_by = 'me'",
        "EXPLAIN SELECT * FROM Film WHERE title = 'a'",
        "WATCH 5s SELECT * FROM Film WHERE title = 'a' AND watched = true",
        "EXPLAIN SCAN Film",
        "WATCH",
        "SOURCE",
    ] {
        assert!(Statement::<SchemaDbClient>::parse(query).is_err(), "{query}");
        // wherever the cursor is, since a key may be typed at any place in the clause
        for cursor in 0..=query.len() {
            assert_eq!(marked_at(query, cursor), None, "{query} at {cursor}");
        }
    }
}

/// A name half typed is no mistake while the cursor is on it, and is one from anywhere else
#[test]
fn a_word_is_judged_once_the_cursor_leaves_it() {
    let query = "SELECT * FROM Fil WHERE id = 1";
    assert_eq!(marked_at(query, "SELECT * FROM Fil".len()), None);
    assert_eq!(marked_at(query, "SELECT * FROM F".len()), None);
    assert_eq!(marked_at(query, 0).map(|(part, _)| part), Some("Fil"));
    // an interval typed over in a whole statement is one too
    let query = "WATCH 5 SCAN Film";
    assert_eq!(marked_at(query, "WATCH 5".len()), None);
    assert_eq!(marked(query), Some("5"));
}

/// A query cut anywhere, with characters of any width in it, is judged without a panic
#[test]
fn a_query_cut_anywhere_is_judged() {
    let cut = ["SELECT * FROM Flim WHERE title = 'é日本''s' AND 日 IN (1, -2) LIMIT 3;", "INSERT INTO Film (é) VALUES (['日', {'a': 日}])"];
    for query in cut.iter().chain(GOOD) {
        for (at, _) in query.char_indices() {
            for part in [&query[..at], &query[at..]] {
                for cursor in 0..=part.len() + 1 {
                    let _ = mistake::<SchemaDbClient>(part, cursor);
                }
            }
        }
    }
}

/// A query is judged once, a whole pause after the last key, with one timer out however many keys there were
#[test]
fn the_pause_is_from_the_last_key() {
    let (mut diagnosis, start) = (Diagnosis::default(), Instant::now());
    let after = |ms: u64| start + Duration::from_millis(ms);
    // an empty box is never judged
    assert_eq!(diagnosis.follow("", 0, start), None);
    let query = "SCAN Flim ";
    // a key each 100 ms, the first of which alone starts a timer
    let mut timers = 0;
    let mut due = None;
    for (at, _) in query.char_indices() {
        let now = after(at as u64 * 100);
        if due.is_some_and(|due| due <= now) {
            diagnosis.timed_out::<SchemaDbClient>(due.take().expect("it is due"));
        }
        if let Some(left) = diagnosis.follow(&query[..=at], at + 1, now) {
            assert!(due.is_none(), "a second timer was started");
            assert!(left <= PAUSE);
            due = Some(now + left);
            timers += 1;
        }
        assert_eq!(diagnosis.parses(), 0, "it was judged at {at}");
    }
    assert!(timers < query.len(), "a timer was started for each key");
    // the one that is out runs for what is left of the pause, and is then the last
    let last = after((query.len() as u64 - 1) * 100);
    while let Some(now) = due.take() {
        diagnosis.timed_out::<SchemaDbClient>(now);
        due = diagnosis.follow(query, query.len(), now).map(|left| now + left);
        assert_eq!(diagnosis.parses(), u64::from(now >= last + PAUSE));
    }
    assert_eq!(diagnosis.parses(), 1);
    assert_eq!(diagnosis.of(query).expect("a mistake").message, "Unknown table 'Flim'");
    // a move of the cursor leaves it, and any change of the text drops it at once
    assert!(diagnosis.follow(query, 0, last + PAUSE * 2).is_some());
    assert!(diagnosis.of(query).is_some());
    assert_eq!(diagnosis.follow("SCAN Film ", 10, last + PAUSE * 2), None);
    assert!(diagnosis.of("SCAN Film ").is_none() && diagnosis.of(query).is_none());
}

/// Type into a UI's query box as a terminal does, a key an event
///
/// # Arguments
///
/// * `ui` - The UI
/// * `text` - What to type
async fn type_in(ui: &mut Session, text: &str) {
    ui.app.query_focused = true;
    let events = ui.app.events();
    for c in text.chars() {
        let key = KeyEvent::new(KeyCode::Char(c), KeyModifiers::NONE);
        events.send(AppEvent::Terminal(Event::Key(key))).await.expect("the UI is gone");
    }
    // each is handled and drawn before the next is
    while !ui.app.tabs.tabs[0].query.ends_with(text) {
        ui.app.step(&mut ui.terminal).await.expect("failed to draw");
    }
}

/// Run a UI until its first tab's query has been judged so many times
///
/// # Arguments
///
/// * `ui` - The UI
/// * `times` - How many
async fn judged(ui: &mut Session, times: u64) {
    let reached = async {
        while ui.app.tabs.tabs[0].diagnosis.parses() < times {
            ui.app.step(&mut ui.terminal).await.expect("failed to draw");
        }
    };
    if tokio::time::timeout(PATIENCE, reached).await.is_err() {
        panic!("it was never judged:\n{}", ui.drawn());
    }
}

/// Run a UI for a while
///
/// # Arguments
///
/// * `ui` - The UI
/// * `time` - How long
async fn pass(ui: &mut Session, time: Duration) {
    // the end of the time is an event, since a wait for one that is given up may lose the one that comes just then
    let (since, events) = (Instant::now(), ui.app.events());
    tokio::spawn(async move {
        tokio::time::sleep(time).await;
        let _ = events.send(AppEvent::Tick).await;
    });
    while since.elapsed() < time {
        ui.app.step(&mut ui.terminal).await.expect("failed to draw");
    }
}

/// What is underlined on a UI's screen
///
/// # Arguments
///
/// * `ui` - The UI
fn underlined(ui: &Session) -> String {
    let cells = ui.terminal.backend().buffer().content();
    cells.iter().filter(|cell| cell.modifier.contains(Modifier::UNDERLINED)).map(|cell| cell.symbol()).collect()
}

/// The lines a UI drew last
///
/// # Arguments
///
/// * `ui` - The UI
fn lines(ui: &Session) -> Vec<String> {
    let buffer = ui.terminal.backend().buffer();
    let row = |y| (0..buffer.area.width).map(|x| buffer[(x, y)].symbol()).collect();
    (0..buffer.area.height).map(row).collect()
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

/// A table no schema has is underlined and named a pause after it is typed, with nothing sent and nothing on the screen moved
#[tokio::test(flavor = "multi_thread")]
async fn an_unknown_table_is_underlined_as_it_is_typed() {
    let mut ui = Session::over(&[film(1, "Heat")], vec![film(1, "Heat")], true).await;
    type_in(&mut ui, "SELECT * FROM Flim WHERE id = 1").await;
    let before = lines(&ui);
    assert_eq!(underlined(&ui), "");
    judged(&mut ui, 1).await;
    // the table alone is, and the box's bottom rule says why
    assert_eq!(underlined(&ui), "Flim");
    let after = lines(&ui);
    let rule = after.iter().position(|line| line.contains(" Unknown table 'Flim' ")).expect("it is named");
    assert!(after[rule - 1].contains("SELECT * FROM Flim"), "{}", after.join("\n"));
    // which is the one line that changed
    for (at, (before, after)) in before.iter().zip(&after).enumerate() {
        assert!(at == rule || before == after, "line {at} moved:\n{before}\n{after}");
    }
    assert_eq!(asked(&ui), 0);
    // it is no error of the query's, whose rows are still what was asked for
    assert!(ui.app.tabs.tabs[0].error.is_none());
    // Enter says it in the box it always did, and the rule is the hint's again
    ui.press(KeyCode::Esc);
    ui.app.query_focused = true;
    ui.app.tabs.tabs[0].completion.close();
    ui.press(KeyCode::Enter);
    pass(&mut ui, Duration::from_millis(1)).await;
    let ran = lines(&ui).join("\n");
    assert!(ran.contains(" Error ") && ran.matches("Unknown table 'Flim'").count() == 1, "{ran}");
    assert_eq!(asked(&ui), 0);
}

/// It goes with the first key that changes the query, and does not come back once the query is right
#[tokio::test(flavor = "multi_thread")]
async fn a_mistake_goes_with_the_first_edit() {
    let mut ui = Session::over(&[film(1, "Heat")], Vec::new(), true).await;
    type_in(&mut ui, "SCAN Flim").await;
    judged(&mut ui, 1).await;
    assert_eq!(underlined(&ui), "Flim");
    // three letters back leaves the start of a name
    let events = ui.app.events();
    for _ in 0..3 {
        let key = KeyEvent::new(KeyCode::Backspace, KeyModifiers::NONE);
        events.send(AppEvent::Terminal(Event::Key(key))).await.expect("the UI is gone");
    }
    ui.app.step(&mut ui.terminal).await.expect("failed to draw");
    assert_eq!(underlined(&ui), "");
    while ui.app.tabs.tabs[0].query != "SCAN F" {
        ui.app.step(&mut ui.terminal).await.expect("failed to draw");
    }
    type_in(&mut ui, "ilm").await;
    judged(&mut ui, 2).await;
    assert_eq!(underlined(&ui), "");
    assert!(!lines(&ui).join("\n").contains("Unknown table"));
}

/// A query typed faster than the pause is parsed once, after its last key, and not again while it is left alone
#[tokio::test(flavor = "multi_thread")]
async fn a_query_typed_fast_is_parsed_once() {
    let mut ui = Session::over(&[film(1, "Heat")], Vec::new(), true).await;
    type_in(&mut ui, "SELECT * FROM Film WHERE id = 1 AND bogus = 2").await;
    assert_eq!(ui.app.tabs.tabs[0].diagnosis.parses(), 0);
    judged(&mut ui, 1).await;
    // what was judged is all of it
    assert_eq!(underlined(&ui), "bogus");
    pass(&mut ui, PAUSE * 3).await;
    assert_eq!(ui.app.tabs.tabs[0].diagnosis.parses(), 1);
}

/// A cluster tab's line is an operation, and is judged by nothing
#[tokio::test(flavor = "multi_thread")]
async fn a_cluster_tabs_line_is_not_judged() {
    let mut ui = Session::over(&[film(1, "Heat")], Vec::new(), true).await;
    ui.app.tabs.tabs[0].kind = TabKind::Cluster;
    type_in(&mut ui, "SCAN Flim ").await;
    pass(&mut ui, PAUSE * 3).await;
    assert_eq!(ui.app.tabs.tabs[0].diagnosis.parses(), 0);
    assert_eq!(underlined(&ui), "");
}
