//! What each part of a query is drawn in as it is typed: its grammar, and each field by its role
//!
//! Each is drawn in a theme whose roles all have a colour of their own, so that a cell says which role it was drawn in.

use deepsize2::DeepSizeOf;
use ratatui::Terminal;
use ratatui::backend::TestBackend;
use ratatui::buffer::Buffer;
use ratatui::layout::Rect;
use ratatui::style::{Color, Modifier};
use rkyv::{Archive, Deserialize, Serialize};
use shoal::{ShoalSortedTable, ShoalUnsortedTable};
use shoalctl::components::{QueryError, Tab, TabKind, TabQueryBar};
use shoalctl::theme::{Role, Theme};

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
    /// How many were taken for it, whose name is a keyword's too
    #[shoal(filter)]
    pub count: u32,
}

/// Names the bucket the films' posters are in
pub struct Posters;

/// The schema these tests type queries of
#[shoal::db(client)]
pub struct SchemaDb {
    /// The films
    pub film: PersistentUnsortedTable<Film, FileSystem>,
    /// The seats
    pub seat: PersistentSortedTable<Seat, FileSystem>,
    /// The readings
    pub reading: PersistentUnsortedTable<Reading, FileSystem>,
    /// The films' posters
    pub posters: Bucket<Posters>,
}

/// A theme in which each role has a colour that no other has
fn told_apart() -> Theme {
    Role::ALL.into_iter().fold(Theme::default(), |theme, role| theme.with(role, Color::Indexed(role as u8 + 16)))
}

/// The role a colour of that theme is of
///
/// # Arguments
///
/// * `colour` - The colour
fn role(colour: Color) -> Role {
    let found = Role::ALL.into_iter().find(|role| Color::Indexed(*role as u8 + 16) == colour);
    found.unwrap_or_else(|| panic!("{colour} is no role's"))
}

/// A tab whose query box holds a query, with the cursor at its end
///
/// # Arguments
///
/// * `query` - The query
fn typed(query: &str) -> Tab<SchemaDbClient> {
    let mut tab = Tab::new("test");
    tab.query = query.to_owned();
    tab.query_cursor = query.len();
    tab
}

/// Draw a tab's query box in that theme
///
/// # Arguments
///
/// * `tab` - The tab
/// * `width` - How wide the box is
fn draw(tab: &Tab<SchemaDbClient>, width: u16) -> Buffer {
    let height = TabQueryBar::height(Some(tab), width);
    let mut terminal = Terminal::new(TestBackend::new(width, height)).expect("a terminal");
    terminal
        .draw(|frame| {
            TabQueryBar::new().render(frame, Rect::new(0, 0, width, height), Some(tab), true, &told_apart());
        })
        .expect("it draws");
    terminal.backend().buffer().clone()
}

/// What a tab's query is drawn as: each run of text in one role, but for the whitespace, over every row of the box
///
/// # Arguments
///
/// * `tab` - The tab
/// * `width` - How wide the box is
fn runs(tab: &Tab<SchemaDbClient>, width: u16) -> Vec<(String, Role)> {
    let buffer = draw(tab, width);
    let mut runs: Vec<(String, Role)> = Vec::new();
    let mut open = false;
    for y in 1..buffer.area.height - 1 {
        for x in 1..width - 1 {
            let cell = &buffer[(x, y)];
            // a space ends a run, and is in no colour that can be seen
            if cell.symbol().trim().is_empty() {
                open = false;
                continue;
            }
            let role = role(cell.fg);
            match runs.last_mut() {
                Some((text, last)) if open && *last == role => text.push_str(cell.symbol()),
                _ => runs.push((cell.symbol().to_owned(), role)),
            }
            open = true;
        }
    }
    runs
}

/// What the words of a query are drawn in, those of punctuation left out
///
/// # Arguments
///
/// * `query` - The query
fn words(query: &str) -> Vec<(String, Role)> {
    runs(&typed(query), 200).into_iter().filter(|(_, role)| *role != Role::Punctuation).collect()
}

/// What one word of a query is drawn in
///
/// # Arguments
///
/// * `query` - The query
/// * `word` - The word, which is in it once
fn of(query: &str, word: &str) -> Role {
    let found = words(query).into_iter().find(|(text, _)| text == word);
    found.unwrap_or_else(|| panic!("no `{word}` alone in `{query}`: {:?}", words(query))).1
}

/// A partition key, a sort key and a filter are each in their role's colour, and what is around them in the grammar's
#[test]
fn each_field_is_in_its_roles_colour() {
    let tab = typed("SELECT * FROM Seat WHERE cinema = 1 AND row >= 'a' AND taken_by IN ('me', null) LIMIT 5;");
    let expected = [
        ("SELECT", Role::Keyword),
        ("*", Role::Punctuation),
        ("FROM", Role::Keyword),
        ("Seat", Role::Text),
        ("WHERE", Role::Keyword),
        ("cinema", Role::PartitionKey),
        ("=", Role::Punctuation),
        ("1", Role::Value),
        ("AND", Role::Keyword),
        ("row", Role::SortKey),
        (">=", Role::Punctuation),
        ("'a'", Role::Value),
        ("AND", Role::Keyword),
        ("taken_by", Role::Filter),
        ("IN", Role::Keyword),
        ("(", Role::Punctuation),
        ("'me'", Role::Value),
        (",", Role::Punctuation),
        ("null", Role::Value),
        (")", Role::Punctuation),
        ("LIMIT", Role::Keyword),
        ("5", Role::Value),
        (";", Role::Punctuation),
    ];
    assert_eq!(runs(&tab, 200), expected.map(|(text, role)| (text.to_owned(), role)));
}

/// A word that is no field of the table is in no role's colour, but not while it may yet become one
#[test]
fn an_unknown_field_is_in_no_roles_colour() {
    assert_eq!(of("SELECT * FROM Film WHERE bogus = 1 AND id = 2", "bogus"), Role::Unknown);
    // a field's name is told by its case, as the binder tells it
    assert_eq!(of("SELECT * FROM Film WHERE Title = 'a'", "Title"), Role::Unknown);
    // in every place a field is named
    for query in [
        "SCAN Film WHERE bogus = 1",
        "SCAN Film WHERE bogus IS NULL",
        "SCAN FilmTitle FROM Film WHERE bogus = 1",
        "SCAN SUM(bogus) FROM Film",
        "SELECT SUM(bogus) FROM Film WHERE id = 1",
        "SCAN COUNT(*) FROM Film GROUP BY bogus",
        "SCAN COUNT(*) FROM Film GROUP BY title, bogus",
        "SCAN Reading UNDER bogus = 1",
        "INSERT INTO Film (id, bogus) VALUES (1, 2)",
        "UPDATE Film SET bogus = 1 WHERE id = 1",
        "UPDATE Film SET title = 'a' WHERE id = 1 IF bogus = 1",
        "DELETE FROM Film WHERE bogus = 1",
    ] {
        assert_eq!(of(query, "bogus"), Role::Unknown, "{query}");
    }
    // the start of a field is plain while the cursor is at its end, and unknown once it is left there
    let mut tab = typed("SELECT * FROM Film WHERE tit");
    assert_eq!(runs(&tab, 80).last(), Some(&("tit".to_owned(), Role::Text)));
    tab.query_cursor = 0;
    assert_eq!(runs(&tab, 80).last(), Some(&("tit".to_owned(), Role::Unknown)));
    // the same behind a word of shoalctl's own, whose places are further along
    assert_eq!(of("WATCH 5s SELECT * FROM Film WHERE tit", "tit"), Role::Text);
    // and what begins no field is unknown at once
    assert_eq!(of("SELECT * FROM Film WHERE x", "x"), Role::Unknown);
    // no field is known to be wrong of a table there is none of
    assert_eq!(of("SELECT * FROM Flim WHERE bogus = 1", "bogus"), Role::Text);
}

/// Each kind of statement has its words, its values and its fields told apart, a field by what that statement names it by
#[test]
fn every_statement_is_coloured() {
    use Role::{Filter, Keyword, PartitionKey, SortKey, Text, Value};
    let cases: [(&str, &[(&str, Role)]); 16] = [
        ("SCAN Film WHERE watched = true", &[("SCAN", Keyword), ("Film", Text), ("WHERE", Keyword), ("watched", Filter), ("true", Value)]),
        (
            "SCAN FilmTitle FROM Film WHERE watched = true",
            &[
                ("SCAN", Keyword),
                ("FilmTitle", Text),
                ("FROM", Keyword),
                ("Film", Text),
                ("WHERE", Keyword),
                ("watched", Filter),
                ("true", Value),
            ],
        ),
        // a scan names no field by its key, so a key is a field of no role there
        ("SCAN Film WHERE id = 1", &[("SCAN", Keyword), ("Film", Text), ("WHERE", Keyword), ("id", Text), ("1", Value)]),
        // a test of a field that is no filter, whose `NULL` is a word and no value
        (
            "SCAN Film WHERE note IS NOT NULL AND watched = true",
            &[
                ("WHERE", Keyword),
                ("note", Text),
                ("IS", Keyword),
                ("NOT", Keyword),
                ("NULL", Keyword),
                ("AND", Keyword),
                ("watched", Filter),
                ("true", Value),
            ],
        ),
        (
            "scan count(distinct title), SUM(score) from Film group by title",
            &[
                ("count", Keyword),
                ("distinct", Keyword),
                ("title", Filter),
                ("SUM", Keyword),
                ("score", Text),
                ("from", Keyword),
                ("Film", Text),
                ("group", Keyword),
                ("by", Keyword),
                ("title", Filter),
            ],
        ),
        (
            "SCAN Reading UNDER sensor = 7 FROM day = 1 TO day = -2.5e3 ROWS",
            &[
                ("Reading", Text),
                ("UNDER", Keyword),
                ("sensor", PartitionKey),
                ("7", Value),
                ("FROM", Keyword),
                ("day", SortKey),
                ("1", Value),
                ("TO", Keyword),
                ("day", SortKey),
                ("-2.5e3", Value),
                ("ROWS", Keyword),
            ],
        ),
        ("LIST Posters LIMIT 3", &[("LIST", Keyword), ("Posters", Text), ("LIMIT", Keyword), ("3", Value)]),
        (
            "SHOW BUSIEST PARTITIONS OF Film OVER 10s LIMIT 3",
            &[
                ("SHOW", Keyword),
                ("BUSIEST", Keyword),
                ("PARTITIONS", Keyword),
                ("OF", Keyword),
                ("Film", Text),
                ("OVER", Keyword),
                ("10s", Value),
                ("LIMIT", Keyword),
                ("3", Value),
            ],
        ),
        (
            "INSERT INTO Film (id, title, note) VALUES (1, ['a', {'b':2}], NULL) IF NOT EXISTS",
            &[
                ("INTO", Keyword),
                ("Film", Text),
                ("id", PartitionKey),
                ("title", Filter),
                ("note", Text),
                ("VALUES", Keyword),
                ("1", Value),
                ("'a'", Value),
                ("'b'", Value),
                ("2", Value),
                ("NULL", Value),
                ("IF", Keyword),
                ("NOT", Keyword),
                ("EXISTS", Keyword),
            ],
        ),
        (
            "UPDATE Seat SET taken_by = 'me' WHERE cinema = 1 AND row = 'a' IF taken_by = null",
            &[
                ("UPDATE", Keyword),
                ("Seat", Text),
                ("SET", Keyword),
                ("'me'", Value),
                ("WHERE", Keyword),
                ("cinema", PartitionKey),
                ("AND", Keyword),
                ("row", SortKey),
                ("IF", Keyword),
                ("null", Value),
            ],
        ),
        // each float that is a word, its sign with it
        (
            "INSERT INTO Film (id, score) VALUES (inf, [-inf, NaN])",
            &[("VALUES", Keyword), ("inf", Value), ("-inf", Value), ("NaN", Value)],
        ),
        ("DELETE FROM Film WHERE id = 1", &[("DELETE", Keyword), ("FROM", Keyword), ("Film", Text), ("id", PartitionKey), ("1", Value)]),
        ("EXPLAIN SELECT * FROM Film WHERE id = 1", &[("EXPLAIN", Keyword), ("SELECT", Keyword), ("id", PartitionKey), ("1", Value)]),
        ("  watch 5s SCAN Film", &[("watch", Keyword), ("5s", Value), ("SCAN", Keyword), ("Film", Text)]),
        // what follows these is no SHQL, whatever it reads like
        ("SET LEVEL ONE", &[("SET", Keyword), ("LEVEL", Text), ("ONE", Text)]),
        ("SOURCE ./from.shql", &[("SOURCE", Keyword), ("./from.shql", Text)]),
    ];
    for (query, expected) in cases {
        let words = words(query);
        // each is found after the one before it
        let mut left = words.iter();
        for (text, role) in expected {
            assert!(left.any(|(word, drawn)| word == text && drawn == role), "no `{text}` in {role:?} of `{query}`: {words:?}");
        }
    }
}

/// Past a mistake keywords, values and the table's fields are told apart still, and nothing more is called unknown
#[test]
fn what_follows_a_mistake_is_coloured() {
    let query = "SELECT id, title FROM Film WHERE id = 1 AND bogus = 'a'";
    let words = words(query);
    for (text, role) in [("title", Role::Filter), ("FROM", Role::Keyword), ("Film", Role::Text), ("id", Role::PartitionKey), ("1", Role::Value)] {
        assert!(words.contains(&(text.to_owned(), role)), "{text}: {words:?}");
    }
    assert!(words.contains(&("bogus".to_owned(), Role::Text)), "{words:?}");
    // a field spelled as a keyword is told from one by the operator after it
    let query = "SELECT value, day FROM Reading WHERE sensor = 1 AND count > 2 AND count IN (3)";
    assert_eq!(self::words(query).iter().filter(|word| **word == ("count".to_owned(), Role::Filter)).count(), 2);
    // a word that is nothing's is plain
    assert_eq!(of("SELECT * FRM Film", "FRM"), Role::Text);
}

/// A field, a table and an aggregate's argument are each what they are even where they are spelled as a keyword
#[test]
fn a_name_spelled_as_a_keyword_is_a_name() {
    assert_eq!(of("SELECT * FROM limit WHERE id = 1", "limit"), Role::Text);
    assert_eq!(of("SCAN Reading WHERE count = 1", "count"), Role::Filter);
    assert_eq!(of("SCAN COUNT(count) FROM Reading", "count"), Role::Filter);
    // an aggregate is told by its paren in a SELECT too, and is as a scan's is
    assert_eq!(of("SELECT SUM(score) FROM Film WHERE id = 1", "SUM"), of("SCAN SUM(score) FROM Film", "SUM"));
    assert_eq!(of("SELECT SUM(score) FROM Film WHERE id = 1", "score"), of("SCAN SUM(score) FROM Film", "score"));
    assert_eq!(of("SELECT * FROM Film WHERE from = 1", "from"), Role::Unknown);
    // a DISTINCT alone in a count is a field of that name
    assert_eq!(of("SCAN COUNT(distinct) FROM Film", "distinct"), Role::Unknown);
    // a table is no aggregate for being named as one, without its paren
    assert_eq!(of("SCAN count WHERE", "count"), Role::Text);
}

/// A part that is cut by the end of a row goes on in its colour on the next, whatever width its characters have
#[test]
fn a_wrapped_query_keeps_its_colours() {
    let query = "SELECT * FROM Film WHERE title = 'é日本語 it''s'\nAND watched = false AND id = 12345";
    let whole = |width| {
        let mut joined: Vec<(String, Role)> = Vec::new();
        // runs are parted at the end of a row and at a space, so they are compared a character at a time
        for (text, role) in runs(&typed(query), width) {
            joined.extend(text.chars().map(|character| (character.to_string(), role)));
        }
        joined
    };
    let wide = whole(200);
    for (text, role) in [("日", Role::Value), ("S", Role::Keyword), ("5", Role::Value)] {
        assert!(wide.contains(&(text.to_owned(), role)), "{text}: {wide:?}");
    }
    for width in 14..60 {
        // a box that is out of rows scrolls, so only one that shows all of the query is held to it
        if TabQueryBar::height(Some(&typed(query)), width) < 12 {
            assert_eq!(whole(width), wide, "{width}");
        }
    }
}

/// What an error points at is red and underlined over its colour, and the rest keeps its own
#[test]
fn an_error_is_marked_over_the_colours() {
    let mut tab = typed("SELECT * FROM Film WHERE id = 'a' AND title = 'b'");
    let at = tab.query.find("'a'").expect("it is in the query");
    tab.error = Some(QueryError { message: "that is no number".to_owned(), span: Some((at, at + 3)), fix: None });
    let buffer = draw(&tab, 100);
    let underlined: String = (1..99).filter(|x| buffer[(*x, 1)].modifier.contains(Modifier::UNDERLINED)).map(|x| buffer[(x, 1)].symbol()).collect();
    assert_eq!(underlined, "'a'");
    let runs = runs(&tab, 100);
    for (text, role) in [("'a'", Role::Error), ("id", Role::PartitionKey), ("title", Role::Filter), ("'b'", Role::Value)] {
        assert!(runs.contains(&(text.to_owned(), role)), "{text}: {runs:?}");
    }
}

/// A cluster tab's line is an operation, so it is plain whatever it reads like
#[test]
fn a_cluster_tabs_line_is_plain() {
    let mut tab = typed("SELECT * FROM Film WHERE id = 1");
    tab.kind = TabKind::Cluster;
    assert!(runs(&tab, 80).iter().all(|(_, role)| *role == Role::Text));
}

/// A query cut anywhere is drawn with every character it has, in its place, and with no panic
#[test]
fn a_query_cut_anywhere_is_drawn_whole() {
    for query in [
        "SELECT * FROM Film WHERE title = 'é日本''s' AND id IN (1, -2) LIMIT 3;",
        "INSERT INTO Film (id, title) VALUES (1, ['é', {'a':1, 'b' : 日}]) IF NOT EXISTS",
        "WATCH 5s SCAN COUNT(DISTINCT title), SUM(score) FROM Film WHERE title >= 'é' GROUP BY title",
        "EXPLAIN SELECT * FROM Film WHERE # = : ::1 é",
        "SELECT COUNT(*), SUM(é) FROM Film WHERE id = 1",
    ] {
        for (at, _) in query.char_indices() {
            for part in [&query[..at], &query[at..]] {
                // a cursor may be anywhere in it too
                for cursor in [0, part.len()] {
                    let mut tab = typed(part);
                    tab.query_cursor = cursor;
                    let drawn: String = runs(&tab, 200).into_iter().map(|(text, _)| text).collect();
                    let written: String = part.chars().filter(|character| !character.is_whitespace()).collect();
                    assert_eq!(drawn, written, "{part}");
                }
            }
        }
    }
}
