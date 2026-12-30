//! Tests for the line under a query that names its table, what it still needs and the fields it may name
//!
//! What a statement needs is held to what the binder refuses one for leaving out, since the two read a query differently: the binder a
//! whole one, and the hint whatever is typed so far.

use deepsize2::DeepSizeOf;
use ratatui::Terminal;
use ratatui::backend::TestBackend;
use ratatui::layout::Rect;
use ratatui::style::Color;
use rkyv::{Archive, Deserialize, Serialize};
use shoal::shared::queries::parser::{SchemaHint, schema_hint};
use shoal::traits::QuerySupport;
use shoal::{ShoalProjection, ShoalSortedTable, ShoalUnsortedTable};
use shoalctl::components::{CompletionMenu, Statement, Tab, TabKind, TabQueryBar};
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
    /// The films' posters
    pub posters: Bucket<Posters>,
}

/// The hint of a query, which has to have one
///
/// # Arguments
///
/// * `query` - The query
fn hint(query: &str) -> SchemaHint {
    schema_hint::<SchemaDbClient>(query).unwrap_or_else(|| panic!("no hint for `{query}`"))
}

/// What the hint of a query says it needs
///
/// # Arguments
///
/// * `query` - The query
fn needs(query: &str) -> Vec<String> {
    hint(query).needs.iter().map(ToString::to_string).collect()
}

/// Each field the hint of a query names, after its roles and before its type
///
/// # Arguments
///
/// * `query` - The query
fn fields(query: &str) -> Vec<String> {
    hint(query)
        .fields
        .iter()
        .map(|field| {
            let mut words: Vec<String> = field.roles.iter().map(ToString::to_string).collect();
            if field.condition {
                words.push("if".to_owned());
            }
            if field.tested {
                words.push("is".to_owned());
            }
            words.extend([field.column.name.to_owned(), field.column.type_name.clone()]);
            words.join(" ")
        })
        .collect()
}

/// Draw a tab's query box in a theme, and hand back its lines and the buffer they are in
///
/// # Arguments
///
/// * `tab` - The tab
/// * `width` - How wide the box is
/// * `menu` - Whether its completion menu is drawn over it
fn draw(tab: &Tab<SchemaDbClient>, width: u16, menu: bool) -> (Vec<String>, ratatui::buffer::Buffer) {
    let height = TabQueryBar::height(Some(tab), width);
    let mut terminal = Terminal::new(TestBackend::new(width, height + 8)).expect("a terminal");
    terminal
        .draw(|frame| {
            let area = Rect::new(0, 0, width, height);
            let cursor = TabQueryBar::new().render(frame, area, Some(tab), true, &Theme::default());
            if menu {
                CompletionMenu::new().render(frame, cursor.expect("a cursor"), tab, &Theme::default());
            }
        })
        .expect("it draws");
    let buffer = terminal.backend().buffer().clone();
    let lines = (0..height).map(|y| (0..width).map(|x| buffer[(x, y)].symbol()).collect()).collect();
    (lines, buffer)
}

/// A tab whose query box holds a query
///
/// # Arguments
///
/// * `query` - The query
fn typed(query: &str) -> Tab<SchemaDbClient> {
    let mut tab = Tab::new("test");
    for next in query.chars() {
        tab.type_char(next);
    }
    tab
}

/// The bottom rule of the box a query is typed in
///
/// # Arguments
///
/// * `query` - The query
/// * `width` - How wide the box is
fn rule(query: &str, width: u16) -> String {
    draw(&typed(query), width, false).0.pop().expect("a bottom rule")
}

/// A `SELECT` that names no partition, or part of a key, says which field it needs, and nothing once it has it
#[test]
fn a_select_without_its_partition_key_says_which() {
    for query in [
        "SELECT * FROM Film",
        "select * from Film where ",
        "SELECT * FROM Film WHERE title = 'Heat'",
        // a name alone gives no value, nor does one with nothing after its operator
        "SELECT * FROM Film WHERE id",
        "SELECT * FROM Film WHERE id = ",
        "SELECT * FROM Film WHERE id IN (",
        // a partition is found by its exact key
        "SELECT * FROM Film WHERE id > 5",
        // and a key that is only written in a string is none
        "SELECT * FROM Film WHERE title = 'id = 5'",
    ] {
        assert_eq!(needs(query), ["id"], "{query}");
    }
    for query in ["SELECT * FROM Film WHERE id = 5", "SELECT * FROM Film WHERE title = 'a' AND id IN (5, 6) LIMIT 1;"] {
        assert!(needs(query).is_empty(), "{query}");
    }
    // a key of two fields needs both, and a sort key is named whole or not at all
    assert_eq!(needs("SELECT * FROM Seat WHERE "), ["cinema", "screen"]);
    assert_eq!(needs("SELECT * FROM Seat WHERE cinema = 1"), ["screen"]);
    assert_eq!(needs("SELECT COUNT(*) FROM Seat WHERE cinema = 1"), ["screen"]);
    assert_eq!(needs("SELECT * FROM Seat WHERE cinema = 1 AND screen = 2 AND row = 'a'"), ["number"]);
    assert!(needs("SELECT * FROM Seat WHERE cinema = 1 AND screen = 2").is_empty());
}

/// Each kind of statement names the fields it may name, each once, by its roles there and with its type
#[test]
fn each_field_is_named_once_by_role_with_its_type() {
    let cases: [(&str, &[&str]); 8] = [
        ("SELECT * FROM Film", &["partition id u64", "filter title String", "filter watched bool"]),
        (
            "SELECT SUM(score) FROM Film",
            &["partition id u64", "filter title String", "filter watched bool", "aggregate score f64"],
        ),
        ("SCAN Film", &["filter title String", "filter watched bool", "is note String"]),
        (
            "SCAN SUM(score) FROM Film",
            &["filter title String", "filter watched bool", "aggregate score f64", "is note String"],
        ),
        ("SCAN Reading UNDER ", &["place sensor u64", "order desc day u32", "order desc minute u32"]),
        (
            "UPDATE Film SET ",
            &["partition id u64", "update title String", "update overview String", "if watched bool", "if score f64", "if note String"],
        ),
        (
            "DELETE FROM Seat",
            &["partition cinema u64", "partition screen u32", "sort row String", "sort number u32", "if taken_by String"],
        ),
        (
            "INSERT INTO Film (",
            &[
                "partition id u64",
                "filter watched bool",
                "filter update title String",
                "update overview String",
                "aggregate score f64",
                "note String",
            ],
        ),
    ];
    for (query, expected) in cases {
        assert_eq!(fields(query), expected, "{query}");
        // no field is there twice, whatever roles it has
        let mut names: Vec<&str> = hint(query).fields.iter().map(|field| field.column.name).collect();
        let all = names.len();
        names.sort_unstable();
        names.dedup();
        assert_eq!(names.len(), all, "{query}");
    }
    // and each is drawn as it is named
    assert!(rule("SELECT * FROM Film", 100).contains(" Film · needs id · partition id u64 · filter title String, watched bool "));
    assert!(rule("INSERT INTO Film (", 180).contains("aggregate score f64 · note String?"));
}

/// A statement needs something exactly where the binder refuses it for leaving something out
#[test]
fn the_hint_agrees_with_the_binder() {
    // whole statements that bind
    for query in [
        "SELECT * FROM Film WHERE id = 1",
        "SELECT * FROM Film WHERE id = 1 OR id = 2",
        "SELECT * FROM Film WHERE title = 'WHERE id' AND id IN (1, 2)",
        "SELECT * FROM Seat WHERE screen = 1 AND cinema = 2",
        "SELECT * FROM Seat WHERE screen = 1 AND cinema = 2 AND number = 3 AND row = 'a' LIMIT 4",
        "SCAN Film",
        "SCAN Film WHERE watched = true LIMIT 5",
        "SCAN Film WHERE note IS NOT NULL AND watched = true",
        "SCAN FilmTitle FROM Film WHERE watched = true LIMIT 5",
        "SCAN COUNT(*), AVG(score) FROM Film WHERE title = 'x' GROUP BY watched",
        "SCAN COUNT(*) FROM Film GROUP BY watched, title",
        "SCAN Reading UNDER sensor = 7",
        "SCAN Reading UNDER sensor = 7 FROM day = 2, minute = 3 TO day = 1, minute = 0 ROWS LIMIT 9",
        "INSERT INTO Film (id, title, watched, overview, score) VALUES (1, 'a', false, 'b', 1.5)",
        "INSERT INTO Seat (cinema, screen, row, number) VALUES (1, 2, 'a', 3) IF NOT EXISTS",
        "UPDATE Film SET title = 'a', overview = 'b' WHERE id = 1 IF watched = true",
        "DELETE FROM Seat WHERE cinema = 1 AND screen = 2 AND row = 'a' AND number = 3 IF taken_by = null",
    ] {
        if let Err(error) = Statement::<SchemaDbClient>::parse(query) {
            panic!("`{query}` was refused: {}", error.message);
        }
        assert!(needs(query).is_empty(), "{query}: {:?}", needs(query));
    }
    // and whole ones that are refused for what they leave out, which is what the hint names
    for (query, left) in [
        ("SELECT * FROM Film WHERE watched = true", vec!["id"]),
        ("SELECT * FROM Seat WHERE cinema = 1", vec!["screen"]),
        ("SELECT * FROM Seat WHERE cinema = 1 AND screen = 2 AND number = 3", vec!["row"]),
        ("SCAN Reading UNDER sensor = 7 FROM day = 2", vec!["minute"]),
        ("SCAN Reading UNDER sensor = 7 TO minute = 2", vec!["day"]),
        ("INSERT INTO Film (id, title, watched, overview) VALUES (1, 'a', false, 'b')", vec!["score"]),
        ("UPDATE Seat SET taken_by = 'me' WHERE cinema = 1 AND row = 'a' AND number = 3", vec!["screen"]),
        ("DELETE FROM Seat WHERE cinema = 1 AND screen = 2 AND row = 'a'", vec!["number"]),
    ] {
        let refused = Statement::<SchemaDbClient>::parse(query).err().unwrap_or_else(|| panic!("`{query}` bound"));
        assert_eq!(needs(query), left, "{query}");
        // the binder names it too, but for a partition key of one field
        assert!(refused.message.contains(left[0]) || refused.message.contains("Missing partition key"), "{}", refused.message);
    }
    // an update that sets nothing is not whole, and says so
    assert_eq!(needs("UPDATE Film "), ["a field to SET", "id"]);
}

/// A statement of no table, of a table there is not, or of what has no fields, has no hint
#[test]
fn what_names_no_table_has_no_hint() {
    let generated = SchemaDbClient::served().generated[0].0;
    for query in ["", "SEL", "SELECT * FROM", "SELECT * FROM Fil", "LIST Posters", "SHOW LARGEST PARTITIONS OF Film ", "SCAN COUNT(", "SOURCE ./a", "'", "= = ="] {
        assert_eq!(schema_hint::<SchemaDbClient>(query), None, "{query}");
    }
    assert_eq!(schema_hint::<SchemaDbClient>(&format!("SELECT * FROM {generated} WHERE ")), None);
}

/// A query cut anywhere, with characters of any width in it, is read without a panic
#[test]
fn a_query_cut_anywhere_is_read() {
    for query in [
        "SELECT * FROM Film WHERE title = 'é日本''s' AND id IN (1, -2) LIMIT 3;",
        "INSERT INTO Film (id, title) VALUES (1, ['é', {'a': 日}]) IF NOT EXISTS",
        "SCAN COUNT(DISTINCT title), SUM(score) FROM Film WHERE title >= 'é' GROUP BY title",
        "WATCH 5s SCAN Reading UNDER sensor = 7 FROM day = 1 TO day = 2",
    ] {
        for (at, _) in query.char_indices() {
            let _ = schema_hint::<SchemaDbClient>(&query[..at]);
            let _ = schema_hint::<SchemaDbClient>(&query[at..]);
            // nor does drawing it, in a box of next to no width either
            let tab = typed(&query[..at]);
            for width in [1, 3, 4, 9, 30] {
                draw(&tab, width, false);
            }
        }
    }
}

/// The line follows the query as it is typed, and the box is no taller for it
#[test]
fn the_line_follows_the_query() {
    assert!(!rule("SELECT * FROM ", 80).contains("Film"));
    assert!(rule("SELECT * FROM Film ", 80).contains(" Film · needs id · "));
    let given = rule("SELECT * FROM Film WHERE id = 5", 80);
    assert!(given.contains(" Film · partition id u64 · "), "{given}");
    // the box is a row of text between two rules, with a hint and without
    for query in ["SELECT", "SELECT * FROM Film"] {
        assert_eq!(TabQueryBar::height(Some(&typed(query)), 80), 3);
    }
    // the statement an EXPLAIN or a WATCH is of is the one that is hinted
    for query in ["EXPLAIN SELECT * FROM Film", "WATCH SELECT * FROM Film", "WATCH 5s SELECT * FROM Film"] {
        assert!(rule(query, 80).contains(" Film · needs id · "), "{query}");
    }
    // a cluster tab's line is an operation, whatever it reads like
    let mut tab = typed("SELECT * FROM Film");
    tab.kind = TabKind::Cluster;
    assert!(!draw(&tab, 80, false).0.concat().contains("needs"));
}

/// A SCAN of rows names its table's projections before its fields, until it names one or goes on to a clause
/// ([F197](../../docs/src/features/shql-scan-projection.md))
#[test]
fn a_scan_names_its_tables_projections() {
    for query in ["SCAN Film", "SCAN Film ", "scan Film WHE", "WATCH 5s SCAN Film"] {
        assert!(rule(query, 100).contains(" Film · as FilmTitle · filter title String, "), "{query}: {}", rule(query, 100));
    }
    // they are seen where the fields are not
    assert!(rule("SCAN Film", 34).contains(" Film · as FilmTitle +3 "), "{}", rule("SCAN Film", 34));
    // one that names a projection says the fields it may filter by, whether or not the projection has them
    let named = hint("SCAN FilmTitle FROM Film ");
    assert_eq!((named.table, named.projections.len()), ("Film", 0));
    assert_eq!(fields("SCAN FilmTitle FROM Film WHERE "), fields("SCAN Film WHERE "));
    // and no other statement may be given one there, nor a table that has none
    for query in [
        "SCAN Film WHERE ",
        "SCAN Film LIMIT ",
        "SCAN COUNT(*) FROM Film",
        "SELECT * FROM Film",
        "DELETE FROM Film",
        "UPDATE Film",
        "SCAN Seat",
        "SCAN Reading UNDER ",
    ] {
        assert!(hint(query).projections.is_empty(), "{query}");
    }
    // nothing is said of a projection whose table is yet to be named
    assert_eq!(schema_hint::<SchemaDbClient>("SCAN FilmTitle "), None);
}

/// Where there is no room whole fields are left out from the end and counted, and what is needed is kept
#[test]
fn a_narrow_box_leaves_out_whole_fields() {
    assert!(rule("SELECT * FROM Film WHERE ", 52).contains(" Film · needs id · partition id u64 +2 "));
    assert!(rule("SELECT * FROM Film WHERE ", 30).contains(" Film · needs id +3 "));
    // the count is right at every width, and nothing is drawn over the corners
    for width in 24..120u16 {
        let rule = rule("SELECT * FROM Film WHERE ", width);
        let drawn = ["id u64", "title String", "watched bool"].iter().filter(|field| rule.contains(*field)).count();
        let counted = (1..=3).find(|left| rule.contains(&format!(" +{left} "))).unwrap_or(0);
        assert_eq!(drawn + counted, 3, "{width}: {rule}");
        assert!(rule.starts_with('└') && rule.ends_with('┘'), "{width}: {rule}");
    }
    // many needs are counted past the first few
    assert!(rule("INSERT INTO Film (", 100).contains(" Film · needs id, title, watched +2 · "));
    // narrower still, the line is cut
    assert!(rule("SELECT * FROM Film", 16).contains('…'));
}

/// What is needed is seen beside an open menu, and is drawn as what is to be looked at
#[test]
fn what_is_needed_is_seen_beside_the_menu() {
    let tab = typed("SELECT * FROM Film WHERE ");
    assert!(tab.completion.is_open());
    let (lines, buffer) = draw(&tab, 80, true);
    let bottom = lines.last().expect("a bottom rule");
    assert!(bottom.contains(" Film · needs id"), "{bottom}");
    // each part in its role's colour, a field already named muted
    let theme = Theme::default();
    let at = |lines: &[String], what: &str| {
        let bottom = lines.last().expect("a bottom rule");
        let before = bottom.find(what).unwrap_or_else(|| panic!("no `{what}` in {bottom}"));
        u16::try_from(bottom[..before].chars().count()).expect("it is on the screen")
    };
    let colour = |role: Role| theme.fg(role).fg.unwrap_or(Color::Reset);
    assert_eq!(buffer[(at(&lines, "needs"), 2)].fg, colour(Role::Warning));
    let (lines, buffer) = draw(&typed("SELECT * FROM Film WHERE title = 'a'"), 100, false);
    assert_eq!(buffer[(at(&lines, "id u64"), 2)].fg, colour(Role::PartitionKey));
    assert_eq!(buffer[(at(&lines, "watched"), 2)].fg, colour(Role::Filter));
    assert_eq!(buffer[(at(&lines, "title"), 2)].fg, colour(Role::Muted));
}
