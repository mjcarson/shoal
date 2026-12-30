//! Tests for what the completion menu offers in a statement other than a SELECT, and when it stays shut
//!
//! What is offered is held to the parser both ways: a statement that runs is typed a token at a time and each of its tokens has to be
//! offered, and nothing that is offered is a mistake once it is taken.

use deepsize2::DeepSizeOf;
use rkyv::{Archive, Deserialize, Serialize};
use shoal::{ShoalProjection, ShoalSortedTable, ShoalUnsortedTable};
use shoalctl::components::{Statement, Tab, mistake};

/// A table of one partition field, with fields of each role a scan may name
#[derive(Debug, Archive, Serialize, Deserialize, Clone, ShoalUnsortedTable, PartialEq, DeepSizeOf)]
#[rkyv(derive(Debug))]
#[shoal_table(db = "MenuDb")]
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
    /// What it was given, which a scan can sum
    #[shoal(aggregate)]
    pub score: f64,
    /// Its genres, which are no key a scan can group by
    pub genres: Vec<String>,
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

/// A sorted table with a field of its own to sum, and one named as a film's is
#[derive(Debug, Archive, Serialize, Deserialize, Clone, ShoalSortedTable, PartialEq, DeepSizeOf)]
#[rkyv(derive(Debug))]
#[shoal_table(db = "MenuDb")]
pub struct Review {
    /// The film it is of
    #[shoal(partition)]
    pub film: u64,
    /// Who wrote it
    #[shoal(sort)]
    pub critic: String,
    /// What they gave it
    #[shoal(aggregate)]
    pub score: f64,
    /// How many found it of use
    #[shoal(aggregate)]
    pub votes: u32,
}

/// A reading's value alone, whose table declares an order
#[derive(Debug, Archive, Serialize, Deserialize, Clone, ShoalProjection, PartialEq, DeepSizeOf)]
#[rkyv(derive(Debug))]
#[shoal_projection(table = "Reading")]
pub struct ReadingValue {
    /// The reading
    pub value: f64,
}

/// A table that declares an order of two fields
#[derive(Debug, Archive, Serialize, Deserialize, Clone, ShoalUnsortedTable, PartialEq, DeepSizeOf)]
#[rkyv(derive(Debug))]
#[shoal_table(db = "MenuDb", spread = 1)]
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

/// A table with an optional field that is a filter and one of no role
#[derive(Debug, Archive, Serialize, Deserialize, Clone, ShoalUnsortedTable, PartialEq, DeepSizeOf)]
#[rkyv(derive(Debug))]
#[shoal_table(db = "MenuDb")]
pub struct Notice {
    /// The partition key
    #[shoal(partition)]
    pub id: u64,
    /// What it says, if anything, which has no role
    pub note: Option<String>,
    /// What it is tagged, if it is
    #[shoal(filter)]
    pub tagged: Option<String>,
}

/// Names the bucket the films' posters are in
pub struct Posters;

/// Names the bucket the films' stills are in
pub struct Stills;

/// The schema these tests type statements of
#[shoal::db(client)]
pub struct MenuDb {
    /// The films
    #[shoal(projections(FilmTitle))]
    pub film: PersistentUnsortedTable<Film, FileSystem>,
    /// The reviews
    pub review: PersistentSortedTable<Review, FileSystem>,
    /// The readings
    #[shoal(projections(ReadingValue))]
    pub reading: PersistentUnsortedTable<Reading, FileSystem>,
    /// The notices
    pub notice: PersistentUnsortedTable<Notice, FileSystem>,
    /// The films' posters
    pub posters: Bucket<Posters>,
    /// The films' stills
    pub stills: Bucket<Stills>,
}

/// A tab whose query box holds a query with the cursor somewhere in it
///
/// # Arguments
///
/// * `query` - The query, with a `|` where the cursor is, or none for its end
/// * `forced` - Whether the menu is asked for, rather than opened by typing
fn tab(query: &str, forced: bool) -> Tab<MenuDbClient> {
    let mut tab = Tab::<MenuDbClient>::new("test");
    tab.query_cursor = query.find('|').unwrap_or(query.len());
    tab.query = query.replace('|', "");
    tab.refresh_completions(forced);
    tab
}

/// Each thing the menu offers once it is asked for, by its text
///
/// # Arguments
///
/// * `query` - The query, with a `|` where the cursor is, or none for its end
fn asked(query: &str) -> Vec<String> {
    tab(query, true).completion.items().iter().map(|item| item.text.clone()).collect()
}

/// What the menu says of a thing it offers
///
/// # Arguments
///
/// * `query` - The query
/// * `text` - The thing
fn said(query: &str, text: &str) -> String {
    let tab = tab(query, true);
    let found = tab.completion.items().iter().find(|item| item.text == text);
    found.unwrap_or_else(|| panic!("no {text} after `{query}`")).detail.clone()
}

/// The aggregates a scan may ask, as the menu spells them
const FUNCTIONS: [&str; 6] = ["COUNT(", "SUM(", "MIN(", "MAX(", "AVG(", "APPROX_COUNT_DISTINCT("];

/// A SCAN offers the tables and the aggregates, and an aggregate the fields it may be of
#[test]
fn a_scan_offers_its_aggregates_and_their_fields() {
    // a table is the commoner, so it is first, and no table a bucket generated is among them
    let mut sources = vec!["Film", "Review", "Reading", "Notice", "FilmTitle", "ReadingValue"];
    sources.extend(FUNCTIONS);
    assert_eq!(asked("SCAN "), sources);
    assert_eq!(asked("scan su").first().map(String::as_str), Some("sum("));
    // the table comes after its aggregates, so until it is there every table's fields are offered, each once
    for function in ["SUM", "MIN", "MAX", "AVG"] {
        assert_eq!(asked(&format!("SCAN {function}(")), ["score", "votes"], "{function}");
    }
    assert_eq!(said("SCAN SUM(", "score"), "f64 of Film, Review");
    assert_eq!(said("SCAN SUM(", "votes"), "u32 of Review");
    // an aggregate that is taken opens its paren, with its fields in the menu at once
    let mut taken = tab("SCAN su", false);
    taken.accept_completion();
    assert_eq!(taken.query, "SCAN sum(");
    assert_eq!(taken.completion.selected().map(|item| item.text.as_str()), Some("score"));
    // once the table is named, only its own fields are
    assert_eq!(asked("SCAN SUM(|) FROM Film"), ["score"]);
    assert_eq!(said("SCAN SUM(|) FROM Film", "score"), "aggregate f64");
    assert_eq!(asked("SCAN COUNT(*), MAX(vo|te) FROM Review WHERE"), ["votes"]);
    // a count takes a star or any field, and a distinct one a field whose values can be told apart
    assert_eq!(asked("SCAN COUNT(|) FROM Film"), ["*", "DISTINCT", "id", "title", "watched", "score", "genres"]);
    assert_eq!(asked("SCAN COUNT(DISTINCT |) FROM Film"), ["id", "title", "watched", "score"]);
    assert_eq!(asked("SCAN APPROX_COUNT_DISTINCT(|) FROM Film"), ["id", "title", "watched", "score"]);
    // the end of one, and another
    assert_eq!(asked("SCAN COUNT(id "), [")", ","]);
    assert_eq!(asked("SCAN SUM(score "), [")"]);
    assert_eq!(asked("SCAN SUM(score) "), ["FROM", ","]);
    assert_eq!(asked("SCAN SUM(score), "), FUNCTIONS);
    // only the tables that have what was asked of them, or all where none has
    assert_eq!(asked("SCAN SUM(score) FROM "), ["Film", "Review"]);
    assert_eq!(asked("SCAN SUM(score), AVG(votes) FROM "), ["Review"]);
    assert_eq!(asked("SCAN COUNT(*) FROM "), ["Film", "Review", "Reading", "Notice"]);
    assert_eq!(asked("SCAN SUM(bogus) FROM "), ["Film", "Review", "Reading", "Notice"]);
    // what may follow the table of each kind of scan
    assert_eq!(asked("SCAN Film "), ["WHERE", "LIMIT"]);
    assert_eq!(asked("SCAN Reading "), ["WHERE", "UNDER", "LIMIT"]);
    assert_eq!(asked("SCAN COUNT(*) FROM Film "), ["WHERE", "GROUP"]);
    // a filter names filter fields alone, each once but after an OR, which joins one field
    assert_eq!(asked("SCAN Film WHERE "), ["title", "watched"]);
    assert_eq!(asked("SCAN Film WHERE title "), ["=", "IN"]);
    assert_eq!(asked("SCAN Film WHERE watched = "), ["true", "false"]);
    assert_eq!(asked("SCAN Film WHERE watched IN (true "), [",", ")"]);
    assert_eq!(asked("SCAN Film WHERE watched = true "), ["AND", "OR", "LIMIT"]);
    assert_eq!(asked("SCAN Film WHERE watched = true AND "), ["title"]);
    assert_eq!(asked("SCAN Film WHERE watched = true OR "), ["watched"]);
    assert_eq!(asked("SCAN Film WHERE watched = true AND title = 'a' "), ["OR", "LIMIT"]);
    assert_eq!(asked("SCAN COUNT(*) FROM Film WHERE watched = true "), ["AND", "OR", "GROUP"]);
    // what its aggregates are grouped by
    assert_eq!(asked("SCAN COUNT(*) FROM Film GROUP "), ["BY"]);
    assert_eq!(asked("SCAN COUNT(*) FROM Film GROUP BY "), ["id", "title", "watched", "score"]);
    // whatever its filter names, and another until every one that can be is named
    assert_eq!(asked("SCAN COUNT(*) FROM Film WHERE title = 'a' GROUP BY "), ["id", "title", "watched", "score"]);
    assert_eq!(asked("SCAN COUNT(*) FROM Film GROUP BY title "), [","]);
    assert_eq!(asked("SCAN COUNT(*) FROM Film GROUP BY title, "), ["id", "watched", "score"]);
    assert!(asked("SCAN COUNT(*) FROM Film GROUP BY title, id, score, watched ").is_empty());
}

/// A SCAN offers the schema's projections after its tables, then the table that has the one it names, and that table's clauses but an order's
/// ([F197](../../docs/src/features/shql-scan-projection.md))
#[test]
fn a_scan_offers_projections_and_the_table_each_is_of() {
    assert_eq!(asked("SCAN Film"), ["Film", "FilmTitle"]);
    assert_eq!(said("SCAN ", "FilmTitle"), "projection of Film");
    assert_eq!(said("SCAN ", "ReadingValue"), "projection of Reading");
    // a projection names no table, so its FROM is all that may follow it
    assert_eq!(asked("SCAN FilmTitle "), ["FROM"]);
    assert_eq!(asked("scan FilmTitle f"), ["from"]);
    assert!(tab("SCAN FilmTitle ", false).completion.is_open());
    // and only the table that has it after that
    assert_eq!(asked("SCAN FilmTitle FROM "), ["Film"]);
    assert_eq!(asked("SCAN ReadingValue FROM "), ["Reading"]);
    // whose clauses are a scan's, but for the order's, which hands out no projection
    assert_eq!(asked("SCAN FilmTitle FROM Film "), ["WHERE", "LIMIT"]);
    assert_eq!(asked("SCAN ReadingValue FROM Reading "), ["WHERE", "LIMIT"]);
    assert_eq!(asked("SCAN FilmTitle FROM Film WHERE "), ["title", "watched"]);
    assert_eq!(asked("SCAN FilmTitle FROM Film WHERE watched = true "), ["AND", "OR", "LIMIT"]);
}

/// A scan offers a null test after an optional field, of any role, and nothing else after one that is no filter
/// ([F196](../../docs/src/features/null-tests.md))
#[test]
fn a_scan_offers_null_tests_of_optional_fields() {
    // the filter fields first, which are compared too
    assert_eq!(asked("SCAN Notice WHERE "), ["tagged", "note"]);
    assert_eq!(said("SCAN Notice WHERE ", "note"), "Option<String>");
    assert_eq!(asked("SCAN Notice WHERE tagged "), ["=", "IN", "IS"]);
    assert_eq!(asked("SCAN Notice WHERE note "), ["IS"]);
    assert_eq!(asked("SCAN Notice WHERE note IS "), ["NULL", "NOT"]);
    assert_eq!(asked("scan Notice where note is n"), ["null", "not"]);
    assert_eq!(asked("SCAN Notice WHERE note IS NOT "), ["NULL"]);
    // it is its field's only condition, so no OR follows it
    assert_eq!(asked("SCAN Notice WHERE note IS NULL "), ["AND", "LIMIT"]);
    assert_eq!(asked("SCAN Notice WHERE note IS NULL AND "), ["tagged"]);
    assert_eq!(asked("SCAN Notice WHERE note IS NULL AND tagged IS NOT NULL "), ["LIMIT"]);
    assert_eq!(asked("SCAN Notice WHERE tagged = 'a' "), ["AND", "OR", "LIMIT"]);
    assert_eq!(asked("SCAN COUNT(*) FROM Notice WHERE note IS NULL "), ["AND", "GROUP"]);
    // a field that always has a value is offered none, nor is any in a SELECT
    assert_eq!(asked("SCAN Film WHERE title "), ["=", "IN"]);
    assert_eq!(asked("SELECT * FROM Notice WHERE tagged "), ["=", "IN"]);
    assert_eq!(asked("SELECT COUNT(*) FROM Notice WHERE tagged "), ["=", "IN"]);
}

/// A SELECT offers the aggregates of a total after its star, and from its table on what a SELECT of rows is offered but a LIMIT
/// ([F195](../../docs/src/features/partition-totals.md))
#[test]
fn a_select_offers_its_aggregates_and_their_fields() {
    let offered = asked("SELECT ");
    assert_eq!(offered.first().map(String::as_str), Some("*"));
    // nothing is estimated of a partition, nor counted of a field
    let totals = &FUNCTIONS[..5];
    assert_eq!(offered[offered.len() - 5..], *totals);
    assert_eq!(asked("SELECT COUNT("), ["*"]);
    assert_eq!(asked("SELECT SUM(|) FROM Film"), ["score"]);
    assert_eq!(asked("SELECT SUM(score) "), ["FROM", ","]);
    assert_eq!(asked("SELECT SUM(score), "), totals);
    assert_eq!(asked("SELECT SUM(score), AVG(votes) FROM "), ["Review"]);
    assert_eq!(asked("SELECT COUNT(*) FROM Film "), asked("SELECT * FROM Film "));
    assert_eq!(asked("SELECT COUNT(*) FROM Film WHERE "), asked("SELECT * FROM Film WHERE "));
    assert_eq!(asked("SELECT COUNT(*) FROM Film WHERE id = 1 "), ["AND", "OR", ";"]);
}

/// A LIST offers the schema's buckets and none of its tables
#[test]
fn a_list_offers_buckets_and_no_table() {
    assert_eq!(asked("LIST "), ["Posters", "Stills"]);
    assert_eq!(asked("list sti"), ["Stills"]);
    assert_eq!(asked("LIST Posters "), ["LIMIT"]);
    assert!(asked("LIST Posters LIMIT 5 ").is_empty());
    // and a table's statement offers no bucket
    assert!(asked("SCAN Post").is_empty());
}

/// A SHOW offers what it may rank by and the schema's tables, and a window to the busiest alone
#[test]
fn a_show_offers_its_rankings_and_tables() {
    assert_eq!(asked("SHOW "), ["LARGEST", "BUSIEST"]);
    assert_eq!(asked("show b"), ["busiest"]);
    assert_eq!(asked("SHOW LARGEST "), ["PARTITIONS"]);
    assert_eq!(asked("SHOW LARGEST PARTITIONS "), ["OF"]);
    // no table a bucket generated is among them, as a scan has none
    assert_eq!(asked("SHOW LARGEST PARTITIONS OF "), ["Film", "Review", "Reading", "Notice"]);
    assert_eq!(asked("SHOW LARGEST PARTITIONS OF Film "), ["LIMIT"]);
    assert_eq!(asked("SHOW BUSIEST PARTITIONS OF Film "), ["OVER", "LIMIT"]);
    assert_eq!(asked("SHOW BUSIEST PARTITIONS OF Film OVER 5s "), ["LIMIT"]);
    assert!(asked("SHOW BUSIEST PARTITIONS OF Film OVER 5s LIMIT 3 ").is_empty());
}

/// An UNDER offers the fields that place a table's rows, and a FROM and a TO those that order them
#[test]
fn an_ordered_scan_offers_placement_then_order_fields() {
    assert_eq!(asked("SCAN Reading UNDER "), ["sensor"]);
    assert_eq!(said("SCAN Reading UNDER ", "sensor"), "partition place u64");
    assert_eq!(asked("SCAN Reading UNDER sensor "), ["="]);
    // a clause goes on only once it is given each of its fields
    assert_eq!(asked("SCAN Reading UNDER sensor = 7 "), ["FROM", "TO", "ROWS", "LIMIT"]);
    for (clause, after) in [("FROM", &["TO", "ROWS", "LIMIT"][..]), ("TO", &["ROWS", "LIMIT"])] {
        let typed = format!("SCAN Reading UNDER sensor = 7 {clause} ");
        assert_eq!(asked(&typed), ["day", "minute"]);
        assert_eq!(asked(&format!("{typed}minute = 2 ")), [","]);
        assert_eq!(asked(&format!("{typed}minute = 2, ")), ["day"]);
        assert_eq!(asked(&format!("{typed}minute = 2, day = 1 ")), after);
    }
    assert_eq!(asked("SCAN Reading UNDER sensor = 7 ROWS "), ["LIMIT"]);
}

/// Statements that run, a token at a time, those the schema has no say in left to be typed
const TOKENS: &[&[&str]] = &[
    &["SCAN", "Film"],
    &["SCAN", "FilmTitle", "FROM", "Film", "WHERE", "watched", "=", "true", "AND", "title", "IN", "(", "'a'", ")", "LIMIT", "5"],
    &["SCAN", "Film", "WHERE", "watched", "=", "true", "OR", "watched", "=", "false", "AND", "title", "IN", "(", "'a'", ",", "'b'", ")", "LIMIT", "5"],
    &["SCAN", "COUNT(", "*", ")", ",", "AVG(", "score", ")", "FROM", "Film", "WHERE", "title", "=", "'x'", "GROUP", "BY", "watched"],
    &["SCAN", "COUNT(", "DISTINCT", "title", ")", ",", "APPROX_COUNT_DISTINCT(", "id", ")", ",", "COUNT(", "genres", ",", "id", ")", "FROM", "Film"],
    &["SCAN", "MIN(", "votes", ")", ",", "MAX(", "votes", ")", ",", "SUM(", "score", ")", "FROM", "Review", "GROUP", "BY", "critic"],
    &["SCAN", "Reading", "UNDER", "sensor", "=", "7", "LIMIT", "9"],
    &[
        "SCAN", "Reading", "UNDER", "sensor", "=", "7", "FROM", "day", "=", "2", ",", "minute", "=", "3", "TO", "day", "=", "1", ",", "minute", "=", "0",
        "ROWS", "LIMIT", "9",
    ],
    &["SCAN", "Reading", "UNDER", "sensor", "=", "7", "TO", "day", "=", "1", ",", "minute", "=", "0", "ROWS"],
    &["SCAN", "Notice", "WHERE", "note", "IS", "NOT", "NULL", "AND", "tagged", "IS", "NULL", "LIMIT", "5"],
    &["SCAN", "COUNT(", "*", ")", "FROM", "Notice", "WHERE", "tagged", "IS", "NOT", "NULL", "GROUP", "BY", "note"],
    &["LIST", "Posters", "LIMIT", "100"],
    &["SHOW", "LARGEST", "PARTITIONS", "OF", "Film", "LIMIT", "5"],
    &["SHOW", "BUSIEST", "PARTITIONS", "OF", "Review", "OVER", "5s", "LIMIT", "5"],
    &["SELECT", "*", "FROM", "Film", "WHERE", "id", "=", "1", "AND", "title", "=", "'a'", "LIMIT", "3"],
    &["DELETE", "FROM", "Film", "WHERE", "id", "=", "1", "IF", "watched", "=", "true", "AND", "title", "=", "'a'"],
];

/// Every token of a statement that runs is offered in its turn, and nothing offered there is a mistake
#[test]
fn what_is_offered_is_taken() {
    let mut wrong = Vec::new();
    for tokens in TOKENS {
        let mut typed = String::new();
        for token in *tokens {
            let offers = asked(&typed);
            // a string is offered as the quote that opens it, and a number is anybody's
            let wanted = if token.starts_with('\'') { "'" } else { token };
            if !token.starts_with(|c: char| c.is_ascii_digit()) && !offers.iter().any(|offer| offer == wanted) {
                wrong.push(format!("`{typed}` offers {offers:?} and not {token}"));
            }
            // a projection is offered before its table is known, so a SELECT may be offered another table's
            for offer in offers.iter().filter(|_| tokens[0] != "SELECT") {
                let taken = format!("{typed}{offer} ");
                if let Some(error) = mistake::<MenuDbClient>(&taken, taken.len()) {
                    wrong.push(format!("`{taken}` is offered and wrong: {}", error.message));
                }
            }
            typed.push_str(token);
            typed.push(' ');
        }
        if let Err(error) = Statement::<MenuDbClient>::parse(&typed) {
            wrong.push(format!("`{typed}` does not run: {}", error.message));
        }
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
}

/// A statement that runs as it stands opens no menu, so Enter runs it, and one that is asked for still opens
#[test]
fn a_statement_that_runs_keeps_the_menu_shut() {
    for whole in [
        "SCAN Film",
        "SCAN Film WHERE watched = true",
        "SCAN FilmTitle FROM Film",
        "SCAN FilmTitle FROM Film WHERE watched = true",
        "SCAN COUNT(*) FROM Film",
        "SCAN Notice WHERE note IS NOT NULL",
        "SCAN COUNT(*) FROM Film GROUP BY title",
        "SCAN Reading UNDER sensor = 7",
        "SCAN Reading UNDER sensor = 7 ROWS",
        "LIST Posters",
        "SHOW LARGEST PARTITIONS OF Film",
        "SHOW BUSIEST PARTITIONS OF Film OVER 5s",
        "SELECT * FROM Film WHERE id = 1",
        "SELECT * FROM Film WHERE id = 1 AND watched = true",
        "SELECT COUNT(*) FROM Film WHERE id = 1",
        "DELETE FROM Film WHERE id = 1 IF watched = true",
        "WATCH 5s SCAN Film",
    ] {
        for typed in [whole.to_owned(), format!("{whole} ")] {
            assert!(!tab(&typed, false).completion.is_open(), "after `{typed}`");
        }
    }
    // a word begun after it opens the menu, as asking for it does
    assert!(tab("SCAN Film w", false).completion.is_open());
    assert_eq!(asked("SCAN Film "), ["WHERE", "LIMIT"]);
    assert_eq!(asked("DELETE FROM Film WHERE id = 1 "), ["IF"]);
    assert_eq!(asked("SELECT * FROM Film WHERE id = 1 "), ["AND", "OR", "LIMIT", ";"]);
    // one that lacks something opens it still
    assert!(tab("SELECT * FROM Film WHERE title = 'a' ", false).completion.is_open());
    assert!(tab("SCAN Reading UNDER sensor = 7 FROM day = 1 ", false).completion.is_open());
    // and one that is wrong is left for Enter to say why
    assert!(!tab("SCAN Flim ", false).completion.is_open());
}
