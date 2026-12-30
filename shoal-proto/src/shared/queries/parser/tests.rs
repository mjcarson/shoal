//! Tests for the SHQL query parser

use super::*;
use crate::client::ShqlParseError;

/// Parse a query and unwrap it, failing the test with the parse error if it did not parse
///
/// # Arguments
///
/// * `query` - The query to parse
fn parse(query: &str) -> ParsedSelect {
    match ParsedSelect::new(query) {
        Ok(parsed) => parsed,
        Err(error) => panic!("Failed to parse '{}': {}", query, error),
    }
}

/// Parse a query that is expected to fail and return its error message
///
/// # Arguments
///
/// * `query` - The query to parse
fn parse_err(query: &str) -> String {
    match ParsedSelect::new(query) {
        Ok(parsed) => panic!("Expected '{}' to fail but it parsed as {:?}", query, parsed),
        Err(error) => error.message,
    }
}

/// Parse a query with a single condition and return that condition
///
/// # Arguments
///
/// * `query` - The query to parse
fn parse_one(query: &str) -> WhereClause {
    // parse this query
    let mut parsed = parse(query);
    // make sure it only had a single condition
    assert_eq!(parsed.conditions.len(), 1, "expected one condition");
    // hand back the only condition
    parsed.conditions.remove(0)
}

/// Get the values a clause matched its field against, failing the test if it bounded it
///
/// # Arguments
///
/// * `clause` - The clause to read the values of
fn values_of(clause: &WhereClause) -> &[WhereValue] {
    clause
        .as_values()
        .unwrap_or_else(|| panic!("'{}' was bounded rather than matched", clause.field))
}

/// Get the range a clause bounded its field by, failing the test if it matched it
///
/// # Arguments
///
/// * `clause` - The clause to read the range of
fn range_of(clause: &WhereClause) -> &WhereRange {
    clause
        .as_range()
        .unwrap_or_else(|| panic!("'{}' was matched rather than bounded", clause.field))
}

#[test]
/// A full query with every clause parses into its parts
fn parses_a_complete_query() {
    // parse a query using every supported clause
    let parsed = parse("SELECT * FROM Movie WHERE id = 550 LIMIT 10;");
    // the table name comes from the identifier after FROM
    assert_eq!(parsed.table_name, "Movie");
    // the single where condition is kept
    assert_eq!(parsed.conditions.len(), 1);
    assert_eq!(parsed.conditions[0].field, "id");
    assert_eq!(*parsed.conditions[0].first(), Literal::Int(550));
    // and the limit is picked up
    assert_eq!(parsed.limit, Some(10));
}

#[test]
/// A statement keeps where its table was named, whatever is written before it (item 49)
fn a_statement_keeps_where_its_table_was_named() {
    for query in [
        "SELECT * FROM Movie WHERE id = 1",
        " \n select Movies   from\tMovie WHERE id = 1",
        "SELECT * FROM 映画 WHERE id = 1",
    ] {
        let parsed = parse(query);
        assert_eq!(&query[parsed.table_span.0..parsed.table_span.1], parsed.table_name, "{query}");
    }
    for query in ["SCAN Movie", "  scan  COUNT(*), SUM(Movie) FROM  Movie", "SCAN Movie UNDER id = 1"] {
        let parsed = ParsedScan::new(query).unwrap_or_else(|error| panic!("{query}: {error}"));
        assert_eq!(&query[parsed.table_span.0..parsed.table_span.1], "Movie", "{query}");
        // the last of the name, where it is written twice
        assert_eq!(parsed.table_span.0, query.rfind("Movie").expect("it is named"), "{query}");
    }
}

#[test]
/// A `SELECT` keeps where its whole `WHERE` clause was written, and none of what is around it (item 49)
fn a_select_keeps_where_its_where_clause_was_written() {
    for (query, clause) in [
        ("SELECT * FROM Movie WHERE id = 1", "WHERE id = 1"),
        (" SELECT * FROM Movie \n where id = 1  LIMIT 5;", "where id = 1"),
        ("SELECT * FROM Movie WHERE title = 'a LIMIT 1 ' ;", "WHERE title = 'a LIMIT 1 '"),
        ("SELECT * FROM Movie WHERE title = '映画' AND id IN (1, 2) ", "WHERE title = '映画' AND id IN (1, 2)"),
        ("SELECT * FROM Movie WHERE id = 1\n  OR id = 2\nLIMIT 5", "WHERE id = 1\n  OR id = 2"),
    ] {
        let parsed = parse(query);
        assert_eq!(&query[parsed.where_span.0..parsed.where_span.1], clause, "{query}");
    }
}

#[test]
/// A `SELECT` that does not parse blames the word parsing stopped at, and nothing past it (item 49)
fn a_failed_select_blames_the_word_it_stopped_at() {
    for (query, at, word) in [
        // a statement of no kind there is, wherever it begins
        ("PICK * FROM Movie WHERE id = 1", 0, "PICK"),
        (" \n PICK * FROM Movie WHERE id = 1", 3, "PICK"),
        ("映画 * FROM Movie WHERE id = 1", 0, "映画"),
        // a keyword misspelt further on
        ("SELECT * FORM Movie WHERE id = 1", 9, "FORM"),
        // what no word is, up to the next whitespace
        ("SELECT title, year FROM Movie WHERE id = 1", 12, ","),
        ("SELECT * FROM 'Movie' WHERE id = 1", 14, "'Movie'"),
        // and nothing at all where the statement only stops short
        ("SELECT *", 8, ""),
        ("SELECT * FROM ", 14, ""),
        ("", 0, ""),
    ] {
        let error = ParsedSelect::new(query).expect_err("a statement that is wrong parsed");
        assert_eq!((error.start, &query[error.start..error.end]), (at, word), "{query}");
    }
}

#[test]
/// The LIMIT clause and the trailing semicolon are both optional
fn limit_and_semicolon_are_optional() {
    // parse a query with neither a limit nor a semicolon
    let parsed = parse("SELECT * FROM Movie WHERE id = 550");
    // no limit was given so none should be set
    assert_eq!(parsed.limit, None);
    // the same query with just a semicolon still parses
    let with_semicolon = parse("SELECT * FROM Movie WHERE id = 550;");
    assert_eq!(with_semicolon.limit, None);
    assert_eq!(with_semicolon.table_name, "Movie");
}

#[test]
/// Keywords are matched without regard to case
fn keywords_are_case_insensitive() {
    // parse the same query in lower, upper, and mixed case
    let lower = parse("select * from Movie where id = 550 limit 10");
    let upper = parse("SELECT * FROM Movie WHERE id = 550 LIMIT 10");
    let mixed = parse("SeLeCt * FrOm Movie WhErE id = 550 LiMiT 10");
    // all three should produce the same table name and limit
    for parsed in [&lower, &upper, &mixed] {
        assert_eq!(parsed.table_name, "Movie");
        assert_eq!(parsed.limit, Some(10));
    }
}

#[test]
/// The AND keyword is matched without regard to case
fn and_keyword_is_case_insensitive() {
    // parse a chained query using a lowercase and
    let parsed = parse("SELECT * FROM Movie WHERE id = 1 and title = 'Alien'");
    // both conditions should have been picked up
    assert_eq!(parsed.conditions.len(), 2);
}

#[test]
/// Table names are case sensitive even though keywords are not
fn table_names_are_case_sensitive() {
    // the identifier after FROM is kept exactly as it was written
    assert_eq!(
        parse("select * from Movie where id = 1").table_name,
        "Movie"
    );
    assert_eq!(
        parse("select * from movie where id = 1").table_name,
        "movie"
    );
}

#[test]
/// Arbitrary whitespace including newlines is allowed between clauses
fn handles_newlines_and_extra_whitespace() {
    // parse a query broken across several lines with ragged spacing
    let parsed = parse(
        "  SELECT   *   FROM   Movie\n  WHERE   id   =   550\n  AND   title   =   'Alien'\n  LIMIT   10  ;  ",
    );
    // every clause should still be found
    assert_eq!(parsed.table_name, "Movie");
    assert_eq!(parsed.conditions.len(), 2);
    assert_eq!(parsed.limit, Some(10));
}

#[test]
/// Identifiers may start with an underscore and contain digits
fn parses_underscore_and_digit_identifiers() {
    // parse a query whose table and field names use underscores and digits
    let parsed = parse("SELECT * FROM _my_table2 WHERE _field2 = 1");
    // both identifiers should have come through intact
    assert_eq!(parsed.table_name, "_my_table2");
    assert_eq!(parsed.conditions[0].field, "_field2");
}

#[test]
/// Identifiers follow UAX #31, so anything Rust accepts as a name parses here
fn parses_non_ascii_identifiers() {
    // parse a query whose table and field names both start with a non ascii character
    let parsed = parse("SELECT * FROM Ünsorted WHERE café = 1");
    // both identifiers should have come through intact
    assert_eq!(parsed.table_name, "Ünsorted");
    assert_eq!(parsed.conditions[0].field, "café");
    // names that are not latin at all are identifiers too
    let parsed = parse("SELECT * FROM 映画 WHERE 題名 = '君の名は'");
    assert_eq!(parsed.table_name, "映画");
    assert_eq!(parsed.conditions[0].field, "題名");
}

#[test]
/// An identifier cannot start with a digit
fn rejects_identifiers_starting_with_a_digit() {
    // a table name starting with a digit is not a valid identifier
    let message = parse_err("SELECT * FROM 2Movie WHERE id = 1");
    assert!(
        message.contains("SELECT <projection> FROM"),
        "unexpected message: {}",
        message
    );
}

#[test]
/// String literals are single quoted and may be empty
fn parses_string_literals() {
    // a normal string literal keeps its contents without the quotes
    let condition = parse_one("SELECT * FROM Movie WHERE title = 'Alien'");
    assert_eq!(*condition.first(), Literal::String("Alien".to_string()));
    // an empty string literal is allowed
    let empty = parse_one("SELECT * FROM Movie WHERE title = ''");
    assert_eq!(*empty.first(), Literal::String(String::new()));
    // strings may contain spaces and punctuation
    let spaced = parse_one("SELECT * FROM Movie WHERE title = 'A Space Odyssey: 2001'");
    assert_eq!(
        *spaced.first(),
        Literal::String("A Space Odyssey: 2001".to_string())
    );
}

#[test]
/// Integers parse with an optional leading sign
fn parses_integer_literals() {
    // an unsigned integer
    let plain = parse_one("SELECT * FROM Movie WHERE id = 42");
    assert_eq!(plain.first().as_i64(), Some(42));
    // a negative integer
    let negative = parse_one("SELECT * FROM Movie WHERE id = -17");
    assert_eq!(negative.first().as_i64(), Some(-17));
    // an explicitly signed positive integer
    let positive = parse_one("SELECT * FROM Movie WHERE id = +100");
    assert_eq!(positive.first().as_i64(), Some(100));
}

#[test]
/// Floats parse with digits on both sides of the decimal point
fn parses_float_literals() {
    // a positive float
    let plain = parse_one("SELECT * FROM Movie WHERE rating = 8.5");
    assert_eq!(plain.first().as_f64(), Some(8.5));
    // a negative float
    let negative = parse_one("SELECT * FROM Movie WHERE rating = -0.5");
    assert_eq!(negative.first().as_f64(), Some(-0.5));
}

#[test]
/// A float may be written with an exponent, with a point or without one
fn parses_floats_with_an_exponent() {
    for (typed, float) in [
        ("1e9", 1e9),
        ("1E9", 1e9),
        ("1e+9", 1e9),
        ("2.5e-3", 2.5e-3),
        ("-1.5E+3", -1500.0),
        ("+1e0", 1.0),
        ("1e007", 1e7),
        ("1.7976931348623157e308", f64::MAX),
        // too small to be told from nothing, which rounds as any other digit a float cannot hold does
        ("1e-400", 0.0),
    ] {
        let query = format!("SELECT * FROM Movie WHERE rating = {typed} LIMIT 1");
        let condition = parse_one(&query);
        // it is a float even where it is whole, and is where it was written
        assert_eq!(condition.first(), &Literal::from(float), "{typed}");
        let found = &values_of(&condition)[0];
        assert_eq!(&query[found.start..found.end], typed);
    }
    // in a list and at the end of a range
    let list = parse_one("SELECT * FROM Movie WHERE rating IN (1e1, 2, 3.5e0)");
    let values: Vec<&Literal> = list.values().map(|found| &found.value).collect();
    assert_eq!(values, [&Literal::from(10.0), &Literal::from(2), &Literal::from(3.5)]);
    let range = parse_one("SELECT * FROM Movie WHERE rating > 1e-1");
    assert_eq!(range_of(&range).lower.as_ref().expect("a lower bound").value.value, Literal::from(0.1));
}

#[test]
/// A number that is no float is blamed whole, by a refusal that says what a float looks like
fn a_malformed_float_is_refused_by_the_form_it_takes() {
    let sides = "digits on both sides of its point";
    let exponent = "digits after its 'e'";
    let large = "larger than a float can hold";
    for (typed, says, fixed) in [
        (".5", sides, Some("0.5")),
        ("5.", sides, Some("5.0")),
        ("-.5", sides, Some("-0.5")),
        ("+5.", sides, Some("+5.0")),
        (".5e3", sides, Some("0.5e3")),
        ("5.E-3", sides, Some("5.0E-3")),
        // more than one thing is wrong with these, so no one rewrite is implied
        (".5e", sides, None),
        ("5.e400", sides, None),
        ("1e", exponent, None),
        ("1e+", exponent, None),
        ("2.5E-", exponent, None),
        ("1e400", large, None),
        ("-1.5e999", large, None),
    ] {
        for (before, after) in [("rating = ", " AND id = 1"), ("rating IN (1, ", ", 2)"), ("rating >= ", ""), ("id = 1 OR id = ", "")] {
            let query = format!("SELECT * FROM Movie WHERE {before}{typed}{after}");
            let error = ParsedSelect::new(&query).expect_err("it is refused");
            assert!(error.message.contains("Expected a value for field") && error.message.contains(says), "{query}: {error}");
            assert_eq!(&query[error.start..error.end], typed, "{query}: {error}");
            // and what it offers is that number written right, and nothing else changed
            let applied = error.fix.map(|fix| fix.apply(&query).expect("it is of this query"));
            let right = fixed.map(|fixed| format!("SELECT * FROM Movie WHERE {before}{fixed}{after}"));
            assert_eq!(applied, right, "{query}");
            if let Some(right) = right {
                parse(&right);
            }
        }
    }
    // a word against a number is no exponent, and is still what is left over
    assert!(parse_err("SELECT * FROM Movie WHERE id = 1else").contains("trailing input: 'else'"));
    // and what holds no digit is no number at all
    for typed in [".", "-", "-.", "e9"] {
        let error = ParsedSelect::new(&format!("SELECT * FROM Movie WHERE id = {typed}")).expect_err("it is refused");
        assert!(error.message.contains("must be a quoted string"), "{typed}: {error}");
        assert_eq!(error.fix, None, "{typed}");
    }
}

#[test]
/// Boolean and null literals parse without regard to case
fn parses_boolean_and_null_literals() {
    // booleans in either case
    assert_eq!(
        *parse_one("SELECT * FROM Movie WHERE watched = true").first(),
        Literal::Bool(true)
    );
    assert_eq!(
        *parse_one("SELECT * FROM Movie WHERE watched = FALSE").first(),
        Literal::Bool(false)
    );
    // and null in either case
    assert_eq!(
        *parse_one("SELECT * FROM Movie WHERE note = null").first(),
        Literal::Null
    );
    assert_eq!(
        *parse_one("SELECT * FROM Movie WHERE note = NULL").first(),
        Literal::Null
    );
}

#[test]
/// Each condition records byte offsets that slice back to its literal
fn tracks_value_positions() {
    // parse a query mixing a string and a number literal
    let query = "SELECT * FROM Movie WHERE title = 'Alien' AND id = 550";
    let parsed = parse(query);
    // the recorded span for the string should cover the quoted literal
    let title = &parsed.conditions[0];
    assert_eq!(
        &query[values_of(&title)[0].start..values_of(&title)[0].end],
        "'Alien'"
    );
    // and the span for the number should cover just the digits
    let id = &parsed.conditions[1];
    assert_eq!(
        &query[values_of(&id)[0].start..values_of(&id)[0].end],
        "550"
    );
}

#[test]
/// Conditions chained with AND are kept in the order they were written
fn parses_and_chains_in_order() {
    // parse a query chaining three conditions
    let parsed = parse("SELECT * FROM Movie WHERE a = 1 AND b = 2 AND c = 3");
    // collect the field names in the order they came back
    let fields: Vec<&str> = parsed
        .conditions
        .iter()
        .map(|condition| condition.field.as_str())
        .collect();
    // they should match the order in the query
    assert_eq!(fields, vec!["a", "b", "c"]);
}

#[test]
/// A query must start with SELECT
fn rejects_a_missing_select() {
    // a query that does not start with SELECT cannot be parsed
    let message = parse_err("FROM Movie WHERE id = 1");
    assert!(
        message.contains("SELECT <projection> FROM"),
        "unexpected message: {}",
        message
    );
}

#[test]
/// A projection names a single type, so a list of columns is rejected
fn rejects_a_column_list() {
    // a projection is a named type rather than an arbitrary set of columns, so a list of
    // them has no type to come back as and is a parse error
    let message = parse_err("SELECT id, title FROM Movie WHERE id = 1");
    assert!(
        message.contains("SELECT <projection> FROM"),
        "unexpected message: {}",
        message
    );
}

#[test]
/// A star asks for whole rows and names no projection
fn a_star_names_no_projection() {
    // a query that wrote a star asked for every field of every row
    let parsed = ParsedSelect::new("SELECT * FROM Movie WHERE id = 1").unwrap();
    assert!(parsed.projection.is_none());
}

#[test]
/// A name in place of the star is carried out as the projection this query asked for
fn a_name_in_place_of_the_star_is_a_projection() {
    // whether this name is a projection the table declared is checked when it is bound
    let parsed = ParsedSelect::new("SELECT MovieSummary FROM Movie WHERE id = 1").unwrap();
    let projection = parsed.projection.expect("a projection was named");
    assert_eq!(projection.name, "MovieSummary");
    // the offsets point at the name so a projection no table declared can be shown
    assert_eq!(projection.start, "SELECT ".len());
    assert_eq!(projection.end, "SELECT MovieSummary".len());
}

#[test]
/// The offsets of a projection survive the whitespace a query is allowed to have
fn a_projections_offsets_survive_extra_whitespace() {
    // extra whitespace between SELECT and the projection does not move where the name is
    let query = "SELECT   MovieSummary FROM Movie WHERE id = 1";
    let parsed = ParsedSelect::new(query).unwrap();
    let projection = parsed.projection.expect("a projection was named");
    assert_eq!(&query[projection.start..projection.end], "MovieSummary");
}

#[test]
/// A query must name a table with FROM
fn rejects_a_missing_from() {
    // leaving out the FROM clause is a parse error
    let message = parse_err("SELECT * Movie WHERE id = 1");
    assert!(
        message.contains("SELECT <projection> FROM"),
        "unexpected message: {}",
        message
    );
}

#[test]
/// A missing WHERE clause is reported as a missing WHERE clause
fn rejects_a_missing_where_clause_clearly() {
    // a query with no WHERE clause should say so rather than fail generically
    let message = parse_err("SELECT * FROM Movie;");
    assert!(
        message.contains("WHERE clause is required"),
        "unexpected message: {}",
        message
    );
    // the same holds when the query simply ends after the table name
    let bare = parse_err("SELECT * FROM Movie");
    assert!(
        bare.contains("WHERE clause is required"),
        "unexpected message: {}",
        bare
    );
}

#[test]
/// A field whose name merely starts with the WHERE keyword is not a WHERE clause
fn does_not_mistake_a_prefix_for_the_where_keyword() {
    // 'wherever' starts with 'where' but is not the keyword
    let message = parse_err("SELECT * FROM Movie wherever = 1");
    assert!(
        message.contains("WHERE clause is required"),
        "unexpected message: {}",
        message
    );
}

#[test]
/// An operator that is not one we support is rejected, naming the ones that are
///
/// `!=` is the interesting one: its `=` would parse as equality if the operator scan ran
/// after the equality one rather than before it.
fn rejects_unsupported_operators() {
    // every comparison outside the supported set should fail, naming the field
    for query in [
        "SELECT * FROM Movie WHERE id != 1",
        "SELECT * FROM Movie WHERE id LIKE 1",
        "SELECT * FROM Movie WHERE id BETWEEN 1 AND 2",
    ] {
        let message = parse_err(query);
        assert!(
            message.contains("Expected an operator") && message.contains("id"),
            "unexpected message for '{}': {}",
            query,
            message
        );
    }
}

#[test]
/// Each range operator parses and lands on the end of the range it names
fn parses_each_range_operator() {
    // the two lower bounds, which differ only in whether they include their value
    let greater = parse_one("SELECT * FROM Movie WHERE title > 'a'");
    let lower = range_of(&greater).lower.as_ref().expect("a lower bound");
    assert!(!lower.inclusive);
    assert_eq!(lower.value.value, Literal::String("a".to_string()));
    assert!(range_of(&greater).upper.is_none());
    let at_least = parse_one("SELECT * FROM Movie WHERE title >= 'a'");
    assert!(
        range_of(&at_least)
            .lower
            .as_ref()
            .expect("a lower bound")
            .inclusive
    );
    // and the two upper ones
    let less = parse_one("SELECT * FROM Movie WHERE title < 'z'");
    let upper = range_of(&less).upper.as_ref().expect("an upper bound");
    assert!(!upper.inclusive);
    assert_eq!(upper.value.value, Literal::String("z".to_string()));
    assert!(range_of(&less).lower.is_none());
    let at_most = parse_one("SELECT * FROM Movie WHERE title <= 'z'");
    assert!(
        range_of(&at_most)
            .upper
            .as_ref()
            .expect("an upper bound")
            .inclusive
    );
}

#[test]
/// The two character operators are matched before the one character ones they contain
///
/// `>` is a prefix of `>=`, so a scan that checked the short one first would take the `=` as
/// the start of the value and fail on it - or worse, read `>= 5` as `> (= 5)`.
fn range_operators_prefer_their_longer_spelling() {
    // an inclusive lower bound is one operator and not two
    let clause = parse_one("SELECT * FROM Movie WHERE id >= 5");
    let lower = range_of(&clause).lower.as_ref().expect("a lower bound");
    assert!(lower.inclusive);
    assert_eq!(lower.value.value.as_i64(), Some(5));
}

#[test]
/// Two range conditions on one field fold into a single clause bounded at both ends
///
/// This is the one shape where `AND` may name a field twice, and folding them is what keeps
/// the one clause per field rule everything downstream looks a field up with.
fn two_bounds_on_one_field_fold_together() {
    // bound one field from each end
    let parsed = parse("SELECT * FROM Movie WHERE id = 1 AND title >= 'a' AND title < 'm'");
    // the two title conditions came back as one clause
    assert_eq!(parsed.conditions.len(), 2);
    assert_eq!(parsed.conditions[1].field, "title");
    // and that one clause holds both ends
    let range = range_of(&parsed.conditions[1]);
    assert!(range.lower.as_ref().expect("a lower bound").inclusive);
    assert!(!range.upper.as_ref().expect("an upper bound").inclusive);
}

#[test]
/// The order the two bounds are written in does not change the clause they fold into
fn bounds_fold_in_either_order() {
    // write the upper bound first
    let parsed = parse("SELECT * FROM Movie WHERE id = 1 AND title < 'm' AND title >= 'a'");
    let range = range_of(&parsed.conditions[1]);
    // each end still landed on its own side
    assert_eq!(
        range.lower.as_ref().expect("a lower bound").value.value,
        Literal::String("a".to_string())
    );
    assert_eq!(
        range.upper.as_ref().expect("an upper bound").value.value,
        Literal::String("m".to_string())
    );
}

#[test]
/// A field given the same end of a range twice is rejected
///
/// A range has one lower bound. Two of them means one of the pair, and shoal will not guess
/// which.
fn rejects_two_bounds_on_the_same_end() {
    // two lower bounds on one field
    let message = parse_err("SELECT * FROM Movie WHERE id = 1 AND title > 'a' AND title > 'b'");
    assert!(
        message.contains("two lower bounds") && message.contains("title"),
        "unexpected message: {}",
        message
    );
    // and the same for two upper ones
    let message = parse_err("SELECT * FROM Movie WHERE id = 1 AND title < 'a' AND title <= 'b'");
    assert!(
        message.contains("two upper bounds") && message.contains("title"),
        "unexpected message: {}",
        message
    );
}

#[test]
/// A field cannot be both matched against a value and bounded by a range
///
/// The two are different questions about one field, and answering both would mean deciding
/// which of them wins.
fn rejects_a_value_and_a_range_on_one_field() {
    // a value then a bound
    let message = parse_err("SELECT * FROM Movie WHERE id = 1 AND title = 'a' AND title < 'm'");
    assert!(
        message.contains("both a value and a range") && message.contains("title"),
        "unexpected message: {}",
        message
    );
    // and a bound then a value, which folds the other way round
    let message = parse_err("SELECT * FROM Movie WHERE id = 1 AND title < 'm' AND title = 'a'");
    assert!(
        message.contains("both a value and a range"),
        "unexpected message: {}",
        message
    );
}

#[test]
/// A range cannot be joined by OR
///
/// `OR` chooses between values for one field. Two ranges are a union, and there is no access
/// path that reads one.
fn rejects_a_range_joined_by_or() {
    // two ranges on one field
    let message = parse_err("SELECT * FROM Movie WHERE title > 'a' OR title < 'z'");
    assert!(
        message.contains("cannot be OR'd with a range"),
        "unexpected message: {}",
        message
    );
    // and a value OR'd with a range on the same field
    let message = parse_err("SELECT * FROM Movie WHERE title = 'a' OR title < 'z'");
    assert!(
        message.contains("cannot be OR'd with a range"),
        "unexpected message: {}",
        message
    );
}

#[test]
/// A range operator records the span of the value it bounds at
///
/// Errors raised while binding a range point at the literal that failed, so the offsets have
/// to survive the operator being parsed.
fn tracks_the_positions_of_range_values() {
    // parse a query bounded from both ends
    let query = "SELECT * FROM Movie WHERE id = 1 AND title >= 'Alien' AND title < 'Zodiac'";
    let parsed = parse(query);
    // both literals can be sliced back out of the query they came from
    let range = range_of(&parsed.conditions[1]);
    let lower = &range.lower.as_ref().expect("a lower bound").value;
    assert_eq!(&query[lower.start..lower.end], "'Alien'");
    let upper = &range.upper.as_ref().expect("an upper bound").value;
    assert_eq!(&query[upper.start..upper.end], "'Zodiac'");
}

#[test]
/// A doubled quote inside a string literal is one literal quote, as in SQL
fn parses_doubled_quotes_in_string_literals() {
    // a doubled quote in the middle of a literal is one quote in its value
    let middle = parse_one("SELECT * FROM Movie WHERE title = 'it''s'");
    assert_eq!(*middle.first(), Literal::String("it's".to_string()));
    // a literal that is nothing but a doubled quote is a single quote
    let alone = parse_one("SELECT * FROM Movie WHERE title = ''''");
    assert_eq!(*alone.first(), Literal::String("'".to_string()));
    // doubled quotes at either end and back to back each stand for one quote
    let edges = parse_one("SELECT * FROM Movie WHERE title = '''a'''''");
    assert_eq!(*edges.first(), Literal::String("'a''".to_string()));
    // two quotes with nothing between them are still the empty string
    let empty = parse_one("SELECT * FROM Movie WHERE title = ''");
    assert_eq!(*empty.first(), Literal::String(String::new()));
    // an escaped literal works inside an IN list too
    let listed = parse_one("SELECT * FROM Movie WHERE title IN ('it''s', 'Alien')");
    assert_eq!(
        values_of(&listed)
            .iter()
            .map(|found| found.value.clone())
            .collect::<Vec<_>>(),
        vec![
            Literal::String("it's".to_string()),
            Literal::String("Alien".to_string())
        ]
    );
}

#[test]
/// The span of an escaped literal covers the literal as written, not its decoded value
fn tracks_positions_across_doubled_quotes() {
    // parse a query whose literal is longer as written than as decoded
    let query = "SELECT * FROM Movie WHERE title = 'it''s' AND id = 550";
    let parsed = parse(query);
    // the recorded span should slice back to the raw literal, both of its quotes included
    let title = &parsed.conditions[0];
    assert_eq!(
        &query[values_of(title)[0].start..values_of(title)[0].end],
        "'it''s'"
    );
    // and the literal after it should still be found where it is
    let id = &parsed.conditions[1];
    assert_eq!(&query[values_of(id)[0].start..values_of(id)[0].end], "550");
}

#[test]
/// A doubled quote does not close a literal, so one that ends on it is unterminated
fn rejects_a_string_ending_in_a_doubled_quote() {
    // the doubled quote is part of the value, and nothing closes the literal after it
    let message = parse_err("SELECT * FROM Movie WHERE title = 'it''");
    assert!(
        message.contains("Expected a value for field 'title'"),
        "unexpected message: {}",
        message
    );
}

#[test]
/// An unterminated string literal is a parse error
fn rejects_an_unterminated_string() {
    // a string with no closing quote cannot be parsed
    let message = parse_err("SELECT * FROM Movie WHERE title = 'Alien");
    assert!(
        message.contains("Expected a value for field 'title'"),
        "unexpected message: {}",
        message
    );
}

#[test]
/// Input left over after the query is rejected rather than silently dropped
fn rejects_trailing_input() {
    // anything after the query should be reported
    let message = parse_err("SELECT * FROM Movie WHERE id = 1 DROP TABLE");
    assert!(
        message.contains("trailing input"),
        "unexpected message: {}",
        message
    );
    // this holds after a semicolon too
    let after_semicolon = parse_err("SELECT * FROM Movie WHERE id = 1; garbage");
    assert!(
        after_semicolon.contains("trailing input"),
        "unexpected message: {}",
        after_semicolon
    );
}

#[test]
/// An integer too large for any type is an error rather than a panic
fn rejects_an_out_of_range_integer() {
    // one past what a u128 holds, and one below what an i128 does
    for digits in ["340282366920938463463374607431768211456", "-170141183460469231731687303715884105729"] {
        let message = parse_err(&format!("SELECT * FROM Movie WHERE id = {digits}"));
        assert!(
            message.contains("Expected a value for field 'id'") && message.contains("larger than any integer type holds"),
            "unexpected message: {}",
            message
        );
    }
}

#[test]
/// A float too large for an f64 is an error rather than a panic
fn rejects_an_out_of_range_float() {
    // build a float literal with enough digits to overflow an f64
    let huge = "9".repeat(400);
    let query = format!("SELECT * FROM Movie WHERE rating = {}.0", huge);
    // it should fail to parse instead of panicking on an infinite value
    let message = parse_err(&query);
    assert!(
        message.contains("Expected a value for field 'rating'"),
        "unexpected message: {}",
        message
    );
}

#[test]
/// A limit too large for a usize is an error rather than a panic
fn rejects_an_out_of_range_limit() {
    // this limit is well past usize::MAX
    let message = parse_err("SELECT * FROM Movie WHERE id = 1 LIMIT 99999999999999999999999");
    assert!(
        message.contains("LIMIT clause"),
        "unexpected message: {}",
        message
    );
}

#[test]
/// A limit of zero is accepted by the parser
fn parses_a_zero_limit() {
    // zero is a valid usize so the parser keeps it
    let parsed = parse("SELECT * FROM Movie WHERE id = 1 LIMIT 0");
    assert_eq!(parsed.limit, Some(0));
}

#[test]
/// Constraining one field twice with AND is rejected and told how to say what it means
///
/// This spelling used to parse and then be answered as a union, so `id = 1 AND id = 2`
/// returned the rows of either partition rather than the rows in both.
fn rejects_a_field_constrained_twice_by_and() {
    // two conditions on one field cannot both be satisfied by a union
    let message = parse_err("SELECT * FROM Movie WHERE id = 1 AND id = 2");
    assert!(
        message.contains("'id' is constrained twice by AND"),
        "unexpected message: {}",
        message
    );
    // the error should suggest the IN list that was meant, quoting the literals as written
    assert!(
        message.contains("id IN (1, 2)"),
        "unexpected message: {}",
        message
    );
}

#[test]
/// A field constrained twice is caught even with another condition between the two
fn rejects_a_field_constrained_twice_out_of_order() {
    // the repeat is two conditions later rather than adjacent
    let message = parse_err("SELECT * FROM Movie WHERE a = 1 AND b = 2 AND a = 3");
    assert!(
        message.contains("'a' is constrained twice by AND"),
        "unexpected message: {}",
        message
    );
}

#[test]
/// An IN list gives one field several values
fn parses_an_in_list() {
    // every value in the list belongs to the one condition
    let condition = parse_one("SELECT * FROM Movie WHERE id IN (1, 2, 3)");
    assert_eq!(condition.field, "id");
    // and they are kept in the order they were written
    let values: Vec<Option<i64>> = condition
        .as_values()
        .expect("this field was matched rather than bounded")
        .iter()
        .map(|found| found.value.as_i64())
        .collect();
    assert_eq!(values, vec![Some(1), Some(2), Some(3)]);
}

#[test]
/// An IN list of one value is the same as an equality
fn parses_a_single_value_in_list() {
    // a list with one value in it names one value
    let condition = parse_one("SELECT * FROM Movie WHERE id IN (1)");
    assert_eq!(values_of(&condition).len(), 1);
    assert_eq!(condition.first().as_i64(), Some(1));
}

#[test]
/// The IN keyword is matched without regard to case and does not need a space before its list
fn parses_in_without_regard_to_case_or_spacing() {
    // lowercase, uppercase, and a list pushed up against the keyword all parse
    for query in [
        "SELECT * FROM Movie WHERE id in (1, 2)",
        "SELECT * FROM Movie WHERE id IN (1, 2)",
        "SELECT * FROM Movie WHERE id In(1,2)",
    ] {
        let condition = parse_one(query);
        assert_eq!(
            values_of(&condition).len(),
            2,
            "failed to parse '{}'",
            query
        );
    }
}

#[test]
/// An IN list may hold any literal the parser supports
fn parses_mixed_literals_in_an_in_list() {
    // strings, numbers, booleans, and null are all values
    let condition = parse_one("SELECT * FROM Movie WHERE note IN ('a', 1, true, null)");
    assert_eq!(values_of(&condition).len(), 4);
    assert_eq!(
        values_of(&condition)[0].value,
        Literal::String("a".to_string())
    );
    assert_eq!(values_of(&condition)[2].value, Literal::Bool(true));
    assert_eq!(values_of(&condition)[3].value, Literal::Null);
}

#[test]
/// A field named twice by OR is folded into one condition
fn folds_or_into_one_condition() {
    // both values belong to the one field, so there is one condition and not two
    let condition = parse_one("SELECT * FROM Movie WHERE id = 1 OR id = 2");
    assert_eq!(condition.field, "id");
    assert_eq!(values_of(&condition).len(), 2);
    assert_eq!(values_of(&condition)[0].value.as_i64(), Some(1));
    assert_eq!(values_of(&condition)[1].value.as_i64(), Some(2));
}

#[test]
/// OR and IN are two spellings of the same query
fn or_and_in_parse_the_same() {
    // parse the same set of values written both ways
    let with_or = parse_one("SELECT * FROM Movie WHERE id = 1 OR id = 2 OR id = 3");
    let with_in = parse_one("SELECT * FROM Movie WHERE id IN (1, 2, 3)");
    // pull the literals out of each so they can be compared
    let values = |condition: &WhereClause| -> Vec<Literal> {
        condition
            .as_values()
            .expect("this field was matched rather than bounded")
            .iter()
            .map(|found| found.value.clone())
            .collect()
    };
    assert_eq!(values(&with_or), values(&with_in));
}

#[test]
/// The OR keyword is matched without regard to case
fn or_keyword_is_case_insensitive() {
    // a lowercase or folds the same way an uppercase one does
    let condition = parse_one("SELECT * FROM Movie WHERE id = 1 or id = 2");
    assert_eq!(values_of(&condition).len(), 2);
}

#[test]
/// OR and AND can be mixed, with OR choosing values and AND constraining another field
fn mixes_or_and_and() {
    // the two ids belong to one condition and the title to another
    let parsed = parse("SELECT * FROM Movie WHERE id = 1 OR id = 2 AND title = 'Alien'");
    assert_eq!(parsed.conditions.len(), 2);
    assert_eq!(parsed.conditions[0].field, "id");
    assert_eq!(values_of(&parsed.conditions[0]).len(), 2);
    assert_eq!(parsed.conditions[1].field, "title");
    assert_eq!(values_of(&parsed.conditions[1]).len(), 1);
}

#[test]
/// OR across two different fields is rejected
///
/// The right hand side would name rows in no partition we asked for, and a get can only
/// read the partitions it names, so there is nothing to answer it with.
fn rejects_or_across_two_fields() {
    // a partition key OR'd with a filter is not answerable
    let message = parse_err("SELECT * FROM Movie WHERE id = 550 OR title = 'Alien'");
    assert!(
        message.contains("'id' cannot be OR'd with 'title'"),
        "unexpected message: {}",
        message
    );
}

#[test]
/// An empty IN list is rejected rather than matching nothing
fn rejects_an_empty_in_list() {
    // a list with no values in it cannot match a row
    let message = parse_err("SELECT * FROM Movie WHERE id IN ()");
    assert!(
        message.contains("IN needs at least one value for field 'id'"),
        "unexpected message: {}",
        message
    );
}

#[test]
/// A trailing comma in an IN list is rejected
fn rejects_a_trailing_comma_in_an_in_list() {
    // a comma with nothing after it is a mistake rather than an empty value
    let message = parse_err("SELECT * FROM Movie WHERE id IN (1, 2,)");
    assert!(
        message.contains("Trailing comma"),
        "unexpected message: {}",
        message
    );
}

#[test]
/// An unclosed IN list is rejected
fn rejects_an_unclosed_in_list() {
    // a list that runs off the end of the query cannot be parsed
    let message = parse_err("SELECT * FROM Movie WHERE id IN (1, 2");
    assert!(
        message.contains("Expected ',' or ')'"),
        "unexpected message: {}",
        message
    );
    // and neither can one whose values are not parenthesised at all
    let unparenthesised = parse_err("SELECT * FROM Movie WHERE id IN 1, 2");
    assert!(
        unparenthesised.contains("Expected '(' after IN"),
        "unexpected message: {}",
        unparenthesised
    );
}

#[test]
/// Each value in an IN list records its own span
fn tracks_positions_across_an_in_list() {
    // parse a list mixing a string and a number so the spans differ in width
    let query = "SELECT * FROM Movie WHERE title IN ('Alien', 'café')";
    let condition = parse_one(query);
    // each recorded span should slice back to the literal it came from
    let first = &values_of(&condition)[0];
    assert_eq!(&query[first.start..first.end], "'Alien'");
    let second = &values_of(&condition)[1];
    assert_eq!(&query[second.start..second.end], "'café'");
}

#[test]
/// A repeated value names one partition once
fn deduplicates_repeated_values() {
    // the same literal written twice would otherwise read the same partition twice
    let condition = parse_one("SELECT * FROM Movie WHERE id IN (1, 2, 1)");
    let values: Vec<Option<i64>> = condition
        .as_values()
        .expect("this field was matched rather than bounded")
        .iter()
        .map(|found| found.value.as_i64())
        .collect();
    assert_eq!(values, vec![Some(1), Some(2)]);
    // the same holds when the repeat was written with OR
    let with_or = parse_one("SELECT * FROM Movie WHERE id = 1 OR id = 1");
    assert_eq!(values_of(&with_or).len(), 1);
}

#[test]
/// A dangling OR with no comparison after it is rejected
fn rejects_a_dangling_or() {
    // an OR with nothing after it must not be silently dropped
    let message = parse_err("SELECT * FROM Movie WHERE id = 1 OR");
    assert!(
        message.contains("trailing input"),
        "unexpected message: {}",
        message
    );
    // when the OR is followed by whitespace we get as far as looking for the next field
    let trailing = parse_err("SELECT * FROM Movie WHERE id = 1 OR   ");
    assert!(
        trailing.contains("Expected a field name"),
        "unexpected message: {}",
        trailing
    );
}

#[test]
/// A field name that merely starts with a keyword is still a field name
fn does_not_mistake_a_prefix_for_a_connective() {
    // 'organisation' and 'android' both start with a connective keyword
    let parsed = parse("SELECT * FROM Movie WHERE id = 1 AND organisation = 'x'");
    assert_eq!(parsed.conditions[1].field, "organisation");
    let anded = parse("SELECT * FROM Movie WHERE id = 1 AND android = 'x'");
    assert_eq!(anded.conditions[1].field, "android");
    // and a field named 'inn' is not an IN list
    let inn = parse_one("SELECT * FROM Movie WHERE inn = 1");
    assert_eq!(inn.field, "inn");
}

#[test]
/// Multibyte input does not panic while an error is rendered
fn error_display_handles_multibyte_input() {
    // a span landing in the middle of a multibyte character falls back to the whole input
    let split = ShqlParseError::new("boom", 0, 1, "é");
    assert!(split.to_string().contains("boom"));
    // a span running past the end of the input does the same
    let past_end = ShqlParseError::new("boom", 0, 100, "abc");
    assert!(past_end.to_string().contains("boom"));
    // and a real parse failure over multibyte input renders without panicking
    let error = ParsedSelect::new("SELECT * FROM Movie WHERE title = 'café' garbage")
        .expect_err("expected trailing input to fail");
    assert!(!error.to_string().is_empty());
}

#[test]
/// A dangling AND with no condition after it is rejected
fn rejects_a_dangling_and() {
    // an AND with nothing after it must not be silently dropped
    let message = parse_err("SELECT * FROM Movie WHERE id = 1 AND");
    assert!(
        message.contains("trailing input"),
        "unexpected message: {}",
        message
    );
    // when the AND is followed by whitespace we get as far as looking for the next field
    let trailing = parse_err("SELECT * FROM Movie WHERE id = 1 AND   ");
    assert!(
        trailing.contains("Expected a field name"),
        "unexpected message: {}",
        trailing
    );
}

#[test]
/// Values containing multibyte characters keep spans that slice cleanly
fn tracks_positions_across_multibyte_values() {
    // parse a query whose literal contains multibyte characters
    let query = "SELECT * FROM Movie WHERE title = 'café'";
    let parsed = parse(query);
    // the recorded span should still slice back to the quoted literal
    let title = &parsed.conditions[0];
    assert_eq!(
        &query[values_of(&title)[0].start..values_of(&title)[0].end],
        "'café'"
    );
}

#[test]
/// A SCAN statement names an aggregate's list before FROM, each a function and its argument, and a scan of
/// rows is read as it was ([F156](../../../../../docs/src/features/shard-aggregates.md))
fn a_scan_names_its_aggregates_before_from() {
    let parsed =
        ParsedScan::new("scan count(*), SUM(revenue) , Min( runtime ),MAX(budget), avg(revenue) FROM Movie WHERE title = 'x';")
            .unwrap();
    assert_eq!(parsed.table_name, "Movie");
    assert_eq!(parsed.conditions.len(), 1);
    assert_eq!(parsed.limit, None);
    let named: Vec<_> = parsed
        .aggregates
        .iter()
        .map(|aggregate| (aggregate.function, aggregate.field.as_deref()))
        .collect();
    assert_eq!(
        named,
        vec![
            (AggregateFunction::Count, None),
            (AggregateFunction::Sum, Some("revenue")),
            (AggregateFunction::Min, Some("runtime")),
            (AggregateFunction::Max, Some("budget")),
            (AggregateFunction::Avg, Some("revenue")),
        ]
    );
    assert_eq!(parsed.aggregates[0].heading(), "COUNT(*)");
    assert_eq!(parsed.aggregates[3].heading(), "MAX(budget)");
    // a scan of rows names none, and a table called Count is a table
    let rows = ParsedScan::new("SCAN Count WHERE title = 'x' LIMIT 3").unwrap();
    assert_eq!(rows.table_name, "Count");
    assert!(rows.aggregates.is_empty());
    assert_eq!(rows.limit, Some(3));
    assert!(ParsedScan::new("SCAN count").unwrap().aggregates.is_empty());
}

/// A name before a SCAN's FROM is a projection and the table is what follows, and no other SCAN has one
/// ([F197](../../../../../docs/src/features/shql-scan-projection.md))
#[test]
fn a_scan_names_a_projection_before_its_from() {
    for (query, table, limit) in [
        ("SCAN MovieTitle FROM Movie", "Movie", None),
        ("scan  MovieTitle\n from\tMovie where title = 'x' limit 3;", "Movie", Some(3)),
        // a table may be called what a keyword is
        ("SCAN MovieTitle FROM From", "From", None),
    ] {
        let parsed = ParsedScan::new(query).unwrap_or_else(|error| panic!("{query}: {error}"));
        let named = parsed.projection.expect("it names one");
        assert_eq!((named.name.as_str(), &query[named.start..named.end]), ("MovieTitle", "MovieTitle"));
        assert_eq!((parsed.table_name.as_str(), &query[parsed.table_span.0..parsed.table_span.1]), (table, table));
        assert_eq!(parsed.limit, limit);
    }
    // whole rows, aggregates and an order name none, though two of them have a FROM
    for query in ["SCAN Movie", "SCAN COUNT(*) FROM Movie", "SCAN Reading UNDER sensor = 1 FROM day = 2", "SCAN FROM"] {
        assert!(ParsedScan::new(query).unwrap_or_else(|error| panic!("{query}: {error}")).projection.is_none(), "{query}");
    }
    // an order's rows are cut to none, and a star is what naming none is
    let query = "SCAN Value FROM Reading UNDER sensor = 1";
    let error = ParsedScan::new(query).expect_err("an order of a projection");
    assert!(error.message.contains("never a projection"), "{error}");
    assert!(query[error.start..].starts_with("UNDER"), "{error}");
    for query in ["SCAN * FROM Movie", "SCAN MovieTitle FROM", "SCAN MovieTitle FROM ", "SCAN MovieTitle, Other FROM Movie", "SCAN A B FROM Movie"] {
        assert!(ParsedScan::new(query).is_err(), "{query}");
    }
}

/// A SCAN counts a field's rows, each of several by itself, and its distinct values, and groups by one field after
/// its WHERE ([F191](../../../../../docs/src/features/grouped-aggregates.md))
#[test]
fn a_scan_counts_fields_and_groups_by_one() {
    let query = "SCAN COUNT(title, year), count( distinct title ), APPROX_COUNT_DISTINCT(year), COUNT(distinct) \
                 FROM Movie WHERE title = 'x' group by year;";
    let parsed = ParsedScan::new(query).unwrap();
    let headings: Vec<String> = parsed.aggregates.iter().map(ParsedAggregate::heading).collect();
    assert_eq!(
        headings,
        [
            "COUNT(title)",
            "COUNT(year)",
            "COUNT(DISTINCT title)",
            "APPROX_COUNT_DISTINCT(year)",
            "COUNT(distinct)"
        ]
    );
    // each of several fields points at itself, and a field alone at its call
    assert_eq!(&query[parsed.aggregates[1].start..parsed.aggregates[1].end], "year");
    assert_eq!(&query[parsed.aggregates[2].start..parsed.aggregates[2].end], "count( distinct title )");
    let by = |query: &str| -> Vec<(String, String)> {
        let fields = ParsedScan::new(query).unwrap().group_by.into_iter();
        fields.map(|by| (by.field, query[by.start..by.end].to_owned())).collect()
    };
    let named = |field: &str| (field.to_owned(), field.to_owned());
    assert_eq!(by(query), [named("year")]);
    // several, each pointing at itself, in the order written
    assert_eq!(by("SCAN COUNT(*) FROM Movie GROUP BY year ,title,  id ;"), ["year", "title", "id"].map(named));
    assert_eq!(parsed.conditions.len(), 1);
    assert!(ParsedScan::new("SCAN COUNT(*) FROM Movie").unwrap().group_by.is_empty());
}

#[test]
/// An aggregate's list that cannot be read says where, and an aggregate takes no LIMIT
fn an_aggregate_list_that_cannot_be_read_says_where() {
    for (statement, says) in [
        ("SCAN COUNT(*) Movie", "FROM"),
        ("SCAN COUNT(title, *) FROM Movie", "Expected a field or *"),
        ("SCAN COUNT(DISTINCT title, year) FROM Movie", "takes one field"),
        ("SCAN SUM(title, year) FROM Movie", "takes one field"),
        ("SCAN APPROX_COUNT_DISTINCT(*) FROM Movie", "takes a field"),
        ("SCAN COUNT(*) FROM Movie GROUP year", "Expected GROUP BY"),
        ("SCAN COUNT(*) FROM Movie GROUP BY ;", "Expected GROUP BY <field>"),
        ("SCAN COUNT(*) FROM Movie GROUP BY year, ;", "Expected GROUP BY <field>"),
        ("SCAN COUNT(*) FROM Movie GROUP BY year, title, year", "GROUP BY names 'year' twice"),
        ("SCAN COUNT(*) FROM Movie GROUP BY a, b, c, d, e, f, g", "GROUP BY takes at most 6 fields"),
        ("SCAN COUNT(*) FROM Movie GROUP BY year title", "Unexpected trailing input"),
        ("SCAN COUNT(*) FROM Movie GROUP BY year LIMIT 4", "no LIMIT"),
        ("SCAN Movie GROUP BY year", "GROUP BY groups aggregates"),
        ("SCAN SUM(*) FROM Movie", "SUM takes a field"),
        ("SCAN MEDIAN(x) FROM Movie", "is not COUNT"),
        ("SCAN SUM(x FROM Movie", "Expected )"),
        ("SCAN SUM() FROM Movie", "Expected a field or *"),
        ("SCAN COUNT(*), FROM Movie", "FROM is not COUNT"),
        ("SCAN COUNT(*), 7 FROM Movie", "Expected COUNT"),
        ("SCAN COUNT(*) FROM Movie LIMIT 4", "no LIMIT"),
        ("SCAN COUNT(*) FROM", "Expected FROM <table>"),
        ("SCAN COUNT(*) FROM  ;", "Expected SCAN <table>"),
    ] {
        let message = ParsedScan::new(statement).unwrap_err().to_string();
        assert!(message.contains(says), "{statement:?} said {message:?}");
    }
    // past the most a statement may name
    let many = vec!["COUNT(*)"; 65].join(", ");
    let message = ParsedScan::new(&format!("SCAN {many} FROM Movie")).unwrap_err().to_string();
    assert!(message.contains("at most 64"), "{message}");
}

/// A SELECT names aggregates in its projection's place, and one of rows is read as it was
/// ([F195](../../../../../docs/src/features/partition-totals.md))
#[test]
fn a_select_names_its_aggregates_before_from() {
    let parsed = ParsedSelect::new("select count(*), SUM(revenue), avg( runtime ) FROM Movie WHERE id = 3 AND year > 1979;").unwrap();
    let headings: Vec<String> = parsed.aggregates.iter().map(ParsedAggregate::heading).collect();
    assert_eq!(headings, ["COUNT(*)", "SUM(revenue)", "AVG(runtime)"]);
    assert_eq!((parsed.table_name.as_str(), parsed.conditions.len()), ("Movie", 2));
    assert!(parsed.projection.is_none() && parsed.limit.is_none());
    // a projection called what a function is is a projection
    for query in ["SELECT * FROM Movie WHERE id = 3", "SELECT Count FROM Movie WHERE id = 3"] {
        assert!(ParsedSelect::new(query).unwrap().aggregates.is_empty() && !is_total(query), "{query}");
    }
    for query in ["SELECT COUNT(*) FROM Movie WHERE id = 3", " select sum (x", "SELECT MEDIAN(x)"] {
        assert!(is_total(query), "{query}");
    }
    assert!(!is_total("SCAN COUNT(*) FROM Movie") && !is_total("SELECT"));
    // what it takes none of is said by its name
    for (statement, says) in [
        ("SELECT COUNT(*) FROM Movie WHERE id = 3 LIMIT 4", "LIMIT"),
        ("SELECT COUNT(*) FROM Movie WHERE id = 3 GROUP BY year", "GROUP BY"),
        ("SELECT SUM(*) FROM Movie WHERE id = 3", "SUM takes a field"),
        ("SELECT MEDIAN(x) FROM Movie WHERE id = 3", "is not COUNT"),
        ("SELECT COUNT(*), FROM Movie WHERE id = 3", "FROM is not COUNT"),
    ] {
        let message = ParsedSelect::new(statement).unwrap_err().to_string();
        assert!(message.contains(says), "{statement:?} said {message:?}");
    }
}

/// A `LIST` names its bucket and an optional limit, whatever the keywords' case, and anything else is
/// refused where it starts ([F160](../../../../../docs/src/features/shql-list.md))
#[test]
fn a_list_names_its_bucket_and_limit() {
    assert!(is_list("  list Posters") && !is_list("LISTED Posters") && !is_list("SCAN Posters"));
    let plain = ParsedList::new("LIST Posters").unwrap();
    assert_eq!((plain.bucket_name.as_str(), plain.limit, plain.bucket_span), ("Posters", None, (5, 12)));
    let limited = ParsedList::new("list Posters limit 25;").unwrap();
    assert_eq!((limited.bucket_name.as_str(), limited.limit), ("Posters", Some(25)));
    // no bucket, a malformed limit, a clause a listing has none of, and trailing input
    for (statement, at) in [
        ("LIST", 0),
        ("LIST Posters LIMIT x", 13),
        ("LIST Posters WHERE path = 'a'", 13),
        ("LIST Posters LIMIT 3 extra", 21),
    ] {
        let error: ShqlParseError = ParsedList::new(statement).unwrap_err();
        assert_eq!(error.start, at, "{statement}: {error}");
    }
}

/// A `SHOW` names a table, what its partitions are ranked by, and for how long and how many, and anything else is refused
/// where it starts ([F193](../../../../../docs/src/features/hot-partitions.md))
#[test]
fn a_show_names_its_table_window_and_limit() {
    use std::time::Duration;
    assert!(is_show("  show largest") && !is_show("SHOWN x") && !is_show("LIST Posters"));
    let plain = ParsedShow::new("SHOW LARGEST PARTITIONS OF Movie").unwrap();
    assert_eq!((plain.by, plain.table_name.as_str(), plain.table_span, plain.limit), (ShowBy::Largest, "Movie", (27, 32), 20));
    // a count is for ten seconds unless it says
    let busiest = |secs| ShowBy::Busiest { window: Duration::from_secs(secs) };
    assert_eq!(ParsedShow::new("SHOW BUSIEST PARTITIONS OF Movie").unwrap().by, busiest(10));
    let whole = ParsedShow::new("show busiest  partitions of Movie over 1m limit 1000 ;").unwrap();
    assert_eq!((whole.by, whole.limit), (busiest(60), 1000));
    for (statement, at, says) in [
        ("SHOW", 4, "LARGEST or BUSIEST"),
        ("SHOW TABLES", 5, "LARGEST or BUSIEST"),
        ("SHOW LARGEST", 12, "PARTITIONS"),
        ("SHOW LARGEST PARTITIONS Movie", 24, "Expected OF"),
        ("SHOW LARGEST PARTITIONS OF", 26, "a table"),
        ("SHOW LARGEST PARTITIONS OF Movie OVER 10s", 33, "only for the BUSIEST"),
        ("SHOW BUSIEST PARTITIONS OF Movie OVER 10", 38, "from 1s to 60s"),
        ("SHOW BUSIEST PARTITIONS OF Movie OVER 999ms", 38, "from 1s to 60s"),
        ("SHOW BUSIEST PARTITIONS OF Movie OVER 61s", 38, "from 1s to 60s"),
        ("SHOW BUSIEST PARTITIONS OF Movie LIMIT 5 OVER 10s", 41, "trailing"),
        ("SHOW LARGEST PARTITIONS OF Movie LIMIT 0", 33, "from 1 to 1000"),
        ("SHOW LARGEST PARTITIONS OF Movie LIMIT 1001", 33, "from 1 to 1000"),
        ("SHOW LARGEST PARTITIONS OF Movie WHERE id = 1", 33, "trailing"),
    ] {
        let error = ParsedShow::new(statement).unwrap_err();
        assert_eq!(error.start, at, "{statement}: {error}");
        assert!(error.to_string().contains(says), "{statement}: {error}");
    }
}

/// An ordered SCAN names its placement with UNDER, its bounds with FROM and TO, whole rows with ROWS and a
/// limit, each clause a field once with `=` (F169)
#[test]
fn an_ordered_scan_names_its_placement_and_bounds() {
    let parsed = ParsedScan::new("scan Doc under tenant = 'acme' from name = 'a', revision = 3 to name = 'b', revision = 9 rows limit 20;")
        .unwrap();
    assert_eq!(parsed.table_name, "Doc");
    assert_eq!(parsed.limit, Some(20));
    let ordered = parsed.ordered.expect("an ordered scan");
    let fields = |clauses: &[WhereClause]| clauses.iter().map(|clause| clause.field.clone()).collect::<Vec<_>>();
    assert_eq!(fields(&ordered.under), vec!["tenant"]);
    assert_eq!(fields(&ordered.from), vec!["name", "revision"]);
    assert_eq!(fields(&ordered.to), vec!["name", "revision"]);
    assert!(ordered.rows);
    assert_eq!(ParsedOrdered::value_of::<String>(&ordered.under, "tenant", "").unwrap(), Some("acme".to_owned()));
    assert_eq!(ParsedOrdered::value_of::<i64>(&ordered.from, "revision", "").unwrap(), Some(3));
    assert_eq!(ParsedOrdered::value_of::<i64>(&ordered.from, "nothing", "").unwrap(), None);
    assert!(ParsedOrdered::value_of::<u32>(&ordered.under, "tenant", "x").is_err(), "a string read as a number");
    assert!(ParsedOrdered::only(&ordered.from, &["name"], "an order field", "x").is_err());
    // an UNDER alone, with neither bound nor rows
    let parsed = ParsedScan::new("SCAN Reading UNDER sensor = 7").unwrap();
    let ordered = parsed.ordered.expect("an ordered scan");
    assert!(ordered.from.is_empty() && ordered.to.is_empty() && !ordered.rows);
    assert!(is_ordered_scan("  SCAN Reading UNDER sensor = 7") && !is_ordered_scan("SCAN Reading WHERE x = 1"));
    assert!(!is_ordered_scan("SELECT * FROM Reading UNDER"));
    // ROWS at the statement's end, or before its semicolon
    assert!(ParsedScan::new("SCAN Reading UNDER sensor = 3 TO day = 20 ROWS").unwrap().ordered.is_some_and(|o| o.rows));
    assert!(ParsedScan::new("SCAN Reading UNDER sensor = 3 ROWS;").unwrap().ordered.is_some_and(|o| o.rows));
    // a scan of the whole table is no ordered one
    assert!(ParsedScan::new("SCAN Reading").unwrap().ordered.is_none());
}

/// An ordered SCAN's clause that names a field another way than `=`, twice, or beside a WHERE or an
/// aggregate is refused where it is written (F169)
#[test]
fn an_ordered_scan_that_cannot_be_bound_is_refused_where_written() {
    for query in [
        "SCAN Reading UNDER sensor > 7",
        "SCAN Reading UNDER sensor IN (1, 2)",
        "SCAN Reading UNDER sensor = 1, sensor = 2",
        "SCAN Reading UNDER sensor = 1 FROM day = 1, day = 2",
        "SCAN Reading UNDER sensor = 1 WHERE value = 3",
        "SCAN COUNT(*) FROM Reading UNDER sensor = 1",
        "SCAN Reading UNDER",
        "SCAN Reading UNDER sensor = 1 TO",
    ] {
        assert!(ParsedScan::new(query).is_err(), "{query} was parsed");
    }
}

/// An ordered SCAN's keywords after whitespace that is not ASCII are read or refused, never a panic
/// ([Resolved #437](../../../../../docs/src/appendix/resolved/ordered-scan-keyword-whitespace.md))
#[test]
fn an_ordered_scans_keyword_after_unicode_whitespace_never_panics() {
    for query in [
        "SCAN T\u{3000}\u{3000}UNDER a = 1",
        "SCAN T\u{a0}\u{a0}\u{a0}UNDER a = 1",
        "SCAN T UNDER a = 1\u{3000}TO b = 2",
        "SCAN T UNDER a = 1\u{3000}\u{a0}FROM b = 2",
        "SCAN T\u{2003}UNDER\u{2003}a = 1",
    ] {
        // whatever it parses to, it parses or refuses by name
        let parsed = std::panic::catch_unwind(|| ParsedScan::new(query).map(|parsed| parsed.ordered.is_some()));
        assert!(parsed.is_ok(), "{query:?} panicked");
    }
    // and a keyword after such whitespace is the keyword, its clause read whole
    let parsed = ParsedScan::new("SCAN T\u{3000}UNDER a = 1").expect("it parses");
    let ordered = parsed.ordered.expect("an ordered scan");
    assert_eq!(ordered.under.len(), 1);
    assert_eq!(ordered.under[0].field, "a");
}

/// An integer past an i64 that a u64 holds is a value, so a u64 placement or order field takes every value it
/// holds, and one past a u64 is one too, which the field's type refuses ([Resolved #440](../../../../../docs/src/appendix/resolved/ordered-scan-review-edges.md))
#[test]
fn an_integer_past_an_i64_is_a_u64() {
    let parsed = ParsedScan::new("SCAN T UNDER a = 18446744073709551615 FROM b = 9223372036854775808").expect("it parses");
    let ordered = parsed.ordered.expect("an ordered scan");
    let under = &ordered.under[0].as_values().expect("a value")[0].value;
    assert_eq!(under.as_u64(), Some(u64::MAX));
    let from = &ordered.from[0].as_values().expect("a value")[0].value;
    assert_eq!(from.as_u64(), Some(1 << 63));
    // and a negative one is still an i64
    let parsed = ParsedScan::new("SCAN T UNDER a = -9223372036854775808").expect("it parses");
    assert_eq!(parsed.ordered.expect("ordered").under[0].as_values().expect("a value")[0].value.as_i64(), Some(i64::MIN));
    // one past a u64 is a value, and no u64
    let query = "SCAN T UNDER a = 18446744073709551616";
    let ordered = ParsedScan::new(query).expect("it parses").ordered.expect("ordered");
    assert_eq!(ParsedOrdered::value_of::<u128>(&ordered.under, "a", query).expect("a u128"), Some(1 << 64));
    let error = ParsedOrdered::value_of::<u64>(&ordered.under, "a", query).expect_err("no u64");
    assert!(error.message.contains("expected u64"), "{error}");
    assert!(ParsedScan::new("SCAN T UNDER a = 340282366920938463463374607431768211456").is_err());
}

/// A statement may open with `AT <level>`, in any case, before a SELECT, a SCAN or a LIST: the level is split off and
/// the statement after it parses as it always did, and an AT naming no level, or naming one and nothing after it, is
/// refused by name at the word that is wrong (F173)
#[test]
fn a_statement_names_its_latency_level_with_at() {
    use crate::shared::levels::LatencyLevel;
    // each level before each kind of statement, and the statement after it parsed as it is
    for (prefix, level) in [("AT CRITICAL", LatencyLevel::Critical), ("at standard", LatencyLevel::Standard), ("  At Bulk", LatencyLevel::Bulk)] {
        let query = format!("{prefix} SELECT * FROM Movie WHERE id = 7");
        let (named, rest) = latency_prefix(&query).unwrap();
        assert_eq!(named, Some(level), "{query}");
        assert_eq!(format!("{:?}", parse(rest.trim_start())), format!("{:?}", parse("SELECT * FROM Movie WHERE id = 7")));
        let scan = format!("{prefix} SCAN Movie");
        let (named, rest) = latency_prefix(&scan).unwrap();
        assert_eq!(named, Some(level));
        assert!(is_scan(rest) && !is_scan(&scan), "the prefix hides the keyword until it is split off");
        let list = format!("{prefix} LIST Posters");
        assert!(is_list(latency_prefix(&list).unwrap().1));
    }
    // a statement with no prefix names none and is the whole statement
    let plain = "SELECT * FROM Movie WHERE id = 7";
    assert_eq!(latency_prefix(plain).unwrap(), (None, plain));
    // a field or a table named at is a statement's, never a prefix
    assert_eq!(latency_prefix("SELECT * FROM at WHERE at = 1").unwrap().0, None);
    // an AT naming no level is refused at that word, naming the levels there are
    let refused = latency_prefix("AT soon SELECT * FROM Movie WHERE id = 7").unwrap_err();
    assert!(refused.message.contains("CRITICAL") && refused.message.contains("soon"), "{}", refused.message);
    assert_eq!((refused.start, refused.end), (3, 7));
    // and a level with no statement after it asks for nothing
    assert!(latency_prefix("AT BULK").is_err());
    assert!(latency_prefix("AT BULK   ").is_err());
    // a refusal of the statement after the prefix points into the whole query
    let query = "AT BULK SELECT * FROM";
    let (_, rest) = latency_prefix(query).unwrap();
    let error = within(ParsedSelect::new(rest).unwrap_err(), query, rest);
    assert_eq!(error.input, query);
    assert!(error.start >= query.len() - rest.len(), "{error:?}");
}

/// The nearest name is the one a slip away, in any case, and none where two are as near or none is near
#[test]
fn the_nearest_name_is_the_one_meant() {
    let known = ["Film", "Seat", "Reading", "日本語"];
    for (written, meant) in [
        // a letter changed, left out, put in, and two swapped
        ("Folm", Some("Film")),
        ("Fil", Some("Film")),
        ("Filmm", Some("Film")),
        ("Flim", Some("Film")),
        // case alone, however much of it
        ("FILM", Some("Film")),
        ("reading", Some("Reading")),
        // two slips in a longer name, and not in a short one
        ("Raedin", Some("Reading")),
        ("Fxxm", None),
        // letters of any width are one each
        ("日木語", Some("日本語")),
        ("Movie", None),
        ("", None),
    ] {
        assert_eq!(nearest(written, known), meant, "{written}");
    }
    // two as near are none, unless a third is nearer
    assert_eq!(nearest("cat", ["bat", "hat"]), None);
    assert_eq!(nearest("cat", ["bat", "hat", "Cat"]), Some("Cat"));
    // a name of one letter is no misspelling of another
    assert_eq!(nearest("a", ["b"]), None);
}

/// A field given twice by `AND` is offered its `IN` list where it was first named, and the rest of the clause as it was
#[test]
fn a_field_given_twice_is_offered_its_list() {
    for (clause, fixed) in [
        ("id = 1 AND id = 2", "id IN (1, 2)"),
        ("a = 1 AND b = 2 AND a = 3", "a IN (1, 3) AND b = 2"),
        ("b = 2 AND a = 1 AND a = 3 AND c = 4 LIMIT 5;", "b = 2 AND a IN (1, 3) AND c = 4 LIMIT 5;"),
        // whichever way either was written, and each value once
        ("a IN (1, 2) AND a = 3", "a IN (1, 2, 3)"),
        ("a = 1 OR a = 2 AND a IN ( 2 , 4 )", "a IN (1, 2, 4)"),
        ("a = 1 AND a = 1", "a IN (1)"),
        // a string is as it was typed, and so is a clause of several lines
        ("a = 'it''s' AND a = 'AND é'", "a IN ('it''s', 'AND é')"),
        ("a = 1\n  AND b = 2\n  AND a = 3\nLIMIT 1", "a IN (1, 3)\n  AND b = 2\nLIMIT 1"),
    ] {
        for before in ["SELECT * FROM T WHERE ", "SCAN T WHERE "] {
            let query = format!("{before}{clause}");
            let error = match before.starts_with("SCAN") {
                true => ParsedScan::new(&query).expect_err("it is refused"),
                false => ParsedSelect::new(&query).expect_err("it is refused"),
            };
            let applied = error.fix.expect("it is offered a fix").apply(&query).expect("it is of this query");
            assert_eq!(applied, format!("{before}{fixed}"));
            assert!(ParsedSelect::new(&applied.replacen("SCAN T", "SELECT * FROM T", 1)).is_ok(), "{applied}");
        }
    }
    // three are two fixes, one after the other
    let query = "SELECT * FROM T WHERE a = 1 AND a = 2 AND a = 3";
    let once = ParsedSelect::new(query).expect_err("refused").fix.expect("a fix").apply(query).expect("it applies");
    let twice = ParsedSelect::new(&once).expect_err("refused").fix.expect("a fix").apply(&once).expect("it applies");
    assert_eq!(twice, "SELECT * FROM T WHERE a IN (1, 2, 3)");
}

/// A refusal that does not say which of several rewrites was meant offers none
#[test]
fn a_refusal_with_no_one_rewrite_offers_none() {
    for query in [
        "SELECT * FROM T WHERE a = 1 AND a > 2",
        "SELECT * FROM T WHERE a > 1 AND a > 2",
        "SELECT * FROM T WHERE a = 1 OR b = 2",
        "SELECT * FROM T WHERE a = ",
        "PICK * FROM T",
    ] {
        assert_eq!(ParsedSelect::new(query).expect_err("it is refused").fix, None, "{query}");
    }
}

/// A fix is put in no text it is not of
#[test]
fn a_fix_of_another_text_does_not_apply() {
    let fix = crate::client::ShqlFix::new(1, 3, "x");
    assert_eq!(fix.apply("abcd").as_deref(), Some("axd"));
    // past its end, and inside a character
    assert_eq!(fix.apply("ab"), None);
    assert_eq!(fix.apply("日本"), None);
    assert_eq!(fix.after(2).apply("__abcd").as_deref(), Some("__axd"));
}

/// A null test is read in any case and spacing, names no value, and leaves what follows it to be read
/// ([F196](../../../../../docs/src/features/null-tests.md))
#[test]
fn a_null_test_is_read_however_it_is_spelled() {
    for (test, negated) in [("IS NULL", false), ("is null", false), ("Is  Not\tNull", true), ("IS NOT NULL", true)] {
        for (after, conditions, limit) in [("", 1, None), (";", 1, None), (" AND b = 1", 2, None), (" LIMIT 5", 1, Some(5))] {
            let query = format!("SCAN T WHERE a {test}{after}");
            let parsed = ParsedScan::new(&query).unwrap_or_else(|error| panic!("{query}: {error}"));
            assert_eq!((parsed.conditions.len(), parsed.limit), (conditions, limit), "{query}");
            let clause = &parsed.conditions[0];
            assert!(matches!(clause.constraint, WhereConstraint::Null { negated: read } if read == negated), "{query}");
            assert!(clause.is_null_test() && clause.values().next().is_none(), "{query}");
            assert!(clause.as_values().is_none() && clause.as_range().is_none(), "{query}");
        }
    }
    // two fields each have their own, and an aggregate's WHERE takes them too
    let parsed = ParsedScan::new("SCAN COUNT(*) FROM T WHERE a IS NOT NULL AND b IS NULL GROUP BY c").expect("it parses");
    assert!(parsed.conditions.iter().all(WhereClause::is_null_test));
}

/// A null test that is cut short, and one joined to anything else on its field, is refused by what is wrong with it
#[test]
fn a_null_test_that_says_too_little_or_too_much_is_refused() {
    for (query, says) in [
        ("SCAN T WHERE a IS", "Expected NULL or NOT NULL after 'a IS'"),
        ("SCAN T WHERE a IS 5", "Expected NULL or NOT NULL after 'a IS'"),
        ("SCAN T WHERE a IS NOT", "Expected NULL after 'a IS NOT'"),
        ("SCAN T WHERE a IS NOT 'x'", "Expected NULL after 'a IS NOT'"),
        ("SCAN T WHERE a IS NULLS", "Expected NULL or NOT NULL"),
        ("SCAN T WHERE a ISNULL", "Expected an operator after field 'a'"),
        ("SCAN T WHERE a IS NULL AND a = 1", "constrained again by AND"),
        ("SCAN T WHERE a > 1 AND a IS NOT NULL", "constrained again by AND"),
        ("SCAN T WHERE a IS NULL AND a IS NOT NULL", "constrained again by AND"),
        ("SCAN T WHERE a IS NULL OR a = 1", "constrained again by OR"),
        ("SCAN T WHERE a = 1 OR a IS NULL", "constrained again by OR"),
        ("SCAN T WHERE a IS NULL OR b IS NULL", "'a' cannot be OR'd with 'b'"),
    ] {
        let error = ParsedScan::new(query).expect_err(query);
        assert!(error.message.contains(says), "{query} said {}", error.message);
        assert_eq!(error.fix, None, "{query}");
    }
    // a field may be named as either keyword is
    let parsed = ParsedScan::new("SCAN T WHERE is IS NOT NULL AND null = 1").expect("it parses");
    assert_eq!([&parsed.conditions[0].field, &parsed.conditions[1].field], ["is", "null"]);
}

/// A read's `WHERE` takes a list and a map wherever it takes a value, as a write's does
/// ([F186](../../../../../docs/src/features/typed-grid-values.md))
#[test]
fn a_where_takes_lists_and_maps() {
    let query = "SELECT * FROM Movie WHERE at = {'x': 1, 'tags': ['a''b', null]} AND ids IN ([1, 2], []) AND span > [3] LIMIT 5";
    let parsed = parse(query);
    assert_eq!((parsed.conditions.len(), parsed.limit), (3, Some(5)));
    let printed: Vec<String> = parsed.conditions.iter().flat_map(WhereClause::values).map(|found| literal(&found.value)).collect();
    assert_eq!(printed[..3], ["{'tags': ['a''b', null], 'x': 1}", "[1, 2]", "[]"]);
    // each is where it was written, whole
    let spans: Vec<&str> = parsed.conditions.iter().flat_map(WhereClause::values).map(|found| &query[found.start..found.end]).collect();
    assert_eq!(spans[..3], ["{'x': 1, 'tags': ['a''b', null]}", "[1, 2]", "[]"]);
    let WhereConstraint::Range(range) = &parsed.conditions[2].constraint else { panic!("a comparison bounds a range") };
    assert_eq!(range.lower.as_ref().map(|bound| literal(&bound.value.value)).as_deref(), Some("[3]"));
    // one written wrong is refused where it goes wrong, by the field it is for
    for (value, why) in [
        ("[1", "in the list for field 'at'"),
        ("{1: 2}", "Expected a quoted key in the map for field 'at'"),
        ("[1e400]", "field 'at'"),
    ] {
        let error = parse_err(&format!("SELECT * FROM Movie WHERE at = {value}"));
        assert!(error.contains(why), "{value}: {error}");
    }
    let deep = "[".repeat(LITERAL_NESTING_CAP + 1) + &"]".repeat(LITERAL_NESTING_CAP + 1);
    assert!(parse_err(&format!("SELECT * FROM Movie WHERE at = {deep}")).contains("nests more than"));
}
