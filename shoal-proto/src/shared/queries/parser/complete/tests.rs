//! Tests for working out where a cursor sits in a partially typed query
//!
//! These cover [`analyze`] only, which knows nothing about any schema. Turning a position into
//! actual table and field names is covered by the tests in the `shoal` crate, where a real
//! database schema is available.

use super::{analyze, tokenize_placed, Expecting, ExpectingScan, ExpectingWrite, OrderClause, Token};
use crate::shared::queries::parser::AggregateFunction;

/// Analyze a query with the cursor at the end of it
///
/// # Arguments
///
/// * `query` - The query to analyze
fn at_end(query: &str) -> super::CompletionContext {
    analyze(query, query.len())
}

#[test]
fn empty_query_expects_select() {
    let context = at_end("");
    assert_eq!(context.expecting, Expecting::Select);
    assert_eq!(context.word, "");
    assert_eq!(context.word_start, 0);
}

#[test]
fn partial_select_expects_select() {
    let context = at_end("SEL");
    assert_eq!(context.expecting, Expecting::Select);
    assert_eq!(context.word, "SEL");
    assert_eq!(context.word_start, 0);
    assert_eq!(context.word_end, 3);
}

#[test]
fn walks_the_opening_keywords() {
    assert_eq!(at_end("SELECT ").expecting, Expecting::Star);
    assert_eq!(at_end("SELECT * ").expecting, Expecting::From);
    assert_eq!(at_end("SELECT * FROM ").expecting, Expecting::Table);
    assert_eq!(at_end("SELECT * FROM Movie ").expecting, Expecting::Where);
}

#[test]
fn keywords_are_case_insensitive() {
    assert_eq!(at_end("select * from ").expecting, Expecting::Table);
    assert_eq!(
        at_end("SeLeCt * FrOm Movie WhErE ").expecting,
        Expecting::Field
    );
}

#[test]
fn partial_table_name_is_the_word() {
    let context = at_end("SELECT * FROM Mov");
    assert_eq!(context.expecting, Expecting::Table);
    assert_eq!(context.word, "Mov");
    assert_eq!(context.word_start, 14);
}

#[test]
fn tracks_the_table_being_read() {
    let context = at_end("SELECT * FROM Movie WHERE ");
    assert_eq!(context.expecting, Expecting::Field);
    assert_eq!(context.table.as_deref(), Some("Movie"));
    assert_eq!(context.word, "");
}

#[test]
fn partial_field_name_is_the_word() {
    let context = at_end("SELECT * FROM Movie WHERE ti");
    assert_eq!(context.expecting, Expecting::Field);
    assert_eq!(context.table.as_deref(), Some("Movie"));
    assert_eq!(context.word, "ti");
}

#[test]
fn field_without_a_value_expects_an_operator() {
    let context = at_end("SELECT * FROM Movie WHERE id ");
    assert_eq!(
        context.expecting,
        Expecting::Operator {
            field: "id".to_string()
        }
    );
}

#[test]
fn expects_a_value_after_each_range_operator() {
    // every range operator puts us where an equals would, waiting for the value it bounds at
    for query in [
        "SELECT * FROM Movie WHERE title > ",
        "SELECT * FROM Movie WHERE title >= ",
        "SELECT * FROM Movie WHERE title < ",
        "SELECT * FROM Movie WHERE title <= ",
    ] {
        assert_eq!(
            at_end(query).expecting,
            Expecting::Value {
                field: "title".to_string()
            },
            "unexpected expectation for '{}'",
            query
        );
    }
}

#[test]
/// The `=` of `<=` is swallowed by the operator rather than read as a second one
///
/// `<` and `>` used to fall into the numeric fallback of the tokenizer, so a bounded query
/// derailed to `Nothing` and offered no completions at all.
fn a_two_character_operator_is_one_token() {
    // a bounded condition is complete, so what follows it is another condition or a limit
    assert_eq!(
        at_end("SELECT * FROM Movie WHERE title >= 'a' ").expecting,
        Expecting::Continuation
    );
    // and the second half of a range picks up where the first left off
    assert_eq!(
        at_end("SELECT * FROM Movie WHERE title >= 'a' AND title < 'm' ").expecting,
        Expecting::Continuation
    );
}

#[test]
fn expects_a_value_after_equals() {
    let context = at_end("SELECT * FROM Movie WHERE watched = ");
    assert_eq!(
        context.expecting,
        Expecting::Value {
            field: "watched".to_string()
        }
    );
    assert_eq!(context.table.as_deref(), Some("Movie"));
}

#[test]
fn partial_value_keeps_the_field() {
    let context = at_end("SELECT * FROM Movie WHERE watched = tr");
    assert_eq!(
        context.expecting,
        Expecting::Value {
            field: "watched".to_string()
        }
    );
    assert_eq!(context.word, "tr");
}

#[test]
fn expects_a_continuation_after_a_value() {
    assert_eq!(
        at_end("SELECT * FROM Movie WHERE id = 550 ").expecting,
        Expecting::Continuation
    );
    assert_eq!(
        at_end("SELECT * FROM Movie WHERE title = 'Alien' ").expecting,
        Expecting::Continuation
    );
    assert_eq!(
        at_end("SELECT * FROM Movie WHERE watched = true ").expecting,
        Expecting::Continuation
    );
}

#[test]
fn expects_a_field_after_and() {
    let context = at_end("SELECT * FROM Movie WHERE id = 550 AND ");
    assert_eq!(context.expecting, Expecting::Field);
    assert_eq!(context.table.as_deref(), Some("Movie"));
}

#[test]
fn walks_a_limit_clause() {
    assert_eq!(
        at_end("SELECT * FROM Movie WHERE id = 550 LIMIT ").expecting,
        Expecting::LimitCount
    );
    assert_eq!(
        at_end("SELECT * FROM Movie WHERE id = 550 LIMIT 10 ").expecting,
        Expecting::End
    );
}

#[test]
fn a_finished_query_expects_nothing() {
    assert_eq!(
        at_end("SELECT * FROM Movie WHERE id = 550;").expecting,
        Expecting::Nothing
    );
}

#[test]
fn a_malformed_query_expects_nothing() {
    assert_eq!(at_end("DELETE * FROM Movie ").expecting, Expecting::Nothing);
    assert_eq!(
        at_end("SELECT * * FROM Movie ").expecting,
        Expecting::Nothing
    );
}

#[test]
fn a_projection_stands_where_the_star_does() {
    // a name in place of the star is a projection, so what follows it is still the FROM
    assert_eq!(at_end("SELECT MovieSummary ").expecting, Expecting::From);
    // and the rest of the query carries on exactly as it does after a star
    assert_eq!(
        at_end("SELECT MovieSummary FROM Movie ").expecting,
        Expecting::Where
    );
}

#[test]
fn a_cursor_in_the_middle_only_sees_what_is_behind_it() {
    let query = "SELECT * FROM Movie WHERE id = 550";
    // put the cursor in the middle of the table name
    let cursor = "SELECT * FROM Mov".len();
    let context = analyze(query, cursor);
    assert_eq!(context.expecting, Expecting::Table);
    assert_eq!(context.word, "Mov");
    assert_eq!(context.word_start, 14);
    assert_eq!(context.word_end, cursor);
    // the table hasn't been fully typed yet as far as the cursor is concerned
    assert_eq!(context.table, None);
}

#[test]
fn a_cursor_inside_a_string_literal_suggests_nothing() {
    let context = at_end("SELECT * FROM Movie WHERE title = 'Ali");
    assert_eq!(context.expecting, Expecting::Nothing);
}

#[test]
fn handles_multibyte_identifiers() {
    let context = at_end("SELECT * FROM Ünsorted WHERE café");
    assert_eq!(context.expecting, Expecting::Field);
    assert_eq!(context.table.as_deref(), Some("Ünsorted"));
    assert_eq!(context.word, "café");
    // the word starts after "SELECT * FROM Ünsorted WHERE ", which is not its character count
    assert_eq!(&context.word_start, &"SELECT * FROM Ünsorted WHERE ".len());
}

#[test]
/// A doubled quote inside a literal is one token, so what follows it is read as usual
fn a_doubled_quote_does_not_split_a_string_literal() {
    // a closed literal holding a doubled quote is followed by a continuation, like any other
    assert_eq!(
        at_end("SELECT * FROM Movie WHERE title = 'it''s' ").expecting,
        Expecting::Continuation
    );
    // and a field after the AND that follows it
    assert_eq!(
        at_end("SELECT * FROM Movie WHERE title = 'it''s' AND ").expecting,
        Expecting::Field
    );
    // a cursor after the doubled quote is still inside the literal
    assert_eq!(
        at_end("SELECT * FROM Movie WHERE title = 'it''").expecting,
        Expecting::Nothing
    );
}

#[test]
fn handles_a_multibyte_value_before_the_cursor() {
    let context = at_end("SELECT * FROM Movie WHERE title = 'café' ");
    assert_eq!(context.expecting, Expecting::Continuation);
}

#[test]
fn a_cursor_past_the_end_is_clamped() {
    let query = "SELECT * FROM ";
    let context = analyze(query, query.len() + 100);
    assert_eq!(context.expecting, Expecting::Table);
    assert_eq!(context.word_end, query.len());
}

#[test]
fn a_field_can_be_followed_by_an_in_list() {
    // a field on its own is waiting for an operator
    let context = at_end("SELECT * FROM Movie WHERE id ");
    assert_eq!(
        context.expecting,
        Expecting::Operator {
            field: "id".to_string()
        }
    );
    // the IN keyword is waiting for the paren that opens its list
    let context = at_end("SELECT * FROM Movie WHERE id IN ");
    assert_eq!(
        context.expecting,
        Expecting::OpenList {
            field: "id".to_string()
        }
    );
    // and once that paren is typed we are waiting for a value
    let context = at_end("SELECT * FROM Movie WHERE id IN (");
    assert_eq!(
        context.expecting,
        Expecting::ValueList {
            field: "id".to_string()
        }
    );
}

#[test]
fn walks_the_values_of_an_in_list() {
    // a value in a list can be followed by another or by the closing paren
    let context = at_end("SELECT * FROM Movie WHERE id IN (550 ");
    assert_eq!(
        context.expecting,
        Expecting::ListContinuation {
            field: "id".to_string()
        }
    );
    // a comma puts us back to expecting a value
    let context = at_end("SELECT * FROM Movie WHERE id IN (550, ");
    assert_eq!(
        context.expecting,
        Expecting::ValueList {
            field: "id".to_string()
        }
    );
    // and closing the list completes the condition
    let context = at_end("SELECT * FROM Movie WHERE id IN (550, 551) ");
    assert_eq!(context.expecting, Expecting::Continuation);
}

#[test]
fn an_in_list_may_hold_any_literal() {
    // a string literal closes as it does anywhere else
    let context = at_end("SELECT * FROM Movie WHERE title IN ('Alien' ");
    assert_eq!(
        context.expecting,
        Expecting::ListContinuation {
            field: "title".to_string()
        }
    );
    // and so does a bare boolean
    let context = at_end("SELECT * FROM Movie WHERE watched IN (true ");
    assert_eq!(
        context.expecting,
        Expecting::ListContinuation {
            field: "watched".to_string()
        }
    );
}

#[test]
fn an_or_expects_another_field_the_way_an_and_does() {
    // both connectives put the cursor back to naming a field
    let context = at_end("SELECT * FROM Movie WHERE id = 550 OR ");
    assert_eq!(context.expecting, Expecting::Field);
    // and a lowercase or is the same keyword
    let context = at_end("SELECT * FROM Movie WHERE id = 550 or ");
    assert_eq!(context.expecting, Expecting::Field);
}

/// An AT before a query expects a latency level, and once one is named the query starts as it always does (F173)
#[test]
fn an_at_expects_a_level_and_then_the_query() {
    // the level after the AT, typed or not yet
    assert_eq!(at_end("AT ").expecting, Expecting::Level);
    let context = at_end("AT cri");
    assert_eq!(context.expecting, Expecting::Level);
    assert_eq!(context.word, "cri");
    // a level named, and the query after it walked as before
    assert_eq!(at_end("AT CRITICAL ").expecting, Expecting::Select);
    assert_eq!(at_end("at bulk SELECT ").expecting, Expecting::Star);
    let context = at_end("AT STANDARD SELECT * FROM Movie WHERE ti");
    assert_eq!(context.expecting, Expecting::Field);
    assert_eq!(context.table.as_deref(), Some("Movie"));
    // a word after AT that names no level leaves nothing to offer
    assert_eq!(at_end("AT soon ").expecting, Expecting::Nothing);
}

/// A query names its level once: after `AT <level>` the level is kept, and a second AT expects nothing
/// ([Resolved #533](../../../../../../docs/src/appendix/resolved/m40-review-edges.md))
#[test]
fn an_at_is_offered_once() {
    use crate::shared::levels::LatencyLevel;
    // the level kept, beside the query's start it leaves expected
    let context = at_end("AT CRITICAL ");
    assert_eq!(context.level, Some(LatencyLevel::Critical));
    assert_eq!(context.expecting, Expecting::Select);
    // and a second AT after it is no part of a query
    assert_eq!(at_end("AT CRITICAL AT ").expecting, Expecting::Nothing);
    // a query that names none has none
    assert_eq!(at_end("SELECT ").level, None);
}

/// Each part of a write is expected in its turn, and the clause's fields are kept
#[test]
fn walks_each_write() {
    use ExpectingWrite as Write;
    // a value for a field, and the equals sign before it
    let value = |field: &str| Write::Value { field: field.to_owned() };
    let equals = |field: &str| Write::Equals { field: field.to_owned() };
    // the text before the cursor, what it expects, and the fields its clause has named
    let cases: [(&str, Write, &[&str]); 34] = [
        ("INSERT ", Write::Into, &[]),
        ("insert into Movie ", Write::OpenFields, &[]),
        ("INSERT INTO Movie (", Write::InsertField, &[]),
        ("INSERT INTO Movie (id ", Write::InsertFieldEnd, &["id"]),
        ("INSERT INTO Movie (id, ti", Write::InsertField, &["id"]),
        ("INSERT INTO Movie (id, title) ", Write::Values, &["id", "title"]),
        ("INSERT INTO Movie (id, title) VALUES ", Write::OpenValues, &["id", "title"]),
        ("INSERT INTO Movie (id, title) VALUES (", value("id"), &["id", "title"]),
        ("INSERT INTO Movie (id, title) VALUES (1 ", Write::InsertValueEnd { filled: false }, &["id", "title"]),
        ("INSERT INTO Movie (id, title) VALUES (1, ", value("title"), &["id", "title"]),
        ("INSERT INTO Movie (id, title) VALUES ([1, {'a': 2}], ", value("title"), &["id", "title"]),
        ("INSERT INTO Movie (id, title) VALUES (1, 'a, b' ", Write::InsertValueEnd { filled: true }, &["id", "title"]),
        ("UPDATE Movie ", Write::Set, &[]),
        ("UPDATE Movie SET ", Write::SetField, &[]),
        ("UPDATE Movie SET data ", equals("data"), &["data"]),
        ("UPDATE Movie SET data = ", value("data"), &["data"]),
        ("UPDATE Movie SET data = 'x' ", Write::SetEnd, &["data"]),
        ("UPDATE Movie SET data = ['x', 1] ", Write::SetEnd, &["data"]),
        ("UPDATE Movie SET data = null, ", Write::SetField, &["data"]),
        ("UPDATE Movie SET data = null WHERE ", Write::KeyField, &[]),
        ("DELETE FROM Movie WHERE ", Write::KeyField, &[]),
        ("DELETE FROM Movie WHERE id ", equals("id"), &["id"]),
        ("DELETE FROM Movie WHERE id = ", value("id"), &["id"]),
        ("DELETE FROM Movie WHERE id = 1 ", Write::KeyEnd, &["id"]),
        ("DELETE FROM Movie WHERE id = 1 AND ", Write::KeyField, &["id"]),
        // the condition of each, whose fields are its own
        ("INSERT INTO Movie (id) VALUES (1) ", Write::InsertEnd, &["id"]),
        ("INSERT INTO Movie (id) VALUES (1) IF ", Write::Not, &["id"]),
        ("INSERT INTO Movie (id) VALUES (1) if not ", Write::Exists, &["id"]),
        ("DELETE FROM Movie WHERE id = 1 I", Write::KeyEnd, &["id"]),
        ("DELETE FROM Movie WHERE id = 1 IF ", Write::ConditionField, &[]),
        ("DELETE FROM Movie WHERE id = 1 IF title ", equals("title"), &["title"]),
        ("DELETE FROM Movie WHERE id = 1 IF title = ", value("title"), &["title"]),
        ("UPDATE Movie SET data = 'x' WHERE id = 1 IF title = 'x' ", Write::ConditionEnd, &["title"]),
        ("UPDATE Movie SET data = 'x' WHERE id = 1 IF title = 'x' AND ", Write::ConditionField, &["title"]),
    ];
    for (typed, expecting, named) in cases {
        let context = at_end(typed);
        assert_eq!(context.expecting, Expecting::Write(expecting), "after '{typed}'");
        assert_eq!(context.named, named, "after '{typed}'");
        // the table is known as soon as it is named
        assert_eq!(context.table.is_some(), typed.contains("Movie"), "after '{typed}'");
    }
    // what a write shares with a read is expected as a read's is
    assert_eq!(at_end("INSERT INTO ").expecting, Expecting::Table);
    assert_eq!(at_end("UPDATE ").expecting, Expecting::Table);
    assert_eq!(at_end("DELETE ").expecting, Expecting::From);
    assert_eq!(at_end("DELETE FROM ").expecting, Expecting::Table);
    assert_eq!(at_end("DELETE FROM Movie ").expecting, Expecting::Where);
}

/// Nothing is expected inside a list or a map, after a finished write, or once one is malformed
#[test]
fn a_write_with_nothing_to_offer_expects_nothing() {
    for typed in [
        "UPDATE Movie SET data = [",
        "UPDATE Movie SET data = {'a': ",
        "UPDATE Movie SET data = [[1], ",
        "INSERT INTO Movie (id) VALUES (1);",
        "INSERT INTO Movie (id) VALUES (1) IF NOT EXISTS ",
        "INSERT INTO Movie (id) VALUES (1) AND ",
        "DELETE FROM Movie WHERE id = 1 IF title = 'x' OR ",
        "DELETE FROM Movie WHERE id = 1 IF title = 'x' IF ",
        "DELETE FROM Movie WHERE id = 1;",
        "DELETE FROM Movie WHERE id > ",
        "DELETE FROM Movie WHERE id = 1 OR ",
        "UPDATE Movie WHERE ",
        "INSERT INTO Movie VALUES ",
        "UPDATE Movie SET data = ] ",
    ] {
        assert_eq!(at_end(typed).expecting, Expecting::Nothing, "after '{typed}'");
    }
}

/// Nothing is expected inside a list or a map of a read's either, and what follows a whole one is what follows any value
/// ([F186](../../../../../../docs/src/features/typed-grid-values.md))
#[test]
fn a_read_is_walked_past_a_list_or_a_map() {
    for open in ["[", "[1, ", "{'a': ", "[{'a': [1]}, ", "[[1], "] {
        for before in ["SELECT * FROM Movie WHERE data = ", "SCAN Movie WHERE data IN ([1], ", "SELECT * FROM Movie WHERE data > "] {
            assert_eq!(at_end(&format!("{before}{open}")).expecting, Expecting::Nothing, "{before}{open}");
        }
    }
    for whole in ["[]", "[1, 'a, ]']", "{'a': [1], 'b': null}"] {
        assert_eq!(at_end(&format!("SELECT * FROM Movie WHERE data = {whole} ")).expecting, Expecting::Continuation);
        assert_eq!(at_end(&format!("SELECT * FROM Movie WHERE data = {whole} AND ")).expecting, Expecting::Field);
        let filtered = Expecting::Scan(ExpectingScan::FilterEnd { aggregated: false });
        assert_eq!(at_end(&format!("SCAN Movie WHERE data = {whole} ")).expecting, filtered);
        let list = at_end(&format!("SELECT * FROM Movie WHERE data IN ({whole} ")).expecting;
        assert_eq!(list, Expecting::ListContinuation { field: "data".to_owned() });
        assert_eq!(at_end(&format!("SELECT * FROM Movie WHERE data IN ({whole}, 1) ")).expecting, Expecting::Continuation);
    }
    // one closed that was never opened is no value
    assert_eq!(at_end("SELECT * FROM Movie WHERE data = ] ").expecting, Expecting::Nothing);
}

/// A number is one token with its exponent, so what follows it is expected as after any other
#[test]
fn an_exponent_is_part_of_its_number() {
    for number in ["1e9", "2.5e-3", "-1.5E+3", "+1e0"] {
        let query = format!("SELECT * FROM Movie WHERE id = {number} ");
        assert_eq!(at_end(&query).expecting, Expecting::Continuation, "{query}");
        let query = format!("SELECT * FROM Movie WHERE id IN ({number}, {number}) AND ");
        assert_eq!(at_end(&query).expecting, Expecting::Field, "{query}");
        let query = format!("UPDATE Movie SET data = {number} WHERE ");
        assert_eq!(at_end(&query).expecting, Expecting::Write(ExpectingWrite::KeyField), "{query}");
        // and so is one whose sign is typed and whose digits are not
        let typed = number.trim_end_matches(|c: char| c.is_ascii_digit());
        if typed.ends_with(['-', '+']) {
            let query = format!("SELECT * FROM Movie WHERE id = {typed}");
            assert_eq!(at_end(&query).expecting, Expecting::Continuation, "{query}");
        }
    }
}

/// Each part of a scan is expected in its turn, and the clause's fields are kept
#[test]
fn walks_each_scan() {
    use AggregateFunction as Function;
    use ExpectingScan as Scan;
    use OrderClause::{From, To, Under};
    let argument = |function| Scan::Argument { function };
    let end = |function| Scan::ArgumentEnd { function };
    let rows = false;
    // the text before the cursor, what it expects, and the fields its clause has named
    let cases: Vec<(&str, Scan, &[&str])> = vec![
        ("SCAN ", Scan::Source, &[]),
        ("scan Mo", Scan::Source, &[]),
        ("SCAN Movie ", Scan::TableEnd { aggregated: rows }, &[]),
        ("SCAN Movie WHERE ", Scan::FilterField, &[]),
        ("SCAN Movie WHERE year = 1 ", Scan::FilterEnd { aggregated: rows }, &["year"]),
        ("SCAN Movie WHERE year IN (1, 2) ", Scan::FilterEnd { aggregated: rows }, &["year"]),
        ("SCAN Movie WHERE year = 1 OR ", Scan::SameField, &["year"]),
        ("SCAN Movie WHERE year = 1 OR year = 2 AND ", Scan::FilterField, &["year"]),
        // a null test, a word at a time (F196)
        ("SCAN Movie WHERE year IS ", Scan::Null, &["year"]),
        ("scan Movie where year is no", Scan::Null, &["year"]),
        ("SCAN Movie WHERE year IS NOT ", Scan::NotNull, &["year"]),
        ("SCAN Movie WHERE year IS NULL ", Scan::NullEnd { aggregated: rows }, &["year"]),
        ("SCAN Movie WHERE year IS NOT NULL ", Scan::NullEnd { aggregated: rows }, &["year"]),
        ("SCAN Movie WHERE year IS NOT NULL AND ", Scan::FilterField, &["year"]),
        ("SCAN SUM(year) FROM Movie WHERE year IS NULL ", Scan::NullEnd { aggregated: true }, &["year"]),
        ("SCAN SUM(year) FROM Movie WHERE year IS NULL GROUP ", Scan::By, &["year"]),
        // an aggregate, known by its paren, and what it is of
        ("SCAN COUNT(", argument(Function::Count), &[]),
        ("SCAN count (* ", end(Function::Count), &[]),
        ("SCAN COUNT(DISTINCT ", argument(Function::CountDistinct), &[]),
        ("SCAN COUNT(DISTINCT year ", end(Function::CountDistinct), &[]),
        ("SCAN COUNT(year ", end(Function::CountOf), &[]),
        ("SCAN COUNT(year, ", argument(Function::CountOf), &[]),
        ("SCAN SUM(", argument(Function::Sum), &[]),
        ("SCAN SUM(year ", end(Function::Sum), &[]),
        ("SCAN SUM(year) ", Scan::AggregateEnd, &[]),
        ("SCAN SUM(year), ", Scan::Aggregate, &[]),
        ("SCAN SUM(year), MAX ", Scan::OpenArgument { function: Function::Max }, &[]),
        // a field may be named as the keyword is
        ("SCAN COUNT(distinct) ", Scan::AggregateEnd, &[]),
        ("SCAN COUNT(distinct, ", argument(Function::CountOf), &[]),
        ("SCAN SUM(year) FROM ", Scan::AggregateTable, &[]),
        ("SCAN SUM(year) FROM Movie ", Scan::TableEnd { aggregated: true }, &[]),
        ("SCAN SUM(year) FROM Movie WHERE year = 1 ", Scan::FilterEnd { aggregated: true }, &["year"]),
        ("SCAN SUM(year) FROM Movie GROUP ", Scan::By, &[]),
        // what it is grouped by, named apart from its filter
        ("SCAN SUM(year) FROM Movie WHERE year = 1 GROUP BY ", Scan::GroupField, &[]),
        ("SCAN SUM(year) FROM Movie GROUP BY year ", Scan::GroupEnd, &["year"]),
        ("SCAN SUM(year) FROM Movie GROUP BY year, ", Scan::GroupField, &["year"]),
        ("SCAN SUM(year) FROM Movie GROUP BY year, day ", Scan::GroupEnd, &["year", "day"]),
        // an ordered scan's clauses, each with fields of its own
        ("SCAN Movie UNDER ", Scan::OrderField { clause: Under }, &[]),
        ("SCAN Movie UNDER year ", Scan::OrderEquals { clause: Under, field: "year".to_owned() }, &["year"]),
        ("SCAN Movie UNDER year = ", Scan::OrderValue { clause: Under, field: "year".to_owned() }, &["year"]),
        ("SCAN Movie UNDER year = 1 ", Scan::OrderEnd { clause: Under }, &["year"]),
        ("SCAN Movie UNDER year = 1, ", Scan::OrderField { clause: Under }, &["year"]),
        ("SCAN Movie UNDER year = 1 FROM ", Scan::OrderField { clause: From }, &[]),
        ("SCAN Movie UNDER year = 1 FROM day = 'a' TO ", Scan::OrderField { clause: To }, &[]),
        ("SCAN Movie UNDER year = 1 TO day = 'a' ", Scan::OrderEnd { clause: To }, &["day"]),
        ("SCAN Movie UNDER year = 1 ROWS ", Scan::RowsEnd, &["year"]),
    ];
    for (typed, expecting, named) in cases {
        let context = at_end(typed);
        assert_eq!(context.expecting, Expecting::Scan(expecting), "after '{typed}'");
        assert_eq!(context.named, named, "after '{typed}'");
        // the table is known as soon as it is named
        assert_eq!(context.table.is_some(), typed.contains("Movie"), "after '{typed}'");
    }
    // a null test is its field's only condition, and no SELECT has one
    for typed in ["SCAN Movie WHERE year IS NULL OR ", "SELECT * FROM Movie WHERE year IS ", "SELECT COUNT(*) FROM Movie WHERE year IS "] {
        assert_eq!(at_end(typed).expecting, Expecting::Nothing, "after '{typed}'");
    }
    // a condition is walked as a read's is
    let year = || "year".to_owned();
    assert_eq!(at_end("SCAN Movie WHERE year ").expecting, Expecting::Operator { field: year() });
    assert_eq!(at_end("SCAN Movie WHERE year = ").expecting, Expecting::Value { field: year() });
    assert_eq!(at_end("SCAN Movie WHERE year IN (1 ").expecting, Expecting::ListContinuation { field: year() });
    for typed in ["SCAN Movie LIMIT ", "SCAN Movie WHERE year = 1 LIMIT ", "SCAN Movie UNDER year = 1 LIMIT ", "SCAN Movie UNDER year = 1 ROWS LIMIT "] {
        assert_eq!(at_end(typed).expecting, Expecting::LimitCount, "after '{typed}'");
    }
}

/// An aggregate is of the table named after the cursor, which no other part of a statement looks for
#[test]
fn an_aggregates_table_is_found_past_the_cursor() {
    let typed = "SCAN SUM(ye";
    let context = analyze("SCAN SUM(year), COUNT(*) FROM Movie WHERE year = 1", typed.len());
    assert_eq!(context.table.as_deref(), Some("Movie"));
    assert_eq!(context.word, "ye");
    // where there is none yet, there is none
    assert_eq!(analyze("SCAN SUM(year) FROM ", typed.len()).table, None);
    assert_eq!(analyze("SELECT * FROM Movie", "SELECT ".len()).table, None);
}

/// A `SELECT` of aggregates is walked as a scan's up to its table and as a read's from there, and takes no `LIMIT`
/// ([F195](../../../../../../docs/src/features/partition-totals.md))
#[test]
fn walks_a_select_of_aggregates() {
    use AggregateFunction as Function;
    use ExpectingScan as Scan;
    for (typed, expecting) in [
        ("SELECT COUNT(", Scan::Argument { function: Function::Count }),
        ("SELECT SUM(year ", Scan::ArgumentEnd { function: Function::Sum }),
        ("SELECT SUM(year) ", Scan::AggregateEnd),
        ("SELECT SUM(year), ", Scan::Aggregate),
        ("SELECT SUM(year) FROM ", Scan::AggregateTable),
    ] {
        assert_eq!(at_end(typed).expecting, Expecting::Scan(expecting), "after '{typed}'");
    }
    // a name is a projection's until its paren
    assert_eq!(at_end("SELECT COUNT ").expecting, Expecting::From);
    let year = || "year".to_owned();
    for (typed, expecting) in [
        ("SELECT SUM(year) FROM Movie ", Expecting::Where),
        ("SELECT SUM(year) FROM Movie WHERE year = ", Expecting::Value { field: year() }),
        ("SELECT SUM(year) FROM Movie WHERE year = 1 ", Expecting::Continuation),
        ("SELECT SUM(year) FROM Movie WHERE year = 1 LIMIT ", Expecting::Nothing),
    ] {
        let context = at_end(typed);
        assert_eq!(context.expecting, expecting, "after '{typed}'");
        assert_eq!(context.table.as_deref(), Some("Movie"), "after '{typed}'");
    }
    // its table is known while its aggregates are typed, as a scan's is
    let typed = "SELECT SUM(ye";
    assert_eq!(analyze("SELECT SUM(year) FROM Movie WHERE id = 1", typed.len()).table.as_deref(), Some("Movie"));
}

/// Each part of a listing is expected in its turn
#[test]
fn walks_a_list() {
    assert_eq!(at_end("LIST ").expecting, Expecting::Scan(ExpectingScan::Bucket));
    assert_eq!(at_end("list Pos").expecting, Expecting::Scan(ExpectingScan::Bucket));
    assert_eq!(at_end("LIST Posters ").expecting, Expecting::Scan(ExpectingScan::BucketEnd));
    // a bucket is no table
    assert_eq!(at_end("LIST Posters ").table, None);
    assert_eq!(at_end("LIST Posters LIMIT ").expecting, Expecting::LimitCount);
}

/// Each part of a `SHOW` is expected in its turn
#[test]
fn walks_a_show() {
    use crate::shared::queries::parser::ExpectingShow as Show;
    for (typed, expected) in [
        ("SHOW ", Show::Rank),
        ("SHOW LARGEST ", Show::Partitions),
        ("show busiest partitions ", Show::Of),
        ("SHOW LARGEST PARTITIONS OF ", Show::Table),
        ("SHOW LARGEST PARTITIONS OF Movie ", Show::TableEnd { busiest: false }),
        ("SHOW BUSIEST PARTITIONS OF Movie ", Show::TableEnd { busiest: true }),
        ("SHOW BUSIEST PARTITIONS OF Movie OVER ", Show::Window),
        // the time is the word being typed until it is left
        ("SHOW BUSIEST PARTITIONS OF Movie OVER 10", Show::Window),
        ("SHOW BUSIEST PARTITIONS OF Movie OVER 10s ", Show::WindowEnd),
    ] {
        assert_eq!(at_end(typed).expecting, Expecting::Show(expected), "after '{typed}'");
    }
    assert_eq!(at_end("SHOW LARGEST PARTITIONS OF Movie ").table.as_deref(), Some("Movie"));
    assert_eq!(at_end("SHOW BUSIEST PARTITIONS OF Movie OVER 10s LIMIT ").expecting, Expecting::LimitCount);
    // only a count has a time, and nothing follows a limit
    for typed in ["SHOW LARGEST PARTITIONS OF Movie OVER ", "SHOW LARGEST PARTITIONS OF Movie LIMIT 5 ", "SHOW Movie ", "SHOW LARGEST OF "] {
        assert_eq!(at_end(typed).expecting, Expecting::Nothing, "after '{typed}'");
    }
}

/// Nothing is expected after a scan's or a listing's last clause, or once one is malformed
#[test]
fn a_scan_with_nothing_to_offer_expects_nothing() {
    for typed in [
        "SCAN Movie; ",
        "SCAN Movie LIMIT 5 ",
        "SCAN Movie GROUP ",
        "SCAN Movie ROWS ",
        "SCAN MovieTitle FROM Movie UNDER ",
        "SCAN MovieTitle FROM Movie FROM ",
        "SCAN MovieTitle FROM Movie GROUP ",
        "SCAN COUNT(*) FROM Movie FROM ",
        "SCAN Movie(",
        "SCAN SUM(* ",
        "SCAN SUM(year, ",
        "SCAN COUNT(*, ",
        "SCAN COUNT(DISTINCT year, ",
        "SCAN SUM(year), Movie ",
        "SCAN COUNT(*) FROM Movie LIMIT ",
        "SCAN COUNT(*) FROM Movie UNDER ",
        "SCAN COUNT(*) FROM Movie GROUP BY year LIMIT ",
        "SCAN COUNT(*) FROM Movie GROUP BY year day ",
        "SCAN Movie UNDER year = 1 WHERE ",
        "SCAN Movie UNDER year > ",
        "SCAN Movie UNDER year = 1 TO day = 1 FROM ",
        "SCAN Movie UNDER year = 1 ROWS TO ",
        "LIST Posters WHERE ",
        "LIST Posters LIMIT 5 ",
        "LIST Posters; ",
    ] {
        assert_eq!(at_end(typed).expecting, Expecting::Nothing, "after '{typed}'");
    }
}

/// A name before a scan's FROM is a projection's, and the table's fields and clauses are of what follows it
/// ([F197](../../../../../../docs/src/features/shql-scan-projection.md))
#[test]
fn a_projection_stands_before_the_table_of_a_scan() {
    let expecting = |typed: &str, table: Option<&str>, expecting: ExpectingScan| {
        let context = at_end(typed);
        assert_eq!((context.expecting, context.table.as_deref()), (Expecting::Scan(expecting), table), "after '{typed}'");
    };
    // which of the two a name is, only a FROM says
    expecting("SCAN MovieTitle ", Some("MovieTitle"), ExpectingScan::TableEnd { aggregated: false });
    expecting("SCAN MovieTitle FROM ", None, ExpectingScan::ProjectionTable);
    expecting("scan MovieTitle from Movie ", Some("Movie"), ExpectingScan::ProjectionTableEnd);
    expecting("SCAN MovieTitle FROM Movie WHERE ", Some("Movie"), ExpectingScan::FilterField);
    expecting("SCAN MovieTitle FROM Movie WHERE year = 1 ", Some("Movie"), ExpectingScan::FilterEnd { aggregated: false });
    assert_eq!(at_end("SCAN MovieTitle FROM Movie LIMIT ").expecting, Expecting::LimitCount);
}

/// Each token is kept with the bytes it was read from, and nothing but whitespace is between two
#[test]
fn a_token_says_where_it_was() {
    let query = " SELECT * FROM Film\nWHERE title >= 'é''s' AND id IN (-1, 2.5e-3) ; ";
    let placed = tokenize_placed(query);
    let texts: Vec<&str> = placed.iter().map(|(_, span)| &query[span.clone()]).collect();
    let expected = [
        "SELECT", "*", "FROM", "Film", "WHERE", "title", ">=", "'é''s'", "AND", "id", "IN", "(", "-1", ",", "2.5e-3", ")", ";",
    ];
    assert_eq!(texts, expected);
    // a word's bytes are the word
    for (token, span) in &placed {
        if let Token::Ident(word) = token {
            assert_eq!(word, &query[span.clone()]);
        }
    }
    // a string with no end runs to the end of the text, and a cut anywhere is no panic
    for (at, _) in query.char_indices() {
        let mut last = 0;
        for (_, span) in tokenize_placed(&query[..at]) {
            assert!(query[last..span.start].trim().is_empty() && span.start < span.end, "{span:?}");
            last = span.end;
        }
        assert!(query[last..at].trim().is_empty(), "{at}");
    }
}

/// An infinity and a `NaN` are values as any number is, a sign before one among them
/// ([F184](../../../../../../docs/src/features/shql-nonfinite-floats.md))
#[test]
fn a_nonfinite_float_is_a_value() {
    for float in ["inf", "-inf", "+Infinity", "NaN", "nan"] {
        // in a read, in a list, and in a write on its own and nested
        let context = at_end(&format!("SELECT * FROM Movie WHERE score = {float} "));
        assert_eq!(context.expecting, Expecting::Continuation, "{float}");
        let context = at_end(&format!("SELECT * FROM Movie WHERE score IN ({float} "));
        assert_eq!(context.expecting, Expecting::ListContinuation { field: "score".to_owned() }, "{float}");
        for value in [float.to_owned(), format!("[1, {float}]")] {
            let context = at_end(&format!("UPDATE Movie SET score = {value} "));
            assert_eq!(context.expecting, Expecting::Write(ExpectingWrite::SetEnd), "{value}");
        }
    }
    // a word that only begins as one is no value
    assert_eq!(at_end("SELECT * FROM Movie WHERE score = -infx ").expecting, Expecting::Nothing);
}
