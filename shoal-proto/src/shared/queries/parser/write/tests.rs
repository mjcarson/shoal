//! Tests for parsing and printing SHQL's writes
//!
//! What a write means to a schema needs one, so binding is tested in `shoal-client-check`.

use serde_json::json;

use super::super::{make_validator, Literal, TypeValidator};
use super::{
    LITERAL_NESTING_CAP, ParsedDelete, ParsedInsert, ParsedUpdate, ParsedWrite, WriteField,
    is_write, literal, nests_too_deep, parse_literal,
};

/// Parse a write, failing the test if it does not
///
/// # Arguments
///
/// * `statement` - The statement to parse
fn parse(statement: &str) -> ParsedWrite {
    ParsedWrite::new(statement)
        .unwrap_or_else(|error| panic!("'{statement}' did not parse: {error}"))
}

/// Parse a write that is refused, and return the message and the text it blames
///
/// # Arguments
///
/// * `statement` - The statement to parse
fn refused(statement: &str) -> (String, &str) {
    match ParsedWrite::new(statement) {
        Ok(write) => panic!("'{statement}' parsed as {write:?}"),
        Err(error) => (error.message, &statement[error.start..error.end]),
    }
}

/// A field and its value with no text behind them
///
/// # Arguments
///
/// * `name` - The name of the field
/// * `value` - Its value
fn field<V: Into<Literal>>(name: &str, value: V) -> WriteField {
    WriteField::new(name, value)
}

/// Each statement parses to its table, its fields and their values
#[test]
fn each_write_parses_to_its_fields_and_values() {
    // an insert pairs each field with the value in its place
    let insert = parse(
        "INSERT INTO Movie (id, title, genres) VALUES (550, 'Fight Club', ['drama', 'thriller'])",
    );
    let expected = ParsedWrite::Insert(ParsedInsert {
        table: "Movie".into(),
        fields: vec![
            field("id", json!(550)),
            field("title", json!("Fight Club")),
            field("genres", json!(["drama", "thriller"])),
        ],
        if_absent: false,
    });
    assert_eq!(insert, expected);
    // an update keeps what it sets apart from the key it sets it under
    let update =
        parse("UPDATE Review SET data = 'x', stars = 4.5 WHERE movie = 1 AND critic = 'ebert'");
    let expected = ParsedWrite::Update(ParsedUpdate {
        table: "Review".into(),
        set: vec![field("data", json!("x")), field("stars", json!(4.5))],
        key: vec![field("movie", json!(1)), field("critic", json!("ebert"))],
        condition: vec![],
    });
    assert_eq!(update, expected);
    // a delete is a key alone
    let delete = parse("DELETE FROM Movie WHERE id = 550");
    let expected = ParsedWrite::Delete(ParsedDelete {
        table: "Movie".into(),
        key: vec![field("id", json!(550))],
        condition: vec![],
    });
    assert_eq!(delete, expected);
}

/// An `IF` is kept apart from the key before it, and a statement without one has no condition
#[test]
fn each_condition_parses_beside_its_write() {
    // an insert has one condition, which is there or is not
    let absent = |statement: &str| match parse(statement) {
        ParsedWrite::Insert(insert) => insert.if_absent,
        other => panic!("'{statement}' parsed as {other:?}"),
    };
    assert!(!absent("INSERT INTO Movie (id) VALUES (1)"));
    assert!(absent("INSERT INTO Movie (id) VALUES (1) IF NOT EXISTS"));
    assert!(absent("insert into Movie(id)values(1)if not\n exists;"));
    // an update's and a delete's name fields and the values they have to hold
    let held = vec![field("title", json!("it's")), field("rating", json!(null))];
    let update = parse("UPDATE Movie SET data = 'x' WHERE id = 1 IF title = 'it''s' AND rating = null");
    let expected = ParsedWrite::Update(ParsedUpdate {
        table: "Movie".into(),
        set: vec![field("data", json!("x"))],
        key: vec![field("id", json!(1))],
        condition: held.clone(),
    });
    assert_eq!(update, expected);
    let delete = parse("delete from Movie where id=1 if title='it''s' and rating=null;");
    let expected = ParsedWrite::Delete(ParsedDelete {
        table: "Movie".into(),
        key: vec![field("id", json!(1))],
        condition: held,
    });
    assert_eq!(delete, expected);
    // a field may be called what a keyword is
    let odd = parse("DELETE FROM Movie WHERE id = 1 IF not = 2");
    assert_eq!(odd.to_string(), "DELETE FROM Movie WHERE id = 1 IF not = 2");
}

/// Keywords take any case, whitespace is free around punctuation, and a semicolon may end a write
#[test]
fn a_write_is_as_loose_as_a_read() {
    let tidy = parse("INSERT INTO Movie (id, tags) VALUES (1, {'a': [1, 2]})");
    assert_eq!(
        parse("  insert into Movie(id,tags)values(1,{'a':[1,2]}) ; "),
        tidy
    );
    assert_eq!(
        parse("insert\n into Movie\n ( id , tags )\n values ( 1 , { 'a' : [ 1 , 2 ] } );"),
        tidy
    );
}

/// A statement is a write by its first word alone, and a whole word at that
#[test]
fn a_write_is_told_by_its_first_word() {
    for statement in ["INSERT INTO", " update Movie", "delete", "DELETE\nFROM"] {
        assert!(is_write(statement), "'{statement}' is a write");
    }
    for statement in [
        "",
        "SELECT * FROM Movie",
        "SCAN Movie",
        "LIST Posters",
        "updated Movie",
        "deletes",
    ] {
        assert!(!is_write(statement), "'{statement}' is no write");
    }
}

/// A printed statement parses back to the same statement, whatever its values hold
#[test]
fn a_printed_write_parses_back_to_itself() {
    // each value that a careless printer would lose or change
    let values = [
        json!("it's 'quoted'"),
        json!("'"),
        json!(""),
        json!("a\\b\n\"c\" é"),
        json!(8.0),
        json!(-0.5),
        json!(1e300),
        json!(5e-324),
        json!(f64::MAX),
        json!(0.1),
        json!(u64::MAX),
        json!(i64::MIN),
        json!(true),
        json!(null),
        json!([]),
        json!({}),
        json!(["a", ["b's"], 1.0, null]),
        json!({"it's": {"deep": [1, 2.0]}, "": false}),
    ];
    for value in values.map(Literal::from) {
        // on its own, as a cell being edited holds it
        assert_eq!(parse_literal(&literal(&value)).expect("a literal"), value);
        // in each place a statement holds a value, with a condition and without one
        let conditions = [
            vec![],
            vec![field("title", value.clone()), field("year", json!(4))],
        ];
        let writes = conditions.into_iter().flat_map(|condition| {
            [
                ParsedWrite::Insert(ParsedInsert {
                    table: "Movie".into(),
                    fields: vec![field("id", json!(1)), field("data", value.clone())],
                    if_absent: !condition.is_empty(),
                }),
                ParsedWrite::Update(ParsedUpdate {
                    table: "Movie".into(),
                    set: vec![field("data", value.clone()), field("other", json!(2))],
                    key: vec![field("id", value.clone()), field("day", json!(3))],
                    condition: condition.clone(),
                }),
                ParsedWrite::Delete(ParsedDelete {
                    table: "Movie".into(),
                    key: vec![field("id", value.clone())],
                    condition,
                }),
            ]
        });
        for write in writes {
            assert_eq!(parse(&write.to_string()), write, "printed as {write}");
        }
    }
    // and it reads as somebody would write it
    let printed = parse("update Movie set tags={'a':[1.0,'it''s']} where id=1;").to_string();
    assert_eq!(
        printed,
        "UPDATE Movie SET tags = {'a': [1.0, 'it''s']} WHERE id = 1"
    );
    for (typed, printed) in [
        (
            "insert into Movie(id)values(1)if not exists;",
            "INSERT INTO Movie (id) VALUES (1) IF NOT EXISTS",
        ),
        (
            "delete from Movie where id=1 if a=2.0 and b='c'",
            "DELETE FROM Movie WHERE id = 1 IF a = 2.0 AND b = 'c'",
        ),
    ] {
        assert_eq!(parse(typed).to_string(), printed);
    }
}

/// A literal nested past the cap is refused by name, however deep it goes, and one at the cap is not
#[test]
fn a_literal_nested_past_the_cap_is_refused() {
    // a literal of this many lists, one inside another
    let lists = |depth: usize| {
        let (open, close) = ("[".repeat(depth), "]".repeat(depth));
        format!("UPDATE Movie SET data = {open}{close} WHERE id = 1")
    };
    parse(&lists(LITERAL_NESTING_CAP));
    // deep enough to overflow any stack that was not capped
    for depth in [LITERAL_NESTING_CAP + 1, 100_000] {
        let statement = lists(depth);
        let (message, blamed) = refused(&statement);
        assert!(
            message.contains("field 'data' nests more than 32 lists and maps"),
            "{message}"
        );
        assert_eq!(blamed, "[");
    }
    // maps are capped as lists are, with nothing closing them
    let statement = format!("DELETE FROM Movie WHERE id = {}", "{'a': [".repeat(50_000));
    assert!(
        refused(&statement)
            .0
            .contains("field 'id' nests more than 32")
    );
    // a value built with no text is judged by the same count
    let mut value = json!([]);
    for _ in 1..LITERAL_NESTING_CAP {
        value = json!([value]);
    }
    assert!(!nests_too_deep(&value.clone().into(), 0));
    assert!(nests_too_deep(&json!({ "a": value }).into(), 0));
}

/// Each malformed write is refused at the part that is wrong
#[test]
fn a_malformed_write_is_refused_where_it_is_wrong() {
    // the statement, what its refusal says, and what it points at
    let cases = [
        (
            "INSERT Movie (id) VALUES (1)",
            "Expected INSERT INTO <table>",
            "M",
        ),
        (
            "INSERT INTO Movie VALUES (1)",
            "Expected '(' and the fields",
            "V",
        ),
        (
            "INSERT INTO Movie () VALUES ()",
            "Expected the name of a field",
            ")",
        ),
        (
            "INSERT INTO Movie (id, id) VALUES (1, 2)",
            "'id' is named twice",
            "id",
        ),
        (
            "INSERT INTO Movie (id,) VALUES (1)",
            "Expected the name of a field",
            ")",
        ),
        (
            "INSERT INTO Movie (id, title) VALUES (1)",
            "2 fields are named and only 1 given a value: 'title'",
            ")",
        ),
        (
            "INSERT INTO Movie (id) VALUES (1, 2)",
            "More values than the 1 fields named",
            ",",
        ),
        (
            "INSERT INTO Movie (id) VALUES (1 2)",
            "Expected ',' or ')' after a value",
            "2",
        ),
        (
            "INSERT INTO Movie (id) VALUES (1x5)",
            "Expected a value for field 'id'",
            "1",
        ),
        (
            "INSERT INTO Movie (id) VALUES ([1, .5])",
            "Expected a value for field 'id', and '.5' is not one: a float has digits on both sides of its point",
            ".5",
        ),
        (
            "UPDATE Movie SET a = 5. WHERE id = 1",
            "a float has digits on both sides of its point",
            "5.",
        ),
        (
            "DELETE FROM Movie WHERE id = 1 IF a = 1e-",
            "an exponent has digits after its 'e'",
            "1e-",
        ),
        (
            "DELETE FROM Movie WHERE id = 1e400",
            "it is larger than a float can hold",
            "1e400",
        ),
        (
            "INSERT INTO Movie (id) VALUES ([1,])",
            "Expected a value for field 'id'",
            "]",
        ),
        (
            "INSERT INTO Movie (id) VALUES ([1 2])",
            "Expected ',' or ']'",
            "2",
        ),
        (
            "INSERT INTO Movie (id) VALUES ({a: 1})",
            "Expected a quoted key",
            "a",
        ),
        (
            "INSERT INTO Movie (id) VALUES ({'a' 1})",
            "Expected ':' after a key",
            "1",
        ),
        (
            "INSERT INTO Movie (id) VALUES ({'a': 1, 'a': 2})",
            "names the key 'a' twice",
            "'a'",
        ),
        ("UPDATE Movie WHERE id = 1", "Expected SET", "W"),
        (
            "UPDATE Movie SET WHERE id = 1",
            "Expected '=' after field 'WHERE'",
            "i",
        ),
        (
            "UPDATE Movie SET a = 1, a = 2 WHERE id = 1",
            "'a' is named twice",
            "a",
        ),
        (
            "UPDATE Movie SET a = 1",
            "Expected WHERE, naming every field",
            "",
        ),
        ("DELETE Movie WHERE id = 1", "Expected DELETE FROM", "M"),
        (
            "DELETE FROM Movie",
            "Expected WHERE, naming every field",
            "",
        ),
        (
            "DELETE FROM Movie WHERE id IN (1, 2)",
            "A write names one row, so 'id' takes '='",
            "I",
        ),
        (
            "DELETE FROM Movie WHERE id > 1",
            "A write names one row, so 'id' takes '='",
            ">",
        ),
        (
            "DELETE FROM Movie WHERE id = 1 OR id = 2",
            "takes AND and never OR",
            "O",
        ),
        (
            "DELETE FROM Movie WHERE id = 1 AND id = 2",
            "'id' is named twice",
            "id",
        ),
        (
            "DELETE FROM Movie WHERE id = 1 LIMIT 1",
            "Unexpected trailing input: 'LIMIT 1'",
            "LIMIT 1",
        ),
        (
            "DELETE FROM Movie WHERE name = 'é",
            "Expected a value for field 'name'",
            "'",
        ),
        (
            "INSERT INTO Movie (id) VALUES (1) IF id = 1",
            "Expected NOT EXISTS, the one condition",
            "i",
        ),
        (
            "INSERT INTO Movie (id) VALUES (1) IF NOT",
            "Expected NOT EXISTS, the one condition",
            "N",
        ),
        (
            "INSERT INTO Movie (id) VALUES (1) IF NOT EXISTS AND id = 1",
            "Unexpected trailing input",
            "AND id = 1",
        ),
        (
            "UPDATE Movie SET a = 1 WHERE id = 1 IF NOT EXISTS",
            "IF NOT EXISTS is an INSERT's alone",
            "N",
        ),
        (
            "DELETE FROM Movie WHERE id = 1 IF",
            "Expected a field to hold the row to",
            "",
        ),
        (
            "DELETE FROM Movie WHERE id = 1 IF a IN (1, 2)",
            "An IF holds each field to one value, so 'a' takes '='",
            "I",
        ),
        (
            "DELETE FROM Movie WHERE id = 1 IF a >= 1",
            "An IF holds each field to one value, so 'a' takes '='",
            ">",
        ),
        (
            "DELETE FROM Movie WHERE id = 1 IF a = 1 OR b = 2",
            "every field it names, so it takes AND and never OR",
            "O",
        ),
        (
            "DELETE FROM Movie WHERE id = 1 IF a = 1 AND a = 2",
            "'a' is named twice",
            "a",
        ),
        (
            "DELETE FROM Movie IF a = 1",
            "Expected WHERE, naming every field",
            "I",
        ),
        (
            "SELECT * FROM Movie WHERE id = 1",
            "Expected INSERT, UPDATE or DELETE",
            "S",
        ),
    ];
    for (statement, says, points_at) in cases {
        let (message, blamed) = refused(statement);
        assert!(message.contains(says), "'{statement}' said: {message}");
        assert_eq!(blamed, points_at, "'{statement}' said: {message}");
    }
}

/// A literal on its own is all of the text it is in
#[test]
fn a_literal_on_its_own_is_the_whole_text() {
    assert_eq!(parse_literal(" ['a', 2] ").expect("a literal"), Literal::from(json!(["a", 2])));
    // a float is read by its exponent, and printed without one
    let float = parse_literal("-2.5e-3").expect("a literal");
    assert_eq!((literal(&float).as_str(), float), ("-0.0025", Literal::from(-0.0025)));
    assert_eq!(literal(&parse_literal("1e9").expect("a literal")), "1000000000.0");
    for (text, blamed) in [("5 6", 2), ("", 0), ("-", 0), ("'a", 0), ("[1", 2), (" 5.", 1), ("[1, 1e]", 4)] {
        let error = parse_literal(text).expect_err("text that is no literal");
        assert_eq!(error.start, blamed, "'{text}': {error}");
    }
}

/// An integer past 64 bits is parsed, printed and parsed back as itself, and a field too small for one refuses it
/// naming its type ([F183](../../../../../../docs/src/features/shql-wide-integers.md))
#[test]
fn a_wide_integer_is_written_as_itself() {
    let wide = [
        u128::MAX.to_string(),
        (u128::from(u64::MAX) + 1).to_string(),
        i128::MAX.to_string(),
        i128::MIN.to_string(),
        (i128::from(i64::MIN) - 1).to_string(),
    ];
    for digits in wide {
        // on its own, and in each place a statement holds a value
        let value = parse_literal(&digits).unwrap_or_else(|error| panic!("{digits}: {error}"));
        assert_eq!(literal(&value), digits);
        for statement in [
            format!("INSERT INTO Movie (id, tags) VALUES ({digits}, [{digits}, 1])"),
            format!("UPDATE Movie SET data = {{'a': {digits}}} WHERE id = {digits} IF title = {digits}"),
            format!("DELETE FROM Movie WHERE id = {digits}"),
        ] {
            let write = parse(&statement);
            assert_eq!(write.to_string(), statement);
            assert_eq!(parse(&write.to_string()), write);
        }
    }
    // one past what a field holds is refused by its type
    let refused_by = |validator: TypeValidator, digits: &str, says: &str| {
        let error = validator(&parse_literal(digits).expect("a literal")).expect_err("a type too small for it");
        assert!(error.contains(says), "{error}");
    };
    refused_by(make_validator::<u64>(), "18446744073709551616", "expected u64");
    refused_by(make_validator::<i64>(), "-9223372036854775809", "expected i64");
    refused_by(make_validator::<Option<u32>>(), "18446744073709551616", "expected u32");
    refused_by(make_validator::<u128>(), "-1", "u128");
    refused_by(make_validator::<i128>(), "340282366920938463463374607431768211455", "i128");
    refused_by(make_validator::<String>(), "18446744073709551616", "expected a string");
    // and one no type holds is blamed whole, for what is wrong with it
    let (message, blamed) = refused("DELETE FROM Movie WHERE id = 340282366920938463463374607431768211456");
    assert!(message.contains("larger than any integer type holds"), "{message}");
    assert_eq!(blamed, "340282366920938463463374607431768211456");
    let (message, _) = refused("DELETE FROM Movie WHERE id = -170141183460469231731687303715884105729");
    assert!(message.contains("larger than any integer type holds"), "{message}");
}

/// An infinity and a `NaN` are parsed, printed and parsed back as themselves, for both types of float
/// ([F184](../../../../../../docs/src/features/shql-nonfinite-floats.md))
#[test]
fn a_nonfinite_float_is_written_as_itself() {
    // what a type makes of a literal, as its bits' own text, since a NaN equals nothing
    let read = |text: &str| {
        let value = parse_literal(text).unwrap_or_else(|error| panic!("{text}: {error}"));
        let narrow = value.read::<f32>().expect("an f32");
        let optional = value.read::<Option<f64>>().expect("an f64 there may be none of");
        (literal(&value), format!("{narrow:?}"), format!("{optional:?}"))
    };
    // each as it is printed, in every way it may be spelled
    for (printed, spelled) in [
        ("inf", &["inf", "INF", "+inf", "infinity", "Infinity", "+Infinity"][..]),
        ("-inf", &["-inf", "-Inf", "-infinity", "-INFINITY"][..]),
        ("NaN", &["NaN", "nan", "NAN"][..]),
    ] {
        for text in spelled {
            assert_eq!(read(text), (printed.to_owned(), printed.to_owned(), format!("Some({printed})")), "{text}");
        }
        // in each place a statement holds a value, inside a list and a map too
        for statement in [
            format!("INSERT INTO Movie (id, tags) VALUES ({printed}, [{printed}, 1.5])"),
            format!("UPDATE Movie SET data = {{'a': {printed}}}, title = {printed} WHERE id = 1 IF title = {printed}"),
            format!("DELETE FROM Movie WHERE id = 1 IF title = {printed} AND year = {printed}"),
        ] {
            let write = parse(&statement);
            assert_eq!(write.to_string(), statement);
            assert_eq!(parse(&write.to_string()), write);
        }
    }
    // a float past the largest there is is still refused rather than taken for one
    let (message, blamed) = refused("DELETE FROM Movie WHERE id = 1e400");
    assert!(message.contains("larger than a float can hold"), "{message}");
    assert_eq!(blamed, "1e400");
    // and what is only the start of a word, or a sign with none of these after it, is no value
    for text in ["infx", "inf_", "-infx", "infinit", "nano", "-NaN", "+nan", "- inf", "--inf", "in", "-i"] {
        assert!(parse_literal(text).is_err(), "'{text}' was read");
    }
}

/// A field that is no float refuses an infinity and a `NaN` naming its type, and never takes the word for a string
#[test]
fn a_nonfinite_float_is_refused_by_what_is_no_float() {
    let refused_by = |validator: TypeValidator, says: &str| {
        for text in ["inf", "-inf", "NaN"] {
            let error = validator(&parse_literal(text).expect("a literal")).expect_err("a type that is no float");
            assert!(error.contains(&format!("floating point `{text}`")) && error.contains(says), "{error}");
        }
    };
    refused_by(make_validator::<u64>(), "expected u64");
    refused_by(make_validator::<i128>(), "expected i128");
    refused_by(make_validator::<Option<u32>>(), "expected u32");
    refused_by(make_validator::<bool>(), "expected a boolean");
    refused_by(make_validator::<String>(), "expected a string");
    refused_by(make_validator::<Option<String>>(), "expected a string");
    refused_by(make_validator::<Vec<f64>>(), "expected a sequence");
}
