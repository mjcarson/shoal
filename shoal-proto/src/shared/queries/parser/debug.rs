//! A row's field as the text a grid shows it as, and that text read back ([F186](../../../../../docs/src/features/typed-grid-values.md))
//!
//! A row is shown as rust's debug text of each field, which says what most values are. [`shown_value`] writes any other
//! value as the literal SHQL takes for it, in the same notation: a struct as `{"x": 1}` and a variant that holds
//! something as `{"Rated": 5}`. [`read_typed`] reads either back.
//!
//! **Text that is read back is of the value it was written for, or is refused.** A key read wrong is another row, so what
//! would read as something else is written so that it does not read at all.

use std::any::{self, TypeId};
use std::collections::BTreeMap;
use std::fmt::{self, Debug, Write as _};

use rkyv::de::Pool;
use rkyv::rancor::{Error, Strategy};
use rkyv::Archive;
use serde::de::DeserializeOwned;
use serde::Serialize;

use super::complete::short_type_name;
use super::{make_validator, nonfinite, Literal, TypeValidator, LITERAL_NESTING_CAP};

/// Whether a type is one whose debug text always reads back as its value
///
/// These are most of any table's fields, so they are shown at the cost of printing them and no more.
fn is_plain<T: 'static>() -> bool {
    /// Whether a type is one of these, alone, in an option or in a list
    macro_rules! is_any {
        ($($ty:ty),* $(,)?) => {{
            let this = TypeId::of::<T>();
            false $(|| this == TypeId::of::<$ty>() || this == TypeId::of::<Option<$ty>>() || this == TypeId::of::<Vec<$ty>>())*
        }};
    }
    is_any!(String, bool, u8, u16, u32, u64, u128, usize, i8, i16, i32, i64, i128, isize, f32, f64)
}

/// Write an archived field as the text a row shows it as, which [`read_typed`] reads back as the same value or refuses
///
/// That is its debug text where that reads back, and otherwise its literal. A value that neither says, such as one with a
/// field serde skips, is its debug text, under its type's name if it would be read as some other value.
///
/// # Arguments
///
/// * `archived` - The field, as its row's archive holds it
/// * `same` - Whether two values of its type are the same, a `NaN` in either being any other
pub fn shown_value<T>(archived: &T::Archived, same: fn(&T, &T) -> bool) -> String
where
    T: Archive + Serialize + DeserializeOwned + 'static,
    T::Archived: Debug + rkyv::Deserialize<T, Strategy<Pool, Error>>,
{
    let text = format!("{archived:?}");
    if is_plain::<T>() {
        return text;
    }
    let Ok(value) = rkyv::deserialize::<T, Error>(archived) else { return text };
    // what a text is read back as, by whoever is shown it
    let read = |text: &str| read_typed(text, Some(make_validator::<T>()));
    let says = |found: &Literal| found.read::<T>().is_ok_and(|found| same(&value, &found));
    let found = read(&text);
    if found.as_ref().is_some_and(says) {
        return text;
    }
    // the literal its type writes, unless that leaves some of the value out
    if let Ok(literal) = Literal::of(&value) {
        let written = Shown(&literal).to_string();
        if read(&written).as_ref().is_some_and(says) {
            return written;
        }
    }
    match found {
        // under a name it is a value of no kind the reader knows
        Some(_) => format!("{}({text})", short_type_name(any::type_name::<T>())),
        None => text,
    }
}

/// A literal as rust's debug text would write its value
struct Shown<'a>(&'a Literal);

impl fmt::Display for Shown<'_> {
    /// Write the literal in the notation [`read_debug`] reads
    ///
    /// # Arguments
    ///
    /// * `f` - The formatter to write to
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self.0 {
            Literal::Null => f.write_str("None"),
            Literal::Bool(flag) => write!(f, "{flag}"),
            Literal::Int(int) => write!(f, "{int}"),
            Literal::Uint(int) => write!(f, "{int}"),
            Literal::Float(float) => write!(f, "{float:?}"),
            Literal::String(text) => write!(f, "{text:?}"),
            Literal::List(items) => {
                f.write_char('[')?;
                for (at, item) in items.iter().enumerate() {
                    // every item but the first follows a comma
                    if at > 0 {
                        f.write_str(", ")?;
                    }
                    write!(f, "{}", Shown(item))?;
                }
                f.write_char(']')
            }
            Literal::Map(entries) => {
                f.write_char('{')?;
                for (at, (key, item)) in entries.iter().enumerate() {
                    if at > 0 {
                        f.write_str(", ")?;
                    }
                    write!(f, "{key:?}: {}", Shown(item))?;
                }
                f.write_char('}')
            }
        }
    }
}

/// What a bare `inf`, `-inf` or `NaN` of some debug text is read as
///
/// Rust writes a float that is not finite as it would a unit variant of that name, so only a field's type tells them apart.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Bare {
    /// A word, as any other bare one is
    Word,
    /// The float it is the text of
    Float,
}

/// Read a value back out of the debug text a row's field was shown as
///
/// Strings, numbers, booleans, options, lists, sets and maps keyed by strings are read as what they are, and a bare
/// word or a time as its text. An infinity and a `NaN` are bare words here: [`read_typed`] tells them by a field's type.
/// `None` is anything else, such as a struct, a number a literal cannot hold, or a `Some(None)`, which a null does not say.
///
/// # Arguments
///
/// * `text` - The debug text
#[must_use]
pub fn read_debug(text: &str) -> Option<Literal> {
    read_as(text, Bare::Word)
}

/// Read a value of a field's type back out of the debug text it was shown as
///
/// An `inf`, a `-inf` and a `NaN` are floats where the type takes no word in their place
/// ([F184](../../../../../docs/src/features/shql-nonfinite-floats.md)). `None` is text no value can be read from, or whose value
/// the type does not take.
///
/// # Arguments
///
/// * `text` - The debug text
/// * `validator` - What judges a value of the type, without which a bare word stays one
#[must_use]
pub fn read_typed(text: &str, validator: Option<TypeValidator>) -> Option<Literal> {
    let Some(judge) = validator else { return read_debug(text) };
    [Bare::Word, Bare::Float].into_iter().filter_map(|bare| read_as(text, bare)).find(|value| judge(value).is_ok())
}

/// Read a value back out of debug text, a float that is not finite as it is said to be
///
/// # Arguments
///
/// * `text` - The debug text
/// * `bare` - What such a float is read as
fn read_as(text: &str, bare: Bare) -> Option<Literal> {
    let mut rest = text;
    let value = debug_value(&mut rest, 0, bare)?;
    // text that goes on past a value is of something this does not know
    rest.is_empty().then_some(value)
}

/// Read one value off the front of some debug text
///
/// # Arguments
///
/// * `rest` - The text left to read
/// * `depth` - How many lists and maps this value is inside
/// * `bare` - What a float that is not finite is read as
fn debug_value(rest: &mut &str, depth: usize, bare: Bare) -> Option<Literal> {
    // held to what a literal may nest, since this calls itself for each
    if depth > LITERAL_NESTING_CAP {
        return None;
    }
    if rest.starts_with('"') {
        return debug_string(rest).map(Literal::String);
    }
    // an option is the value in it
    if let Some(inner) = rest.strip_prefix("Some(") {
        *rest = inner;
        let value = debug_value(rest, depth + 1, bare)?;
        *rest = rest.strip_prefix(')')?;
        // a null is read as the outer of two options being empty, which this one is not
        return (value != Literal::Null).then_some(value);
    }
    if let Some(inner) = rest.strip_prefix('[') {
        *rest = inner;
        return debug_items(rest, ']', depth, bare);
    }
    if let Some(inner) = rest.strip_prefix('{') {
        *rest = inner;
        return debug_items(rest, '}', depth, bare);
    }
    // anything else runs to where a list, a map or an option goes on
    let end = rest
        .find(|c: char| !(c.is_alphanumeric() || matches!(c, '_' | '-' | '+' | '.' | ':')))
        .unwrap_or(rest.len());
    let (word, after) = rest.split_at(end);
    *rest = after;
    debug_word(word, bare)
}

/// Read what a bare word of debug text is
///
/// # Arguments
///
/// * `word` - The word
/// * `bare` - What a float that is not finite is read as
fn debug_word(word: &str, bare: Bare) -> Option<Literal> {
    match word {
        "" => return None,
        "None" => return Some(Literal::Null),
        "true" => return Some(Literal::Bool(true)),
        "false" => return Some(Literal::Bool(false)),
        // as rust writes each, and never as SHQL may also spell it
        "inf" | "-inf" | "NaN" if bare == Bare::Float => return nonfinite(word).map(Literal::Float),
        _ => {}
    }
    // a whole number is held exactly or not at all
    let digits = word.strip_prefix('-').unwrap_or(word);
    if digits.bytes().all(|byte| byte.is_ascii_digit()) {
        return word
            .parse::<i128>()
            .map(Literal::from)
            .or_else(|_| word.parse::<u128>().map(Literal::from))
            .ok();
    }
    // a float starts as a number does, so a word that reads as one, such as `inf`, stays a word
    if digits.starts_with(|c: char| c.is_ascii_digit()) {
        if let Ok(float) = word.parse::<f64>() {
            return float.is_finite().then(|| Literal::from(float));
        }
    }
    // a unit variant, a time or an id is written as its text
    Some(Literal::String(word.to_owned()))
}

/// Read the items of a list, a set or a map, past its opening bracket and through its closing one
///
/// # Arguments
///
/// * `rest` - The text left to read
/// * `close` - The closing bracket
/// * `depth` - How many lists and maps it is inside
/// * `bare` - What a float that is not finite is read as
fn debug_items(rest: &mut &str, close: char, depth: usize, bare: Bare) -> Option<Literal> {
    let mut items = Vec::new();
    let mut entries = BTreeMap::new();
    // an empty one is told by its brackets alone
    if let Some(after) = rest.strip_prefix(close) {
        *rest = after;
        return Some(if close == '}' { Literal::Map(entries) } else { Literal::List(items) });
    }
    loop {
        let item = debug_value(rest, depth + 1, bare)?;
        // only a map's items have a value after a colon, and a literal's keys are strings
        match rest.strip_prefix(": ").filter(|_| close == '}') {
            Some(after) => {
                *rest = after;
                let Literal::String(key) = item else { return None };
                entries.insert(key, debug_value(rest, depth + 1, bare)?);
            }
            None => items.push(item),
        }
        if let Some(after) = rest.strip_prefix(close) {
            *rest = after;
            break;
        }
        *rest = rest.strip_prefix(", ")?;
    }
    // some of each is neither
    match (items.is_empty(), entries.is_empty()) {
        (false, true) => Some(Literal::List(items)),
        (true, false) => Some(Literal::Map(entries)),
        _ => None,
    }
}

/// Read a quoted string, every escape rust writes in one undone
///
/// # Arguments
///
/// * `rest` - The text left to read, at the opening quote
fn debug_string(rest: &mut &str) -> Option<String> {
    let mut text = String::new();
    let mut chars = rest.strip_prefix('"')?.chars();
    loop {
        match chars.next()? {
            '"' => break,
            '\\' => text.push(match chars.next()? {
                'n' => '\n',
                'r' => '\r',
                't' => '\t',
                '0' => '\0',
                same @ ('\\' | '"' | '\'') => same,
                // a character by its number, as `\u{200b}`
                'u' => {
                    let (code, after) = chars.as_str().strip_prefix('{')?.split_once('}')?;
                    chars = after.chars();
                    char::from_u32(u32::from_str_radix(code, 16).ok()?)?
                }
                _ => return None,
            }),
            other => text.push(other),
        }
    }
    *rest = chars.as_str();
    Some(text)
}

#[cfg(test)]
mod tests {
    use serde_json::json;
    use std::collections::BTreeSet;

    use super::*;
    use crate::shared::queries::parser;

    /// A value is read back out of the text rust prints it as, whatever it holds
    #[test]
    fn a_value_is_read_back_out_of_its_debug_text() {
        // each of these is what a row's field is shown as
        let map = BTreeMap::from([("it's: \"a\", b}", vec![Some(1), None]), ("", vec![])]);
        let set = BTreeSet::from(["a, b", "]"]);
        for (text, value) in [
            (format!("{:?}", "a \"b\" \\ 'c'\n\r\t\0\u{200b}\u{7f} é"), json!("a \"b\" \\ 'c'\n\r\t\0\u{200b}\u{7f} é")),
            (format!("{:?}", ""), json!("")),
            (format!("{:?}", "None"), json!("None")),
            (format!("{:?}", u64::MAX), json!(u64::MAX)),
            (format!("{:?}", i64::MIN), json!(i64::MIN)),
            (format!("{:?}", 1e21), json!(1e21)),
            (format!("{:?}", -0.5), json!(-0.5)),
            (format!("{:?}", 8.0), json!(8.0)),
            (format!("{:?}", Some(Some(true))), json!(true)),
            (format!("{:?}", None::<u8>), json!(null)),
            (format!("{:?}", [["a, ]"], ["b"]]), json!([["a, ]"], ["b"]])),
            (format!("{map:?}"), json!({"it's: \"a\", b}": [1, null], "": []})),
            (format!("{set:?}"), json!(["]", "a, b"])),
            ("2026-11-05T09:30:00.5Z".to_owned(), json!("2026-11-05T09:30:00.5Z")),
            ("Released".to_owned(), json!("Released")),
        ] {
            assert_eq!(read_debug(&text), Some(value.into()), "{text}");
        }
        // and an integer JSON has no number for, wherever it is (F183)
        let wide = u128::from(u64::MAX) + 1;
        for (text, value) in [
            (format!("{:?}", u128::MAX), Literal::from(u128::MAX)),
            (format!("{:?}", Some(i128::MIN)), Literal::from(i128::MIN)),
            (format!("{:?}", [1, wide]), Literal::List(vec![Literal::from(1u8), Literal::from(wide)])),
        ] {
            assert_eq!(read_debug(&text), Some(value), "{text}");
        }
    }

    /// Text no literal is of is refused, and never read as something near it
    #[test]
    fn text_that_is_no_value_is_refused() {
        let nested = "[".repeat(LITERAL_NESTING_CAP + 5) + &"]".repeat(LITERAL_NESTING_CAP + 5);
        for text in [
            "",
            "Point { x: 1, y: 2 }",
            "Carved(3)",
            "\"unended",
            "\"a\" b",
            "[1, 2",
            "{1: 2}",
            "'c'",
            "340282366920938463463374607431768211456",
            "1e999",
            nested.as_str(),
        ] {
            assert_eq!(read_debug(text), None, "{text}");
        }
        // what no digits write is left a word where nothing says what type it is of
        for text in ["NaN", "inf", "-inf"] {
            assert_eq!(read_debug(text), Some(Literal::from(text)));
        }
    }

    /// An infinity and a `NaN` are floats where the field's type takes one, and the names of variants where it takes those (F184)
    #[test]
    fn a_nonfinite_float_is_read_by_its_fields_type() {
        let read = |text: &str, validator| read_typed(text, Some(validator)).map(|value| parser::literal(&value));
        for (text, literal) in [("inf", "inf"), ("-inf", "-inf"), ("NaN", "NaN"), ("Some(-inf)", "-inf"), ("2.5", "2.5")] {
            assert_eq!(read(text, make_validator::<Option<f32>>()).as_deref(), Some(literal), "{text}");
        }
        let list = format!("{:?}", [f64::INFINITY, 1.0, f64::NAN]);
        assert_eq!(read(&list, make_validator::<Vec<f64>>()).as_deref(), Some("[inf, 1.0, NaN]"));
        // a type that takes the word takes it still, and one that takes neither refuses both
        let word: TypeValidator = |value| match value {
            Literal::String(_) => Ok("Odd".to_owned()),
            _ => Err("no variant".to_owned()),
        };
        assert_eq!(read("NaN", word).as_deref(), Some("'NaN'"));
        assert_eq!(read("inf", make_validator::<u64>()), None);
        // SHQL's other spellings are nothing rust writes a float as
        assert_eq!(read("Infinity", make_validator::<f64>()), None);
    }

    /// Two values are the same by their equality, as a schema's own type is judged
    fn equal<T: PartialEq>(one: &T, other: &T) -> bool {
        one == other
    }

    /// Archive a value and show it, as a row's field is
    fn show_by<T>(value: &T, same: fn(&T, &T) -> bool) -> String
    where
        T: Archive + Serialize + DeserializeOwned + 'static,
        T: for<'a> rkyv::Serialize<rkyv::api::high::HighSerializer<rkyv::util::AlignedVec, rkyv::ser::allocator::ArenaHandle<'a>, Error>>,
        T::Archived: Debug + rkyv::Deserialize<T, Strategy<Pool, Error>>,
    {
        let bytes = rkyv::to_bytes::<Error>(value).expect("a value that archives");
        // the bytes were written by the line above
        shown_value::<T>(unsafe { rkyv::access_unchecked::<T::Archived>(&bytes) }, same)
    }

    /// Hold a value to the text it is shown as, and to being read back from it
    fn reads_back<T>(value: T, text: &str)
    where
        T: Archive + Serialize + DeserializeOwned + PartialEq + Debug + 'static,
        T: for<'a> rkyv::Serialize<rkyv::api::high::HighSerializer<rkyv::util::AlignedVec, rkyv::ser::allocator::ArenaHandle<'a>, Error>>,
        T::Archived: Debug + rkyv::Deserialize<T, Strategy<Pool, Error>>,
    {
        let shown = show_by(&value, equal);
        assert_eq!(shown, text);
        let literal = read_typed(&shown, Some(make_validator::<T>())).unwrap_or_else(|| panic!("{shown} is not read back"));
        assert_eq!(literal.read::<T>().expect("a value of its type"), value);
        // and what is printed as SHQL is parsed as it too
        let printed = crate::shared::queries::parser::literal(&literal);
        let parsed = crate::shared::queries::parser::parse_literal(&printed).expect("a literal that parses");
        assert_eq!(parsed.read::<T>().expect("a value of its type"), value, "{printed}");
    }

    /// Hold a value to being shown as text that nothing is read from
    fn is_refused<T>(value: &T, text: &str)
    where
        T: Archive + Serialize + DeserializeOwned + PartialEq + 'static,
        T: for<'a> rkyv::Serialize<rkyv::api::high::HighSerializer<rkyv::util::AlignedVec, rkyv::ser::allocator::ArenaHandle<'a>, Error>>,
        T::Archived: Debug + rkyv::Deserialize<T, Strategy<Pool, Error>>,
    {
        let shown = show_by(value, equal);
        assert_eq!(shown, text);
        assert_eq!(read_typed(&shown, Some(make_validator::<T>())), None, "{shown}");
    }

    /// A struct of named fields
    #[derive(Debug, Clone, PartialEq, Archive, rkyv::Serialize, rkyv::Deserialize, Serialize, serde::Deserialize)]
    #[rkyv(derive(Debug))]
    struct Point {
        /// How far along it is
        x: i32,
        /// What it is called
        name: Option<String>,
    }

    /// An enum with a variant of each kind, one of them named otherwise in SHQL
    #[derive(Debug, Clone, PartialEq, Archive, rkyv::Serialize, rkyv::Deserialize, Serialize, serde::Deserialize)]
    #[rkyv(derive(Debug))]
    enum Verdict {
        /// One that holds nothing
        Unseen,
        /// One that holds a value
        Rated(u8),
        /// One that holds two
        Between(u8, u8),
        /// One that holds a named field
        Said {
            /// What was said
            what: String,
        },
        /// One whose debug text is no name SHQL knows
        #[serde(rename = "walked out")]
        Left,
    }

    /// A count whose debug text is of another one
    #[derive(Clone, PartialEq, Archive, rkyv::Serialize, rkyv::Deserialize, Serialize, serde::Deserialize)]
    struct Odd(u32);

    impl Debug for ArchivedOdd {
        /// Print one more than it holds
        fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
            write!(f, "{}", self.0.to_native() + 1)
        }
    }

    impl Debug for Odd {
        /// Print what it holds
        fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
            write!(f, "Odd {}", self.0)
        }
    }

    /// A struct with a field serde leaves out
    #[derive(Debug, Clone, PartialEq, Archive, rkyv::Serialize, rkyv::Deserialize, Serialize, serde::Deserialize)]
    #[rkyv(derive(Debug))]
    struct Partial {
        /// What it writes
        seen: u8,
        /// What it does not
        #[serde(skip)]
        unseen: u8,
    }

    /// A count serde writes one less than, and whose debug text is of it
    #[derive(Clone, PartialEq, Archive, rkyv::Serialize, rkyv::Deserialize, Serialize, serde::Deserialize)]
    #[serde(into = "u8", from = "u8")]
    struct Lossy(u8);

    impl From<Lossy> for u8 {
        /// Every one is written as none
        fn from(_: Lossy) -> u8 {
            0
        }
    }

    impl From<u8> for Lossy {
        /// And read as one more
        fn from(read: u8) -> Self {
            Lossy(read.wrapping_add(1))
        }
    }

    impl Debug for ArchivedLossy {
        /// Print what it holds
        fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
            write!(f, "{}", self.0)
        }
    }

    /// A value whose debug text SHQL has no literal for is shown as its literal, and read back as itself (F186)
    #[test]
    fn a_value_of_any_type_is_shown_as_what_reads_back() {
        let point = |name: Option<&str>| Point { x: -1, name: name.map(str::to_owned) };
        reads_back(point(Some("it's \"on\"")), r#"{"name": "it's \"on\"", "x": -1}"#);
        reads_back(vec![point(None)], r#"[{"name": None, "x": -1}]"#);
        reads_back(Some(point(None)), r#"{"name": None, "x": -1}"#);
        reads_back(Verdict::Rated(5), r#"{"Rated": 5}"#);
        reads_back(Verdict::Between(1, 2), r#"{"Between": [1, 2]}"#);
        reads_back(Verdict::Said { what: "a, b}".to_owned() }, r#"{"Said": {"what": "a, b}"}}"#);
        reads_back(Verdict::Left, r#""walked out""#);
        reads_back(BTreeMap::from([(7u64, "a".to_owned()), (10, String::new())]), r#"{"10": "", "7": "a"}"#);
        reads_back(BTreeMap::from([(u128::MAX, 1u8)]), &format!(r#"{{"{}": 1}}"#, u128::MAX));
        reads_back((1u8, "a".to_owned()), r#"[1, "a"]"#);
        reads_back('c', r#""c""#);
        reads_back(Odd(3), "3");
    }

    /// A value whose debug text reads back is shown as it always was
    #[test]
    fn a_value_that_reads_back_keeps_its_debug_text() {
        reads_back(Verdict::Unseen, "Unseen");
        reads_back(Some(Verdict::Unseen), "Some(Unseen)");
        reads_back(Some(vec![1u8]), "Some([1])");
        reads_back(BTreeMap::from([("a".to_owned(), 1u8)]), r#"{"a": 1}"#);
        reads_back(BTreeSet::from([2u8, 1]), "{1, 2}");
        reads_back(uuid::Uuid::from_u128(7), "00000000-0000-0000-0000-000000000007");
        // and the plain ones, which are not looked at again
        reads_back("a \"b\"".to_owned(), r#""a \"b\"""#);
        reads_back(Some(1.5f32), "Some(1.5)");
        reads_back(vec![u128::MAX], &format!("[{}]", u128::MAX));
    }

    /// A `NaN` is read back as one wherever it is, and never as a null (F186)
    #[test]
    fn a_nan_is_never_a_null() {
        /// Hold a value to its text, and to how its literal is printed
        fn holds<T>(value: &T, same: fn(&T, &T) -> bool, text: &str, printed: &str)
        where
            T: Archive + Serialize + DeserializeOwned + 'static,
            T: for<'a> rkyv::Serialize<rkyv::api::high::HighSerializer<rkyv::util::AlignedVec, rkyv::ser::allocator::ArenaHandle<'a>, Error>>,
            T::Archived: Debug + rkyv::Deserialize<T, Strategy<Pool, Error>>,
        {
            let shown = show_by(value, same);
            assert_eq!(shown, text);
            let read = read_typed(&shown, Some(make_validator::<T>())).expect("a value that reads back");
            assert_eq!(crate::shared::queries::parser::literal(&read), printed);
        }
        use crate::shared::queries::HeldField;
        holds(&f64::NAN, HeldField::is_same, "NaN", "NaN");
        holds(&Some(f32::NAN), HeldField::is_same, "Some(NaN)", "NaN");
        holds(&vec![Some(f64::NAN), None], HeldField::is_same, "[Some(NaN), None]", "[NaN, null]");
        holds(&(1u8, f64::NAN), HeldField::is_same, "[1, NaN]", "[1, NaN]");
        holds(&BTreeMap::from([(1u8, f64::NAN)]), HeldField::is_same, r#"{"1": NaN}"#, "{'1': NaN}");
        // a type that does not say a NaN is itself is not read back at all, rather than as something else
        let shown = show_by(&(1u8, f64::NAN), equal);
        assert_eq!((shown.as_str(), read_typed(&shown, Some(make_validator::<(u8, f64)>()))), ("ArchivedTuple2(1, NaN)", None));
    }

    /// A value that no literal says whole is refused, whatever its text looks like (F186)
    #[test]
    fn a_value_no_literal_says_is_not_read_back() {
        // a field that is skipped would be lost, unless it holds what it is read back as
        is_refused(&Partial { seen: 1, unseen: 2 }, "ArchivedPartial { seen: 1, unseen: 2 }");
        reads_back(Partial { seen: 1, unseen: 0 }, r#"{"seen": 1}"#);
        // a null says that the outer of two options is empty
        is_refused(&Some(None::<u8>), "Some(None)");
        reads_back(Some(Some(1u8)), "Some(Some(1))");
        // text that would be read as another value of the type
        is_refused(&Lossy(7), "Lossy(7)");
        is_refused(&Some(Lossy(7)), "Option<Lossy>(Some(7))");
    }
}
