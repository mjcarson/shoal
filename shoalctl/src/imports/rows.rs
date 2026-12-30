//! The rows of a CSV or JSON file read one at a time, and those a node refused written to a file of the same format
//!
//! The reader knows the line each row begins on and nothing of the table it is for. A CSV value keeps whether it was quoted, since
//! an [export](crate::exports) writes a null as nothing at all and an empty string as `""`. A JSON value is kept as its text, so a
//! row that is refused is written back as it was, however large its numbers.

use serde::Deserialize;
use serde::de::{Deserializer, MapAccess, Visitor};
use shoal::serde_json::value::RawValue;
use shoal::serde_json::{self, Value};
use shoal::shared::queries::parser::Literal;
use std::fmt;
use std::fs::File;
use std::io::{BufRead, BufReader, ErrorKind, Read, Write};
use std::path::{Path, PathBuf};

use crate::exports::{Format, csv_value};

/// The most of a file that one row may be, which is what a frame to a node holds
///
/// A quote that is never closed makes one row of all the file after it, so what is held of one is bounded.
const ROW_CAP: usize = 64 << 20;

/// Why a file cannot be read any further, and the line it is at
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Broken {
    /// The line, counted from one
    pub line: u64,
    /// What is wrong there
    pub why: String,
}

/// A value of a CSV file
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Cell {
    /// Its text, with no quotes around it
    pub text: String,
    /// Whether it had them
    pub quoted: bool,
}

/// The fields of a JSON object in the order they were written, one written twice kept as two
#[derive(Debug)]
pub struct Object(pub Vec<(String, Box<RawValue>)>);

impl<'de> Deserialize<'de> for Object {
    /// Read an object, each of its values left as text
    ///
    /// # Arguments
    ///
    /// * `deserializer` - What to read it from
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        /// Takes the fields of an object
        struct Fields;

        impl<'de> Visitor<'de> for Fields {
            type Value = Object;

            /// Say what was expected
            ///
            /// # Arguments
            ///
            /// * `f` - Where to write it
            fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                f.write_str("an object of a row's fields")
            }

            /// Take each field as it comes
            ///
            /// # Arguments
            ///
            /// * `map` - The fields
            fn visit_map<A: MapAccess<'de>>(self, mut map: A) -> Result<Object, A::Error> {
                let mut fields = Vec::new();
                while let Some(field) = map.next_entry()? {
                    fields.push(field);
                }
                Ok(Object(fields))
            }
        }

        deserializer.deserialize_map(Fields)
    }
}

/// How many digits in a row an integer past 64 bits has at the least
const WIDE_DIGITS: usize = 19;

/// Read a value of a row out of its JSON, every digit of an integer kept
///
/// serde_json holds an integer past 64 bits as the nearest float, which is another number, so such text is read again an
/// item at a time ([F183](../../../docs/src/features/shql-wide-integers.md)).
///
/// # Arguments
///
/// * `text` - The JSON
///
/// # Errors
///
/// Text that is not JSON.
pub fn read_json(text: &str) -> Result<Literal, serde_json::Error> {
    // this judges all of it, how deep it nests too
    let value: Value = serde_json::from_str(text)?;
    // few values have a number as long, and those that have none are read already
    let longest = text.split(|c: char| !c.is_ascii_digit()).map(str::len).max().unwrap_or_default();
    match longest < WIDE_DIGITS {
        true => Ok(value.into()),
        false => read_wide(text.trim()),
    }
}

/// Read a value out of JSON that may hold an integer past 64 bits
///
/// # Arguments
///
/// * `text` - The JSON, with no space around it
///
/// # Errors
///
/// Text that is not JSON.
fn read_wide(text: &str) -> Result<Literal, serde_json::Error> {
    if text.starts_with('[') {
        let items: Vec<&RawValue> = serde_json::from_str(text)?;
        return Ok(Literal::List(items.into_iter().map(|item| read_wide(item.get())).collect::<Result<_, _>>()?));
    }
    if text.starts_with('{') {
        // a key written twice keeps its last value, as in any JSON read here
        let Object(entries) = serde_json::from_str(text)?;
        let read = |(key, value): (String, Box<RawValue>)| Ok((key, read_wide(value.get())?));
        return Ok(Literal::Map(entries.into_iter().map(read).collect::<Result<_, serde_json::Error>>()?));
    }
    // digits and nothing else are an integer, as long as a type holds one so large
    let digits = text.strip_prefix('-').unwrap_or(text);
    if digits.len() >= WIDE_DIGITS && digits.bytes().all(|byte| byte.is_ascii_digit()) {
        let whole = text.parse::<i128>().map(Literal::from).or_else(|_| text.parse::<u128>().map(Literal::from));
        if let Ok(whole) = whole {
            return Ok(whole);
        }
    }
    serde_json::from_str::<Value>(text).map(Literal::from)
}

/// What a row holds
#[derive(Debug)]
pub enum Held {
    /// The values of a line of CSV, one a column
    Cells(Vec<Cell>),
    /// The fields of a JSON object
    Object(Object),
}

/// A row of a file
#[derive(Debug)]
pub struct Row {
    /// The line it begins on, counted from one
    pub line: u64,
    /// How many bytes of the file it is
    pub bytes: usize,
    /// What it holds
    pub held: Held,
}

/// A file read a byte or a buffer at a time, its lines and bytes counted
struct Counted {
    /// The file
    inner: BufReader<File>,
    /// The line it has got to, counted from one
    line: u64,
    /// How many bytes were read
    read: usize,
}

impl Counted {
    /// The next byte, without taking it
    fn peek(&mut self) -> std::io::Result<Option<u8>> {
        loop {
            match self.inner.fill_buf() {
                Ok(buffer) => return Ok(buffer.first().copied()),
                Err(error) if error.kind() == ErrorKind::Interrupted => {}
                Err(error) => return Err(error),
            }
        }
    }

    /// Take the byte that was peeked
    ///
    /// # Arguments
    ///
    /// * `byte` - The byte
    fn pass(&mut self, byte: u8) {
        self.inner.consume(1);
        self.read += 1;
        self.line += u64::from(byte == b'\n');
    }

    /// Go to the next byte that is no whitespace of JSON's, without taking it
    fn past_space(&mut self) -> std::io::Result<Option<u8>> {
        while let Some(byte) = self.peek()? {
            if !matches!(byte, b' ' | b'\t' | b'\n' | b'\r') {
                return Ok(Some(byte));
            }
            self.pass(byte);
        }
        Ok(None)
    }
}

impl Read for Counted {
    /// Read some of the file
    ///
    /// # Arguments
    ///
    /// * `buffer` - Where to
    fn read(&mut self, buffer: &mut [u8]) -> std::io::Result<usize> {
        let read = self.inner.read(buffer)?;
        self.read += read;
        self.line += buffer[..read].iter().filter(|byte| **byte == b'\n').count() as u64;
        Ok(read)
    }
}

/// Reads the rows of a file one at a time
pub struct RowReader {
    /// The file
    file: Counted,
    /// What it is written as
    format: Format,
    /// The names on the first line of a CSV file, none for the others
    names: Vec<String>,
    /// Whether a JSON array was opened
    opened: bool,
    /// Whether there is nothing more to read
    ended: bool,
}

impl RowReader {
    /// Begin to read a file, up to its first row
    ///
    /// # Arguments
    ///
    /// * `file` - The file
    /// * `format` - What it is written as
    ///
    /// # Errors
    ///
    /// When it cannot be read, or is CSV with no line of names.
    pub fn new(file: File, format: Format) -> Result<Self, Broken> {
        let file = Counted { inner: BufReader::with_capacity(1 << 16, file), line: 1, read: 0 };
        let mut reader = RowReader { file, format, names: Vec::new(), opened: false, ended: false };
        // a file saved with a byte order mark begins after it
        let marked = reader.file.inner.fill_buf().map(|buffer| buffer.starts_with(b"\xef\xbb\xbf"));
        if marked.map_err(|error| reader.broken(error.to_string()))? {
            reader.file.inner.consume(3);
        }
        if format == Format::Csv {
            let names = reader.record()?.ok_or_else(|| reader.broken("the file is empty: its first line names the columns"))?;
            reader.names = names.1.into_iter().map(|cell| cell.text).collect();
        }
        Ok(reader)
    }

    /// The names on the first line of a CSV file
    #[must_use]
    pub fn names(&self) -> &[String] {
        &self.names
    }

    /// Say why the file cannot be read on from here
    ///
    /// # Arguments
    ///
    /// * `why` - Why
    fn broken<T: Into<String>>(&self, why: T) -> Broken {
        Broken { line: self.file.line, why: why.into() }
    }

    /// The next row, or nothing after the last
    ///
    /// # Errors
    ///
    /// When the file cannot be read, or what is next is no row.
    pub fn next_row(&mut self) -> Result<Option<Row>, Broken> {
        if self.ended {
            return Ok(None);
        }
        let before = self.file.read;
        let row = match self.format {
            Format::Csv => self.record()?.map(|(line, cells)| (line, Held::Cells(cells))),
            Format::Json | Format::Ndjson => self.object()?.map(|(line, object)| (line, Held::Object(object))),
        };
        self.ended = row.is_none();
        let Some((line, held)) = row else { return Ok(None) };
        if let Held::Cells(cells) = &held && cells.len() != self.names.len() {
            let why = format!("this line has {} values and the first names {} columns", cells.len(), self.names.len());
            return Err(Broken { line, why });
        }
        Ok(Some(Row { line, bytes: self.file.read - before, held }))
    }

    /// The next line of CSV that is not blank, and the line it begins on, or nothing after the last
    fn record(&mut self) -> Result<Option<(u64, Vec<Cell>)>, Broken> {
        // a blank line is no row, and is passed over
        loop {
            match self.file.peek().map_err(|error| self.broken(error.to_string()))? {
                Some(byte @ (b'\n' | b'\r')) => self.file.pass(byte),
                Some(_) => break,
                None => return Ok(None),
            }
        }
        let (began, before) = (self.file.line, self.file.read);
        let mut cells = Vec::new();
        loop {
            let (cell, more) = self.cell(began, before)?;
            cells.push(cell);
            if !more {
                return Ok(Some((began, cells)));
            }
        }
    }

    /// The next value of a line of CSV, and whether another comes after it
    ///
    /// # Arguments
    ///
    /// * `began` - The line its row begins on
    /// * `before` - How many bytes had been read when its row began
    fn cell(&mut self, began: u64, before: usize) -> Result<(Cell, bool), Broken> {
        let (mut text, mut quoted, mut open) = (Vec::new(), false, false);
        let more = loop {
            let next = self.file.peek().map_err(|error| self.broken(error.to_string()))?;
            let Some(byte) = next else {
                if open {
                    return Err(Broken { line: began, why: "a quote in this row is never closed".to_owned() });
                }
                break false;
            };
            if self.file.read - before > ROW_CAP {
                let why = "this row is over 64 MiB, more than a node takes: is a quote in it never closed?";
                return Err(Broken { line: began, why: why.to_owned() });
            }
            match byte {
                b'"' if open => {
                    self.file.pass(byte);
                    // a quote written twice is one of the text, and any other closes it
                    open = self.file.peek().map_err(|error| self.broken(error.to_string()))? == Some(b'"');
                    if open {
                        self.file.pass(byte);
                        text.push(byte);
                    }
                }
                _ if open => {
                    self.file.pass(byte);
                    text.push(byte);
                }
                b'"' if text.is_empty() && !quoted => {
                    self.file.pass(byte);
                    (quoted, open) = (true, true);
                }
                b',' => {
                    self.file.pass(byte);
                    break true;
                }
                b'\n' => {
                    self.file.pass(byte);
                    break false;
                }
                // the return of a line's end, which its line feed follows
                b'\r' => {
                    self.file.pass(byte);
                    match self.file.peek().map_err(|error| self.broken(error.to_string()))? {
                        Some(b'\n') | None => {}
                        Some(_) if quoted => return Err(self.broken("there is text after the quote that closes a value")),
                        Some(_) => text.push(byte),
                    }
                }
                _ if quoted => return Err(self.broken("there is text after the quote that closes a value")),
                _ => {
                    self.file.pass(byte);
                    text.push(byte);
                }
            }
        };
        let text = String::from_utf8(text).map_err(|_| Broken { line: began, why: "this row is not UTF-8 text".to_owned() })?;
        Ok((Cell { text, quoted }, more))
    }

    /// The next object of a JSON file, and the line it begins on, or nothing after the last
    fn object(&mut self) -> Result<Option<(u64, Object)>, Broken> {
        let mut next = self.file.past_space().map_err(|error| self.broken(error.to_string()))?;
        if self.format == Format::Json {
            // the first comes after the bracket, and any other after a comma
            let (before, first) = if self.opened { (b',', false) } else { (b'[', true) };
            match next {
                Some(b']') if !first => {
                    self.file.pass(b']');
                    return self.nothing_after();
                }
                Some(byte) if byte == before => self.file.pass(byte),
                None if !first => return Err(self.broken("the file ends inside its array")),
                _ if first => {
                    return Err(self.broken("a .json file holds one array of objects: name one an object a line .ndjson"));
                }
                _ => return Err(self.broken("expected ',' or ']' after an object")),
            }
            self.opened = true;
            next = self.file.past_space().map_err(|error| self.broken(error.to_string()))?;
            if first && next == Some(b']') {
                self.file.pass(b']');
                return self.nothing_after();
            }
        } else if next.is_none() {
            return Ok(None);
        }
        if next != Some(b'{') {
            return Err(self.broken("expected an object of a row's fields"));
        }
        let line = self.file.line;
        // one object is read and nothing after its brace, held to the most a row may be
        let mut held = (&mut self.file).take(ROW_CAP as u64);
        let read = Object::deserialize(&mut serde_json::Deserializer::from_reader(&mut held));
        let over = held.limit() == 0;
        match read {
            Ok(object) => Ok(Some((line, object))),
            Err(_) if over => Err(Broken { line, why: "this row is over 64 MiB, more than a node takes".to_owned() }),
            Err(error) => {
                // the place it names is counted from where this object began
                let said = error.to_string();
                let why = said.rsplit_once(" at line ").map_or(said.as_str(), |(why, _)| why);
                Err(self.broken(format!("this is not JSON: {why}")))
            }
        }
    }

    /// Hold a JSON file to having nothing after its array
    fn nothing_after(&mut self) -> Result<Option<(u64, Object)>, Broken> {
        match self.file.past_space().map_err(|error| self.broken(error.to_string()))? {
            None => Ok(None),
            Some(_) => Err(self.broken("there is something after the array")),
        }
    }
}

/// The rows that were refused, in a file of the format they came in, which is made with the first of them
#[derive(Debug)]
pub struct RefusedFile {
    /// The file they came from
    source: PathBuf,
    /// What both are written as
    format: Format,
    /// The name of the column that says why each was
    column: String,
    /// The names of the columns, for a CSV file
    names: Vec<String>,
    /// The file and where it is, once it is made
    made: Option<(File, PathBuf)>,
}

/// Where the refused rows of a file go: beside it, under a name nothing has yet
///
/// # Arguments
///
/// * `source` - The file
/// * `format` - What it is written as
/// * `nth` - Which name to give, the first being one
fn refused_path(source: &Path, format: Format, nth: usize) -> PathBuf {
    let stem = source.file_stem().unwrap_or_default().to_string_lossy().into_owned();
    // the refused rows of a file of refused rows are not named so twice
    let bare = match stem.rsplit_once(".refused") {
        Some((bare, rest)) if rest.is_empty() || rest.strip_prefix('-').is_some_and(|nth| nth.parse::<u64>().is_ok()) => bare,
        _ => &stem,
    };
    let extension = source.extension().map_or(format.extension().into(), |it| it.to_string_lossy());
    let nth = if nth == 1 { String::new() } else { format!("-{nth}") };
    source.with_file_name(format!("{bare}.refused{nth}.{extension}"))
}

impl RefusedFile {
    /// Where refused rows are to go, nothing made yet
    ///
    /// # Arguments
    ///
    /// * `source` - The file they come from
    /// * `format` - What it is written as
    /// * `column` - The name of the column that says why each was refused
    /// * `names` - The names of a CSV file's columns
    #[must_use]
    pub fn new(source: &Path, format: Format, column: &str, names: &[String]) -> Self {
        let (source, column, names) = (source.to_owned(), column.to_owned(), names.to_vec());
        RefusedFile { source, format, column, names, made: None }
    }

    /// Where the file is, if any row was refused
    #[must_use]
    pub fn path(&self) -> Option<&Path> {
        self.made.as_ref().map(|(_, path)| path.as_path())
    }

    /// Make the file, under the first name that nothing has
    fn make(&self) -> std::io::Result<(File, PathBuf)> {
        let mut nth = 1;
        loop {
            let path = refused_path(&self.source, self.format, nth);
            match File::create_new(&path) {
                Ok(file) => return Ok((file, path)),
                Err(error) if error.kind() == ErrorKind::AlreadyExists => nth += 1,
                Err(error) => return Err(error),
            }
        }
    }

    /// Write rows that were refused, each with why
    ///
    /// They are in the file once this returns, so whatever ends the import leaves them there.
    ///
    /// # Arguments
    ///
    /// * `rows` - The rows, and why each was refused
    ///
    /// # Errors
    ///
    /// When the file cannot be made or written.
    pub fn add(&mut self, rows: &[(Row, String)]) -> std::io::Result<()> {
        if rows.is_empty() {
            return Ok(());
        }
        let mut out = Vec::new();
        let first = self.made.is_none();
        if first {
            self.made = Some(self.make()?);
            if self.format == Format::Csv {
                let names = self.names.iter().filter(|name| **name != self.column).chain([&self.column]);
                for (at, name) in names.enumerate() {
                    if at > 0 {
                        out.push(b',');
                    }
                    csv_value(name, &mut out);
                }
                out.push(b'\n');
            }
        }
        for (at, (row, why)) in rows.iter().enumerate() {
            // a refusal may be of several lines
            let why = format!("line {}: {}", row.line, why.split_whitespace().collect::<Vec<_>>().join(" "));
            if self.format == Format::Json {
                out.extend_from_slice(if first && at == 0 { b"[\n" } else { b",\n" });
            }
            self.write(&row.held, &why, &mut out);
            if self.format != Format::Json {
                out.push(b'\n');
            }
        }
        match &mut self.made {
            Some((file, _)) => file.write_all(&out),
            None => Ok(()),
        }
    }

    /// Write one row and why it was refused, any refusal it came with left out
    ///
    /// # Arguments
    ///
    /// * `held` - The row
    /// * `why` - Why it was refused
    /// * `out` - Where to
    fn write(&self, held: &Held, why: &str, out: &mut Vec<u8>) {
        match held {
            Held::Cells(cells) => {
                for (_, cell) in self.names.iter().zip(cells).filter(|(name, _)| **name != self.column) {
                    // a null stays nothing at all, which text that is empty is told from by its quotes
                    if cell.quoted || !cell.text.is_empty() {
                        csv_value(&cell.text, out);
                    }
                    out.push(b',');
                }
                csv_value(why, out);
            }
            Held::Object(Object(fields)) => {
                out.push(b'{');
                for (name, value) in fields.iter().filter(|(name, _)| *name != self.column) {
                    out.extend_from_slice(Value::from(name.as_str()).to_string().as_bytes());
                    out.push(b':');
                    // a line's end is only ever between two values, and a row is one line
                    out.extend(value.get().bytes().map(|byte| if matches!(byte, b'\n' | b'\r') { b' ' } else { byte }));
                    out.push(b',');
                }
                out.extend_from_slice(Value::from(self.column.as_str()).to_string().as_bytes());
                out.push(b':');
                out.extend_from_slice(Value::from(why).to_string().as_bytes());
                out.push(b'}');
            }
        }
    }

    /// End the file, handing back where it is if any row was refused
    ///
    /// # Errors
    ///
    /// When its end cannot be written.
    pub fn end(mut self) -> std::io::Result<Option<PathBuf>> {
        let Some((mut file, path)) = self.made.take() else { return Ok(None) };
        if self.format == Format::Json {
            file.write_all(b"\n]\n")?;
        }
        Ok(Some(path))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use shoal::serde_json::json;

    /// A value is what its JSON is, an integer past 64 bits among them, and what an export writes is read as it was (F183)
    #[test]
    fn a_wide_integer_keeps_its_digits() {
        let wide = u128::from(u64::MAX) + 1;
        let nested = Literal::List(vec![
            Literal::from(wide),
            Literal::Map([("a".to_owned(), Literal::from(i128::MIN)), ("b]".to_owned(), Literal::Null)].into()),
            Literal::from(json!([0.5, "12345678901234567890123", u64::MAX, -1])),
        ]);
        for value in [Literal::from(wide), Literal::from(u128::MAX), Literal::from(i128::MIN), nested] {
            assert_eq!(read_json(&value.to_json()).expect("it is JSON"), value);
            // with space around each part of it too
            let spaced = value.to_json().replace(',', " ,\n ").replace('[', "[ ").replace('}', " }");
            assert_eq!(read_json(&format!(" {spaced} ")).expect("it is JSON"), value);
        }
        // what no integer type holds is a float still, and so is one written as a float
        for text in ["340282366920938463463374607431768211456", "10000000000000000000.0", "12345678901234567890e2"] {
            let float: f64 = text.parse().expect("a float");
            assert_eq!(read_json(text).expect("it is JSON"), Literal::from(float), "{text}");
        }
        // and what is no JSON is refused as it was
        for text in ["18446744073709551616x", "[18446744073709551616", "018446744073709551616", ""] {
            assert!(read_json(text).is_err(), "{text}");
        }
    }
    use tempfile::TempDir;

    /// Read every row of a file of this text
    ///
    /// # Arguments
    ///
    /// * `format` - What it is written as
    /// * `text` - The text
    fn read(format: Format, text: &[u8]) -> Result<(Vec<String>, Vec<Row>), Broken> {
        let mut file = tempfile::tempfile().expect("a file");
        file.write_all(text).expect("it is written");
        std::io::Seek::rewind(&mut file).expect("it is a file");
        let mut reader = RowReader::new(file, format)?;
        let mut rows = Vec::new();
        while let Some(row) = reader.next_row()? {
            rows.push(row);
        }
        Ok((reader.names().to_vec(), rows))
    }

    /// The lines and the values of a CSV file, a quoted one in its quotes
    ///
    /// # Arguments
    ///
    /// * `text` - The text after its line of names, which are `a,b`
    fn cells(text: &str) -> Vec<(u64, Vec<String>)> {
        let (_, rows) = read(Format::Csv, format!("a,b\n{text}").as_bytes()).expect("it is CSV");
        let shown = |cell: &Cell| if cell.quoted { format!("<{}>", cell.text) } else { cell.text.clone() };
        rows.iter()
            .map(|row| match &row.held {
                Held::Cells(cells) => (row.line, cells.iter().map(shown).collect()),
                Held::Object(_) => panic!("a CSV file has no objects"),
            })
            .collect()
    }

    /// Quotes hold commas, quotes and lines' ends, blank lines are no rows, and each row knows its line
    #[test]
    fn csv_is_read_as_it_is_quoted() {
        let read = cells("1,x\r\n\r\n2,\"a, \"\"b\"\"\nc\"\n\n3, d\"e \n,\"\"\n4,");
        let expected: [(u64, [&str; 2]); 5] =
            [(2, ["1", "x"]), (4, ["2", "<a, \"b\"\nc>"]), (7, ["3", " d\"e "]), (8, ["", "<>"]), (9, ["4", ""])];
        assert_eq!(read, expected.map(|(line, row)| (line, row.map(str::to_owned).to_vec())));
    }

    /// What is no CSV is refused by its line
    #[test]
    fn broken_csv_names_its_line() {
        for (text, line, says) in [
            (&b""[..], 1, "names the columns"),
            (b"a,b\n1,2\n3\n", 3, "1 values"),
            (b"a,b\n1,\"2\n3,4\n", 2, "never closed"),
            (b"a,b\n1,\"2\"x\n", 2, "after the quote"),
            (b"a,b\n1,\xff\n", 2, "UTF-8"),
        ] {
            let broken = read(Format::Csv, text).expect_err("it was read");
            assert!(broken.line == line && broken.why.contains(says), "{broken:?}");
        }
    }

    /// Objects are read one a line or over several, alone or in an array, one's repeated field kept
    #[test]
    fn json_is_read_an_object_at_a_time() {
        let lines = |format, text: &str| -> Vec<(u64, usize)> {
            let (_, rows) = read(format, text.as_bytes()).expect("it is JSON");
            rows.iter()
                .map(|row| match &row.held {
                    Held::Object(Object(fields)) => (row.line, fields.len()),
                    Held::Cells(_) => panic!("a JSON file has no cells"),
                })
                .collect()
        };
        assert_eq!(lines(Format::Ndjson, "\u{feff}{\"a\":1,\"a\":2}\n\n{\n\"a\": [1,\n2]}{}"), [(1, 2), (3, 1), (5, 0)]);
        assert_eq!(lines(Format::Json, "[\n{\"a\":1},\n{\"a\":2}\n]\n"), [(2, 1), (3, 1)]);
        assert!(lines(Format::Json, " [ ]\n").is_empty() && lines(Format::Ndjson, "\n").is_empty());
        for (format, text, line, says) in [
            (Format::Json, "{\"a\":1}\n", 1, "one array"),
            (Format::Json, "[{}\n{}]", 2, "expected ','"),
            (Format::Json, "[{},", 1, "an object of"),
            (Format::Json, "[{}\n", 2, "ends inside"),
            (Format::Json, "[]\n[]", 2, "after the array"),
            (Format::Ndjson, "{}\n7\n", 2, "an object of"),
            (Format::Ndjson, "{}\n{\"a\":}\n", 2, "not JSON"),
        ] {
            let broken = read(format, text.as_bytes()).expect_err("it was read");
            assert!(broken.line == line && broken.why.contains(says), "{text}: {broken:?}");
        }
    }

    /// Refused rows are written as they came with why beside them, any refusal they had before left out
    #[test]
    fn refused_rows_keep_their_format() {
        let dir = TempDir::new().expect("a directory");
        let written = |name: &str, format, text: &str| {
            let (names, rows) = read(format, text.as_bytes()).expect("it is read");
            let mut file = RefusedFile::new(&dir.path().join(name), format, "refusal", &names);
            assert_eq!(file.path(), None);
            // each as it comes, which is what a long import does
            for row in rows {
                file.add(&[(row, "it \"is\"\nthere".to_owned())]).expect("it is written");
            }
            let path = file.end().expect("it is ended").expect("rows were refused");
            let name = path.file_name().expect("it has a name").to_string_lossy().into_owned();
            (name, std::fs::read_to_string(path).expect("it is there"))
        };
        let csv = written("a.csv", Format::Csv, "a,refusal,b\n1,old,\"\"\n\"x,\",,\n");
        let expected = "a,b,refusal\n1,\"\",\"line 2: it \"\"is\"\" there\"\n\"x,\",,\"line 3: it \"\"is\"\" there\"\n";
        assert_eq!(csv, ("a.refused.csv".to_owned(), expected.to_owned()));
        // the name is taken now, and the refused rows of those are named no longer
        assert_eq!(written("a.csv", Format::Csv, "a\n1\n").0, "a.refused-2.csv");
        assert_eq!(written("a.refused-2.csv", Format::Csv, "a\n1\n").0, "a.refused-3.csv");
        let big = "{\"a\":340282366920938463463374607431768211455,\"refusal\":\"old\",\n\"b\":[1,\n2]}";
        let line = "{\"a\":340282366920938463463374607431768211455,\"b\":[1, 2],\"refusal\":\"line 1: it \\\"is\\\" there\"}";
        assert_eq!(written("a.jsonl", Format::Ndjson, big), ("a.refused.jsonl".to_owned(), format!("{line}\n")));
        let array = written("a.json", Format::Json, "[{},{}]").1;
        assert_eq!(serde_json::from_str::<Value>(&array).expect("JSON").as_array().map(Vec::len), Some(2));
    }
}
