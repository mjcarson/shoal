//! The types a declared order may order partitions by ([F163](../../../../docs/src/features/declared-order.md))
//!
//! A table that declares an order keeps, in each tablet, an index from each partition's **order
//! encoding** to its identity ([W8](../../../../docs/src/future-work/scans/declared-order.md)): the
//! bytes of its placement fields and then its order fields, which compare byte by byte as their
//! values do. [`OrderedKey`] is what writes those bytes, and reads them back, since a client hands
//! an ordered scan's entries out by decoding each one's fields from its encoding.
//!
//! The encodings are the ones ordered stores use: an unsigned integer big-endian; a signed one
//! big-endian with its sign bit flipped; `bool` one byte; `char` its scalar value; a string's or a
//! byte vector's bytes with each zero escaped as `00 ff` and `00 01` after them, so a value sorts
//! before every longer value it begins; a fixed byte array as it is; an option a byte, `00` for
//! none and `01` before its value. A field declared `order = desc` writes every byte of its
//! encoding inverted, which reverses its order and keeps every encoding prefix free.
//!
//! # The promise an impl makes
//!
//! **Its encodings compare as its values do, no encoding is a proper prefix of another, and every
//! encoding decodes to the value that wrote it.** A composite key is its fields' encodings one
//! after the other, which orders field by field only while each field's encoding is prefix free.
//! A schema implementing this for a type of its own holds itself to it with [`check_ordered_key`].
//!
//! Floats are left out: a NaN orders as no value does, and `-0.0` and `0.0` are equal values whose
//! bits are not.

use std::fmt::Debug;

use rkyv::Archive;
use uuid::Uuid;

/// Why an order encoding could not be read back
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct OrderedKeyError(pub &'static str);

impl std::fmt::Display for OrderedKeyError {
    /// Say why the encoding could not be read
    ///
    /// # Arguments
    ///
    /// * `f` - The formatter to write to
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "an order encoding could not be read: {}", self.0)
    }
}

impl std::error::Error for OrderedKeyError {}

/// The bytes of an order encoding being read back, inverted while a descending field is read
#[derive(Debug)]
pub struct OrderedReader<'a> {
    /// The bytes not yet read
    bytes: &'a [u8],
    /// What every byte read is xored with: zero, or every bit for a descending field
    invert: u8,
}

impl<'a> OrderedReader<'a> {
    /// Read an encoding from its first byte
    ///
    /// # Arguments
    ///
    /// * `bytes` - The encoding's bytes
    #[must_use]
    pub fn new(bytes: &'a [u8]) -> Self {
        OrderedReader { bytes, invert: 0 }
    }

    /// The bytes not yet read
    #[must_use]
    pub fn rest(&self) -> &'a [u8] {
        self.bytes
    }

    /// Read the next field as ascending or descending
    ///
    /// # Arguments
    ///
    /// * `desc` - Whether the field was written inverted
    pub fn set_desc(&mut self, desc: bool) {
        // every bit of a descending field's bytes was inverted when it was written
        self.invert = if desc { 0xff } else { 0 };
    }

    /// The next byte, as it was before any inversion
    ///
    /// # Errors
    ///
    /// The encoding ends before it.
    pub fn byte(&mut self) -> Result<u8, OrderedKeyError> {
        // the first byte left, read once
        let (first, rest) = self
            .bytes
            .split_first()
            .ok_or(OrderedKeyError("it ends inside a field"))?;
        self.bytes = rest;
        Ok(first ^ self.invert)
    }

    /// The next bytes of a fixed width, as they were before any inversion
    ///
    /// # Errors
    ///
    /// The encoding ends before them.
    pub fn array<const N: usize>(&mut self) -> Result<[u8; N], OrderedKeyError> {
        // the width is the type's, so no count read off the wire sizes anything
        if self.bytes.len() < N {
            return Err(OrderedKeyError("it ends inside a field"));
        }
        let (head, rest) = self.bytes.split_at(N);
        self.bytes = rest;
        let mut out = [0u8; N];
        for (slot, byte) in out.iter_mut().zip(head) {
            *slot = byte ^ self.invert;
        }
        Ok(out)
    }

    /// The bytes of an escaped, terminated field, unescaped
    ///
    /// # Errors
    ///
    /// An escape that is neither `00 ff` nor the terminator `00 01`, or no terminator.
    pub fn escaped(&mut self) -> Result<Vec<u8>, OrderedKeyError> {
        // every byte but a zero is itself, and a zero begins an escape or the terminator
        let mut out = Vec::new();
        loop {
            match self.byte()? {
                0 => match self.byte()? {
                    0xff => out.push(0),
                    1 => return Ok(out),
                    _ => return Err(OrderedKeyError("a zero byte is neither escaped nor the end")),
                },
                byte => out.push(byte),
            }
        }
    }
}

/// A type a declared order may order partitions by: its values written as bytes that compare as
/// they do, and read back
///
/// Every partition field of every table is one too: a query names its key beside its identity by its
/// fields' encodings ([item 453](../../../../docs/src/appendix/resolved/key-named-for-every-table.md)).
#[diagnostic::on_unimplemented(
    message = "`{Self}` cannot be a partition field: a table names each key by its partition fields' `OrderedKey` encodings (item 453)",
    label = "this partition field's type is not an `OrderedKey`",
    note = "an integer, `bool`, `char`, `String`, `Vec<u8>`, `[u8; N]`, `Uuid`, `Option` of one, or a `shoal::time` type is"
)]
pub trait OrderedKey: Archive + Sized {
    /// Append this value's encoding
    ///
    /// # Arguments
    ///
    /// * `out` - The buffer to append to
    fn encode_ordered(&self, out: &mut Vec<u8>);

    /// Append the encoding of this type's value where it lies archived, the same bytes its value
    /// writes, so an index is rebuilt from archives without decoding a row
    ///
    /// # Arguments
    ///
    /// * `archived` - The archived value
    /// * `out` - The buffer to append to
    fn encode_archived(archived: &Self::Archived, out: &mut Vec<u8>);

    /// Read a value back from its encoding
    ///
    /// # Arguments
    ///
    /// * `input` - The encoding, at the value's first byte
    ///
    /// # Errors
    ///
    /// Bytes no value of this type writes.
    fn decode_ordered(input: &mut OrderedReader<'_>) -> Result<Self, OrderedKeyError>;
}

/// Append a value's encoding for a descending field: every byte of it inverted
///
/// # Arguments
///
/// * `value` - The value
/// * `out` - The buffer to append to
pub fn encode_desc<K: OrderedKey>(value: &K, out: &mut Vec<u8>) {
    // the encoding as ascending, then each of its bytes inverted where it lies
    let start = out.len();
    value.encode_ordered(out);
    invert_from(out, start);
}

/// Append an archived value's encoding for a descending field: every byte of it inverted
///
/// # Arguments
///
/// * `archived` - The archived value
/// * `out` - The buffer to append to
pub fn encode_archived_desc<K: OrderedKey>(archived: &K::Archived, out: &mut Vec<u8>) {
    // the encoding as ascending, then each of its bytes inverted where it lies
    let start = out.len();
    K::encode_archived(archived, out);
    invert_from(out, start);
}

/// Invert every byte of a buffer from a position on
///
/// # Arguments
///
/// * `out` - The buffer
/// * `start` - The first byte to invert
fn invert_from(out: &mut [u8], start: usize) {
    // a descending field's bytes are every bit of its ascending bytes flipped
    for byte in &mut out[start..] {
        *byte = !*byte;
    }
}

/// Append bytes escaped and terminated: each zero as `00 ff`, then `00 01`
///
/// # Arguments
///
/// * `bytes` - The bytes
/// * `out` - The buffer to append to
fn escape(bytes: &[u8], out: &mut Vec<u8>) {
    // reserved once, a zero's escape aside
    out.reserve(bytes.len() + 2);
    for byte in bytes {
        out.push(*byte);
        if *byte == 0 {
            out.push(0xff);
        }
    }
    out.extend_from_slice(&[0, 1]);
}

/// Unsigned integers are their big-endian bytes
macro_rules! ordered_unsigned {
    ($($ty:ty),*) => {
        $(impl OrderedKey for $ty {
            fn encode_ordered(&self, out: &mut Vec<u8>) {
                // big-endian bytes compare as the values do
                out.extend_from_slice(&self.to_be_bytes());
            }

            fn encode_archived(archived: &Self::Archived, out: &mut Vec<u8>) {
                // an archived integer is its value in a fixed byte order
                archived.to_native().encode_ordered(out);
            }

            fn decode_ordered(input: &mut OrderedReader<'_>) -> Result<Self, OrderedKeyError> {
                // its width in big-endian bytes
                Ok(<$ty>::from_be_bytes(input.array()?))
            }
        })*
    };
}
ordered_unsigned!(u16, u32, u64, u128);

impl OrderedKey for u8 {
    fn encode_ordered(&self, out: &mut Vec<u8>) {
        // one byte is its own order
        out.push(*self);
    }

    fn encode_archived(archived: &Self::Archived, out: &mut Vec<u8>) {
        // a byte archives as itself
        out.push(*archived);
    }

    fn decode_ordered(input: &mut OrderedReader<'_>) -> Result<Self, OrderedKeyError> {
        // one byte
        input.byte()
    }
}

/// Signed integers are their big-endian bytes with the sign bit flipped
macro_rules! ordered_signed {
    ($($ty:ty => $unsigned:ty),*) => {
        $(impl OrderedKey for $ty {
            fn encode_ordered(&self, out: &mut Vec<u8>) {
                // flipping the sign bit puts every negative value below every positive one
                let flipped = (self.cast_unsigned()) ^ (1 << (<$unsigned>::BITS - 1));
                out.extend_from_slice(&flipped.to_be_bytes());
            }

            fn encode_archived(archived: &Self::Archived, out: &mut Vec<u8>) {
                // an archived integer is its value in a fixed byte order
                archived.to_native().encode_ordered(out);
            }

            fn decode_ordered(input: &mut OrderedReader<'_>) -> Result<Self, OrderedKeyError> {
                // the sign bit flipped back
                let flipped = <$unsigned>::from_be_bytes(input.array()?);
                Ok((flipped ^ (1 << (<$unsigned>::BITS - 1))).cast_signed())
            }
        })*
    };
}
ordered_signed!(i16 => u16, i32 => u32, i64 => u64, i128 => u128);

impl OrderedKey for i8 {
    fn encode_ordered(&self, out: &mut Vec<u8>) {
        // the sign bit flipped puts every negative value below every positive one
        out.push(self.cast_unsigned() ^ 0x80);
    }

    fn encode_archived(archived: &Self::Archived, out: &mut Vec<u8>) {
        // a signed byte archives as itself
        archived.encode_ordered(out);
    }

    fn decode_ordered(input: &mut OrderedReader<'_>) -> Result<Self, OrderedKeyError> {
        // the sign bit flipped back
        Ok((input.byte()? ^ 0x80).cast_signed())
    }
}

impl OrderedKey for bool {
    fn encode_ordered(&self, out: &mut Vec<u8>) {
        // false before true
        out.push(u8::from(*self));
    }

    fn encode_archived(archived: &Self::Archived, out: &mut Vec<u8>) {
        // a bool archives as itself
        archived.encode_ordered(out);
    }

    fn decode_ordered(input: &mut OrderedReader<'_>) -> Result<Self, OrderedKeyError> {
        // only the two bytes a bool writes
        match input.byte()? {
            0 => Ok(false),
            1 => Ok(true),
            _ => Err(OrderedKeyError("a bool is neither 0 nor 1")),
        }
    }
}

impl OrderedKey for char {
    fn encode_ordered(&self, out: &mut Vec<u8>) {
        // a char orders as its scalar value
        u32::from(*self).encode_ordered(out);
    }

    fn encode_archived(archived: &Self::Archived, out: &mut Vec<u8>) {
        // an archived char is its scalar value in a fixed byte order
        archived.to_native().encode_ordered(out);
    }

    fn decode_ordered(input: &mut OrderedReader<'_>) -> Result<Self, OrderedKeyError> {
        // a scalar value, and only one a char may be
        char::from_u32(u32::decode_ordered(input)?).ok_or(OrderedKeyError("a char is no scalar value"))
    }
}

impl OrderedKey for String {
    fn encode_ordered(&self, out: &mut Vec<u8>) {
        // a string's bytes escaped and terminated, so it sorts before every longer string it begins
        escape(self.as_bytes(), out);
    }

    fn encode_archived(archived: &Self::Archived, out: &mut Vec<u8>) {
        // an archived string is its bytes where it lies
        escape(archived.as_bytes(), out);
    }

    fn decode_ordered(input: &mut OrderedReader<'_>) -> Result<Self, OrderedKeyError> {
        // its bytes unescaped, and only a string's
        String::from_utf8(input.escaped()?).map_err(|_| OrderedKeyError("a string is not utf-8"))
    }
}

impl OrderedKey for Vec<u8> {
    fn encode_ordered(&self, out: &mut Vec<u8>) {
        // bytes escaped and terminated, as a string's are
        escape(self, out);
    }

    fn encode_archived(archived: &Self::Archived, out: &mut Vec<u8>) {
        // archived bytes where they lie
        escape(archived.as_slice(), out);
    }

    fn decode_ordered(input: &mut OrderedReader<'_>) -> Result<Self, OrderedKeyError> {
        // the bytes unescaped
        input.escaped()
    }
}

impl<const N: usize> OrderedKey for [u8; N] {
    fn encode_ordered(&self, out: &mut Vec<u8>) {
        // a fixed width compares byte by byte as it is
        out.extend_from_slice(self);
    }

    fn encode_archived(archived: &Self::Archived, out: &mut Vec<u8>) {
        // a byte array archives as itself
        out.extend_from_slice(archived);
    }

    fn decode_ordered(input: &mut OrderedReader<'_>) -> Result<Self, OrderedKeyError> {
        // its width, as it is
        input.array()
    }
}

impl OrderedKey for Uuid {
    fn encode_ordered(&self, out: &mut Vec<u8>) {
        // a uuid orders as its sixteen bytes
        out.extend_from_slice(self.as_bytes());
    }

    fn encode_archived(archived: &Self::Archived, out: &mut Vec<u8>) {
        // a uuid archives as itself
        archived.encode_ordered(out);
    }

    fn decode_ordered(input: &mut OrderedReader<'_>) -> Result<Self, OrderedKeyError> {
        // its sixteen bytes
        Ok(Uuid::from_bytes(input.array()?))
    }
}

impl<T: OrderedKey> OrderedKey for Option<T> {
    fn encode_ordered(&self, out: &mut Vec<u8>) {
        // none before every value, and a value after its tag
        match self {
            None => out.push(0),
            Some(value) => {
                out.push(1);
                value.encode_ordered(out);
            }
        }
    }

    fn encode_archived(archived: &Self::Archived, out: &mut Vec<u8>) {
        // as the option it archived
        match archived.as_ref() {
            None => out.push(0),
            Some(value) => {
                out.push(1);
                T::encode_archived(value, out);
            }
        }
    }

    fn decode_ordered(input: &mut OrderedReader<'_>) -> Result<Self, OrderedKeyError> {
        // its tag, then its value if it has one
        match input.byte()? {
            0 => Ok(None),
            1 => Ok(Some(T::decode_ordered(input)?)),
            _ => Err(OrderedKeyError("an option's tag is neither 0 nor 1")),
        }
    }
}

/// Check a type's encodings against the promise every [`OrderedKey`] makes, over some of its values
///
/// Sorts the values as the type does, then checks, ascending and descending, that every value's
/// encoding decodes to it, that its archived value encodes the same bytes, that adjacent values'
/// encodings compare as they do, and that no encoding is a proper prefix of another's.
///
/// # Arguments
///
/// * `values` - The values to check, in any order
///
/// # Errors
///
/// Names the first value or pair that breaks the promise.
pub fn check_ordered_key<K>(values: &[K]) -> Result<(), String>
where
    K: OrderedKey
        + Ord
        + Debug
        + Clone
        + for<'a> rkyv::Serialize<
            rkyv::api::high::HighSerializer<
                rkyv::util::AlignedVec,
                rkyv::ser::allocator::ArenaHandle<'a>,
                rkyv::rancor::Error,
            >,
        >,
    K::Archived: rkyv::Portable + for<'a> rkyv::bytecheck::CheckBytes<rkyv::api::high::HighValidator<'a, rkyv::rancor::Error>>,
{
    // the values in the type's own order, each once
    let mut sorted = values.to_vec();
    sorted.sort();
    sorted.dedup();
    for desc in [false, true] {
        // every value's encoding, as a field ascending or descending writes it
        let mut encodings = Vec::with_capacity(sorted.len());
        for value in &sorted {
            let mut live = Vec::new();
            let mut archived = Vec::new();
            let bytes = rkyv::to_bytes::<rkyv::rancor::Error>(value)
                .map_err(|error| format!("{value:?} would not archive: {error}"))?;
            let access = rkyv::access::<K::Archived, rkyv::rancor::Error>(&bytes)
                .map_err(|error| format!("{value:?} failed validation: {error}"))?;
            if desc {
                encode_desc(value, &mut live);
                encode_archived_desc::<K>(access, &mut archived);
            } else {
                value.encode_ordered(&mut live);
                K::encode_archived(access, &mut archived);
            }
            // an archived value writes the bytes its value does
            if live != archived {
                return Err(format!("{value:?} encodes {live:?} live and {archived:?} archived"));
            }
            // and the encoding reads back as the value, every byte of it
            let mut reader = OrderedReader::new(&live);
            reader.set_desc(desc);
            let decoded = K::decode_ordered(&mut reader).map_err(|error| format!("{value:?}: {error}"))?;
            if decoded != *value || !reader.rest().is_empty() {
                return Err(format!("{value:?} decoded as {decoded:?} with {} bytes left", reader.rest().len()));
            }
            encodings.push(live);
        }
        // adjacent values compare by their encodings as they do, reversed when descending
        for (pair, bytes) in sorted.windows(2).zip(encodings.windows(2)) {
            let expected = if desc { std::cmp::Ordering::Greater } else { std::cmp::Ordering::Less };
            if bytes[0].cmp(&bytes[1]) != expected {
                return Err(format!("{:?} and {:?} encode out of order (descending {desc})", pair[0], pair[1]));
            }
        }
        // and no encoding begins another, which a sorted list shows between neighbours or not at all
        let mut by_bytes: Vec<&Vec<u8>> = encodings.iter().collect();
        by_bytes.sort();
        for pair in by_bytes.windows(2) {
            if pair[1].starts_with(pair[0]) {
                return Err(format!("the encoding {:?} begins {:?} (descending {desc})", pair[0], pair[1]));
            }
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::{check_ordered_key, encode_desc, OrderedKey, OrderedReader};
    use rand::distributions::{Alphanumeric, Distribution, Standard};
    use rand::rngs::StdRng;
    use rand::{Rng, SeedableRng};
    use uuid::Uuid;

    /// The seed every generated set is drawn from, so a failure names values a rerun finds again
    const SEED: u64 = 0x5eed_0163;

    /// How many generated values each type is checked over, beside its edges
    const GENERATED: usize = 2_000;

    /// Draw a seeded set of values beside a type's edges and hold the type to its promise
    ///
    /// # Arguments
    ///
    /// * `edges` - The values a mistake is most likely to show at
    /// * `draw` - A value drawn from a seeded generator
    fn holds<K>(edges: &[K], mut draw: impl FnMut(&mut StdRng) -> K)
    where
        K: OrderedKey
            + Ord
            + std::fmt::Debug
            + Clone
            + for<'a> rkyv::Serialize<
                rkyv::api::high::HighSerializer<
                    rkyv::util::AlignedVec,
                    rkyv::ser::allocator::ArenaHandle<'a>,
                    rkyv::rancor::Error,
                >,
            >,
        K::Archived: rkyv::Portable + for<'a> rkyv::bytecheck::CheckBytes<rkyv::api::high::HighValidator<'a, rkyv::rancor::Error>>,
    {
        // the edges, then a seeded set between them
        let mut rng = StdRng::seed_from_u64(SEED);
        let mut values = edges.to_vec();
        values.extend((0..GENERATED).map(|_| draw(&mut rng)));
        check_ordered_key(&values).expect("a type's encodings keep its promise");
    }

    /// Any value of a type, drawn by its standard distribution
    ///
    /// # Arguments
    ///
    /// * `rng` - The seeded generator to draw from
    fn any<T>(rng: &mut StdRng) -> T
    where
        Standard: Distribution<T>,
    {
        rng.sample(Standard)
    }

    /// A short string, zeros and wide characters among its characters
    ///
    /// # Arguments
    ///
    /// * `rng` - The seeded generator to draw from
    fn string(rng: &mut StdRng) -> String {
        // a length that crosses an empty string and a prefix of another
        let len = rng.gen_range(0..6);
        (0..len)
            .map(|_| match rng.gen_range(0..4) {
                0 => '\0',
                1 => char::from(rng.sample(Alphanumeric)),
                2 => '\u{ff}',
                _ => rng.gen::<char>(),
            })
            .collect()
    }

    /// Every type the derive encodes compares by its bytes as its values do, ascending and
    /// descending, alone and composed, and every encoding decodes to its value
    #[test]
    fn every_encoding_compares_as_its_values_do() {
        // every integer width across its sign change and its extremes
        holds(&[0u8, 1, 0x7f, 0x80, u8::MAX], any::<u8>);
        holds(&[0u16, 1, 255, 256, u16::MAX], any::<u16>);
        holds(&[0u32, 1, 255, 256, 65_535, 65_536, u32::MAX], any::<u32>);
        holds(&[0u64, 1, u64::from(u32::MAX), u64::MAX], any::<u64>);
        holds(&[0u128, 1, u128::from(u64::MAX), u128::MAX], any::<u128>);
        holds(&[i8::MIN, -1, 0, 1, i8::MAX], any::<i8>);
        holds(&[i16::MIN, -256, -1, 0, 1, 256, i16::MAX], any::<i16>);
        holds(&[i32::MIN, -1, 0, 1, i32::MAX], any::<i32>);
        holds(&[i64::MIN, -1_000_000, -1, 0, 1, 1_000_000, i64::MAX], any::<i64>);
        holds(&[i128::MIN, -1, 0, 1, i128::MAX], any::<i128>);
        // a bool, a char past the basic plane, a uuid and a fixed array
        holds(&[false, true], any::<bool>);
        holds(&['\0', 'a', '\u{ff}', '\u{10ffff}'], any::<char>);
        holds(&[Uuid::nil(), Uuid::max()], |rng| Uuid::from_u128(rng.gen()));
        holds(&[[0u8; 4], [0xff; 4]], any::<[u8; 4]>);
        // strings and bytes, empty ones, prefixes and embedded zeros among them
        let strings: Vec<String> = ["", "\0", "\0\0", "\0a", "a", "a\0", "a\0b", "ab", "b", "\u{ff}"]
            .iter()
            .map(|text| (*text).to_owned())
            .collect();
        holds(&strings, string);
        holds(&[Vec::new(), vec![0], vec![0, 0], vec![0, 1], vec![1], vec![0xff]], |rng| {
            (0..rng.gen_range(0..5)).map(|_| rng.gen_range(0..3u8) * 0x7f).collect()
        });
        // an option, none first
        holds(&[None, Some(0u32), Some(u32::MAX)], |rng| rng.gen::<bool>().then(|| any::<u32>(rng)));
        holds(&[None, Some(String::new()), Some("\0".to_owned())], |rng| {
            rng.gen::<bool>().then(|| string(rng))
        });
        // and a composite, a string then an integer then a descending integer, which is its fields'
        // encodings one after the other and orders field by field
        let mut rng = StdRng::seed_from_u64(SEED);
        let mut keys: Vec<(String, u32, i64)> = (0..GENERATED)
            .map(|_| (string(&mut rng), rng.gen_range(0..4), rng.gen_range(-2..2)))
            .collect();
        keys.sort();
        keys.dedup();
        let encode = |key: &(String, u32, i64)| {
            let mut out = Vec::new();
            key.0.encode_ordered(&mut out);
            key.1.encode_ordered(&mut out);
            encode_desc(&key.2, &mut out);
            out
        };
        for pair in keys.windows(2) {
            // the third field descends, so a pair that differs only there compares reversed
            let expected = if pair[0].0 == pair[1].0 && pair[0].1 == pair[1].1 {
                std::cmp::Ordering::Greater
            } else {
                std::cmp::Ordering::Less
            };
            assert_eq!(encode(&pair[0]).cmp(&encode(&pair[1])), expected, "{:?} and {:?}", pair[0], pair[1]);
        }
        // and every composite reads back field by field
        for key in &keys {
            let bytes = encode(key);
            let mut reader = OrderedReader::new(&bytes);
            let text = String::decode_ordered(&mut reader).expect("its string");
            let number = u32::decode_ordered(&mut reader).expect("its integer");
            reader.set_desc(true);
            let reversed = i64::decode_ordered(&mut reader).expect("its descending integer");
            assert_eq!((text, number, reversed), *key);
            assert!(reader.rest().is_empty(), "{key:?} left bytes unread");
        }
    }

    /// Bytes no value writes are refused, never read past their end
    #[test]
    fn an_encoding_no_value_writes_is_refused() {
        // a short integer, a bad bool, an unterminated string, a stray escape and a bad option tag
        assert!(u32::decode_ordered(&mut OrderedReader::new(&[0, 1])).is_err());
        assert!(bool::decode_ordered(&mut OrderedReader::new(&[2])).is_err());
        assert!(String::decode_ordered(&mut OrderedReader::new(b"abc")).is_err());
        assert!(String::decode_ordered(&mut OrderedReader::new(&[b'a', 0, 7, 0, 1])).is_err());
        assert!(String::decode_ordered(&mut OrderedReader::new(&[0xc3, 0, 1])).is_err());
        assert!(Option::<u8>::decode_ordered(&mut OrderedReader::new(&[2, 0])).is_err());
        assert!(char::decode_ordered(&mut OrderedReader::new(&0xd800u32.to_be_bytes())).is_err());
    }
}
