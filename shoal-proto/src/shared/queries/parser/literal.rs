//! The value a SHQL literal is ([F183](../../../../../docs/src/features/shql-wide-integers.md))
//!
//! A literal is written before anything knows the type of the field it is for, so it is held as a [`Literal`] until
//! [`Literal::read`] makes it that type. JSON's own value would do but for its numbers, which are 64 bits: this holds
//! every integer an `i128` or a `u128` does, and an infinity and a `NaN`
//! ([F184](../../../../../docs/src/features/shql-nonfinite-floats.md)).
//!
//! **What a type makes of a literal is what it makes of the same JSON**, refusals and their words included, since a
//! field's serde impl is written with JSON in mind. Only an integer past 64 bits and a float that is not finite are this
//! type's own.

use std::collections::{btree_map, BTreeMap};
use std::slice;

use serde::de::value::StrDeserializer;
use serde::de::{
    DeserializeOwned, DeserializeSeed, EnumAccess, Error as _, Expected, IntoDeserializer, MapAccess, SeqAccess, Unexpected,
    VariantAccess, Visitor,
};
use serde::{forward_to_deserialize_any, Deserialize, Deserializer, Serialize, Serializer};
use serde_json::{Error, Value};

mod ser;
#[cfg(test)]
mod tests;

/// The value of a literal, before it is read as its field's type
///
/// # Examples
///
/// ```
/// use shoal_proto::shared::queries::parser::{parse_literal, Literal};
///
/// let wide = parse_literal("340282366920938463463374607431768211455")?;
///
/// assert_eq!(wide, Literal::from(u128::MAX));
/// assert_eq!(wide.read::<u128>().ok(), Some(u128::MAX));
/// assert!(wide.read::<u64>().is_err());
/// # Ok::<(), shoal_proto::client::ShqlParseError>(())
/// ```
///
/// Two literals are equal when they say the same value, so a `NaN` equals a `NaN` here though no two floats that are one do.
/// What is previewed is told from what is sent by this, and a write that holds one would else never be the one previewed.
#[derive(Debug, Clone)]
pub enum Literal {
    /// No value
    Null,
    /// A boolean
    Bool(bool),
    /// An integer
    Int(i128),
    /// An integer past the largest an `i128` holds, and never one it does hold, so that equal integers are equal
    ///
    /// `Literal::from` a `u128` is what tells the two apart.
    Uint(u128),
    /// A float
    Float(f64),
    /// A string
    String(String),
    /// A list, or a set
    List(Vec<Literal>),
    /// A map keyed by strings
    Map(BTreeMap<String, Literal>),
}

impl PartialEq for Literal {
    /// Whether another literal says the same value, a `NaN` among them
    ///
    /// # Arguments
    ///
    /// * `other` - The other literal
    fn eq(&self, other: &Self) -> bool {
        match (self, other) {
            (Literal::Null, Literal::Null) => true,
            (Literal::Bool(one), Literal::Bool(other)) => one == other,
            (Literal::Int(one), Literal::Int(other)) => one == other,
            (Literal::Uint(one), Literal::Uint(other)) => one == other,
            // a float is not equal to itself where it is a NaN
            (Literal::Float(one), Literal::Float(other)) => one == other || (one.is_nan() && other.is_nan()),
            (Literal::String(one), Literal::String(other)) => one == other,
            (Literal::List(one), Literal::List(other)) => one == other,
            (Literal::Map(one), Literal::Map(other)) => one == other,
            _ => false,
        }
    }
}

impl Eq for Literal {}

impl Literal {
    /// Read this as a type
    ///
    /// # Errors
    ///
    /// When the type cannot hold it, saying what it is and what the type takes.
    pub fn read<T: DeserializeOwned>(&self) -> Result<T, Error> {
        T::deserialize(self)
    }

    /// This as JSON, every digit of an integer kept
    ///
    /// A float JSON has no number for is a string of its text, `"inf"`, `"-inf"` or `"NaN"`, and never the null that
    /// serde_json would write.
    #[must_use]
    pub fn to_json(&self) -> String {
        // nothing here can fail to be written: a map's keys are strings
        serde_json::to_string(self).unwrap_or_default()
    }

    /// Whether this is a `NaN` or a list or a map that holds one, so that no filter finds a row by it
    ///
    /// A write can be held to one all the same ([F185](../../../../../docs/src/features/conditions-on-a-nan.md)).
    #[must_use]
    pub fn holds_nan(&self) -> bool {
        match self {
            Literal::Float(float) => float.is_nan(),
            Literal::List(items) => items.iter().any(Literal::holds_nan),
            Literal::Map(entries) => entries.values().any(Literal::holds_nan),
            _ => false,
        }
    }

    /// Whether this is a number of any kind
    #[must_use]
    pub fn is_number(&self) -> bool {
        matches!(self, Literal::Int(_) | Literal::Uint(_) | Literal::Float(_))
    }

    /// This number as an `i64`, if it is an integer one holds
    #[must_use]
    pub fn as_i64(&self) -> Option<i64> {
        match self {
            Literal::Int(int) => i64::try_from(*int).ok(),
            _ => None,
        }
    }

    /// This number as a `u64`, if it is an integer one holds
    #[must_use]
    pub fn as_u64(&self) -> Option<u64> {
        match self {
            Literal::Int(int) => u64::try_from(*int).ok(),
            _ => None,
        }
    }

    /// The nearest float to this number, if it is one
    #[must_use]
    #[allow(clippy::cast_precision_loss)]
    pub fn as_f64(&self) -> Option<f64> {
        match self {
            Literal::Int(int) => Some(*int as f64),
            Literal::Uint(int) => Some(*int as f64),
            Literal::Float(float) => Some(*float),
            _ => None,
        }
    }

    /// Refuse this for a type that takes something else
    ///
    /// # Arguments
    ///
    /// * `expected` - What the type takes
    fn refuse(&self, expected: &dyn Expected) -> Error {
        // serde has no name for an integer past 64 bits, so it is given the one its own visitors use
        let wide;
        let found = match self {
            Literal::Null => Unexpected::Unit,
            Literal::Bool(flag) => Unexpected::Bool(*flag),
            Literal::Int(int) => match (u64::try_from(*int), i64::try_from(*int)) {
                (Ok(int), _) => Unexpected::Unsigned(int),
                (_, Ok(int)) => Unexpected::Signed(int),
                _ => {
                    wide = format!("integer `{int}` as {}", if *int < 0 { "i128" } else { "u128" });
                    Unexpected::Other(&wide)
                }
            },
            Literal::Uint(int) => {
                wide = format!("integer `{int}` as u128");
                Unexpected::Other(&wide)
            }
            Literal::Float(float) => Unexpected::Float(*float),
            Literal::String(text) => Unexpected::Str(text),
            Literal::List(_) => Unexpected::Seq,
            Literal::Map(_) => Unexpected::Map,
        };
        Error::invalid_type(found, expected)
    }
}

/// Make a literal of each integer type an `i128` holds every value of
macro_rules! from_integers {
    ($($ty:ty),* $(,)?) => {
        $(
            impl From<$ty> for Literal {
                /// The literal of an integer
                ///
                /// # Arguments
                ///
                /// * `int` - The integer
                fn from(int: $ty) -> Self {
                    Literal::Int(i128::from(int))
                }
            }
        )*
    };
}

from_integers!(u8, u16, u32, u64, i8, i16, i32, i64, i128);

impl From<u128> for Literal {
    /// The literal of an integer, held as every other is where an `i128` holds it
    ///
    /// # Arguments
    ///
    /// * `int` - The integer
    fn from(int: u128) -> Self {
        i128::try_from(int).map_or(Literal::Uint(int), Literal::Int)
    }
}

impl From<f64> for Literal {
    /// The literal of a float
    ///
    /// # Arguments
    ///
    /// * `float` - The float
    fn from(float: f64) -> Self {
        Literal::Float(float)
    }
}

impl From<bool> for Literal {
    /// The literal of a boolean
    ///
    /// # Arguments
    ///
    /// * `flag` - The boolean
    fn from(flag: bool) -> Self {
        Literal::Bool(flag)
    }
}

impl From<&str> for Literal {
    /// The literal of a string
    ///
    /// # Arguments
    ///
    /// * `text` - The string
    fn from(text: &str) -> Self {
        Literal::String(text.to_owned())
    }
}

impl From<String> for Literal {
    /// The literal of a string
    ///
    /// # Arguments
    ///
    /// * `text` - The string
    fn from(text: String) -> Self {
        Literal::String(text)
    }
}

impl From<Value> for Literal {
    /// The literal that says what some JSON does
    ///
    /// # Arguments
    ///
    /// * `value` - The JSON
    fn from(value: Value) -> Self {
        match value {
            Value::Null => Literal::Null,
            Value::Bool(flag) => Literal::Bool(flag),
            // a JSON number is one of a u64, an i64 and a float
            Value::Number(number) => match (number.as_u64(), number.as_i64()) {
                (Some(int), _) => Literal::from(int),
                (_, Some(int)) => Literal::from(int),
                _ => number.as_f64().map_or(Literal::Null, Literal::Float),
            },
            Value::String(text) => Literal::String(text),
            Value::Array(items) => Literal::List(items.into_iter().map(Literal::from).collect()),
            Value::Object(entries) => Literal::Map(entries.into_iter().map(|(key, value)| (key, value.into())).collect()),
        }
    }
}

/// Read a word that is a float no digits write: an infinity, which may have a sign, or a `NaN`, which has none
///
/// Every part of SHQL that reads one of these words asks this, so that they agree on what the words are.
///
/// # Arguments
///
/// * `text` - The word whole, in any case
///
/// # Examples
///
/// ```
/// use shoal_proto::shared::queries::parser::nonfinite;
///
/// assert_eq!(nonfinite("-Infinity"), Some(f64::NEG_INFINITY));
/// assert!(nonfinite("NaN").is_some_and(f64::is_nan));
/// assert_eq!(nonfinite("info"), None);
/// ```
#[must_use]
pub fn nonfinite(text: &str) -> Option<f64> {
    // a NaN is neither above zero nor below it
    if text.eq_ignore_ascii_case("nan") {
        return Some(f64::NAN);
    }
    // the sign, and the word after it
    let word = text.strip_prefix(['-', '+']).unwrap_or(text);
    let infinite = ["inf", "infinity"].iter().any(|known| word.eq_ignore_ascii_case(known));
    infinite.then_some(if text.starts_with('-') { f64::NEG_INFINITY } else { f64::INFINITY })
}

impl Serialize for Literal {
    /// Write this as the value it is, an integer in full however large, and a float that is not finite as its text
    ///
    /// # Arguments
    ///
    /// * `serializer` - What to write it with
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        match self {
            Literal::Null => serializer.serialize_unit(),
            Literal::Bool(flag) => serializer.serialize_bool(*flag),
            Literal::Int(int) => serializer.serialize_i128(*int),
            Literal::Uint(int) => serializer.serialize_u128(*int),
            // JSON has no number for one that is not finite, and would hold a null in its place
            Literal::Float(float) if !float.is_finite() => serializer.collect_str(float),
            Literal::Float(float) => serializer.serialize_f64(*float),
            Literal::String(text) => serializer.serialize_str(text),
            Literal::List(items) => serializer.collect_seq(items),
            Literal::Map(entries) => serializer.collect_map(entries),
        }
    }
}

/// Read a literal as each type of number, refusing what is none
macro_rules! read_numbers {
    ($($method:ident)*) => {
        $(
            fn $method<V: Visitor<'de>>(self, visitor: V) -> Result<V::Value, Error> {
                match self.is_number() {
                    true => self.deserialize_any(visitor),
                    false => Err(self.refuse(&visitor)),
                }
            }
        )*
    };
}

/// Read a literal as each type of float, which takes an integer past 64 bits as the nearest one to it
macro_rules! read_floats {
    ($($method:ident)*) => {
        $(
            fn $method<V: Visitor<'de>>(self, visitor: V) -> Result<V::Value, Error> {
                // serde's floats take an integer of 64 bits themselves, and none wider
                match (self.as_i64().is_none() && self.as_u64().is_none(), self.as_f64()) {
                    (true, Some(float)) => visitor.visit_f64(float),
                    _ => self.deserialize_i64(visitor),
                }
            }
        )*
    };
}

impl<'de> Deserializer<'de> for &'de Literal {
    type Error = Error;

    /// Hand a type what this is
    fn deserialize_any<V: Visitor<'de>>(self, visitor: V) -> Result<V::Value, Error> {
        match self {
            Literal::Null => visitor.visit_unit(),
            Literal::Bool(flag) => visitor.visit_bool(*flag),
            // as the narrowest integer it fits, since few types take one of 128 bits
            Literal::Int(int) => match (u64::try_from(*int), i64::try_from(*int), u128::try_from(*int)) {
                (Ok(int), _, _) => visitor.visit_u64(int),
                (_, Ok(int), _) => visitor.visit_i64(int),
                (_, _, Ok(int)) => visitor.visit_u128(int),
                _ => visitor.visit_i128(*int),
            },
            Literal::Uint(int) => visitor.visit_u128(*int),
            Literal::Float(float) => visitor.visit_f64(*float),
            Literal::String(text) => visitor.visit_borrowed_str(text),
            Literal::List(items) => visit_list(items, visitor),
            Literal::Map(entries) => visit_map(entries, visitor),
        }
    }

    read_numbers!(deserialize_i8 deserialize_i16 deserialize_i32 deserialize_i64 deserialize_i128);
    read_numbers!(deserialize_u8 deserialize_u16 deserialize_u32 deserialize_u64 deserialize_u128);
    read_floats!(deserialize_f32 deserialize_f64);

    /// Read a boolean
    fn deserialize_bool<V: Visitor<'de>>(self, visitor: V) -> Result<V::Value, Error> {
        match self {
            Literal::Bool(flag) => visitor.visit_bool(*flag),
            _ => Err(self.refuse(&visitor)),
        }
    }

    /// Read a character, which is a string of one
    fn deserialize_char<V: Visitor<'de>>(self, visitor: V) -> Result<V::Value, Error> {
        self.deserialize_str(visitor)
    }

    /// Read a string
    fn deserialize_str<V: Visitor<'de>>(self, visitor: V) -> Result<V::Value, Error> {
        match self {
            Literal::String(text) => visitor.visit_borrowed_str(text),
            _ => Err(self.refuse(&visitor)),
        }
    }

    /// Read a string that is to be kept
    fn deserialize_string<V: Visitor<'de>>(self, visitor: V) -> Result<V::Value, Error> {
        self.deserialize_str(visitor)
    }

    /// Read bytes, which are a string's or a list of numbers
    fn deserialize_bytes<V: Visitor<'de>>(self, visitor: V) -> Result<V::Value, Error> {
        match self {
            Literal::String(text) => visitor.visit_borrowed_str(text),
            Literal::List(items) => visit_list(items, visitor),
            _ => Err(self.refuse(&visitor)),
        }
    }

    /// Read bytes that are to be kept
    fn deserialize_byte_buf<V: Visitor<'de>>(self, visitor: V) -> Result<V::Value, Error> {
        self.deserialize_bytes(visitor)
    }

    /// Read a value there may be none of
    fn deserialize_option<V: Visitor<'de>>(self, visitor: V) -> Result<V::Value, Error> {
        match self {
            Literal::Null => visitor.visit_none(),
            _ => visitor.visit_some(self),
        }
    }

    /// Read nothing, which null is
    fn deserialize_unit<V: Visitor<'de>>(self, visitor: V) -> Result<V::Value, Error> {
        match self {
            Literal::Null => visitor.visit_unit(),
            _ => Err(self.refuse(&visitor)),
        }
    }

    /// Read a struct of nothing, which null is
    fn deserialize_unit_struct<V: Visitor<'de>>(self, _name: &'static str, visitor: V) -> Result<V::Value, Error> {
        self.deserialize_unit(visitor)
    }

    /// Read a struct of one unnamed field, which is written as that field is
    fn deserialize_newtype_struct<V: Visitor<'de>>(self, _name: &'static str, visitor: V) -> Result<V::Value, Error> {
        visitor.visit_newtype_struct(self)
    }

    /// Read a list
    fn deserialize_seq<V: Visitor<'de>>(self, visitor: V) -> Result<V::Value, Error> {
        match self {
            Literal::List(items) => visit_list(items, visitor),
            _ => Err(self.refuse(&visitor)),
        }
    }

    /// Read a tuple, which is written as a list
    fn deserialize_tuple<V: Visitor<'de>>(self, _len: usize, visitor: V) -> Result<V::Value, Error> {
        self.deserialize_seq(visitor)
    }

    /// Read a struct of unnamed fields, which is written as a list
    fn deserialize_tuple_struct<V: Visitor<'de>>(self, _name: &'static str, _len: usize, visitor: V) -> Result<V::Value, Error> {
        self.deserialize_seq(visitor)
    }

    /// Read a map
    fn deserialize_map<V: Visitor<'de>>(self, visitor: V) -> Result<V::Value, Error> {
        match self {
            Literal::Map(entries) => visit_map(entries, visitor),
            _ => Err(self.refuse(&visitor)),
        }
    }

    /// Read a struct, which is written as a map of its fields or as a list of their values
    fn deserialize_struct<V: Visitor<'de>>(
        self,
        _name: &'static str,
        _fields: &'static [&'static str],
        visitor: V,
    ) -> Result<V::Value, Error> {
        match self {
            Literal::List(items) => visit_list(items, visitor),
            Literal::Map(entries) => visit_map(entries, visitor),
            _ => Err(self.refuse(&visitor)),
        }
    }

    /// Read an enum, which is written as its variant's name, or as a map from that to what the variant holds
    fn deserialize_enum<V: Visitor<'de>>(
        self,
        _name: &'static str,
        _variants: &'static [&'static str],
        visitor: V,
    ) -> Result<V::Value, Error> {
        match self {
            Literal::String(variant) => visitor.visit_enum(Variant { variant, holds: None }),
            Literal::Map(entries) => {
                // a value is of one variant
                let mut entries = entries.iter();
                match (entries.next(), entries.next()) {
                    (Some((variant, holds)), None) => visitor.visit_enum(Variant { variant, holds: Some(holds) }),
                    _ => Err(Error::invalid_value(Unexpected::Map, &"map with a single key")),
                }
            }
            _ => Err(self.refuse(&"string or map")),
        }
    }

    /// Read the name of a field or a variant
    fn deserialize_identifier<V: Visitor<'de>>(self, visitor: V) -> Result<V::Value, Error> {
        self.deserialize_str(visitor)
    }

    /// Pass over this
    fn deserialize_ignored_any<V: Visitor<'de>>(self, visitor: V) -> Result<V::Value, Error> {
        visitor.visit_unit()
    }
}

/// Hand a type the items of a list, refusing one longer than it takes
///
/// # Arguments
///
/// * `items` - The items
/// * `visitor` - What takes them
fn visit_list<'de, V: Visitor<'de>>(items: &'de [Literal], visitor: V) -> Result<V::Value, Error> {
    let mut left = Items(items.iter());
    let read = visitor.visit_seq(&mut left)?;
    // a tuple stops at its last member, and an item after that would be lost unsaid
    match left.0.len() {
        0 => Ok(read),
        _ => Err(Error::invalid_length(items.len(), &"fewer elements in array")),
    }
}

/// Hand a type the entries of a map, refusing one with more than it takes
///
/// # Arguments
///
/// * `entries` - The entries
/// * `visitor` - What takes them
fn visit_map<'de, V: Visitor<'de>>(entries: &'de BTreeMap<String, Literal>, visitor: V) -> Result<V::Value, Error> {
    let mut left = Entries { entries: entries.iter(), value: None };
    let read = visitor.visit_map(&mut left)?;
    match left.entries.len() {
        0 => Ok(read),
        _ => Err(Error::invalid_length(entries.len(), &"fewer elements in map")),
    }
}

/// The items of a list that are yet to be read
struct Items<'de>(slice::Iter<'de, Literal>);

impl<'de> SeqAccess<'de> for Items<'de> {
    type Error = Error;

    /// Read the next item, if there is one
    fn next_element_seed<T: DeserializeSeed<'de>>(&mut self, seed: T) -> Result<Option<T::Value>, Error> {
        self.0.next().map(|item| seed.deserialize(item)).transpose()
    }

    /// How many items are left
    fn size_hint(&self) -> Option<usize> {
        Some(self.0.len())
    }
}

/// The entries of a map that are yet to be read
struct Entries<'de> {
    /// The entries
    entries: btree_map::Iter<'de, String, Literal>,
    /// The value of the entry whose key was read last, until it is read too
    value: Option<&'de Literal>,
}

impl<'de> MapAccess<'de> for Entries<'de> {
    type Error = Error;

    /// Read the next entry's key, if there is one
    fn next_key_seed<K: DeserializeSeed<'de>>(&mut self, seed: K) -> Result<Option<K::Value>, Error> {
        let Some((key, value)) = self.entries.next() else {
            return Ok(None);
        };
        self.value = Some(value);
        seed.deserialize(Key(key)).map(Some)
    }

    /// Read the value of the key just read
    fn next_value_seed<T: DeserializeSeed<'de>>(&mut self, seed: T) -> Result<T::Value, Error> {
        let value = self.value.take().ok_or_else(|| Error::custom("value is missing"))?;
        seed.deserialize(value)
    }

    /// How many entries are left
    fn size_hint(&self) -> Option<usize> {
        Some(self.entries.len())
    }
}

/// The key of a map's entry, which is written as a string whatever its type
struct Key<'de>(&'de str);

/// Read a key as each type of number, out of the digits in its string
macro_rules! read_number_keys {
    ($($method:ident)*) => {
        $(
            fn $method<V: Visitor<'de>>(self, visitor: V) -> Result<V::Value, Error> {
                // a number starts as one, so that no space before it is passed over
                let refused = || Error::custom("invalid value: expected key to be a number in quotes");
                if !self.0.starts_with(|c: char| c.is_ascii_digit() || c == '-') {
                    return Err(refused());
                }
                // JSON's own reader takes an integer of 128 bits where it is asked for one
                let mut number = serde_json::Deserializer::from_str(self.0);
                let read = Deserializer::$method(&mut number, visitor)?;
                // and it has to be all there is
                match self.0.ends_with(|c: char| c.is_ascii_digit()) && number.end().is_ok() {
                    true => Ok(read),
                    false => Err(refused()),
                }
            }
        )*
    };
}

impl<'de> Deserializer<'de> for Key<'de> {
    type Error = Error;

    /// Hand a type the string this is
    fn deserialize_any<V: Visitor<'de>>(self, visitor: V) -> Result<V::Value, Error> {
        visitor.visit_borrowed_str(self.0)
    }

    read_number_keys!(deserialize_i8 deserialize_i16 deserialize_i32 deserialize_i64 deserialize_i128);
    read_number_keys!(deserialize_u8 deserialize_u16 deserialize_u32 deserialize_u64 deserialize_u128);
    read_number_keys!(deserialize_f32 deserialize_f64);

    /// Read a boolean out of its name
    fn deserialize_bool<V: Visitor<'de>>(self, visitor: V) -> Result<V::Value, Error> {
        match self.0 {
            "true" => visitor.visit_bool(true),
            "false" => visitor.visit_bool(false),
            other => Err(Error::invalid_type(Unexpected::Str(other), &visitor)),
        }
    }

    /// Read a key there may be none of, which one that is written is not
    fn deserialize_option<V: Visitor<'de>>(self, visitor: V) -> Result<V::Value, Error> {
        visitor.visit_some(self)
    }

    /// Read a struct of one unnamed field, which is written as that field is
    fn deserialize_newtype_struct<V: Visitor<'de>>(self, _name: &'static str, visitor: V) -> Result<V::Value, Error> {
        visitor.visit_newtype_struct(self)
    }

    /// Read an enum out of its variant's name
    fn deserialize_enum<V: Visitor<'de>>(
        self,
        name: &'static str,
        variants: &'static [&'static str],
        visitor: V,
    ) -> Result<V::Value, Error> {
        let variant: StrDeserializer<'de, Error> = self.0.into_deserializer();
        variant.deserialize_enum(name, variants, visitor)
    }

    forward_to_deserialize_any! {
        char str string bytes byte_buf unit unit_struct seq tuple tuple_struct map struct identifier ignored_any
    }
}

/// A variant of an enum
struct Variant<'de> {
    /// Its name
    variant: &'de str,
    /// What it holds, if anything is written for it
    holds: Option<&'de Literal>,
}

impl<'de> EnumAccess<'de> for Variant<'de> {
    type Error = Error;
    type Variant = Holds<'de>;

    /// Read which variant this is
    fn variant_seed<T: DeserializeSeed<'de>>(self, seed: T) -> Result<(T::Value, Holds<'de>), Error> {
        let variant: StrDeserializer<'de, Error> = self.variant.into_deserializer();
        Ok((seed.deserialize(variant)?, Holds(self.holds)))
    }
}

/// What a variant of an enum holds, if anything is written for it
struct Holds<'de>(Option<&'de Literal>);

impl<'de> Holds<'de> {
    /// Refuse this for a variant that holds something else
    ///
    /// # Arguments
    ///
    /// * `expected` - What the variant holds
    fn refuse(&self, expected: &'static str) -> Error {
        match self.0 {
            Some(holds) => holds.refuse(&expected),
            None => Error::invalid_type(Unexpected::UnitVariant, &expected),
        }
    }
}

impl<'de> VariantAccess<'de> for Holds<'de> {
    type Error = Error;

    /// Read a variant that holds nothing
    fn unit_variant(self) -> Result<(), Error> {
        self.0.map_or(Ok(()), <()>::deserialize)
    }

    /// Read a variant that holds one value
    fn newtype_variant_seed<T: DeserializeSeed<'de>>(self, seed: T) -> Result<T::Value, Error> {
        match self.0 {
            Some(holds) => seed.deserialize(holds),
            None => Err(self.refuse("newtype variant")),
        }
    }

    /// Read a variant that holds a tuple
    fn tuple_variant<V: Visitor<'de>>(self, _len: usize, visitor: V) -> Result<V::Value, Error> {
        match self.0 {
            Some(Literal::List(items)) if items.is_empty() => visitor.visit_unit(),
            Some(Literal::List(items)) => visit_list(items, visitor),
            _ => Err(self.refuse("tuple variant")),
        }
    }

    /// Read a variant that holds named fields
    fn struct_variant<V: Visitor<'de>>(self, _fields: &'static [&'static str], visitor: V) -> Result<V::Value, Error> {
        match self.0 {
            Some(Literal::Map(entries)) => visit_map(entries, visitor),
            _ => Err(self.refuse("struct variant")),
        }
    }
}
