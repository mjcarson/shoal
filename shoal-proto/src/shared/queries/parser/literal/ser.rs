//! Makes the literal of any value serde writes ([F186](../../../../../../docs/src/features/typed-grid-values.md))
//!
//! This is the other way round from [`Literal::read`]: what it makes of a value is what the value's type reads it back
//! from. It is what the value's JSON says but for the numbers JSON has none for, so nothing goes through a
//! `serde_json::Value`, whose integers stop at 64 bits and which holds a null in place of a `NaN`.

use std::collections::BTreeMap;
use std::fmt::Display;

use serde::ser::{
    Error as _, Impossible, SerializeMap, SerializeSeq, SerializeStruct, SerializeStructVariant, SerializeTuple,
    SerializeTupleStruct, SerializeTupleVariant,
};
use serde::{Serialize, Serializer};
use serde_json::Error;

use super::Literal;

impl Literal {
    /// The literal that says what a value does
    ///
    /// # Arguments
    ///
    /// * `value` - The value
    ///
    /// # Errors
    ///
    /// A value its type refuses to write, or a map whose keys are no text, number or boolean.
    ///
    /// # Examples
    ///
    /// ```
    /// use shoal_proto::shared::queries::parser::{literal, Literal};
    /// use std::collections::BTreeMap;
    ///
    /// let map = BTreeMap::from([(7u64, Some("a")), (8, None)]);
    ///
    /// assert_eq!(literal(&Literal::of(&map)?), "{'7': 'a', '8': null}");
    /// # Ok::<(), serde_json::Error>(())
    /// ```
    pub fn of<T: Serialize + ?Sized>(value: &T) -> Result<Literal, Error> {
        value.serialize(ToLiteral)
    }
}

/// The literal of one value under a name, as a variant that holds something is written
///
/// # Arguments
///
/// * `variant` - The variant's name
/// * `holds` - What it holds
fn variant_of(variant: &str, holds: Literal) -> Literal {
    Literal::Map(BTreeMap::from([(variant.to_owned(), holds)]))
}

/// Makes a literal of whatever is written to it
struct ToLiteral;

/// Write each type of integer as the literal of it
macro_rules! write_integers {
    ($($method:ident $ty:ty),* $(,)?) => {
        $(
            fn $method(self, int: $ty) -> Result<Literal, Error> {
                Ok(Literal::from(int))
            }
        )*
    };
}

impl Serializer for ToLiteral {
    type Ok = Literal;
    type Error = Error;
    type SerializeSeq = ListOf;
    type SerializeTuple = ListOf;
    type SerializeTupleStruct = ListOf;
    type SerializeTupleVariant = ListOf;
    type SerializeMap = MapOf;
    type SerializeStruct = MapOf;
    type SerializeStructVariant = MapOf;

    write_integers!(
        serialize_i8 i8, serialize_i16 i16, serialize_i32 i32, serialize_i64 i64, serialize_i128 i128,
        serialize_u8 u8, serialize_u16 u16, serialize_u32 u32, serialize_u64 u64, serialize_u128 u128,
    );

    /// Write a boolean
    fn serialize_bool(self, flag: bool) -> Result<Literal, Error> {
        Ok(Literal::Bool(flag))
    }

    /// Write a short float by the digits it is shown as, where those read back as it, rather than by all a longer one has
    #[allow(clippy::float_cmp)]
    fn serialize_f32(self, float: f32) -> Result<Literal, Error> {
        // 0.1 as an f32 is 0.10000000149011612 as an f64, which nobody wrote
        let short = float.to_string().parse::<f64>().ok();
        #[allow(clippy::cast_possible_truncation)]
        let short = short.filter(|short| *short as f32 == float);
        Ok(Literal::Float(short.unwrap_or(f64::from(float))))
    }

    /// Write a float, an infinity and a `NaN` among them
    fn serialize_f64(self, float: f64) -> Result<Literal, Error> {
        Ok(Literal::Float(float))
    }

    /// Write a character, which is a string of one
    fn serialize_char(self, letter: char) -> Result<Literal, Error> {
        Ok(Literal::String(letter.to_string()))
    }

    /// Write a string
    fn serialize_str(self, text: &str) -> Result<Literal, Error> {
        Ok(Literal::from(text))
    }

    /// Write bytes, which are a list of numbers
    fn serialize_bytes(self, bytes: &[u8]) -> Result<Literal, Error> {
        Ok(Literal::List(bytes.iter().copied().map(Literal::from).collect()))
    }

    /// Write no value
    fn serialize_none(self) -> Result<Literal, Error> {
        Ok(Literal::Null)
    }

    /// Write a value there might have been none of, which is that value
    fn serialize_some<T: Serialize + ?Sized>(self, value: &T) -> Result<Literal, Error> {
        value.serialize(self)
    }

    /// Write nothing, which is null
    fn serialize_unit(self) -> Result<Literal, Error> {
        Ok(Literal::Null)
    }

    /// Write a struct of nothing, which is null
    fn serialize_unit_struct(self, _name: &'static str) -> Result<Literal, Error> {
        Ok(Literal::Null)
    }

    /// Write a variant that holds nothing, which is its name
    fn serialize_unit_variant(self, _name: &'static str, _index: u32, variant: &'static str) -> Result<Literal, Error> {
        Ok(Literal::from(variant))
    }

    /// Write a struct of one unnamed field, which is that field
    fn serialize_newtype_struct<T: Serialize + ?Sized>(self, _name: &'static str, value: &T) -> Result<Literal, Error> {
        value.serialize(self)
    }

    /// Write a variant that holds one value, which is a map from its name to that
    fn serialize_newtype_variant<T: Serialize + ?Sized>(
        self,
        _name: &'static str,
        _index: u32,
        variant: &'static str,
        value: &T,
    ) -> Result<Literal, Error> {
        Ok(variant_of(variant, value.serialize(self)?))
    }

    /// Begin a list
    fn serialize_seq(self, len: Option<usize>) -> Result<ListOf, Error> {
        // a length is only what the type says it is, so it is trusted for no more than a little room
        Ok(ListOf { variant: None, items: Vec::with_capacity(len.unwrap_or(0).min(64)) })
    }

    /// Begin a tuple, which is a list
    fn serialize_tuple(self, len: usize) -> Result<ListOf, Error> {
        self.serialize_seq(Some(len))
    }

    /// Begin a struct of unnamed fields, which is a list
    fn serialize_tuple_struct(self, _name: &'static str, len: usize) -> Result<ListOf, Error> {
        self.serialize_seq(Some(len))
    }

    /// Begin a variant that holds a tuple, which is a map from its name to a list
    fn serialize_tuple_variant(
        self,
        _name: &'static str,
        _index: u32,
        variant: &'static str,
        _len: usize,
    ) -> Result<ListOf, Error> {
        Ok(ListOf { variant: Some(variant), items: Vec::new() })
    }

    /// Begin a map
    fn serialize_map(self, _len: Option<usize>) -> Result<MapOf, Error> {
        Ok(MapOf { variant: None, entries: BTreeMap::new(), key: None })
    }

    /// Begin a struct, which is a map of its fields
    fn serialize_struct(self, _name: &'static str, _len: usize) -> Result<MapOf, Error> {
        self.serialize_map(None)
    }

    /// Begin a variant that holds named fields, which is a map from its name to a map of them
    fn serialize_struct_variant(
        self,
        _name: &'static str,
        _index: u32,
        variant: &'static str,
        _len: usize,
    ) -> Result<MapOf, Error> {
        Ok(MapOf { variant: Some(variant), entries: BTreeMap::new(), key: None })
    }
}

/// A list part way through being written
struct ListOf {
    /// The variant that holds it, if one does
    variant: Option<&'static str>,
    /// The items written so far
    items: Vec<Literal>,
}

impl ListOf {
    /// Write the next item
    ///
    /// # Arguments
    ///
    /// * `value` - The item
    fn item<T: Serialize + ?Sized>(&mut self, value: &T) -> Result<(), Error> {
        self.items.push(value.serialize(ToLiteral)?);
        Ok(())
    }

    /// The literal of the list, under its variant's name if it has one
    fn done(self) -> Literal {
        let list = Literal::List(self.items);
        match self.variant {
            Some(variant) => variant_of(variant, list),
            None => list,
        }
    }
}

/// Write each kind of list serde tells apart as a list
macro_rules! write_lists {
    ($($kind:ident $method:ident),* $(,)?) => {
        $(
            impl $kind for ListOf {
                type Ok = Literal;
                type Error = Error;

                /// Write the next item
                fn $method<T: Serialize + ?Sized>(&mut self, value: &T) -> Result<(), Error> {
                    self.item(value)
                }

                /// Finish the list
                fn end(self) -> Result<Literal, Error> {
                    Ok(self.done())
                }
            }
        )*
    };
}

write_lists!(
    SerializeSeq serialize_element,
    SerializeTuple serialize_element,
    SerializeTupleStruct serialize_field,
    SerializeTupleVariant serialize_field,
);

/// A map part way through being written
struct MapOf {
    /// The variant that holds it, if one does
    variant: Option<&'static str>,
    /// The entries written so far
    entries: BTreeMap<String, Literal>,
    /// The key of the entry whose value is next
    key: Option<String>,
}

impl MapOf {
    /// Write a named field
    ///
    /// # Arguments
    ///
    /// * `name` - The field's name
    /// * `value` - Its value
    fn field<T: Serialize + ?Sized>(&mut self, name: &str, value: &T) -> Result<(), Error> {
        self.entries.insert(name.to_owned(), value.serialize(ToLiteral)?);
        Ok(())
    }

    /// The literal of the map, under its variant's name if it has one
    fn done(self) -> Literal {
        let map = Literal::Map(self.entries);
        match self.variant {
            Some(variant) => variant_of(variant, map),
            None => map,
        }
    }
}

impl SerializeMap for MapOf {
    type Ok = Literal;
    type Error = Error;

    /// Write the next entry's key, which is a string whatever its type
    fn serialize_key<T: Serialize + ?Sized>(&mut self, key: &T) -> Result<(), Error> {
        self.key = Some(key.serialize(ToKey)?);
        Ok(())
    }

    /// Write the value of the key just written
    fn serialize_value<T: Serialize + ?Sized>(&mut self, value: &T) -> Result<(), Error> {
        let key = self.key.take().ok_or_else(|| Error::custom("a map's value was written before its key"))?;
        self.entries.insert(key, value.serialize(ToLiteral)?);
        Ok(())
    }

    /// Finish the map
    fn end(self) -> Result<Literal, Error> {
        Ok(self.done())
    }
}

/// Write each kind of struct serde tells apart as a map of its fields
macro_rules! write_structs {
    ($($kind:ident),* $(,)?) => {
        $(
            impl $kind for MapOf {
                type Ok = Literal;
                type Error = Error;

                /// Write the next field
                fn serialize_field<T: Serialize + ?Sized>(&mut self, name: &'static str, value: &T) -> Result<(), Error> {
                    self.field(name, value)
                }

                /// Finish the struct
                fn end(self) -> Result<Literal, Error> {
                    Ok(self.done())
                }
            }
        )*
    };
}

write_structs!(SerializeStruct, SerializeStructVariant);

/// Makes the string a map's entry is under of its key
struct ToKey;

/// Write each type of key that prints as what it is read back from
macro_rules! write_keys {
    ($($method:ident $ty:ty),* $(,)?) => {
        $(
            fn $method(self, key: $ty) -> Result<String, Error> {
                Ok(key.to_string())
            }
        )*
    };
}

/// Refuse a key that no string says
fn no_key<T>() -> Result<T, Error> {
    Err(Error::custom("a map's key has to be text, a number or a boolean"))
}

/// Refuse a float that is not finite as a key, since none is read back from its text
///
/// # Arguments
///
/// * `finite` - Whether the float is finite
/// * `text` - Its text
fn float_key<D: Display>(finite: bool, text: D) -> Result<String, Error> {
    if finite { Ok(text.to_string()) } else { no_key() }
}

impl Serializer for ToKey {
    type Ok = String;
    type Error = Error;
    type SerializeSeq = Impossible<String, Error>;
    type SerializeTuple = Impossible<String, Error>;
    type SerializeTupleStruct = Impossible<String, Error>;
    type SerializeTupleVariant = Impossible<String, Error>;
    type SerializeMap = Impossible<String, Error>;
    type SerializeStruct = Impossible<String, Error>;
    type SerializeStructVariant = Impossible<String, Error>;

    write_keys!(
        serialize_i8 i8, serialize_i16 i16, serialize_i32 i32, serialize_i64 i64, serialize_i128 i128,
        serialize_u8 u8, serialize_u16 u16, serialize_u32 u32, serialize_u64 u64, serialize_u128 u128,
        serialize_bool bool, serialize_char char, serialize_str &str,
    );

    /// Write a float that is a number
    fn serialize_f32(self, key: f32) -> Result<String, Error> {
        float_key(key.is_finite(), key)
    }

    /// Write a float that is a number
    fn serialize_f64(self, key: f64) -> Result<String, Error> {
        float_key(key.is_finite(), key)
    }

    /// Write a key there might have been none of, which is that key
    fn serialize_some<T: Serialize + ?Sized>(self, key: &T) -> Result<String, Error> {
        key.serialize(self)
    }

    /// Write a struct of one unnamed field, which is that field
    fn serialize_newtype_struct<T: Serialize + ?Sized>(self, _name: &'static str, key: &T) -> Result<String, Error> {
        key.serialize(self)
    }

    /// Write a variant that holds nothing, which is its name
    fn serialize_unit_variant(self, _name: &'static str, _index: u32, variant: &'static str) -> Result<String, Error> {
        Ok(variant.to_owned())
    }

    /// Refuse bytes
    fn serialize_bytes(self, _bytes: &[u8]) -> Result<String, Error> {
        no_key()
    }

    /// Refuse no value
    fn serialize_none(self) -> Result<String, Error> {
        no_key()
    }

    /// Refuse nothing
    fn serialize_unit(self) -> Result<String, Error> {
        no_key()
    }

    /// Refuse a struct of nothing
    fn serialize_unit_struct(self, _name: &'static str) -> Result<String, Error> {
        no_key()
    }

    /// Refuse a variant that holds a value
    fn serialize_newtype_variant<T: Serialize + ?Sized>(
        self,
        _name: &'static str,
        _index: u32,
        _variant: &'static str,
        _value: &T,
    ) -> Result<String, Error> {
        no_key()
    }

    /// Refuse a list
    fn serialize_seq(self, _len: Option<usize>) -> Result<Self::SerializeSeq, Error> {
        no_key()
    }

    /// Refuse a tuple
    fn serialize_tuple(self, _len: usize) -> Result<Self::SerializeTuple, Error> {
        no_key()
    }

    /// Refuse a struct of unnamed fields
    fn serialize_tuple_struct(self, _name: &'static str, _len: usize) -> Result<Self::SerializeTupleStruct, Error> {
        no_key()
    }

    /// Refuse a variant that holds a tuple
    fn serialize_tuple_variant(
        self,
        _name: &'static str,
        _index: u32,
        _variant: &'static str,
        _len: usize,
    ) -> Result<Self::SerializeTupleVariant, Error> {
        no_key()
    }

    /// Refuse a map
    fn serialize_map(self, _len: Option<usize>) -> Result<Self::SerializeMap, Error> {
        no_key()
    }

    /// Refuse a struct
    fn serialize_struct(self, _name: &'static str, _len: usize) -> Result<Self::SerializeStruct, Error> {
        no_key()
    }

    /// Refuse a variant that holds named fields
    fn serialize_struct_variant(
        self,
        _name: &'static str,
        _index: u32,
        _variant: &'static str,
        _len: usize,
    ) -> Result<Self::SerializeStructVariant, Error> {
        no_key()
    }
}
