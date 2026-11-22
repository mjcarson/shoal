//! The types an order index entry may cover ([F163](../../../../docs/src/features/declared-order.md))
//!
//! A declared order's entry may carry fields of its row beside its encoding, `#[shoal(cover)]`, so
//! an ordered scan of those fields reads no partition
//! ([W8](../../../../docs/src/future-work/scans/declared-order.md#the-order-index)). [`CoverValue`] writes
//! a covered field's bytes, from its value or from where it lies archived, and reads them back. A
//! cover is never ordered, so a float may be covered though it may not order.
//!
//! The bytes are the field's in a fixed form: an integer or a float its little-endian bytes, `bool`
//! one byte, `char` its scalar value, a string or a byte vector its length in two little-endian bytes
//! and then its bytes, a fixed byte array as it is, a uuid its sixteen bytes, an option a tag byte
//! and its value. An entry's covered fields are their bytes one after the other, at most
//! [`MAX_ORDER_COVER`](crate::shared::order::MAX_ORDER_COVER) of them.

use rkyv::Archive;
use uuid::Uuid;

use super::ordered_key::OrderedKeyError;

/// A type an order index entry may cover: written in a fixed form and read back
pub trait CoverValue: Archive + Sized {
    /// Append this value's bytes
    ///
    /// # Arguments
    ///
    /// * `out` - The buffer to append to
    fn encode_cover(&self, out: &mut Vec<u8>);

    /// Append the bytes of this type's value where it lies archived, the same bytes its value writes
    ///
    /// # Arguments
    ///
    /// * `archived` - The archived value
    /// * `out` - The buffer to append to
    fn encode_cover_archived(archived: &Self::Archived, out: &mut Vec<u8>);

    /// Read a value back from its bytes, the bytes moved past it
    ///
    /// # Arguments
    ///
    /// * `input` - The bytes, at the value's first
    ///
    /// # Errors
    ///
    /// Bytes no value of this type writes.
    fn decode_cover(input: &mut &[u8]) -> Result<Self, OrderedKeyError>;
}

/// Take a fixed number of bytes off the front of a cover's bytes
///
/// # Arguments
///
/// * `input` - The bytes
///
/// # Errors
///
/// Fewer bytes than the width.
fn take<const N: usize>(input: &mut &[u8]) -> Result<[u8; N], OrderedKeyError> {
    // the width is the type's, so nothing read off the wire sizes it
    if input.len() < N {
        return Err(OrderedKeyError("a cover ends inside a field"));
    }
    let (head, rest) = input.split_at(N);
    *input = rest;
    let mut out = [0u8; N];
    out.copy_from_slice(head);
    Ok(out)
}

/// Take a length-prefixed run of bytes off the front of a cover's bytes
///
/// # Arguments
///
/// * `input` - The bytes
///
/// # Errors
///
/// A length past the bytes left.
fn take_counted<'a>(input: &mut &'a [u8]) -> Result<&'a [u8], OrderedKeyError> {
    // the length, held to what is left before anything is sized by it
    let len = usize::from(u16::from_le_bytes(take(input)?));
    if input.len() < len {
        return Err(OrderedKeyError("a cover's length passes its bytes"));
    }
    let (head, rest) = input.split_at(len);
    *input = rest;
    Ok(head)
}

/// Append a length-prefixed run of bytes
///
/// A run past a `u16` is written at that length's end and a cover that long is refused by its
/// bound before it is ever kept, so no run is ever cut.
///
/// # Arguments
///
/// * `bytes` - The bytes
/// * `out` - The buffer to append to
fn put_counted(bytes: &[u8], out: &mut Vec<u8>) {
    // a length no cover can reach saturates, and the cover's bound refuses the entry
    let len = u16::try_from(bytes.len()).unwrap_or(u16::MAX);
    out.extend_from_slice(&len.to_le_bytes());
    out.extend_from_slice(bytes);
}

/// Numbers are their little-endian bytes
macro_rules! cover_number {
    ($($ty:ty),*) => {
        $(impl CoverValue for $ty {
            fn encode_cover(&self, out: &mut Vec<u8>) {
                // its little-endian bytes
                out.extend_from_slice(&self.to_le_bytes());
            }

            fn encode_cover_archived(archived: &Self::Archived, out: &mut Vec<u8>) {
                // an archived number is its value in a fixed byte order
                archived.to_native().encode_cover(out);
            }

            fn decode_cover(input: &mut &[u8]) -> Result<Self, OrderedKeyError> {
                // its width in little-endian bytes
                Ok(<$ty>::from_le_bytes(take(input)?))
            }
        })*
    };
}
cover_number!(u16, u32, u64, u128, i16, i32, i64, i128, f32, f64);

/// Bytes archive as themselves
macro_rules! cover_byte {
    ($($ty:ty),*) => {
        $(impl CoverValue for $ty {
            fn encode_cover(&self, out: &mut Vec<u8>) {
                // one byte
                out.extend_from_slice(&self.to_le_bytes());
            }

            fn encode_cover_archived(archived: &Self::Archived, out: &mut Vec<u8>) {
                // archived as itself
                archived.encode_cover(out);
            }

            fn decode_cover(input: &mut &[u8]) -> Result<Self, OrderedKeyError> {
                // one byte
                Ok(<$ty>::from_le_bytes(take(input)?))
            }
        })*
    };
}
cover_byte!(u8, i8);

impl CoverValue for bool {
    fn encode_cover(&self, out: &mut Vec<u8>) {
        // one byte
        out.push(u8::from(*self));
    }

    fn encode_cover_archived(archived: &Self::Archived, out: &mut Vec<u8>) {
        // a bool archives as itself
        archived.encode_cover(out);
    }

    fn decode_cover(input: &mut &[u8]) -> Result<Self, OrderedKeyError> {
        // only the two bytes a bool writes
        match take::<1>(input)? {
            [0] => Ok(false),
            [1] => Ok(true),
            _ => Err(OrderedKeyError("a covered bool is neither 0 nor 1")),
        }
    }
}

impl CoverValue for char {
    fn encode_cover(&self, out: &mut Vec<u8>) {
        // its scalar value
        u32::from(*self).encode_cover(out);
    }

    fn encode_cover_archived(archived: &Self::Archived, out: &mut Vec<u8>) {
        // an archived char is its scalar value
        archived.to_native().encode_cover(out);
    }

    fn decode_cover(input: &mut &[u8]) -> Result<Self, OrderedKeyError> {
        // a scalar value, and only one a char may be
        char::from_u32(u32::decode_cover(input)?).ok_or(OrderedKeyError("a covered char is no scalar value"))
    }
}

impl CoverValue for String {
    fn encode_cover(&self, out: &mut Vec<u8>) {
        // its length and its bytes
        put_counted(self.as_bytes(), out);
    }

    fn encode_cover_archived(archived: &Self::Archived, out: &mut Vec<u8>) {
        // an archived string's bytes where they lie
        put_counted(archived.as_bytes(), out);
    }

    fn decode_cover(input: &mut &[u8]) -> Result<Self, OrderedKeyError> {
        // its bytes, and only a string's
        let bytes = take_counted(input)?;
        std::str::from_utf8(bytes)
            .map(str::to_owned)
            .map_err(|_| OrderedKeyError("a covered string is not utf-8"))
    }
}

impl CoverValue for Vec<u8> {
    fn encode_cover(&self, out: &mut Vec<u8>) {
        // its length and its bytes
        put_counted(self, out);
    }

    fn encode_cover_archived(archived: &Self::Archived, out: &mut Vec<u8>) {
        // archived bytes where they lie
        put_counted(archived.as_slice(), out);
    }

    fn decode_cover(input: &mut &[u8]) -> Result<Self, OrderedKeyError> {
        // its bytes
        Ok(take_counted(input)?.to_vec())
    }
}

impl<const N: usize> CoverValue for [u8; N] {
    fn encode_cover(&self, out: &mut Vec<u8>) {
        // as it is
        out.extend_from_slice(self);
    }

    fn encode_cover_archived(archived: &Self::Archived, out: &mut Vec<u8>) {
        // a byte array archives as itself
        out.extend_from_slice(archived);
    }

    fn decode_cover(input: &mut &[u8]) -> Result<Self, OrderedKeyError> {
        // its width
        take(input)
    }
}

impl CoverValue for Uuid {
    fn encode_cover(&self, out: &mut Vec<u8>) {
        // its sixteen bytes
        out.extend_from_slice(self.as_bytes());
    }

    fn encode_cover_archived(archived: &Self::Archived, out: &mut Vec<u8>) {
        // a uuid archives as itself
        archived.encode_cover(out);
    }

    fn decode_cover(input: &mut &[u8]) -> Result<Self, OrderedKeyError> {
        // its sixteen bytes
        Ok(Uuid::from_bytes(take(input)?))
    }
}

impl<T: CoverValue> CoverValue for Option<T> {
    fn encode_cover(&self, out: &mut Vec<u8>) {
        // a tag, then a value if there is one
        match self {
            None => out.push(0),
            Some(value) => {
                out.push(1);
                value.encode_cover(out);
            }
        }
    }

    fn encode_cover_archived(archived: &Self::Archived, out: &mut Vec<u8>) {
        // as the option it archived
        match archived.as_ref() {
            None => out.push(0),
            Some(value) => {
                out.push(1);
                T::encode_cover_archived(value, out);
            }
        }
    }

    fn decode_cover(input: &mut &[u8]) -> Result<Self, OrderedKeyError> {
        // its tag, then its value if it has one
        match take::<1>(input)? {
            [0] => Ok(None),
            [1] => Ok(Some(T::decode_cover(input)?)),
            _ => Err(OrderedKeyError("a covered option's tag is neither 0 nor 1")),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::CoverValue;
    use uuid::Uuid;

    /// Check a value covers the same bytes live and archived, and reads back to itself
    ///
    /// # Arguments
    ///
    /// * `value` - The value
    fn round_trips<T>(value: T)
    where
        T: CoverValue
            + PartialEq
            + std::fmt::Debug
            + for<'a> rkyv::Serialize<
                rkyv::api::high::HighSerializer<
                    rkyv::util::AlignedVec,
                    rkyv::ser::allocator::ArenaHandle<'a>,
                    rkyv::rancor::Error,
                >,
            >,
        T::Archived: rkyv::Portable + for<'a> rkyv::bytecheck::CheckBytes<rkyv::api::high::HighValidator<'a, rkyv::rancor::Error>>,
    {
        // the value's bytes, and its archived value's
        let mut live = Vec::new();
        value.encode_cover(&mut live);
        let bytes = rkyv::to_bytes::<rkyv::rancor::Error>(&value).expect("it archives");
        let mut archived = Vec::new();
        let access = rkyv::access::<T::Archived, rkyv::rancor::Error>(&bytes).expect("it validates");
        T::encode_cover_archived(access, &mut archived);
        assert_eq!(live, archived, "{value:?} covers differently archived");
        // and they read back as the value, every byte of them
        let mut input = live.as_slice();
        assert_eq!(T::decode_cover(&mut input).expect("it decodes"), value);
        assert!(input.is_empty(), "{value:?} left bytes unread");
    }

    /// Every type a cover holds reads back as it was written, live and archived alike
    #[test]
    fn every_covered_type_round_trips_live_and_archived() {
        // numbers, a float among them, and the small types
        round_trips(u64::MAX);
        round_trips(-1i32);
        round_trips(1.5f64);
        round_trips(-0.25f32);
        round_trips(7u8);
        round_trips(-7i8);
        round_trips(true);
        round_trips('\u{10ffff}');
        // bytes and strings, an empty one among them, an array, a uuid and options
        round_trips(String::from("a\0b"));
        round_trips(String::new());
        round_trips(vec![0u8, 1, 2]);
        round_trips([9u8; 3]);
        round_trips(Uuid::from_u128(42));
        round_trips(Some(3u16));
        round_trips(None::<String>);
    }

    /// A cover's bytes that no value writes are refused, never read past their end
    #[test]
    fn a_cover_no_value_writes_is_refused() {
        // a short number, a bad bool, a length past its bytes and a bad tag
        assert!(u32::decode_cover(&mut &[1u8, 2][..]).is_err());
        assert!(bool::decode_cover(&mut &[3u8][..]).is_err());
        assert!(String::decode_cover(&mut &[9u8, 0, b'a'][..]).is_err());
        assert!(Option::<u8>::decode_cover(&mut &[2u8, 0][..]).is_err());
    }
}
