//! A filter field's values held for lookup rather than searched in a line
//! ([O207](../../../docs/src/appendix/optimizations.md#o207-a-filter-of-many-values-is-matched-by-a-search-of-every-value-for-every-row))
//!
//! A table's filter holds every value each of its fields may take, as many as its query carries: a
//! scan's spec holds about 3,000 short titles or 15,000 integers in its 64 KiB. Matched by a line
//! search, every row is compared with every value. A [`Lookup`] is built once from a field's values,
//! for every row a scan's page or a get holds to them, and finds a row's value by its hash.
//!
//! A lookup is built only past its type's cut-over ([`LookedUp::LISTED_MOST`]), measured by
//! `what_a_lookup_costs` rather than guessed: a few values are faster searched in a line than hashed.
//! A conditional write and an unsorted exists judge one row, which no lookup is ever worth building
//! for, so they always search.
//!
//! # Invariants
//!
//! **A lookup is used only with the values it was built from.** It holds their positions, not the
//! values, so it clones nothing and borrows nothing, and a scan's spec can keep it beside the filter
//! it was built from. Used with other values it would answer for whatever lies at those positions.
//!
//! **A value and its archived form hash alike.** [`LookedUp::hash_of`] and
//! [`LookedUp::hash_of_archived`] agree for every value, so a row read where it lies archived is
//! found as a resident one is. A match is still confirmed by the same `==` the line search uses.
//!
//! **Values that collide cost a line search, never more.** Every slot a probe passes is a value of the
//! filter, so the worst a filter's values can do is cost each row what searching them in a line does.
//!
//! **A row of a length no value has is never hashed**
//! ([O234](../../../docs/src/appendix/optimizations.md#o234-a-string-filters-lookup-costs-a-resident-row-about-four-times-what-it-costs-in-isolation)).
//! A resident row's string is an allocation of its own, which a hash must read, while a line search
//! compares its length first and reads its bytes only for a value of that length. So a string's lookup
//! keeps a mask of its values' lengths, a bit a length under 63 and the top bit shared by every length
//! past it, and passes over a row whose length's bit is clear before reading its bytes. Equal strings have
//! equal lengths, so the mask never drops a match; a long row shares the top bit with every long value
//! and goes on to its hash.

use rkyv::Archive;

/// The seed a string's hash in a lookup is taken under
pub const FILTER_SEED: i64 = 0x0207;

/// The odd constant an integer is multiplied by to spread its bits into a lookup's slots: 2^64 over the
/// golden ratio
const SPREAD: u64 = 0x9E37_79B9_7F4A_7C15;

/// A type a filter's values are looked up as, past its cut-over, rather than searched in a line
///
/// The derive builds a lookup for a filter field only when it knows the field's type by name, since it
/// sees only the syntax of a field's type: `String` and the integer primitives.
pub trait LookedUp: Archive + PartialEq {
    /// The most values a filter of this type keeps searching in a line, past which they are looked up
    ///
    /// Measured by `what_a_lookup_costs`: the largest count at which a line search of a row's value is
    /// no slower than hashing it and probing.
    const LISTED_MOST: usize;

    /// The hash a value is placed and found by
    fn hash_of(&self) -> u64;

    /// The hash of a value where it lies archived, the same as [`LookedUp::hash_of`] gives it resident
    ///
    /// # Arguments
    ///
    /// * `archived` - The value where it lies
    fn hash_of_archived(archived: &Self::Archived) -> u64;

    /// Whether a lookup passes over a row of a length none of its values has before hashing it
    /// ([O234](../../../docs/src/appendix/optimizations.md#o234-a-string-filters-lookup-costs-a-resident-row-about-four-times-what-it-costs-in-isolation)):
    /// a type whose hash reads bytes that lie apart from the length it holds
    const BY_LENGTH: bool = false;

    /// The value's length, which a lookup by length tests before its hash
    fn length(&self) -> usize {
        // a type looked up by its hash alone has no length to test
        0
    }

    /// The length of a value where it lies archived, the same as [`LookedUp::length`] gives it resident
    ///
    /// # Arguments
    ///
    /// * `archived` - The value where it lies
    fn length_of_archived(archived: &Self::Archived) -> usize {
        // a type looked up by its hash alone has no length to test
        let _ = archived;
        0
    }
}

impl LookedUp for String {
    /// Measured over archived titles of eleven bytes side by side (`what_a_lookup_costs`): a line
    /// search costs about 2 ns a value, and a lookup 8 to 14 ns a row, so the line search is faster
    /// through 4 values and slower from 6. Measured again over resident rows read scattered, their titles
    /// apart from them, with the lookup's lengths (`what_a_resident_lookup_costs`, O234): titles of the
    /// rows' length cost a line search 9 to 14 ns a row through 4 values and a lookup 14 to 19, the two
    /// alike at 5 (14.5 against 14.4) and the lookup cheaper from 6; titles of a length the rows lack cost
    /// a lookup about 3 ns a row whatever their count, against 4 to 12 searched. So it stays 4
    const LISTED_MOST: usize = 4;

    /// A string's bytes, hashed as a partition key's are
    fn hash_of(&self) -> u64 {
        gxhash::gxhash64(self.as_bytes(), FILTER_SEED)
    }

    /// The same bytes where they lie
    fn hash_of_archived(archived: &Self::Archived) -> u64 {
        gxhash::gxhash64(archived.as_str().as_bytes(), FILTER_SEED)
    }

    /// A resident string's bytes are an allocation of their own, which its hash reads, while its length
    /// lies beside the rest of its row (O234)
    const BY_LENGTH: bool = true;

    /// The string's length in bytes
    fn length(&self) -> usize {
        self.len()
    }

    /// The same length where it lies, held in its archived head
    fn length_of_archived(archived: &Self::Archived) -> usize {
        archived.len()
    }
}

/// The hash of an integer: its native value spread by a multiply, whose high bits choose its slot
///
/// # Arguments
///
/// * `value` - The integer, as its 64 bits
#[inline]
fn spread(value: u64) -> u64 {
    value.wrapping_mul(SPREAD)
}

/// The bit of a lookup's lengths a value's length sets and a row's length tests: one a length under 63,
/// the top bit shared by every length past it
/// ([O234](../../../docs/src/appendix/optimizations.md#o234-a-string-filters-lookup-costs-a-resident-row-about-four-times-what-it-costs-in-isolation))
///
/// # Arguments
///
/// * `length` - The value's length
#[inline]
fn length_bit(length: usize) -> u64 {
    // every length of 63 or more shares the top bit
    1u64 << length.min(63)
}

/// Implement [`LookedUp`] for integers of at most 64 bits, by their native value
macro_rules! looked_up_integers {
    ($($ty:ty),*) => {
        $(
            impl LookedUp for $ty {
                /// Measured for `u32` and `u64`: a line search costs about 0.25 ns a value and a lookup about
                /// 0.8 ns a row, so the line search is faster through 2 values and slower from 3
                const LISTED_MOST: usize = 2;

                /// The integer's value, sign extended, spread by a multiply
                fn hash_of(&self) -> u64 {
                    // a negative value's bits are as good as a positive one's
                    #[allow(clippy::cast_sign_loss, clippy::cast_lossless)]
                    spread(*self as u64)
                }

                /// The same value where it lies, read back to its native form
                fn hash_of_archived(archived: &Self::Archived) -> u64 {
                    // a negative value's bits are as good as a positive one's
                    #[allow(clippy::cast_sign_loss, clippy::cast_lossless)]
                    spread(<$ty>::from(*archived) as u64)
                }
            }
        )*
    };
}

looked_up_integers!(u8, u16, u32, u64, i8, i16, i32, i64);

/// Implement [`LookedUp`] for 128 bit integers, by their two halves folded
macro_rules! looked_up_wide_integers {
    ($($ty:ty),*) => {
        $(
            impl LookedUp for $ty {
                /// Not measured: a 128 bit compare costs about a 64 bit one's, so it takes `u64`'s cut-over
                const LISTED_MOST: usize = 2;

                /// The integer's two halves folded, spread by a multiply
                fn hash_of(&self) -> u64 {
                    // both halves are kept in the fold, so neither is lost
                    #[allow(clippy::cast_sign_loss, clippy::cast_possible_truncation)]
                    let bits = *self as u128;
                    #[allow(clippy::cast_possible_truncation)]
                    spread((bits as u64) ^ ((bits >> 64) as u64).rotate_left(32))
                }

                /// The same value where it lies, read back to its native form
                fn hash_of_archived(archived: &Self::Archived) -> u64 {
                    // the archived value is the same integer, little endian
                    <$ty>::from(*archived).hash_of()
                }
            }
        )*
    };
}

looked_up_wide_integers!(u128, i128);

/// Implement [`LookedUp`] for pointer sized integers, archived as rkyv's fixed width
macro_rules! looked_up_pointer_integers {
    ($($ty:ty),*) => {
        $(
            impl LookedUp for $ty {
                /// Not measured: a pointer sized compare is a `u64`'s or a `u32`'s, so it takes their cut-over
                const LISTED_MOST: usize = 2;

                /// The integer's value, sign extended, spread by a multiply
                fn hash_of(&self) -> u64 {
                    // a negative value's bits are as good as a positive one's, and a pointer is 64 bits at most
                    #[allow(clippy::cast_sign_loss, clippy::cast_possible_truncation)]
                    spread(*self as u64)
                }

                /// The same value where it lies, read back at the width rkyv archived it
                fn hash_of_archived(archived: &Self::Archived) -> u64 {
                    // the archived width is the pointer's at most, so the value is the same
                    #[allow(clippy::cast_sign_loss, clippy::cast_possible_truncation)]
                    spread(archived.to_native() as $ty as u64)
                }
            }
        )*
    };
}

looked_up_pointer_integers!(usize, isize);

/// A filter field's values held for lookup: an open addressed table of their positions
/// ([O207](../../../docs/src/appendix/optimizations.md#o207-a-filter-of-many-values-is-matched-by-a-search-of-every-value-for-every-row))
///
/// Each slot holds a value's position in the filter's own values, plus one, and zero when empty. A
/// table has at least twice the slots of its values, so a probe always meets an empty slot. A string's
/// lookup also knows its values' lengths, and passes over a row of a length none has before hashing it
/// ([O234](../../../docs/src/appendix/optimizations.md#o234-a-string-filters-lookup-costs-a-resident-row-about-four-times-what-it-costs-in-isolation)).
#[derive(Debug, Clone)]
pub struct Lookup {
    /// Each slot's value's position among the filter's values plus one, zero for an empty slot
    slots: Box<[u32]>,
    /// A bit for each length its values take, the top bit for every length of 63 bytes or more, and
    /// every bit for a type not passed over by its length (O234)
    lengths: u64,
    /// How far a hash is shifted right to leave a slot's index: 64 less the slots' bits
    shift: u32,
    /// How many values it was built from, which it is only ever used with
    len: usize,
}

impl Lookup {
    /// A field's values held for lookup, if they are more than its type searches in a line
    ///
    /// # Arguments
    ///
    /// * `values` - The values the filter names for the field
    #[must_use]
    pub fn of<T: LookedUp>(values: &[T]) -> Option<Self> {
        // a few values are faster searched in a line than hashed and probed
        if values.len() <= T::LISTED_MOST {
            return None;
        }
        Self::new(values)
    }

    /// A field's values held for lookup, however few they are
    ///
    /// None only if they are too many for a slot to name, which no frame carries.
    ///
    /// # Arguments
    ///
    /// * `values` - The values the filter names for the field
    #[must_use]
    pub fn new<T: LookedUp>(values: &[T]) -> Option<Self> {
        // a slot names a position plus one in 32 bits
        if values.len() >= u32::MAX as usize {
            return None;
        }
        // at least twice the slots of the values, so a probe always ends at an empty one
        let size = (values.len().max(1) * 2).next_power_of_two();
        let bits = size.trailing_zeros();
        let shift = 64 - bits;
        let mask = size - 1;
        let mut slots = vec![0u32; size].into_boxed_slice();
        // the lengths its values take, for a type passed over by its length, and every length otherwise
        let lengths = if T::BY_LENGTH {
            values
                .iter()
                .fold(0, |lengths, value| lengths | length_bit(value.length()))
        } else {
            u64::MAX
        };
        for (position, value) in values.iter().enumerate() {
            // the value's first slot, then the next free one after it
            let mut slot = Self::first_slot(value.hash_of(), shift);
            while slots[slot] != 0 {
                slot = (slot + 1) & mask;
            }
            // truncation cannot happen: the values are fewer than u32::MAX
            #[allow(clippy::cast_possible_truncation)]
            {
                slots[slot] = position as u32 + 1;
            }
        }
        Some(Lookup {
            slots,
            lengths,
            shift,
            len: values.len(),
        })
    }

    /// The slot a hash is first looked for in
    ///
    /// # Arguments
    ///
    /// * `hash` - The value's hash
    /// * `shift` - How far its high bits are shifted down to a slot's index
    #[inline]
    fn first_slot(hash: u64, shift: u32) -> usize {
        // the high bits, which a multiply spreads best; truncation cannot happen, since a slot's index
        // is under the slots' count
        #[allow(clippy::cast_possible_truncation)]
        let slot = (hash >> shift) as usize;
        slot
    }

    /// Whether a row's value is one of the values this lookup was built from
    ///
    /// # Arguments
    ///
    /// * `values` - The values it was built from
    /// * `row` - The row's value
    #[inline]
    #[must_use]
    pub fn holds<T: LookedUp>(&self, values: &[T], row: &T) -> bool {
        // a lookup is only ever used with the values it was built from
        debug_assert_eq!(
            self.len,
            values.len(),
            "a lookup used with other values than its own"
        );
        // a row of a length no value has is none of them, its bytes never read (O234)
        if T::BY_LENGTH && self.lengths & length_bit(row.length()) == 0 {
            return false;
        }
        self.probe(row.hash_of(), |position| {
            values.get(position).is_some_and(|value| value == row)
        })
    }

    /// Whether a row's value where it lies archived is one of the values this lookup was built from
    ///
    /// # Arguments
    ///
    /// * `values` - The values it was built from
    /// * `row` - The row's value, archived
    #[inline]
    #[must_use]
    pub fn holds_archived<T>(&self, values: &[T], row: &T::Archived) -> bool
    where
        T: LookedUp,
        T::Archived: PartialEq<T>,
    {
        // a lookup is only ever used with the values it was built from
        debug_assert_eq!(
            self.len,
            values.len(),
            "a lookup used with other values than its own"
        );
        // a row of a length no value has is none of them, its bytes never read (O234)
        if T::BY_LENGTH && self.lengths & length_bit(T::length_of_archived(row)) == 0 {
            return false;
        }
        self.probe(T::hash_of_archived(row), |position| {
            values.get(position).is_some_and(|value| row == value)
        })
    }

    /// Probe from a hash's first slot until a value matches or a slot is empty
    ///
    /// # Arguments
    ///
    /// * `hash` - The row's value's hash
    /// * `matches` - Whether the value at a position is the row's
    #[inline]
    fn probe(&self, hash: u64, mut matches: impl FnMut(usize) -> bool) -> bool {
        let mask = self.slots.len() - 1;
        let mut slot = Self::first_slot(hash, self.shift);
        loop {
            // an empty slot ends the probe: the value would have been placed here or before
            let held = self.slots[slot];
            if held == 0 {
                return false;
            }
            // a held slot is a value of the filter, confirmed by the line search's own `==`
            if matches(held as usize - 1) {
                return true;
            }
            slot = (slot + 1) & mask;
        }
    }
}

#[cfg(test)]
mod tests {
    use super::{LookedUp, Lookup};
    use rkyv::api::high::{HighSerializer, HighValidator};
    use rkyv::bytecheck::CheckBytes;
    use rkyv::rancor::Error;
    use rkyv::ser::allocator::ArenaHandle;
    use rkyv::util::AlignedVec;
    use rkyv::vec::ArchivedVec;
    use std::time::Instant;

    /// What a line search of the values holds for a row, the derive's search before O207
    ///
    /// # Arguments
    ///
    /// * `values` - The filter's values
    /// * `row` - The row's value
    fn listed<T: PartialEq>(values: &[T], row: &T) -> bool {
        values.iter().any(|value| value == row)
    }

    /// Check a lookup of some values against a line search for every row, resident and archived
    ///
    /// # Arguments
    ///
    /// * `values` - The filter's values
    /// * `rows` - The rows' values, some named and some not
    fn agrees<T>(values: &[T], rows: &[T])
    where
        T: LookedUp + Clone + std::fmt::Debug,
        Vec<T>: for<'a> rkyv::Serialize<HighSerializer<AlignedVec, ArenaHandle<'a>, Error>>,
        T::Archived: PartialEq<T>,
        ArchivedVec<T::Archived>: rkyv::Portable + for<'a> CheckBytes<HighValidator<'a, Error>>,
    {
        let lookup = Lookup::new(values).expect("a lookup of a few values");
        // the rows where they lie, as a scan reads them
        let bytes = rkyv::to_bytes::<Error>(&rows.to_vec()).expect("rows archived");
        let archived =
            rkyv::access::<ArchivedVec<T::Archived>, Error>(&bytes).expect("rows read back");
        for (row, held) in rows.iter().zip(archived.iter()) {
            assert_eq!(
                lookup.holds(values, row),
                listed(values, row),
                "{row:?} resident in {values:?}"
            );
            assert_eq!(
                lookup.holds_archived(values, held),
                listed(values, row),
                "{row:?} archived in {values:?}"
            );
        }
    }

    /// A lookup holds exactly what a line search of its values holds: strings and integers, resident and
    /// archived, with duplicate values, a single value, and a table forced to collide
    /// ([O207](../../../docs/src/appendix/optimizations.md#o207-a-filter-of-many-values-is-matched-by-a-search-of-every-value-for-every-row))
    #[test]
    fn a_lookup_holds_what_a_line_search_holds() {
        // titles: 3,000 named, some held by rows and some not, and rows the filter never names
        let titles: Vec<String> = (0..3_000u64)
            .map(|id| format!("item {}", id * 67))
            .collect();
        let rows: Vec<String> = (0..20_000u64)
            .map(|id| format!("item {id}"))
            .chain(["".to_string(), "item".to_string(), "ITEM 0".to_string()])
            .collect();
        agrees(&titles, &rows);
        // duplicates, a single value and an empty string among the values
        let duplicated: Vec<String> = ["a", "b", "a", "", "a", "c", "b"]
            .iter()
            .map(ToString::to_string)
            .collect();
        let few: Vec<String> = ["a", "b", "c", "d", "", "ab"]
            .iter()
            .map(ToString::to_string)
            .collect();
        agrees(&duplicated, &few);
        agrees(&["only".to_string()], &few);
        // integers of every width the derive looks up, negative ones among them
        let kinds: Vec<u32> = (0..15_000u32).map(|kind| kind * 3).collect();
        let held: Vec<u32> = (0..50_000u32).chain([u32::MAX, u32::MAX - 1]).collect();
        agrees(&kinds, &held);
        let signed: Vec<i64> = (-500..500i64).map(|value| value * 7).collect();
        let read: Vec<i64> = (-5_000..5_000i64).chain([i64::MIN, i64::MAX]).collect();
        agrees(&signed, &read);
        let small: Vec<u8> = (0..=255u8).step_by(3).collect();
        agrees(&small, &(0..=255u8).collect::<Vec<_>>());
        let wide: Vec<u128> = (0..1_000u128).map(|value| value << 70 | value).collect();
        agrees(
            &wide,
            &(0..2_000u128)
                .map(|value| value << 70 | value)
                .collect::<Vec<_>>(),
        );
        // values and rows past the mask's 63 bits, which share its top bit, and rows of lengths no value
        // has (O234)
        let long_values: Vec<String> = [62usize, 63, 64, 100, 200]
            .iter()
            .map(|len| "v".repeat(*len))
            .chain(["short".to_string(), "item 1".to_string()])
            .collect();
        let long_rows: Vec<String> = [0usize, 1, 5, 6, 61, 62, 63, 64, 65, 100, 101, 200, 300]
            .iter()
            .flat_map(|len| ["v".repeat(*len), "w".repeat(*len)])
            .chain(["short", "shorT", "item 1", "item 12"].map(ToString::to_string))
            .collect();
        agrees(&long_values, &long_rows);
        // titles of eleven bytes against rows of six to nine bytes and some of eleven
        let elevens: Vec<String> = (0..20u64)
            .map(|id| format!("item {}", 300_000 + id))
            .collect();
        let others: Vec<String> = (0..2_000u64)
            .chain(300_000..300_040u64)
            .map(|id| format!("item {id}"))
            .collect();
        agrees(&elevens, &others);
        // every value placed in one slot's run: equal values hash alike, so duplicates collide
        let collide = vec![7u64; 64];
        agrees(&collide, &(0..20u64).collect::<Vec<_>>());
        // an empty list holds nothing, and builds no lookup past any cut-over
        assert!(
            Lookup::of::<String>(&[]).is_none(),
            "an empty list is searched"
        );
        let empty = Lookup::new::<String>(&[]).expect("a lookup of nothing");
        assert!(
            !empty.holds::<String>(&[], &"a".to_string()),
            "nothing holds a row"
        );
    }

    /// A string's lookup holds a bit for each length its values take, every length of 63 bytes or more
    /// sharing the top bit, and an integer's every bit, since it is never passed over by its length
    /// ([O234](../../../docs/src/appendix/optimizations.md#o234-a-string-filters-lookup-costs-a-resident-row-about-four-times-what-it-costs-in-isolation))
    #[test]
    fn a_lookup_knows_its_values_lengths() {
        // titles of six and eleven bytes set those two bits alone
        let titles: Vec<String> = ["item 7", "item 200000", "item 200001"]
            .iter()
            .map(ToString::to_string)
            .collect();
        let lookup = Lookup::new(&titles).expect("a lookup of titles");
        assert_eq!(lookup.lengths, 1 << 6 | 1 << 11, "the titles' lengths");
        // an empty value sets the first bit, and every long one the top bit
        let long = vec![
            String::new(),
            "v".repeat(63),
            "v".repeat(64),
            "v".repeat(1_000),
        ];
        let lookup = Lookup::new(&long).expect("a lookup of long values");
        assert_eq!(
            lookup.lengths,
            1 | 1 << 63,
            "an empty value's and the long values' bits"
        );
        // nothing sets nothing, so no row passes
        let empty = Lookup::new::<String>(&[]).expect("a lookup of nothing");
        assert_eq!(empty.lengths, 0, "no lengths");
        // an integer is never passed over by its length
        let kinds = Lookup::new(&[1u32, 2, 3]).expect("a lookup of kinds");
        assert_eq!(kinds.lengths, u64::MAX, "every bit for an integer");
    }

    /// A lookup is built only past its type's cut-over
    #[test]
    fn a_lookup_is_built_only_past_its_cut_over() {
        // at the cut-over a line search stays, and one past it a lookup is built
        let at: Vec<String> = (0..String::LISTED_MOST).map(|id| id.to_string()).collect();
        let past: Vec<String> = (0..=String::LISTED_MOST).map(|id| id.to_string()).collect();
        assert!(
            Lookup::of(&at).is_none(),
            "{} titles are searched",
            at.len()
        );
        assert!(
            Lookup::of(&past).is_some(),
            "{} titles are looked up",
            past.len()
        );
        let at: Vec<u32> = (0..u32::LISTED_MOST as u32).collect();
        let past: Vec<u32> = (0..=u32::LISTED_MOST as u32).collect();
        assert!(Lookup::of(&at).is_none(), "{} kinds are searched", at.len());
        assert!(
            Lookup::of(&past).is_some(),
            "{} kinds are looked up",
            past.len()
        );
    }

    /// The median of some timings
    ///
    /// # Arguments
    ///
    /// * `times` - The timings
    fn median(mut times: Vec<f64>) -> f64 {
        times.sort_by(f64::total_cmp);
        times[times.len() / 2]
    }

    /// Time a line search and a lookup of some values over every row, and the lookup's build, as ns a
    /// row and a value, each the median of five runs
    ///
    /// # Arguments
    ///
    /// * `values` - The filter's values
    /// * `rows` - The rows' values, archived
    fn costs<T>(values: &[T], rows: &ArchivedVec<T::Archived>) -> (f64, f64, f64)
    where
        T: LookedUp,
        T::Archived: PartialEq<T>,
    {
        let count = rows.len() as f64;
        let mut line = Vec::new();
        let mut looked = Vec::new();
        let mut built = Vec::new();
        for _ in 0..5 {
            // the derive's line search, over every row where it lies
            let started = Instant::now();
            let kept = rows
                .iter()
                .filter(|row| values.iter().any(|value| *row == value))
                .count();
            line.push(started.elapsed().as_nanos() as f64 / count);
            std::hint::black_box(kept);
            // the lookup's build, timed over enough builds to read
            let builds = (100_000 / values.len()).max(1);
            let started = Instant::now();
            for _ in 0..builds {
                std::hint::black_box(Lookup::new(std::hint::black_box(values)));
            }
            built.push(started.elapsed().as_nanos() as f64 / (builds * values.len()) as f64);
            // and the lookup, over every row where it lies
            let lookup = Lookup::new(values).expect("a lookup");
            let started = Instant::now();
            let kept = rows
                .iter()
                .filter(|row| lookup.holds_archived(values, row))
                .count();
            looked.push(started.elapsed().as_nanos() as f64 / count);
            std::hint::black_box(kept);
        }
        (median(line), median(looked), median(built))
    }

    /// What a filter's line search and its lookup cost a row, by how many values it names, for titles
    /// and for integers, and what a lookup costs to build a value
    /// ([O207](../../../docs/src/appendix/optimizations.md#o207-a-filter-of-many-values-is-matched-by-a-search-of-every-value-for-every-row)):
    /// the figures each type's `LISTED_MOST` is set from. A measurement, not a check: run it in release
    /// on a quiet cpu.
    ///
    /// `taskset -c 8 cargo test --release -p shoal-proto --lib -- --ignored --nocapture what_a_lookup_costs`
    #[test]
    #[ignore = "a measurement of what a filter's lookup costs, printed rather than judged"]
    fn what_a_lookup_costs() {
        // the harness's titles, eleven bytes like most of O176's, none of which the filter holds, so
        // a line search reads every value
        let rows: Vec<String> = (100_000..200_000u64)
            .map(|id| format!("item {id}"))
            .collect();
        let rows = rkyv::to_bytes::<Error>(&rows).expect("rows archived");
        let rows =
            rkyv::access::<ArchivedVec<rkyv::string::ArchivedString>, Error>(&rows).expect("rows");
        let integers: Vec<u32> = (0..100_000u32).collect();
        let integers = rkyv::to_bytes::<Error>(&integers).expect("integers archived");
        let integers =
            rkyv::access::<ArchivedVec<rkyv::rend::u32_le>, Error>(&integers).expect("integers");
        let wide: Vec<u64> = (0..100_000u64).collect();
        let wide = rkyv::to_bytes::<Error>(&wide).expect("wide integers archived");
        let wide =
            rkyv::access::<ArchivedVec<rkyv::rend::u64_le>, Error>(&wide).expect("wide integers");
        println!("| values | type | line, ns a row | lookup, ns a row | build, ns a value |");
        println!("| --- | --- | --- | --- | --- |");
        for named in [
            1usize, 2, 3, 4, 6, 8, 12, 16, 24, 32, 48, 64, 128, 256, 3_000, 15_000,
        ] {
            let titles: Vec<String> = (0..named as u64)
                .map(|id| format!("item {}", 300_000 + id))
                .collect();
            let (line, looked, built) = costs(&titles, rows);
            println!("| {named} | title | {line:.2} | {looked:.2} | {built:.2} |");
            let kinds: Vec<u32> = (0..named as u32).map(|kind| 1_000_000 + kind).collect();
            let (line, looked, built) = costs(&kinds, integers);
            println!("| {named} | u32 | {line:.2} | {looked:.2} | {built:.2} |");
            let keys: Vec<u64> = (0..named as u64).map(|key| 1_000_000 + key).collect();
            let (line, looked, built) = costs(&keys, wide);
            println!("| {named} | u64 | {line:.2} | {looked:.2} | {built:.2} |");
        }
    }

    /// A row as a resident partition holds it: its title an allocation of its own apart from the rest of
    /// the row
    /// ([O234](../../../docs/src/appendix/optimizations.md#o234-a-string-filters-lookup-costs-a-resident-row-about-four-times-what-it-costs-in-isolation))
    struct ResidentRow {
        /// The row's key
        id: u64,
        /// Its kind, one of a hundred
        kind: u32,
        /// Its title, an allocation of its own, which a lookup reads to hash it
        title: String,
        /// Its body, so a row has a size
        body: String,
    }

    /// Time a line search and a lookup of some titles over resident rows, in the order a scan reads them,
    /// as ns a row, each the median of five runs
    ///
    /// # Arguments
    ///
    /// * `values` - The filter's titles
    /// * `rows` - The rows, in the order a scan reads them
    fn resident_costs(values: &[String], rows: &[&ResidentRow]) -> (f64, f64) {
        let count = rows.len() as f64;
        let mut line = Vec::new();
        let mut looked = Vec::new();
        // the lookup built once, as a scan's page builds it
        let lookup = Lookup::new(values).expect("a lookup");
        for _ in 0..5 {
            // the derive's line search, over every row's own title
            let started = Instant::now();
            let kept = rows
                .iter()
                .filter(|row| values.iter().any(|value| &row.title == value))
                .count();
            line.push(started.elapsed().as_nanos() as f64 / count);
            std::hint::black_box(kept);
            // and the lookup, over every row's own title
            let started = Instant::now();
            let kept = rows
                .iter()
                .filter(|row| lookup.holds(values, &row.title))
                .count();
            looked.push(started.elapsed().as_nanos() as f64 / count);
            std::hint::black_box(kept);
        }
        (median(line), median(looked))
    }

    /// What a filter's line search and its lookup cost a resident row, by how many titles it names, of
    /// the rows' length and of a length they lack
    /// ([O234](../../../docs/src/appendix/optimizations.md#o234-a-string-filters-lookup-costs-a-resident-row-about-four-times-what-it-costs-in-isolation)):
    /// the rows as a resident scan holds them, each boxed with its title an allocation apart from it, read
    /// in a scattered order, so a lookup's hash reads bytes a line search passes over by their length. The
    /// figures `String`'s `LISTED_MOST` is set from since O234. A measurement, not a check: run it in
    /// release on a quiet cpu.
    ///
    /// `taskset -c 8 cargo test --release -p shoal-proto --lib -- --ignored --nocapture what_a_resident_lookup_costs`
    #[test]
    #[ignore = "a measurement of what a filter's lookup costs a resident row, printed rather than judged"]
    fn what_a_resident_lookup_costs() {
        // the rows, and a prime stride their count is no multiple of, which reads every row once in a
        // scattered order
        const ROWS: usize = 200_000;
        const STRIDE: usize = 7_919;
        assert_ne!(ROWS % STRIDE, 0, "the stride reads every row once");
        // every title allocated first, in id order, so each lies apart from its row, as mimalloc's size
        // classes keep a node's: `item 100000` to `item 299999`, eleven bytes each
        let titles: Vec<String> = (0..ROWS as u64)
            .map(|at| format!("item {}", 100_000 + at))
            .collect();
        // then every row in id order, boxed with its body, its title moved in and its bytes left where
        // they lie
        let rows: Vec<Box<ResidentRow>> = titles
            .into_iter()
            .zip(100_000u64..)
            .map(|(title, id)| {
                // truncation cannot happen: the remainder is under a hundred
                #[allow(clippy::cast_possible_truncation)]
                let kind = (id % 100) as u32;
                Box::new(ResidentRow {
                    id,
                    kind,
                    title,
                    body: "i".repeat(64),
                })
            })
            .collect();
        // read in a scattered order, as a scan reads a table's partitions by their hash
        let scattered: Vec<&ResidentRow> = (0..ROWS).map(|at| &*rows[at * STRIDE % ROWS]).collect();
        // every row's own fields read once, so none of them is built for nothing
        let held: u64 = scattered
            .iter()
            .map(|row| row.id + u64::from(row.kind) + row.body.len() as u64)
            .sum();
        std::hint::black_box(held);
        println!("| values | titles | line, ns a row | lookup, ns a row |");
        println!("| --- | --- | --- | --- |");
        for named in [1usize, 2, 3, 4, 5, 6, 8, 10, 12, 16, 20, 24, 32, 256, 3_000] {
            // titles of the rows' eleven bytes, none of which a row holds, so a line search compares every
            // one's bytes
            let of_rows: Vec<String> = (0..named as u64)
                .map(|id| format!("item {}", 300_000 + id))
                .collect();
            let (line, looked) = resident_costs(&of_rows, &scattered);
            println!("| {named} | of the rows' length | {line:.2} | {looked:.2} |");
            // titles of twelve bytes, a length no row has, so a line search compares only their lengths
            let lacked: Vec<String> = (0..named as u64)
                .map(|id| format!("item {}", 3_000_000 + id))
                .collect();
            let (line, looked) = resident_costs(&lacked, &scattered);
            println!("| {named} | of a length the rows lack | {line:.2} | {looked:.2} |");
        }
    }
}
