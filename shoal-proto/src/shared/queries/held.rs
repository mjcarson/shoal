//! Whether two values of a field are the same, a `NaN` in either being the same as any other
//! ([F185](../../../../docs/src/features/conditions-on-a-nan.md))
//!
//! A write held to what its writer read is judged by [`WriteCondition::HoldsSame`](super::WriteCondition::HoldsSame) where
//! that holds a `NaN`, which no `==` says is equal to itself. [`HeldField`] judges the floats and what a schema's
//! fields hold them in, and any other type is judged by its own `==`.
//!
//! **What this says of two values is in every cluster's log**: each replica judges at apply, and again at replay. To
//! judge a type otherwise takes a kind of condition of its own, behind a wire version of its own.

use std::collections::{BTreeMap, HashMap, VecDeque};
use std::hash::{BuildHasher, Hash};
use std::marker::PhantomData;

use uuid::Uuid;

/// A field's type that tells a value that is the same from one that is equal
///
/// The two part over a `NaN` alone, which equals nothing and is the same as every other `NaN`, whatever its sign and bits. A
/// schema's own type that holds a float may implement this, so that a write can be held to one of its values that has a
/// `NaN` in it. Every member of a cluster has to judge by the same implementation.
pub trait HeldField: PartialEq {
    /// Whether this value is the same as another
    ///
    /// Two values that are equal are always the same.
    ///
    /// # Arguments
    ///
    /// * `other` - The value to compare with
    fn is_same(&self, other: &Self) -> bool;
}

/// Implement [`HeldField`] for a float
macro_rules! held_floats {
    ($($ty:ty),*) => {
        $(
            impl HeldField for $ty {
                /// Two floats are the same if they are equal or neither is a number
                ///
                /// # Arguments
                ///
                /// * `other` - The float to compare with
                fn is_same(&self, other: &Self) -> bool {
                    self == other || (self.is_nan() && other.is_nan())
                }
            }
        )*
    };
}

held_floats!(f32, f64);

/// Implement [`HeldField`] for a type that holds no float, so that it can be beside one in a tuple
macro_rules! held_equals {
    ($($ty:ty),*) => {
        $(
            impl HeldField for $ty {
                /// Two of these are the same if they are equal
                ///
                /// # Arguments
                ///
                /// * `other` - The value to compare with
                fn is_same(&self, other: &Self) -> bool {
                    self == other
                }
            }
        )*
    };
}

held_equals!((), bool, char, u8, u16, u32, u64, u128, usize, i8, i16, i32, i64, i128, isize, String, Uuid);

#[cfg(feature = "chrono")]
held_equals!(
    crate::shared::time::UtcDateTime,
    crate::shared::time::NaiveDateTime,
    crate::shared::time::NaiveDate,
    crate::shared::time::NaiveTime
);

impl<T: HeldField> HeldField for Option<T> {
    /// Two options are the same if both are empty or both hold the same
    ///
    /// # Arguments
    ///
    /// * `other` - The option to compare with
    fn is_same(&self, other: &Self) -> bool {
        match (self, other) {
            (Some(left), Some(right)) => left.is_same(right),
            (None, None) => true,
            _ => false,
        }
    }
}

impl<T: HeldField> HeldField for Box<T> {
    /// Two boxes are the same if what is in them is
    ///
    /// # Arguments
    ///
    /// * `other` - The box to compare with
    fn is_same(&self, other: &Self) -> bool {
        (**self).is_same(&**other)
    }
}

/// Whether two runs of values are the same, each in its place
///
/// # Arguments
///
/// * `left` - The first run
/// * `right` - The second
fn is_same_run<'a, T, I>(left: I, right: I) -> bool
where
    T: HeldField + 'a,
    I: ExactSizeIterator<Item = &'a T>,
{
    left.len() == right.len() && left.zip(right).all(|(left, right)| left.is_same(right))
}

impl<T: HeldField> HeldField for Vec<T> {
    /// Two lists are the same if they are as long and each item is
    ///
    /// # Arguments
    ///
    /// * `other` - The list to compare with
    fn is_same(&self, other: &Self) -> bool {
        is_same_run(self.iter(), other.iter())
    }
}

impl<T: HeldField> HeldField for VecDeque<T> {
    /// Two queues are the same if they are as long and each item is
    ///
    /// # Arguments
    ///
    /// * `other` - The queue to compare with
    fn is_same(&self, other: &Self) -> bool {
        is_same_run(self.iter(), other.iter())
    }
}

impl<T: HeldField, const N: usize> HeldField for [T; N] {
    /// Two arrays are the same if each item is
    ///
    /// # Arguments
    ///
    /// * `other` - The array to compare with
    fn is_same(&self, other: &Self) -> bool {
        is_same_run(self.iter(), other.iter())
    }
}

impl<K: Ord, V: HeldField> HeldField for BTreeMap<K, V> {
    /// Two maps are the same if they have the same keys and each one's value is
    ///
    /// # Arguments
    ///
    /// * `other` - The map to compare with
    fn is_same(&self, other: &Self) -> bool {
        self.len() == other.len()
            && self.iter().all(|(key, value)| other.get(key).is_some_and(|found| value.is_same(found)))
    }
}

impl<K: Eq + Hash, V: HeldField, S: BuildHasher> HeldField for HashMap<K, V, S> {
    /// Two maps are the same if they have the same keys and each one's value is, in whatever order they hold them
    ///
    /// # Arguments
    ///
    /// * `other` - The map to compare with
    fn is_same(&self, other: &Self) -> bool {
        self.len() == other.len()
            && self.iter().all(|(key, value)| other.get(key).is_some_and(|found| value.is_same(found)))
    }
}

/// Implement [`HeldField`] for a tuple
macro_rules! held_tuples {
    ($(($($ty:ident $at:tt),*);)*) => {
        $(
            impl<$($ty: HeldField),*> HeldField for ($($ty,)*) {
                /// Two tuples are the same if each of their values is
                ///
                /// # Arguments
                ///
                /// * `other` - The tuple to compare with
                fn is_same(&self, other: &Self) -> bool {
                    $(self.$at.is_same(&other.$at))&&*
                }
            }
        )*
    };
}

held_tuples!(
    (A 0);
    (A 0, B 1);
    (A 0, B 1, C 2);
    (A 0, B 1, C 2, D 3);
);

/// Asks, of a field's own type, whether two of its values are the same
///
/// The derive sees only how a type is spelled, so the compiler finds who answers, as it does for a
/// [`Probe`](crate::shared::groups::Probe): a method is looked up first on the probe itself, where [`SameInside`] answers for
/// a [`HeldField`], and only then on a reference to it, where [`SameByEquality`] answers for every other type.
pub struct HeldProbe<T>(PhantomData<T>);

impl<T> HeldProbe<T> {
    /// A probe of a field's type
    #[must_use]
    #[allow(clippy::new_without_default)]
    pub const fn new() -> Self {
        HeldProbe(PhantomData)
    }
}

/// What a probe answers of a type that is a [`HeldField`]
pub trait SameInside<T> {
    /// Whether a row's value is the same as the one it is held to
    ///
    /// # Arguments
    ///
    /// * `held` - The value it is held to
    /// * `found` - The row's value
    fn is_same(&self, held: &T, found: &T) -> bool;

    /// Whether a value is the same as itself and not equal to itself, as one that holds a `NaN` is
    ///
    /// # Arguments
    ///
    /// * `held` - The value
    fn is_nan(&self, held: &T) -> bool;
}

impl<T: HeldField> SameInside<T> for HeldProbe<T> {
    /// By the type's own judgement
    ///
    /// # Arguments
    ///
    /// * `held` - The value it is held to
    /// * `found` - The row's value
    fn is_same(&self, held: &T, found: &T) -> bool {
        held.is_same(found)
    }

    /// By comparing it with itself both ways
    ///
    /// # Arguments
    ///
    /// * `held` - The value
    // a value that is not equal to itself is what is looked for
    #[allow(clippy::eq_op)]
    fn is_nan(&self, held: &T) -> bool {
        held != held && held.is_same(held)
    }
}

/// What a probe answers of any other type
pub trait SameByEquality<T> {
    /// Whether a row's value equals the one it is held to
    ///
    /// # Arguments
    ///
    /// * `held` - The value it is held to
    /// * `found` - The row's value
    fn is_same(&self, held: &T, found: &T) -> bool;

    /// Whether a value is the same as itself and not equal to itself: never, since these are one here
    ///
    /// # Arguments
    ///
    /// * `held` - The value
    fn is_nan(&self, held: &T) -> bool;
}

impl<T: PartialEq> SameByEquality<T> for &HeldProbe<T> {
    /// By the type's own equality
    ///
    /// # Arguments
    ///
    /// * `held` - The value it is held to
    /// * `found` - The row's value
    fn is_same(&self, held: &T, found: &T) -> bool {
        held == found
    }

    /// Never
    ///
    /// # Arguments
    ///
    /// * `_held` - The value
    fn is_nan(&self, _held: &T) -> bool {
        false
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A type of a schema's own that says nothing of what is the same
    #[derive(Debug, Clone, PartialEq)]
    struct Own(f64);

    /// Any two `NaN`s are the same, and no `NaN` is the same as a number
    #[test]
    fn a_nan_is_the_same_as_any_other() {
        // one with a sign and a payload
        let odd = f64::from_bits(f64::NAN.to_bits() | (1 << 63) | 7);
        assert!(odd.is_nan() && f64::NAN.is_same(&odd) && odd.is_same(&f64::NAN));
        assert!(f32::NAN.is_same(&-f32::NAN));
        for number in [0.0, 1.5, f64::INFINITY, f64::NEG_INFINITY] {
            assert!(!f64::NAN.is_same(&number) && !number.is_same(&f64::NAN) && number.is_same(&number));
        }
        // the zeroes are equal, as they always were
        assert!(0.0f64.is_same(&-0.0) && !f64::INFINITY.is_same(&f64::NEG_INFINITY));
    }

    /// A `NaN` is found in whatever holds it, beside values that have to be equal
    #[test]
    fn a_nan_is_the_same_inside_what_holds_it() {
        let nan = f64::NAN;
        assert!(Some(nan).is_same(&Some(nan)) && !Some(nan).is_same(&None) && !Some(nan).is_same(&Some(1.0)));
        assert!(None::<f64>.is_same(&None) && Box::new(nan).is_same(&Box::new(nan)));
        assert!(vec![Some(nan), None].is_same(&vec![Some(nan), None]));
        assert!(!vec![nan, 1.0].is_same(&vec![nan]) && !vec![nan, 1.0].is_same(&vec![1.0, nan]));
        assert!(VecDeque::from([nan]).is_same(&VecDeque::from([nan])) && [nan, 2.0].is_same(&[nan, 2.0]));
        // a map by its keys, whatever order it holds them in
        let map = |entries: &[(&str, f64)]| entries.iter().map(|(key, value)| ((*key).to_owned(), *value)).collect::<HashMap<_, _>>();
        assert!(map(&[("a", nan), ("b", 1.0)]).is_same(&map(&[("b", 1.0), ("a", nan)])));
        assert!(!map(&[("a", nan)]).is_same(&map(&[("b", nan)])) && !map(&[("a", nan)]).is_same(&map(&[("a", 1.0)])));
        let tree = |value| BTreeMap::from([(1u8, value)]);
        assert!(tree(nan).is_same(&tree(nan)) && !tree(nan).is_same(&tree(1.0)));
        assert!(("a".to_owned(), nan, 1u8).is_same(&("a".to_owned(), nan, 1)));
        assert!(!("a".to_owned(), nan).is_same(&("b".to_owned(), nan)));
    }

    /// The compiler asks a type that judges itself, and any other by its equality, which never holds a `NaN`
    #[test]
    fn a_probe_asks_the_type_or_its_equality() {
        let nan = f64::NAN;
        // what judges itself, a `NaN` told from what only holds none
        assert!((&HeldProbe::<f64>::new()).is_same(&nan, &nan) && (&HeldProbe::<f64>::new()).is_nan(&nan));
        assert!(!(&HeldProbe::<f64>::new()).is_nan(&1.0) && !(&HeldProbe::<String>::new()).is_nan(&"NaN".to_owned()));
        let list = Some(vec![1.0, nan]);
        assert!((&HeldProbe::<Option<Vec<f64>>>::new()).is_same(&list, &list));
        assert!((&HeldProbe::<Option<Vec<f64>>>::new()).is_nan(&list));
        // a schema's own type, alone and in a list
        assert!((&HeldProbe::<Own>::new()).is_same(&Own(1.0), &Own(1.0)));
        assert!(!(&HeldProbe::<Own>::new()).is_same(&Own(nan), &Own(nan)) && !(&HeldProbe::<Own>::new()).is_nan(&Own(nan)));
        let owned = vec![Own(nan)];
        assert!(!(&HeldProbe::<Vec<Own>>::new()).is_same(&owned, &owned) && !(&HeldProbe::<Vec<Own>>::new()).is_nan(&owned));
    }
}
