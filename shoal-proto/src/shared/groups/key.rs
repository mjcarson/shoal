//! What a row is grouped by, and what a distinct count counts: a field's value as a key

use std::borrow::Borrow;
use std::hash::{Hash, Hasher};
use std::marker::PhantomData;

use rkyv::{Archive, Deserialize, Serialize};
use uuid::Uuid;

/// The seed a key is hashed under for a sketch, which every node and client folds registers by
///
/// Changing it, or what a key's bytes are, makes two builds' sketches of one field disagree about which
/// register a value is in, so a fold of both would count a value twice.
const SKETCH_SEED: i64 = 0x5e7c_4d1b_90a3_2f68;

/// Which of shoal's times a key is of
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Archive, Serialize, Deserialize)]
#[repr(u8)]
pub enum TimeKind {
    /// A date and time in UTC
    Utc,
    /// A date and time with no zone
    DateTime,
    /// A date
    Date,
    /// A time of day
    Time,
}

/// What kind of key a field's values are
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum GroupKind {
    /// A boolean
    Bool,
    /// An integer between these two, both held
    Int(i128, i128),
    /// A float
    Float,
    /// A string
    Text,
    /// A UUID
    Uuid,
    /// One of shoal's times
    Time(TimeKind),
}

/// A field's value as a key, owned: what a group is named by and what a distinct count holds
///
/// Two keys are equal exactly when they are one group: a float's zeros are one key, and so is every NaN.
///
/// A new kind of key goes last: an answer of the kinds before it then keeps its bytes.
#[derive(Debug, Clone, Archive, Serialize, Deserialize)]
#[rkyv(
    serialize_bounds(__S: rkyv::ser::Writer + rkyv::ser::Allocator, __S::Error: rkyv::rancor::Source),
    deserialize_bounds(__D::Error: rkyv::rancor::Source),
    bytecheck(bounds(__C: rkyv::validation::ArchiveContext, __C::Error: rkyv::rancor::Source)),
)]
pub enum GroupKey {
    /// No value: an optional field's empty rows
    Null,
    /// A boolean
    Bool(bool),
    /// An integer
    Int(i128),
    /// A float's bits, one zero and one NaN
    Float(u64),
    /// A string
    Text(String),
    /// A UUID's bytes
    Uuid([u8; 16]),
    /// A time's kind, its whole seconds or days, and the nanoseconds past them
    Time(TimeKind, i64, u32),
    /// The value of each field a scan is grouped by, in the order it named them, for one grouped by several
    /// ([F178](../../../../docs/src/features/group-by-several-fields.md)); none of them is one of these itself
    Several(#[rkyv(omit_bounds)] Vec<GroupKey>),
}

/// The values a key of several fields is of, borrowed: from an owned key, or each from the row it lies in
#[derive(Debug, Clone, Copy)]
pub struct SeveralRef<'a>(Parts<'a>);

/// Where the values of a [`SeveralRef`] lie
#[derive(Debug, Clone, Copy)]
enum Parts<'a> {
    /// In an owned key
    Held(&'a [GroupKey]),
    /// Each in its row
    Row(&'a [GroupKeyRef<'a>]),
}

impl<'a> SeveralRef<'a> {
    /// How many fields the key is of
    fn len(self) -> usize {
        match self.0 {
            Parts::Held(parts) => parts.len(),
            Parts::Row(parts) => parts.len(),
        }
    }

    /// Each field's value, in order, wherever it lies
    pub fn iter(self) -> impl Iterator<Item = GroupKeyRef<'a>> {
        (0..self.len()).map(move |at| match self.0 {
            Parts::Held(parts) => parts[at].as_key_ref(),
            Parts::Row(parts) => parts[at],
        })
    }
}

/// A field's value as a key, borrowed from the row it lies in, so a row of a group already met copies nothing
#[derive(Debug, Clone, Copy)]
pub enum GroupKeyRef<'a> {
    /// No value: an optional field's empty rows
    Null,
    /// A boolean
    Bool(bool),
    /// An integer
    Int(i128),
    /// A float's bits, one zero and one NaN
    Float(u64),
    /// A string
    Text(&'a str),
    /// A UUID's bytes
    Uuid([u8; 16]),
    /// A time's kind, its whole seconds or days, and the nanoseconds past them
    Time(TimeKind, i64, u32),
    /// The value of each field a scan is grouped by, for one grouped by several
    Several(SeveralRef<'a>),
}

impl<'a> GroupKeyRef<'a> {
    /// The key of several fields' values, each where it lies
    ///
    /// # Arguments
    ///
    /// * `parts` - Each field's value, in the order they are grouped by
    #[must_use]
    pub fn several(parts: &'a [GroupKeyRef<'a>]) -> Self {
        GroupKeyRef::Several(SeveralRef(Parts::Row(parts)))
    }
}

impl GroupKeyRef<'_> {
    /// A float as a key: its zeros one key, and every NaN one
    ///
    /// # Arguments
    ///
    /// * `value` - The float
    #[must_use]
    pub fn float(value: f64) -> Self {
        // a zero below zero and every NaN are written as one of each
        let one = if value == 0.0 {
            0.0
        } else if value.is_nan() {
            f64::NAN
        } else {
            value
        };
        GroupKeyRef::Float(one.to_bits())
    }

    /// The key owned
    #[must_use]
    pub fn to_key(self) -> GroupKey {
        match self {
            GroupKeyRef::Null => GroupKey::Null,
            GroupKeyRef::Bool(value) => GroupKey::Bool(value),
            GroupKeyRef::Int(value) => GroupKey::Int(value),
            GroupKeyRef::Float(bits) => GroupKey::Float(bits),
            GroupKeyRef::Text(value) => GroupKey::Text(value.to_owned()),
            GroupKeyRef::Uuid(bytes) => GroupKey::Uuid(bytes),
            GroupKeyRef::Time(kind, whole, nanos) => GroupKey::Time(kind, whole, nanos),
            GroupKeyRef::Several(parts) => GroupKey::Several(parts.iter().map(GroupKeyRef::to_key).collect()),
        }
    }

    /// Whether the key is no value, which a key of several fields never is, whatever each of them is
    #[must_use]
    pub fn is_null(self) -> bool {
        matches!(self, GroupKeyRef::Null)
    }

    /// The bytes the key's strings hold
    #[must_use]
    pub fn heap(self) -> u64 {
        match self {
            GroupKeyRef::Text(value) => value.len() as u64,
            GroupKeyRef::Several(parts) => parts.iter().map(GroupKeyRef::heap).sum(),
            _ => 0,
        }
    }

    /// The key hashed as every build of this wire version hashes it, for a sketch's registers
    #[must_use]
    pub fn sketch_hash(self) -> u64 {
        // one field's keys are of one kind, so a kind is not mixed in
        match self {
            GroupKeyRef::Null => 0,
            GroupKeyRef::Bool(value) => gxhash::gxhash64(&[u8::from(value)], SKETCH_SEED),
            GroupKeyRef::Int(value) => gxhash::gxhash64(&value.to_le_bytes(), SKETCH_SEED),
            GroupKeyRef::Float(bits) => gxhash::gxhash64(&bits.to_le_bytes(), SKETCH_SEED),
            GroupKeyRef::Text(value) => gxhash::gxhash64(value.as_bytes(), SKETCH_SEED),
            GroupKeyRef::Uuid(bytes) => gxhash::gxhash64(&bytes, SKETCH_SEED),
            GroupKeyRef::Time(_, whole, nanos) => {
                // the whole part, then the nanoseconds
                let mut raw = [0u8; 12];
                raw[..8].copy_from_slice(&whole.to_le_bytes());
                raw[8..].copy_from_slice(&nanos.to_le_bytes());
                gxhash::gxhash64(&raw, SKETCH_SEED)
            }
            // a distinct count is of one field, so no sketch is fed one of these: its parts' hashes hashed
            GroupKeyRef::Several(parts) => {
                let hashes: Vec<u8> = parts.iter().flat_map(|part| part.sketch_hash().to_le_bytes()).collect();
                gxhash::gxhash64(&hashes, SKETCH_SEED)
            }
        }
    }

    /// Where the key's kind sorts among the kinds, no value first
    const fn rank(self) -> u8 {
        match self {
            GroupKeyRef::Null => 0,
            GroupKeyRef::Bool(_) => 1,
            GroupKeyRef::Int(_) => 2,
            GroupKeyRef::Float(_) => 3,
            GroupKeyRef::Text(_) => 4,
            GroupKeyRef::Uuid(_) => 5,
            GroupKeyRef::Time(..) => 6,
            GroupKeyRef::Several(_) => 7,
        }
    }
}

impl PartialEq for GroupKeyRef<'_> {
    /// Whether two keys are one group
    ///
    /// # Arguments
    ///
    /// * `other` - The other key
    fn eq(&self, other: &Self) -> bool {
        self.cmp(other).is_eq()
    }
}

impl Eq for GroupKeyRef<'_> {}

impl PartialOrd for GroupKeyRef<'_> {
    /// The order of two keys, which every two have
    ///
    /// # Arguments
    ///
    /// * `other` - The other key
    fn partial_cmp(&self, other: &Self) -> Option<std::cmp::Ordering> {
        Some(self.cmp(other))
    }
}

impl Ord for GroupKeyRef<'_> {
    /// Order two keys as their values order, no value first, and those of several fields by the first that differs
    ///
    /// # Arguments
    ///
    /// * `other` - The other key
    fn cmp(&self, other: &Self) -> std::cmp::Ordering {
        match (self, other) {
            (GroupKeyRef::Bool(left), GroupKeyRef::Bool(right)) => left.cmp(right),
            (GroupKeyRef::Int(left), GroupKeyRef::Int(right)) => left.cmp(right),
            (GroupKeyRef::Float(left), GroupKeyRef::Float(right)) => {
                f64::from_bits(*left).total_cmp(&f64::from_bits(*right))
            }
            (GroupKeyRef::Text(left), GroupKeyRef::Text(right)) => left.cmp(right),
            (GroupKeyRef::Uuid(left), GroupKeyRef::Uuid(right)) => left.cmp(right),
            (GroupKeyRef::Time(one, whole, nanos), GroupKeyRef::Time(two, other_whole, other_nanos)) => {
                (one, whole, nanos).cmp(&(two, other_whole, other_nanos))
            }
            (GroupKeyRef::Several(left), GroupKeyRef::Several(right)) => left.iter().cmp(right.iter()),
            // two kinds, which one field never has but for no value
            _ => self.rank().cmp(&other.rank()),
        }
    }
}

impl Hash for GroupKeyRef<'_> {
    /// Hash the key for a map in memory, an owned key's hash the same
    ///
    /// # Arguments
    ///
    /// * `state` - The hasher to feed
    fn hash<H: Hasher>(&self, state: &mut H) {
        self.rank().hash(state);
        match self {
            GroupKeyRef::Null => {}
            GroupKeyRef::Bool(value) => value.hash(state),
            GroupKeyRef::Int(value) => value.hash(state),
            GroupKeyRef::Float(bits) => bits.hash(state),
            GroupKeyRef::Text(value) => value.hash(state),
            GroupKeyRef::Uuid(bytes) => bytes.hash(state),
            GroupKeyRef::Time(kind, whole, nanos) => (kind, whole, nanos).hash(state),
            // each part as it is hashed alone, wherever it lies
            GroupKeyRef::Several(parts) => parts.iter().for_each(|part| part.hash(state)),
        }
    }
}

impl std::fmt::Display for GroupKeyRef<'_> {
    /// Write the key as a person reads it
    ///
    /// # Arguments
    ///
    /// * `f` - The formatter to write to
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            GroupKeyRef::Null => write!(f, "NULL"),
            GroupKeyRef::Bool(value) => write!(f, "{value}"),
            GroupKeyRef::Int(value) => write!(f, "{value}"),
            GroupKeyRef::Float(bits) => write!(f, "{}", f64::from_bits(*bits)),
            GroupKeyRef::Text(value) => write!(f, "{value}"),
            GroupKeyRef::Uuid(bytes) => write!(f, "{}", Uuid::from_bytes(*bytes)),
            GroupKeyRef::Time(kind, whole, nanos) => write_time(f, *kind, *whole, *nanos),
            GroupKeyRef::Several(parts) => {
                // each part as it is written alone, a comma between
                for (at, part) in parts.iter().enumerate() {
                    if at > 0 {
                        write!(f, ", ")?;
                    }
                    write!(f, "{part}")?;
                }
                Ok(())
            }
        }
    }
}

/// Write a time's parts as chrono prints the time, or the parts alone where chrono holds no such time
///
/// # Arguments
///
/// * `f` - The formatter to write to
/// * `kind` - Which time it is
/// * `whole` - Its whole seconds or days
/// * `nanos` - The nanoseconds past them
#[cfg(feature = "chrono")]
fn write_time(f: &mut std::fmt::Formatter<'_>, kind: TimeKind, whole: i64, nanos: u32) -> std::fmt::Result {
    use crate::shared::time::{
        NaiveDate, NaiveDateParts, NaiveDateTime, NaiveDateTimeParts, NaiveTime, NaiveTimeParts, UtcDateTime,
        UtcDateTimeParts,
    };
    // the time its parts name, printed as chrono does
    let text = match kind {
        TimeKind::Utc => UtcDateTime::from_parts(UtcDateTimeParts { secs: whole, nanos }).map(|time| time.to_string()),
        TimeKind::DateTime => {
            NaiveDateTime::from_parts(NaiveDateTimeParts { secs: whole, nanos }).map(|time| time.to_string())
        }
        TimeKind::Date => i32::try_from(whole)
            .ok()
            .and_then(|days| NaiveDate::from_parts(NaiveDateParts { days }))
            .map(|date| date.to_string()),
        TimeKind::Time => u32::try_from(whole)
            .ok()
            .and_then(|secs| NaiveTime::from_parts(NaiveTimeParts { secs, nanos }))
            .map(|time| time.to_string()),
    };
    match text {
        Some(text) => write!(f, "{text}"),
        None => write!(f, "{whole}.{nanos:09}"),
    }
}

/// Write a time's parts, which a build with no times never reads a field of
///
/// # Arguments
///
/// * `f` - The formatter to write to
/// * `_kind` - Which time it is
/// * `whole` - Its whole seconds or days
/// * `nanos` - The nanoseconds past them
#[cfg(not(feature = "chrono"))]
fn write_time(f: &mut std::fmt::Formatter<'_>, _kind: TimeKind, whole: i64, nanos: u32) -> std::fmt::Result {
    write!(f, "{whole}.{nanos:09}")
}

impl GroupKey {
    /// The key borrowed
    #[must_use]
    pub fn as_key_ref(&self) -> GroupKeyRef<'_> {
        match self {
            GroupKey::Null => GroupKeyRef::Null,
            GroupKey::Bool(value) => GroupKeyRef::Bool(*value),
            GroupKey::Int(value) => GroupKeyRef::Int(*value),
            GroupKey::Float(bits) => GroupKeyRef::Float(*bits),
            GroupKey::Text(value) => GroupKeyRef::Text(value),
            GroupKey::Uuid(bytes) => GroupKeyRef::Uuid(*bytes),
            GroupKey::Time(kind, whole, nanos) => GroupKeyRef::Time(*kind, *whole, *nanos),
            GroupKey::Several(parts) => GroupKeyRef::Several(SeveralRef(Parts::Held(parts))),
        }
    }

    /// The value of each field the key is of: every one of a key of several, or the key itself
    #[must_use]
    pub fn fields(&self) -> &[GroupKey] {
        match self {
            GroupKey::Several(parts) => parts,
            key => std::slice::from_ref(key),
        }
    }

    /// Whether the key is no value, which a key of several fields never is, whatever each of them is
    #[must_use]
    pub fn is_null(&self) -> bool {
        matches!(self, GroupKey::Null)
    }

    /// Whether a field of a kind could have this key, as this build writes one
    ///
    /// No value is any field's: whether a field is optional is its type's to say, not its kind's. A key of several
    /// fields is no one field's.
    ///
    /// # Arguments
    ///
    /// * `kind` - The field's kind
    #[must_use]
    pub fn is_of(&self, kind: GroupKind) -> bool {
        match (self, kind) {
            (GroupKey::Null, _)
            | (GroupKey::Bool(_), GroupKind::Bool)
            | (GroupKey::Text(_), GroupKind::Text)
            | (GroupKey::Uuid(_), GroupKind::Uuid) => true,
            (GroupKey::Int(value), GroupKind::Int(least, greatest)) => (least..=greatest).contains(value),
            // one zero and one NaN, so two keys are never one group
            (GroupKey::Float(bits), GroupKind::Float) => {
                GroupKeyRef::float(f64::from_bits(*bits)) == GroupKeyRef::Float(*bits)
            }
            (GroupKey::Time(time, ..), GroupKind::Time(kind)) => *time == kind,
            _ => false,
        }
    }
}

impl PartialEq for GroupKey {
    /// Whether two keys are one group
    ///
    /// # Arguments
    ///
    /// * `other` - The other key
    fn eq(&self, other: &Self) -> bool {
        self.as_key_ref() == other.as_key_ref()
    }
}

impl Eq for GroupKey {}

impl PartialOrd for GroupKey {
    /// The order of two keys, which every two have
    ///
    /// # Arguments
    ///
    /// * `other` - The other key
    fn partial_cmp(&self, other: &Self) -> Option<std::cmp::Ordering> {
        Some(self.cmp(other))
    }
}

impl Ord for GroupKey {
    /// Order two keys as their values order, no value first
    ///
    /// # Arguments
    ///
    /// * `other` - The other key
    fn cmp(&self, other: &Self) -> std::cmp::Ordering {
        self.as_key_ref().cmp(&other.as_key_ref())
    }
}

impl Hash for GroupKey {
    /// Hash the key as it is hashed borrowed, which a lookup by a borrowed key needs
    ///
    /// # Arguments
    ///
    /// * `state` - The hasher to feed
    fn hash<H: Hasher>(&self, state: &mut H) {
        self.as_key_ref().hash(state);
    }
}

impl std::fmt::Display for GroupKey {
    /// Write the key as a person reads it
    ///
    /// # Arguments
    ///
    /// * `f` - The formatter to write to
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        self.as_key_ref().fmt(f)
    }
}

/// A key owned or borrowed, which a map of owned keys is looked up by
///
/// `HashMap::get` takes only what its keys borrow as, and an owned key cannot lend a [`GroupKeyRef`] by
/// reference. Both lend this instead, so a row's string is looked up where it lies.
pub trait AsKey {
    /// The key borrowed
    fn key(&self) -> GroupKeyRef<'_>;
}

impl AsKey for GroupKey {
    /// The key borrowed
    fn key(&self) -> GroupKeyRef<'_> {
        self.as_key_ref()
    }
}

impl AsKey for GroupKeyRef<'_> {
    /// The key itself
    fn key(&self) -> GroupKeyRef<'_> {
        *self
    }
}

impl<'a> Borrow<dyn AsKey + 'a> for GroupKey {
    /// The key as what a map is looked up by
    fn borrow(&self) -> &(dyn AsKey + 'a) {
        self
    }
}

impl PartialEq for dyn AsKey + '_ {
    /// Whether two keys are one group
    ///
    /// # Arguments
    ///
    /// * `other` - The other key
    fn eq(&self, other: &Self) -> bool {
        self.key() == other.key()
    }
}

impl Eq for dyn AsKey + '_ {}

impl Hash for dyn AsKey + '_ {
    /// Hash the key as an owned one is hashed
    ///
    /// # Arguments
    ///
    /// * `state` - The hasher to feed
    fn hash<H: Hasher>(&self, state: &mut H) {
        self.key().hash(state);
    }
}

/// A field's type whose values are keys: a scan can be grouped by it, and its distinct values counted
///
/// Implemented for the integers of up to 64 bits, the floats, `bool`, `String`, `Uuid`, shoal's times and an
/// `Option` of any of them. The derive finds which of a table's fields have such a type ([`Probe`]), so no
/// attribute names them and a type alias of one is one.
pub trait GroupField: Archive {
    /// What kind of key the field's values are
    const KIND: GroupKind;

    /// The field's value as a key, where it lies archived
    ///
    /// # Arguments
    ///
    /// * `archived` - The archived field
    fn group_key(archived: &Self::Archived) -> GroupKeyRef<'_>;
}

/// Implement [`GroupField`] for integers whose archived form converts to the native one
macro_rules! group_integers {
    ($($ty:ty),* $(,)?) => {
        $(
            impl GroupField for $ty {
                const KIND: GroupKind = GroupKind::Int(<$ty>::MIN as i128, <$ty>::MAX as i128);

                /// The integer, widened to 128 bits
                ///
                /// # Arguments
                ///
                /// * `archived` - The archived integer
                fn group_key(archived: &Self::Archived) -> GroupKeyRef<'_> {
                    GroupKeyRef::Int(i128::from(<$ty>::from(*archived)))
                }
            }
        )*
    };
}

group_integers!(u8, u16, u32, u64, i8, i16, i32, i64);

impl GroupField for f32 {
    const KIND: GroupKind = GroupKind::Float;

    /// The float, widened to 64 bits
    ///
    /// # Arguments
    ///
    /// * `archived` - The archived float
    fn group_key(archived: &Self::Archived) -> GroupKeyRef<'_> {
        GroupKeyRef::float(f64::from(f32::from(*archived)))
    }
}

impl GroupField for f64 {
    const KIND: GroupKind = GroupKind::Float;

    /// The float
    ///
    /// # Arguments
    ///
    /// * `archived` - The archived float
    fn group_key(archived: &Self::Archived) -> GroupKeyRef<'_> {
        GroupKeyRef::float(f64::from(*archived))
    }
}

impl GroupField for bool {
    const KIND: GroupKind = GroupKind::Bool;

    /// The boolean
    ///
    /// # Arguments
    ///
    /// * `archived` - The archived boolean
    fn group_key(archived: &Self::Archived) -> GroupKeyRef<'_> {
        GroupKeyRef::Bool(*archived)
    }
}

impl GroupField for String {
    const KIND: GroupKind = GroupKind::Text;

    /// The string, where it lies
    ///
    /// # Arguments
    ///
    /// * `archived` - The archived string
    fn group_key(archived: &Self::Archived) -> GroupKeyRef<'_> {
        GroupKeyRef::Text(archived.as_str())
    }
}

impl GroupField for Uuid {
    const KIND: GroupKind = GroupKind::Uuid;

    /// The UUID's bytes
    ///
    /// # Arguments
    ///
    /// * `archived` - The archived UUID, which is laid out as it is in memory
    fn group_key(archived: &Self::Archived) -> GroupKeyRef<'_> {
        GroupKeyRef::Uuid(archived.into_bytes())
    }
}

/// Implement [`GroupField`] for one of shoal's times, by the parts it archives as
#[cfg(feature = "chrono")]
macro_rules! group_times {
    ($($ty:ident, $kind:ident, $archived:ident => $whole:expr, $nanos:expr;)*) => {
        $(
            impl GroupField for crate::shared::time::$ty {
                const KIND: GroupKind = GroupKind::Time(TimeKind::$kind);

                /// The time's parts
                ///
                /// # Arguments
                ///
                /// * `archived` - The archived time
                fn group_key($archived: &Self::Archived) -> GroupKeyRef<'_> {
                    GroupKeyRef::Time(TimeKind::$kind, $whole, $nanos)
                }
            }
        )*
    };
}

#[cfg(feature = "chrono")]
group_times!(
    UtcDateTime, Utc, archived => archived.secs.to_native(), archived.nanos.to_native();
    NaiveDateTime, DateTime, archived => archived.secs.to_native(), archived.nanos.to_native();
    NaiveDate, Date, archived => i64::from(archived.days.to_native()), 0;
    NaiveTime, Time, archived => i64::from(archived.secs.to_native()), archived.nanos.to_native();
);

impl<T: GroupField> GroupField for Option<T> {
    const KIND: GroupKind = T::KIND;

    /// The value's key, and no value for an empty row
    ///
    /// # Arguments
    ///
    /// * `archived` - The archived option
    fn group_key(archived: &Self::Archived) -> GroupKeyRef<'_> {
        archived.as_ref().map_or(GroupKeyRef::Null, T::group_key)
    }
}

/// Asks, of a field's own type, whether its values are keys and whether it can be empty
///
/// The derive sees only how a type is spelled, so what a field can be asked is found by the compiler instead:
/// a method of a probe is looked up first on the probe itself, where [`Keyed`] and [`Emptied`] answer for a type
/// that has keys or is an `Option`, and only then on a reference to it, where [`Unkeyed`] and [`Filled`] answer
/// for every other. So `(&probe).kind()` names the first that applies, and every type compiles.
pub struct Probe<T>(PhantomData<T>);

impl<T> Probe<T> {
    /// A probe of a field's type
    #[must_use]
    #[allow(clippy::new_without_default)]
    pub const fn new() -> Self {
        Probe(PhantomData)
    }
}

/// What a probe answers of a type whose values are keys
pub trait Keyed<T: Archive> {
    /// What kind of key the field's values are
    fn kind(&self) -> Option<GroupKind>;

    /// The field's value as a key, where it lies archived
    ///
    /// # Arguments
    ///
    /// * `archived` - The archived field
    fn key_of<'a>(&self, archived: &'a T::Archived) -> Option<GroupKeyRef<'a>>;
}

impl<T: GroupField> Keyed<T> for Probe<T> {
    /// The type's own kind
    fn kind(&self) -> Option<GroupKind> {
        Some(T::KIND)
    }

    /// The value's key
    ///
    /// # Arguments
    ///
    /// * `archived` - The archived field
    fn key_of<'a>(&self, archived: &'a T::Archived) -> Option<GroupKeyRef<'a>> {
        Some(T::group_key(archived))
    }
}

/// What a probe answers of a type whose values are no keys
pub trait Unkeyed<T: Archive> {
    /// No kind
    fn kind(&self) -> Option<GroupKind>;

    /// No key
    ///
    /// # Arguments
    ///
    /// * `archived` - The archived field
    fn key_of<'a>(&self, archived: &'a T::Archived) -> Option<GroupKeyRef<'a>>;
}

impl<T: Archive> Unkeyed<T> for &Probe<T> {
    /// No kind
    fn kind(&self) -> Option<GroupKind> {
        None
    }

    /// No key
    ///
    /// # Arguments
    ///
    /// * `_archived` - The archived field
    fn key_of<'a>(&self, _archived: &'a T::Archived) -> Option<GroupKeyRef<'a>> {
        None
    }
}

/// What a probe answers of an optional field, which a row may leave empty
pub trait Emptied<T: Archive> {
    /// Whether a row has a value for the field
    ///
    /// # Arguments
    ///
    /// * `archived` - The archived field
    fn is_filled(&self, archived: &T::Archived) -> bool;

    /// Whether a resident row has a value for the field
    /// ([F180](../../../../docs/src/features/null-tests.md))
    ///
    /// # Arguments
    ///
    /// * `field` - The field
    fn is_filled_native(&self, field: &T) -> bool;

    /// Whether a row may have no value for the field, as any may for an optional one
    fn is_optional(&self) -> bool;
}

impl<T: Archive> Emptied<Option<T>> for Probe<Option<T>> {
    /// Whether the option holds a value
    ///
    /// # Arguments
    ///
    /// * `archived` - The archived option
    fn is_filled(&self, archived: &<Option<T> as Archive>::Archived) -> bool {
        archived.is_some()
    }

    /// Whether the option holds a value
    ///
    /// # Arguments
    ///
    /// * `field` - The option
    fn is_filled_native(&self, field: &Option<T>) -> bool {
        field.is_some()
    }

    /// An option may be empty
    fn is_optional(&self) -> bool {
        true
    }
}

/// What a probe answers of any other field, which every row has a value for
pub trait Filled<T: Archive> {
    /// Whether a row has a value for the field: always
    ///
    /// # Arguments
    ///
    /// * `archived` - The archived field
    fn is_filled(&self, archived: &T::Archived) -> bool;

    /// Whether a resident row has a value for the field: always
    ///
    /// # Arguments
    ///
    /// * `field` - The field
    fn is_filled_native(&self, field: &T) -> bool;

    /// Whether a row may have no value for the field: never
    fn is_optional(&self) -> bool;
}

impl<T: Archive> Filled<T> for &Probe<T> {
    /// Every row has one
    ///
    /// # Arguments
    ///
    /// * `_archived` - The archived field
    fn is_filled(&self, _archived: &T::Archived) -> bool {
        true
    }

    /// Every row has one
    ///
    /// # Arguments
    ///
    /// * `_field` - The field
    fn is_filled_native(&self, _field: &T) -> bool {
        true
    }

    /// No row is without one
    fn is_optional(&self) -> bool {
        false
    }
}
