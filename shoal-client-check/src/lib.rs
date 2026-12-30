//! A schema that compiles against the client alone
//!
//! This crate exists to fail. It declares `shoal` with `default-features = false` and nothing
//! else but the two derives a schema writes by hand, so if the client half of `#[shoal::db]`
//! ever names `glommio`, `kanal`, `uuid` or anything under `shoal::server`, this stops building
//! and says which crate it could not find.
//!
//! That is [D5](../../../docs/src/direction/runtimes.md)'s stated check - "a test crate that
//! declares only the client crate, writes a schema, and compiles" - and it would have failed for
//! three separate reasons before [F15](../../../docs/src/features/client-server-split.md).
//!
//! # The rule this crate pins
//!
//! **A client schema names its table and storage types in field position only, and never in a
//! `use`.** `PersistentSortedTable` and `FileSystem` below are read for their names by the macro
//! and then discarded - `db(client)` does not emit the struct, so neither type ever reaches type
//! resolution. An import of either would fail here even though the field type does not, because
//! `shoal::tables` and `shoal::storage` do not exist without the `server` feature.
//!
//! # A declared order, kept and refused
//!
//! A table that declares an order names its spread ([F163](../../../docs/src/features/declared-order.md)).
//! This schema compiles:
//!
//! ```
//! use deepsize2::DeepSizeOf;
//! use rkyv::{Archive, Deserialize, Serialize};
//! use shoal::ShoalUnsortedTable;
//!
//! #[derive(Debug, Archive, Serialize, Deserialize, Clone, ShoalUnsortedTable, PartialEq, DeepSizeOf)]
//! #[shoal_table(db = "SpreadDb", spread = 1)]
//! pub struct Reading {
//!     #[shoal(partition, place)]
//!     pub sensor: u64,
//!     #[shoal(partition, order)]
//!     pub day: u32,
//! }
//!
//! #[shoal::db(client)]
//! pub struct SpreadDb {
//!     pub readings: PersistentUnsortedTable<Reading, FileSystem>,
//! }
//! ```
//!
//! and the same schema naming no spread is refused where it is declared:
//!
//! ```compile_fail
//! use deepsize2::DeepSizeOf;
//! use rkyv::{Archive, Deserialize, Serialize};
//! use shoal::ShoalUnsortedTable;
//!
//! #[derive(Debug, Archive, Serialize, Deserialize, Clone, ShoalUnsortedTable, PartialEq, DeepSizeOf)]
//! #[shoal_table(db = "SpreadDb")]
//! pub struct Reading {
//!     #[shoal(partition, place)]
//!     pub sensor: u64,
//!     #[shoal(partition, order)]
//!     pub day: u32,
//! }
//!
//! #[shoal::db(client)]
//! pub struct SpreadDb {
//!     pub readings: PersistentUnsortedTable<Reading, FileSystem>,
//! }
//! ```
//!
//! as is one in an ephemeral table, which never commits an index:
//!
//! ```compile_fail
//! use deepsize2::DeepSizeOf;
//! use rkyv::{Archive, Deserialize, Serialize};
//! use shoal::ShoalUnsortedTable;
//!
//! #[derive(Debug, Archive, Serialize, Deserialize, Clone, ShoalUnsortedTable, PartialEq, DeepSizeOf)]
//! #[shoal_table(db = "SpreadDb", spread = 1)]
//! pub struct Reading {
//!     #[shoal(partition, place)]
//!     pub sensor: u64,
//!     #[shoal(partition, order)]
//!     pub day: u32,
//! }
//!
//! #[shoal::db(client)]
//! pub struct SpreadDb {
//!     pub readings: EphemeralUnsortedTable<Reading>,
//! }
//! ```

use deepsize2::DeepSizeOf;
use rkyv::{Archive, Deserialize, Serialize};
use shoal::{ShoalProjection, ShoalSortedTable, ShoalUnsortedTable};

/// An unsorted table with a partition key, two filters and an update field
#[derive(
    Debug, Archive, Serialize, Deserialize, Clone, ShoalUnsortedTable, PartialEq, DeepSizeOf,
)]
#[rkyv(derive(Debug))]
#[shoal_table(db = "CheckDb")]
pub struct Movie {
    /// The partition key for this movie, which an aggregate may sum
    #[shoal(partition, aggregate)]
    pub id: u64,
    /// The title of this movie, which can be filtered on
    #[shoal(filter)]
    pub title: String,
    /// Whether this movie has been watched, which can be filtered on
    #[shoal(filter)]
    pub watched: bool,
    /// A payload that cannot be used in a where clause
    #[shoal(update)]
    pub data: String,
}

/// A subset of [`Movie`], so the projection emissions are exercised too
#[derive(Debug, Archive, Serialize, Deserialize, Clone, ShoalProjection, PartialEq, DeepSizeOf)]
#[rkyv(derive(Debug))]
#[shoal_projection(table = "Movie")]
pub struct MovieTitle {
    /// The partition key this projection came from
    #[shoal(partition)]
    pub id: u64,
    /// The only field this projection carries
    pub title: String,
}

/// A sorted table, so both table kinds are covered
#[derive(
    Debug, Archive, Serialize, Deserialize, Clone, ShoalSortedTable, PartialEq, DeepSizeOf,
)]
#[rkyv(derive(Debug))]
#[shoal_table(db = "CheckDb")]
pub struct MovieByKeyword {
    /// The keyword this row is filed under
    #[shoal(partition)]
    pub keyword: String,
    /// The title of the movie this keyword points at
    #[shoal(sort)]
    pub title: String,
    /// The id of that movie
    #[shoal(filter)]
    pub movie_id: u64,
}

/// An unsorted table keyed by three fields, so a composite partition key is covered too
#[derive(
    Debug, Archive, Serialize, Deserialize, Clone, ShoalUnsortedTable, PartialEq, DeepSizeOf,
)]
#[rkyv(derive(Debug))]
#[shoal_table(db = "CheckDb")]
pub struct Release {
    /// The year the movie was released in
    #[shoal(partition)]
    pub year: u64,
    /// The month the movie was released in
    #[shoal(partition)]
    pub month: u64,
    /// The id of the movie
    #[shoal(partition)]
    pub id: u64,
    /// The title of the movie, which can be filtered on
    #[shoal(filter)]
    pub title: String,
}

/// Names the bucket the movies' posters are kept in
///
/// A marker: a unit struct whose name is the bucket's. The client half names it in field position
/// and generates the bucket's two rows and its `BucketRows` impl from it, all of them client safe
/// ([F79](../../docs/src/features/bucket-schema.md)).
pub struct Posters;

/// A sorted table whose rows are ordered by a time and a number, one composite sort key
///
/// Both halves of Resolved #207 and #42 in a crate with no engine: a sort key of a type that is
/// not a `String`, here a time of `shoal::time` ([F131](../../docs/src/features/time-types.md)),
/// and a key of two fields, which SHQL names a point a field.
#[derive(
    Debug, Archive, Serialize, Deserialize, Clone, ShoalSortedTable, PartialEq, DeepSizeOf,
)]
#[rkyv(derive(Debug))]
#[shoal_table(db = "KeyCheckDb")]
pub struct Showing {
    /// The cinema this showing is at
    #[shoal(partition)]
    pub cinema: u64,
    /// When the showing starts, the first field of the sort key
    #[shoal(sort)]
    pub starts: shoal::time::UtcDateTime,
    /// The screen it is on, the second field of the sort key
    #[shoal(sort)]
    pub screen: u32,
    /// The film showing, which can be filtered on
    #[shoal(filter)]
    pub film: String,
}

/// One sensor's reading a day, in day order under its sensor: a declared order in a client-only build
/// ([F163](../../docs/src/features/declared-order.md))
#[derive(
    Debug, Archive, Serialize, Deserialize, Clone, ShoalUnsortedTable, PartialEq, DeepSizeOf,
)]
#[rkyv(derive(Debug))]
#[shoal_table(db = "OrderCheckDb", spread = 2)]
pub struct Reading {
    /// The sensor, which places its partition
    #[shoal(partition, place)]
    pub sensor: u64,
    /// The day, which orders a sensor's partitions, newest first
    #[shoal(partition, order = desc)]
    pub day: u32,
    /// The reading, which an entry covers
    #[shoal(cover)]
    pub value: f64,
}

/// A schema of the declared table alone, apart from `CheckDb` so that schema's frozen ids stay
#[shoal::db(client)]
pub struct OrderCheckDb {
    /// The readings, in day order under each sensor
    pub readings: PersistentUnsortedTable<Reading, FileSystem>,
}

/// A schema of the composite keyed table alone, apart from `CheckDb` so that schema's frozen ids
/// and table list stay as they were
#[shoal::db(client)]
pub struct KeyCheckDb {
    /// The showings, by cinema, in the order they start
    pub showings: PersistentSortedTable<Showing, FileSystem>,
}

/// A row whose columns cover every role an undeclared order leaves, and types a client names
#[derive(
    Debug, Archive, Serialize, Deserialize, Clone, ShoalSortedTable, PartialEq, DeepSizeOf,
)]
#[rkyv(derive(Debug))]
#[shoal_table(db = "ColumnCheckDb")]
pub struct Screening {
    /// The cinema this screening is at
    #[shoal(partition)]
    pub cinema: u64,
    /// When the screening starts
    #[shoal(sort)]
    pub starts: shoal::time::UtcDateTime,
    /// The film's subtitle, if it has one, which can be filtered on and updated
    #[shoal(filter, update)]
    pub subtitle: Option<String>,
    /// When the screening ended, if it has, which only an update names
    #[shoal(update)]
    pub ended: Option<shoal::time::UtcDateTime>,
    /// The seats sold, which only an aggregate names
    #[shoal(aggregate)]
    pub sold: u32,
    /// A note nothing can name
    pub note: String,
}

/// A schema of the screenings alone, apart from `CheckDb` so that schema's frozen ids stay
#[shoal::db(client)]
pub struct ColumnCheckDb {
    /// The screenings, by cinema, in the order they start
    pub screenings: PersistentSortedTable<Screening, FileSystem>,
}

/// A row of the types a SHQL write has literals for that a read never names: a list, a map and a float
/// ([F188](../../docs/src/features/shql-writes.md))
#[derive(
    Debug, Archive, Serialize, Deserialize, Clone, ShoalUnsortedTable, PartialEq, DeepSizeOf,
)]
#[rkyv(derive(Debug))]
#[shoal_table(db = "WriteCheckDb")]
pub struct Film {
    /// The id of the film
    #[shoal(partition)]
    pub id: u64,
    /// Its title, which can be filtered on and not updated
    #[shoal(filter)]
    pub title: String,
    /// Its rating, which can be filtered on and updated
    #[shoal(filter, update)]
    pub rating: f64,
    /// The genres it is in
    #[shoal(update)]
    pub genres: Vec<String>,
    /// Its title in other languages
    #[shoal(update)]
    pub titles: std::collections::HashMap<String, String>,
    /// Its tagline, if it has one
    #[shoal(update)]
    pub tagline: Option<String>,
    /// A note nothing can name but an insert
    pub note: Option<String>,
}

/// A row whose partition and sort keys are each of two fields, with fields an update may set
#[derive(
    Debug, Archive, Serialize, Deserialize, Clone, ShoalSortedTable, PartialEq, DeepSizeOf,
)]
#[rkyv(derive(Debug))]
#[shoal_table(db = "WriteCheckDb")]
pub struct Seat {
    /// The cinema the seat is in
    #[shoal(partition)]
    pub cinema: u64,
    /// The screen it is in front of
    #[shoal(partition)]
    pub screen: u32,
    /// The row it is in
    #[shoal(sort)]
    pub row: String,
    /// Its number in that row
    #[shoal(sort)]
    pub number: u32,
    /// Who has it, if anybody does, which a condition may hold it to
    #[shoal(filter, update)]
    pub taken_by: Option<String>,
}

/// A schema for SHQL's writes, apart from `CheckDb` so that schema's frozen ids stay
#[shoal::db(client)]
pub struct WriteCheckDb {
    /// The films, by id
    pub films: PersistentUnsortedTable<Film, FileSystem>,
    /// The seats, by screen
    pub seats: PersistentSortedTable<Seat, FileSystem>,
}

// no `use shoal::tables::...` and no `use shoal::storage::...`, deliberately - see the module docs.
// `Bucket` is read for its name the same way `PersistentUnsortedTable` is
#[shoal::db(client)]
pub struct CheckDb {
    /// The movies, by id
    #[shoal(projections(MovieTitle))]
    pub movies: PersistentUnsortedTable<Movie, FileSystem>,
    /// The same movies, by keyword
    pub movies_by_keyword: PersistentSortedTable<MovieByKeyword, FileSystem>,
    /// The same movies, by when they were released
    pub releases: PersistentUnsortedTable<Release, FileSystem>,
    /// The movies' posters, whose metadata is two generated tables
    pub posters: Bucket<Posters>,
}

/// An object opened as a file, held by a task that may move between threads
///
/// It does not compile unless an open object is `Send` ([item 558](../../docs/src/appendix/resolved/an-open-object-on-a-task.md)):
/// `tokio::spawn` takes no task that holds anything else across an await.
///
/// # Arguments
///
/// * `file` - The open object
pub fn hold_an_open_object(file: shoal::client::ObjectFile<'_, CheckDbClient>) -> impl Send + '_ {
    file
}
