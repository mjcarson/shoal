//! The schema the fixture's servers serve
//!
//! An ephemeral table and a persistent one, and since F68 an ephemeral sorted one: the fixture is mostly about processes, ports and
//! faults, and an ephemeral table starts without a storage directory to claim; the persistent
//! one is what a restart has to find again, and what gives the schema two distinct table ids
//! ([F39](../../../docs/src/features/membership.md)). `TestDb` is the name every table in the
//! workspace's tests uses for its schema.
//!
//! Since [F86](../../../docs/src/features/replicated-pools.md) a second schema, `ObjectDb`, adds a
//! bucket beside a persistent table. A child serves it when its cluster's pools bind
//! [`OBJECT_BUCKET`], so every test before M15 keeps the tables, ids and groups it was written
//! against, and a bucket's generated tables appear only where a test asked for objects.

use deepsize2::DeepSizeOf;
use rkyv::{Archive, Deserialize, Serialize};
use shoal::storage::FileSystem;
use shoal::tables::{Bucket, EphemeralSortedTable, EphemeralUnsortedTable, PersistentSortedTable, PersistentUnsortedTable};
use shoal_derive::{db, ShoalSortedTable, ShoalUnsortedTable};

/// A row
#[derive(
    Debug, Archive, Serialize, Deserialize, Clone, ShoalUnsortedTable, PartialEq, Eq, DeepSizeOf,
)]
#[rkyv(derive(Debug))]
#[shoal_table(db = "TestDb")]
pub struct Row {
    /// The partition key
    #[shoal(partition)]
    pub key: u64,
    /// The payload
    #[shoal(update)]
    pub data: String,
}

/// The schema
/// A persistent row, so a restart has something to find again
#[derive(
    Debug, Archive, Serialize, Deserialize, Clone, ShoalUnsortedTable, PartialEq, Eq, DeepSizeOf,
)]
#[rkyv(derive(Debug))]
#[shoal_table(db = "TestDb")]
pub struct Note {
    /// The partition key, which an aggregate may sum (F156)
    #[shoal(partition, aggregate)]
    pub key: u64,
    /// What the note says, which a conditional write can expect
    /// ([F68](../../../docs/src/features/conditional-writes.md))
    #[shoal(filter, update)]
    pub text: String,
}

/// An entry in a bucket, many to a partition, so a conditional write to a sorted table has a
/// table to be judged in ([F68](../../../docs/src/features/conditional-writes.md))
#[derive(
    Debug, Archive, Serialize, Deserialize, Clone, ShoalSortedTable, PartialEq, Eq, DeepSizeOf,
)]
#[rkyv(derive(Debug))]
#[shoal_table(db = "TestDb")]
pub struct Entry {
    /// The bucket this entry is in
    #[shoal(partition)]
    pub bucket: u64,
    /// The entry's name within its bucket
    #[shoal(sort)]
    pub name: String,
    /// The version a conditional write expects to find
    #[shoal(filter, update)]
    pub version: u64,
}

#[db]
pub struct TestDb {
    /// The ephemeral table, which every test before F39 wrote to
    pub rows: EphemeralUnsortedTable<Row>,
    /// The persistent table, which survives a restart
    pub notes: PersistentUnsortedTable<Note, FileSystem>,
    /// An ephemeral sorted table, appended so the two above keep their table ids
    pub entries: EphemeralSortedTable<Entry>,
}

/// One sensor's reading a day, in day order under its sensor, its value covered: a table that
/// declares an order ([F164](../../../docs/src/features/order-index-at-apply.md))
#[derive(
    Debug, Archive, Serialize, Deserialize, Clone, ShoalUnsortedTable, PartialEq, Eq, DeepSizeOf,
)]
#[rkyv(derive(Debug))]
#[shoal_table(db = "OrderDb", spread = 1)]
pub struct Reading {
    /// The sensor, which places its partition
    #[shoal(partition, place)]
    pub sensor: u64,
    /// The day, which orders a sensor's partitions
    #[shoal(partition, order)]
    pub day: u32,
    /// What the sensor read, covered and updatable
    #[shoal(update, cover)]
    pub value: i64,
}

/// The schema of the declared order's tests, served by a cluster built with `.schema("ordered")`, so
/// every other test keeps `TestDb`'s tables and groups (F164)
#[db]
pub struct OrderDb {
    /// The readings
    pub readings: PersistentUnsortedTable<Reading, FileSystem>,
}

/// A memo of two fields an update sets, so two updates can grow its row past any one bundle
/// ([item 378](../../../docs/src/appendix/resolved/update-row-bound.md))
#[derive(
    Debug, Archive, Serialize, Deserialize, Clone, ShoalUnsortedTable, PartialEq, Eq, DeepSizeOf,
)]
#[rkyv(derive(Debug))]
#[shoal_table(db = "BoundDb")]
pub struct Memo {
    /// The partition key
    #[shoal(partition)]
    pub key: u64,
    /// The first field an update grows
    #[shoal(update)]
    pub head: String,
    /// The second field an update grows
    #[shoal(update)]
    pub tail: String,
}

/// The schema of the row bound's tests, served by a cluster built with `.schema("bounded")`, so every
/// other test keeps `TestDb`'s tables and groups (item 378)
#[db]
pub struct BoundDb {
    /// The memos
    pub memos: PersistentUnsortedTable<Memo, FileSystem>,
}

/// A label of one name, a table of one row a partition, keyed by a string a colliding pair can share a hash of
/// ([item 453](../../../docs/src/appendix/resolved/key-named-for-every-table.md))
#[derive(
    Debug, Archive, Serialize, Deserialize, Clone, ShoalUnsortedTable, PartialEq, Eq, DeepSizeOf,
)]
#[rkyv(derive(Debug))]
#[shoal_table(db = "CollideDb")]
pub struct Label {
    /// The name, the whole key
    #[shoal(partition)]
    pub name: String,
    /// A note a write can filter on and change
    #[shoal(filter, update)]
    pub note: String,
}

/// A mark of one name at a time, a table of many rows a partition, keyed as a label is (item 453)
#[derive(
    Debug, Archive, Serialize, Deserialize, Clone, ShoalSortedTable, PartialEq, Eq, DeepSizeOf,
)]
#[rkyv(derive(Debug))]
#[shoal_table(db = "CollideDb")]
pub struct Mark {
    /// The name, the whole key
    #[shoal(partition)]
    pub name: String,
    /// When, which orders a name's marks
    #[shoal(sort)]
    pub at: u64,
    /// A note a write can filter on and change
    #[shoal(filter, update)]
    pub note: String,
}

/// The schema of the colliding keys' tests, served by a cluster built with `.schema("colliding")`, so every other
/// test keeps `TestDb`'s tables and groups (item 453)
#[db]
pub struct CollideDb {
    /// The labels
    pub labels: PersistentUnsortedTable<Label, FileSystem>,
    /// The marks
    pub marks: PersistentSortedTable<Mark, FileSystem>,
}

/// A sighting whose place may not be known, a field with no role
/// ([F196](../../../docs/src/features/null-tests.md))
#[derive(
    Debug, Archive, Serialize, Deserialize, Clone, ShoalUnsortedTable, PartialEq, Eq, DeepSizeOf,
)]
#[rkyv(derive(Debug))]
#[shoal_table(db = "NullDb")]
pub struct Sighting {
    /// The partition key
    #[shoal(partition)]
    pub key: u64,
    /// Where it was, if that is known
    pub place: Option<String>,
}

/// The schema of the null tests' gate, served by a cluster built with `.schema("nulls")`, so every other test keeps
/// `TestDb`'s tables and groups (F196)
#[db]
pub struct NullDb {
    /// The sightings
    pub sightings: PersistentUnsortedTable<Sighting, FileSystem>,
}

/// Two names whose whole keys' hashes are equal, as `shoal/tests/key_collisions.rs` found and froze them
pub const COLLIDING: (&str, &str) = ("collide/bd843ea20b2fed14", "collide/5af34fbc2ce85aaa");

/// The bucket `ObjectDb` declares, which a cluster's pools bind to serve that schema
pub const OBJECT_BUCKET: &str = "Reels";

/// A document beside a bucket's objects, so a test can watch a table answer while objects move
#[derive(
    Debug, Archive, Serialize, Deserialize, Clone, ShoalUnsortedTable, PartialEq, Eq, DeepSizeOf,
)]
#[rkyv(derive(Debug))]
#[shoal_table(db = "ObjectDb")]
pub struct Doc {
    /// The partition key
    #[shoal(partition)]
    pub key: u64,
    /// What the document says
    #[shoal(update)]
    pub text: String,
}

/// Names the bucket the object tests write
pub struct Reels;

/// The schema of the object tests: a persistent table and a bucket
/// ([F86](../../../docs/src/features/replicated-pools.md))
#[db]
pub struct ObjectDb {
    /// The persistent table, which answers while objects move
    pub docs: PersistentUnsortedTable<Doc, FileSystem>,
    /// The bucket, bound to a pool by every cluster that serves this schema
    pub reels: Bucket<Reels>,
}

/// The bucket `v2` appends, which its pools bind beside [`OBJECT_BUCKET`] (F93)
pub const APPENDED_BUCKET: &str = "Stills";

/// The object schema before its bucket: `ObjectDb`'s table alone, which a cluster bootstrapped
/// with no pools serves until a build appending the bucket is rolled onto it
/// ([F93](../../../docs/src/features/operations-and-the-real-cluster.md))
pub mod v0 {
    use deepsize2::DeepSizeOf;
    use rkyv::{Archive, Deserialize, Serialize};
    use shoal::storage::FileSystem;
    use shoal::tables::PersistentUnsortedTable;
    use shoal_derive::{db, ShoalUnsortedTable};

    /// A document, spelled as `ObjectDb`'s is, so the two builds agree on its table
    #[derive(
        Debug, Archive, Serialize, Deserialize, Clone, ShoalUnsortedTable, PartialEq, Eq, DeepSizeOf,
    )]
    #[rkyv(derive(Debug))]
    #[shoal_table(db = "ObjectDb")]
    pub struct Doc {
        /// The partition key
        #[shoal(partition)]
        pub key: u64,
        /// What the document says
        #[shoal(update)]
        pub text: String,
    }

    /// The schema before its bucket
    #[db]
    pub struct ObjectDb {
        /// The persistent table, which answers while objects move
        pub docs: PersistentUnsortedTable<Doc, FileSystem>,
    }
}

/// The object schema with a table and a bucket appended to `ObjectDb`'s, which a cluster serving
/// `ObjectDb` is rolled onto (F93)
pub mod v2 {
    use deepsize2::DeepSizeOf;
    use rkyv::{Archive, Deserialize, Serialize};
    use shoal::storage::FileSystem;
    use shoal::tables::{Bucket, PersistentUnsortedTable};
    use shoal_derive::{db, ShoalUnsortedTable};

    /// A document, spelled as `ObjectDb`'s is
    #[derive(
        Debug, Archive, Serialize, Deserialize, Clone, ShoalUnsortedTable, PartialEq, Eq, DeepSizeOf,
    )]
    #[rkyv(derive(Debug))]
    #[shoal_table(db = "ObjectDb")]
    pub struct Doc {
        /// The partition key
        #[shoal(partition)]
        pub key: u64,
        /// What the document says
        #[shoal(update)]
        pub text: String,
    }

    /// A clip's record, the appended table, wider than a document so its rows change the
    /// stride of nothing a bundle of the older build carries
    #[derive(
        Debug, Archive, Serialize, Deserialize, Clone, ShoalUnsortedTable, PartialEq, Eq, DeepSizeOf,
    )]
    #[rkyv(derive(Debug))]
    #[shoal_table(db = "ObjectDb")]
    pub struct Clip {
        /// The partition key
        #[shoal(partition)]
        pub key: u64,
        /// The clip's title
        #[shoal(update)]
        pub title: String,
        /// How many frames it runs
        #[shoal(update)]
        pub frames: u64,
        /// Where it was cut from
        pub source: String,
    }

    /// Names the bucket `ObjectDb` declares, spelled as its is
    pub struct Reels;

    /// Names the appended bucket
    pub struct Stills;

    /// The schema with a table and a bucket appended
    #[db]
    pub struct ObjectDb {
        /// The persistent table, which answers while objects move
        pub docs: PersistentUnsortedTable<Doc, FileSystem>,
        /// The bucket, bound to a pool by every cluster that serves this schema
        pub reels: Bucket<Reels>,
        /// The appended table
        pub clips: PersistentUnsortedTable<Clip, FileSystem>,
        /// The appended bucket
        pub stills: Bucket<Stills>,
    }
}

/// The object schema with its document's row changed, which no lineage of `ObjectDb`'s holds
/// (F93)
pub mod v3 {
    use deepsize2::DeepSizeOf;
    use rkyv::{Archive, Deserialize, Serialize};
    use shoal::storage::FileSystem;
    use shoal::tables::{Bucket, PersistentUnsortedTable};
    use shoal_derive::{db, ShoalUnsortedTable};

    /// A document with a field more, so its table is another table under the same name
    #[derive(
        Debug, Archive, Serialize, Deserialize, Clone, ShoalUnsortedTable, PartialEq, Eq, DeepSizeOf,
    )]
    #[rkyv(derive(Debug))]
    #[shoal_table(db = "ObjectDb")]
    pub struct Doc {
        /// The partition key
        #[shoal(partition)]
        pub key: u64,
        /// What the document says
        #[shoal(update)]
        pub text: String,
        /// How many words it has
        #[shoal(update)]
        pub words: u32,
    }

    /// Names the bucket `ObjectDb` declares, spelled as its is
    pub struct Reels;

    /// The schema with a changed row
    #[db]
    pub struct ObjectDb {
        /// The persistent table, its row changed
        pub docs: PersistentUnsortedTable<Doc, FileSystem>,
        /// The bucket, unchanged
        pub reels: Bucket<Reels>,
    }
}
