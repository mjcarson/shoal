//! Tests for the schema fingerprint the two peers compare when a connection opens
//!
//! Every one of these is a compile time constant compared against another compile time constant,
//! so none of them needs a server and all of them run instantly. What they establish is that the
//! fingerprint actually moves when the schema moves — a constant that is the same for two
//! different schemas would pass the handshake and hand two mismatched peers to each other, which
//! is the exact failure the fingerprint exists to prevent.
//!
//! The schemas below are deliberately as close to each other as they can be while still being
//! different, because a fingerprint that only catches obviously different schemas catches nothing
//! worth catching. Two peers built from wildly different schemas fail on the first `bytecheck`;
//! two built from schemas that differ by a field order are the ones that corrupt silently.
//!
//! Each schema lives in a module of its own because `#[db]` mints a projection enum named after
//! each of its rows, so two schemas holding a row of the same name collide in one namespace. That
//! is also what lets `base` and `projected` declare a row that is identical down to its name: the
//! two are different types with the same shape, so their tables fingerprint the same and the only
//! thing left to tell their databases apart is the projection.

use shoal::shared::protocol::fingerprint;
use shoal::shared::traits::{QuerySupport, ShoalProjection, TableSchemaSupport};

/// A schema with one sorted table and nothing else
mod base {
    use deepsize2::DeepSizeOf;
    use rkyv::{Archive, Deserialize, Serialize};
    use shoal::tables::EphemeralSortedTable;
    use shoal_derive::{db, ShoalSortedTable};

    /// The row this schema's only table holds
    #[derive(
        Debug, Archive, Serialize, Deserialize, Clone, ShoalSortedTable, PartialEq, Eq, DeepSizeOf,
    )]
    #[rkyv(derive(Debug))]
    #[shoal_table(db = "Wire")]
    pub struct Row {
        /// The partition this row belongs to
        #[shoal(partition)]
        pub partition_key: String,
        /// The key this row is sorted by within its partition
        #[shoal(sort)]
        pub sort_key: String,
        /// The payload
        #[shoal(update)]
        pub data: String,
    }

    /// The schema every other one in this file is compared against
    #[db]
    pub struct Wire {
        /// The only table in this schema
        pub rows: EphemeralSortedTable<Row>,
    }
}

/// The same schema, with one field added to its row
mod added_field {
    use deepsize2::DeepSizeOf;
    use rkyv::{Archive, Deserialize, Serialize};
    use shoal::tables::EphemeralSortedTable;
    use shoal_derive::{db, ShoalSortedTable};

    /// The row this schema's only table holds, which has a field the base one does not
    #[derive(
        Debug, Archive, Serialize, Deserialize, Clone, ShoalSortedTable, PartialEq, Eq, DeepSizeOf,
    )]
    #[rkyv(derive(Debug))]
    #[shoal_table(db = "Wire")]
    pub struct Row {
        /// The partition this row belongs to
        #[shoal(partition)]
        pub partition_key: String,
        /// The key this row is sorted by within its partition
        #[shoal(sort)]
        pub sort_key: String,
        /// The payload
        #[shoal(update)]
        pub data: String,
        /// A field the base schema does not have at all
        #[shoal(filter)]
        pub extra: String,
    }

    /// A schema whose row gained a field
    #[db]
    pub struct Wire {
        /// The only table in this schema
        pub rows: EphemeralSortedTable<Row>,
    }
}

/// The same schema, with its row's fields in a different order
mod reordered {
    use deepsize2::DeepSizeOf;
    use rkyv::{Archive, Deserialize, Serialize};
    use shoal::tables::EphemeralSortedTable;
    use shoal_derive::{db, ShoalSortedTable};

    /// The base row's fields, declared in a different order
    #[derive(
        Debug, Archive, Serialize, Deserialize, Clone, ShoalSortedTable, PartialEq, Eq, DeepSizeOf,
    )]
    #[rkyv(derive(Debug))]
    #[shoal_table(db = "Wire")]
    pub struct Row {
        /// The key this row is sorted by within its partition
        #[shoal(sort)]
        pub sort_key: String,
        /// The partition this row belongs to
        #[shoal(partition)]
        pub partition_key: String,
        /// The payload
        #[shoal(update)]
        pub data: String,
    }

    /// A schema whose row was reordered
    #[db]
    pub struct Wire {
        /// The only table in this schema
        pub rows: EphemeralSortedTable<Row>,
    }
}

/// The base schema again, with a projection declared on its table
mod projected {
    use deepsize2::DeepSizeOf;
    use rkyv::{Archive, Deserialize, Serialize};
    use shoal::tables::EphemeralSortedTable;
    use shoal_derive::{db, ShoalProjection, ShoalSortedTable};

    /// The base row, declared identically down to its name
    #[derive(
        Debug, Archive, Serialize, Deserialize, Clone, ShoalSortedTable, PartialEq, Eq, DeepSizeOf,
    )]
    #[rkyv(derive(Debug))]
    #[shoal_table(db = "Wire")]
    pub struct Row {
        /// The partition this row belongs to
        #[shoal(partition)]
        pub partition_key: String,
        /// The key this row is sorted by within its partition
        #[shoal(sort)]
        pub sort_key: String,
        /// The payload
        #[shoal(update)]
        pub data: String,
    }

    /// A projection of that row which leaves its payload behind
    #[derive(Debug, Archive, Serialize, Deserialize, Clone, ShoalProjection, PartialEq, Eq)]
    #[rkyv(derive(Debug))]
    #[shoal_projection(table = "Row")]
    pub struct RowKeys {
        /// The partition this row belonged to
        #[shoal(partition)]
        pub partition_key: String,
        /// The key this row was sorted by within its partition
        pub sort_key: String,
    }

    /// A schema identical to the base one except that its table answers a projection
    #[db]
    pub struct Wire {
        /// The only table in this schema
        #[shoal(projections(RowKeys))]
        pub rows: EphemeralSortedTable<Row>,
    }
}

/// The base schema with its table opted in to datasets, which must not move either fingerprint
mod dataset_opted {
    use deepsize2::DeepSizeOf;
    use rkyv::{Archive, Deserialize, Serialize};
    use shoal::tables::EphemeralSortedTable;
    use shoal_derive::{db, ShoalSortedTable};

    /// The base row, loadable from a dataset
    #[derive(
        Debug,
        Archive,
        Serialize,
        Deserialize,
        serde::Deserialize,
        Clone,
        ShoalSortedTable,
        PartialEq,
        Eq,
        DeepSizeOf,
    )]
    #[rkyv(derive(Debug))]
    #[shoal_table(db = "Wire", dataset)]
    pub struct Row {
        /// The partition this row belongs to
        #[shoal(partition)]
        pub partition_key: String,
        /// The key this row is sorted by within its partition
        #[shoal(sort)]
        pub sort_key: String,
        /// The payload
        #[shoal(update)]
        pub data: String,
    }

    /// The base schema with a table that opted in
    #[db]
    pub struct Wire {
        /// The only table in this schema
        pub rows: EphemeralSortedTable<Row>,
    }
}

/// A schema whose row counts something, no field of it marked to aggregate
mod counted {
    use deepsize2::DeepSizeOf;
    use rkyv::{Archive, Deserialize, Serialize};
    use shoal::tables::EphemeralUnsortedTable;
    use shoal_derive::{db, ShoalUnsortedTable};

    /// A row with numbers in it
    #[derive(Debug, Archive, Serialize, Deserialize, Clone, ShoalUnsortedTable, PartialEq, DeepSizeOf)]
    #[rkyv(derive(Debug))]
    #[shoal_table(db = "Tally")]
    pub struct Row {
        /// The partition this row belongs to
        #[shoal(partition)]
        pub id: u64,
        /// A count
        pub count: u32,
        /// A measure, when there is one
        pub measure: Option<f64>,
    }

    /// The schema the marked one is compared against
    #[db]
    pub struct Tally {
        /// The only table in this schema
        pub rows: EphemeralUnsortedTable<Row>,
    }
}

/// The same schema with its numbers marked to aggregate, which must not move either fingerprint (F156)
mod counted_aggregate {
    use deepsize2::DeepSizeOf;
    use rkyv::{Archive, Deserialize, Serialize};
    use shoal::tables::EphemeralUnsortedTable;
    use shoal_derive::{db, ShoalUnsortedTable};

    /// The same row, its numbers marked
    #[derive(Debug, Archive, Serialize, Deserialize, Clone, ShoalUnsortedTable, PartialEq, DeepSizeOf)]
    #[rkyv(derive(Debug))]
    #[shoal_table(db = "Tally")]
    pub struct Row {
        /// The partition this row belongs to
        #[shoal(partition)]
        pub id: u64,
        /// A count
        #[shoal(aggregate)]
        pub count: u32,
        /// A measure, when there is one
        #[shoal(aggregate)]
        pub measure: Option<f64>,
    }

    /// The schema with its numbers marked
    #[db]
    pub struct Tally {
        /// The only table in this schema
        pub rows: EphemeralUnsortedTable<Row>,
    }
}

/// The base schema with a second table appended after its first, whose row is far wider
///
/// What a rolling addition looks like (F93): every field the base declares, in its order, and one
/// more after them. Its lineage extends the base's, and a bundle either build writes of the base's
/// table reads under the other.
mod appended {
    use deepsize2::DeepSizeOf;
    use rkyv::{Archive, Deserialize, Serialize};
    use shoal::tables::{EphemeralSortedTable, EphemeralUnsortedTable};
    use shoal_derive::{db, ShoalSortedTable, ShoalUnsortedTable};

    /// The base row, declared identically down to its name
    #[derive(
        Debug, Archive, Serialize, Deserialize, Clone, ShoalSortedTable, PartialEq, Eq, DeepSizeOf,
    )]
    #[rkyv(derive(Debug))]
    #[shoal_table(db = "Wire")]
    pub struct Row {
        /// The partition this row belongs to
        #[shoal(partition)]
        pub partition_key: String,
        /// The key this row is sorted by within its partition
        #[shoal(sort)]
        pub sort_key: String,
        /// The payload
        #[shoal(update)]
        pub data: String,
    }

    /// A row of many fixed fields, so its query archives far wider than the base row's
    #[derive(
        Debug, Archive, Serialize, Deserialize, Clone, ShoalUnsortedTable, PartialEq, Eq, DeepSizeOf,
    )]
    #[rkyv(derive(Debug))]
    #[shoal_table(db = "Wire")]
    pub struct Wide {
        /// The partition this row belongs to
        #[shoal(partition)]
        pub id: u64,
        /// The first of the fields that widen this row
        pub a: u64,
        /// Another
        pub b: u64,
        /// Another
        pub c: u64,
        /// Another
        pub d: u64,
        /// Another
        pub e: u64,
        /// Another
        pub f: u64,
        /// Another
        pub g: u64,
        /// The last
        pub h: u64,
    }

    /// The base schema with one table appended
    #[db]
    pub struct Wire {
        /// The base schema's only table, unchanged
        pub rows: EphemeralSortedTable<Row>,
        /// The table this build appends
        pub wide: EphemeralUnsortedTable<Wide>,
    }
}

/// A schema of persistent tables of both kinds, with a projection and a composite key
///
/// The schemas above are ephemeral, so none of them carries the storage engine the rewrite folds
/// a database into. This one does, which is what makes it the schema whose ids are frozen below:
/// the rewritten spelling of a persistent table is what the fingerprint reads.
mod persistent {
    use deepsize2::DeepSizeOf;
    use rkyv::{Archive, Deserialize, Serialize};
    use shoal::storage::FileSystem;
    use shoal::tables::{EphemeralUnsortedTable, PersistentSortedTable, PersistentUnsortedTable};
    use shoal_derive::{db, ShoalProjection, ShoalSortedTable, ShoalUnsortedTable};

    /// A movie, keyed by its id
    #[derive(
        Debug, Archive, Serialize, Deserialize, Clone, ShoalUnsortedTable, PartialEq, DeepSizeOf,
    )]
    #[rkyv(derive(Debug))]
    #[shoal_table(db = "Media")]
    pub struct Movie {
        /// The movie's id
        #[shoal(partition)]
        pub id: u64,
        /// Its title
        #[shoal(filter)]
        pub title: String,
        /// Its synopsis
        #[shoal(update)]
        pub synopsis: String,
    }

    /// The title of a movie alone
    #[derive(Debug, Archive, Serialize, Deserialize, Clone, ShoalProjection, PartialEq)]
    #[rkyv(derive(Debug))]
    #[shoal_projection(table = "Movie")]
    pub struct MovieTitle {
        /// The movie's id
        #[shoal(partition)]
        pub id: u64,
        /// Its title
        pub title: String,
    }

    /// A movie filed under a keyword
    #[derive(
        Debug, Archive, Serialize, Deserialize, Clone, ShoalSortedTable, PartialEq, DeepSizeOf,
    )]
    #[rkyv(derive(Debug))]
    #[shoal_table(db = "Media")]
    pub struct Keyword {
        /// The keyword
        #[shoal(partition)]
        pub keyword: String,
        /// The movie's title, which orders a keyword's movies
        #[shoal(sort)]
        pub title: String,
    }

    /// A release, keyed by three fields
    #[derive(
        Debug, Archive, Serialize, Deserialize, Clone, ShoalUnsortedTable, PartialEq, DeepSizeOf,
    )]
    #[rkyv(derive(Debug))]
    #[shoal_table(db = "Media")]
    pub struct Release {
        /// The year
        #[shoal(partition)]
        pub year: u64,
        /// The month
        #[shoal(partition)]
        pub month: u64,
        /// The movie
        #[shoal(partition)]
        pub id: u64,
    }

    /// A session nothing needs to keep
    #[derive(
        Debug, Archive, Serialize, Deserialize, Clone, ShoalUnsortedTable, PartialEq, DeepSizeOf,
    )]
    #[rkyv(derive(Debug))]
    #[shoal_table(db = "Media")]
    pub struct Session {
        /// The session's id
        #[shoal(partition)]
        pub id: u64,
    }

    /// A schema of every kind of table field there is
    #[db]
    pub struct Media {
        /// Movies, which answer a projection
        #[shoal(projections(MovieTitle))]
        pub movies: PersistentUnsortedTable<Movie, FileSystem>,
        /// Movies by keyword
        pub keywords: PersistentSortedTable<Keyword, FileSystem>,
        /// Releases, by a composite key
        pub releases: PersistentUnsortedTable<Release, FileSystem>,
        /// Sessions, held in memory
        pub sessions: EphemeralUnsortedTable<Session>,
    }
}

/// A schema of one table that declares an order, whose fingerprint is frozen at the layout version of
/// a declared table's queries and intents ([item 441](../../docs/src/appendix/resolved/key-named-beside-its-identity.md))
mod declared {
    use deepsize2::DeepSizeOf;
    use rkyv::{Archive, Deserialize, Serialize};
    use shoal::storage::FileSystem;
    use shoal::tables::PersistentUnsortedTable;
    use shoal_derive::{db, ShoalUnsortedTable};

    /// A sensor's reading a day, in day order under its sensor
    #[derive(
        Debug, Archive, Serialize, Deserialize, Clone, ShoalUnsortedTable, PartialEq, DeepSizeOf,
    )]
    #[rkyv(derive(Debug))]
    #[shoal_table(db = "Telemetry", spread = 1)]
    pub struct Reading {
        /// The sensor, which places its partition
        #[shoal(partition, place)]
        pub sensor: u64,
        /// The day, which orders a sensor's partitions
        #[shoal(partition, order)]
        pub day: u32,
        /// What it read, covered
        #[shoal(update, cover)]
        pub value: i64,
    }

    /// A schema of the one declared table
    #[db]
    pub struct Telemetry {
        /// The readings
        pub readings: PersistentUnsortedTable<Reading, FileSystem>,
    }
}

/// A declared table's fingerprint is frozen with the version of its queries' and intents' bytes
///
/// A declared table's queries name their keys beside their identities, which an undeclared table's do
/// not, so `DECLARED_LAYOUT_VERSION` is mixed into a declared row's fingerprint, and moves it alone: a
/// client, a peer or a committed schema from a build that archives a declared table's queries
/// otherwise is refused by name rather than misread. These were frozen with the version at 1, when a
/// declared table's queries first named their keys; a change to those bytes moves the version, and
/// these with it, in the same change. `schema_ids_are_frozen` holds every undeclared schema still
/// ([item 441](../../docs/src/appendix/resolved/key-named-beside-its-identity.md)).
#[test]
fn a_declared_tables_fingerprint_is_frozen_at_its_layout_version() {
    use shoal::shared::order::DECLARED_LAYOUT_VERSION;
    assert_eq!(DECLARED_LAYOUT_VERSION, 1, "a moved version re-freezes the values below");
    // the declared row's own fingerprint, and the schema's id and fingerprint that fold it
    let frozen: [(&str, u64, u64); 3] = [
        (
            "declared row",
            <declared::Reading as TableSchemaSupport>::SCHEMA_FINGERPRINT,
            9_277_204_956_270_636_790,
        ),
        (
            "declared schema id",
            declared::TelemetryClient::SCHEMA_ID,
            8_034_733_618_257_301_891,
        ),
        // which folds the client lane's version too: moved by item 453, which took the client lane to 6 when every
        // table's query came to name its key, the row's fingerprint and the schema's id unmoved
        (
            "declared schema fingerprint",
            declared::TelemetryClient::SCHEMA_FINGERPRINT,
            16_495_333_459_922_919_382,
        ),
    ];
    // every constant that moved, so one run names all of them
    let moved: Vec<String> = frozen
        .iter()
        .filter(|(_, now, then)| now != then)
        .map(|(name, now, then)| format!("{name}: {now} (frozen at {then})"))
        .collect();
    assert!(moved.is_empty(), "a declared table's constants moved: {moved:#?}");
}

/// The schema ids of schemas that have not changed are frozen
///
/// Two nodes compare a schema id at their hello, so a change to how the macro walks a schema
/// that moves an id refuses every node built before it. These were taken before the macro was
/// refactored onto one model of a schema for buckets (F79), so the refactor provably moved
/// nothing; a deliberate change to the walk updates them in the same change.
#[test]
fn schema_ids_are_frozen() {
    // each schema's constant, beside the value it was frozen at
    let frozen: [(&str, u64, u64); 4] = [
        // an ephemeral sorted table alone
        (
            "base id",
            base::WireClient::SCHEMA_ID,
            14_547_850_893_590_236_576,
        ),
        // the same table answering a projection
        (
            "projected id",
            projected::WireClient::SCHEMA_ID,
            6_344_793_074_163_963_225,
        ),
        // persistent tables of both kinds, a projection, a composite key and an ephemeral table
        (
            "persistent id",
            persistent::MediaClient::SCHEMA_ID,
            6_197_521_166_136_834_119,
        ),
        // and its fingerprint, which also folds the client lane's version: moved by F93, which
        // took the client lane to 5 when every query was archived behind a box, and by item 453,
        // which took it to 6 when every query came to name its key, every id above unmoved
        (
            "persistent fingerprint",
            persistent::MediaClient::SCHEMA_FINGERPRINT,
            17_611_969_597_580_890_430,
        ),
    ];
    // every constant that moved, so one run names all of them
    let moved: Vec<String> = frozen
        .iter()
        .filter(|(_, now, then)| now != then)
        .map(|(name, now, then)| format!("{name}: {now} (frozen at {then})"))
        .collect();
    assert!(moved.is_empty(), "schema constants moved: {moved:#?}");
}

/// A schema is fingerprinted as something other than the value it started from
///
/// A constant that came out as the seed, or as zero, would mean the fold never ran, and every
/// schema in the world would agree with every other one.
#[test]
fn a_fingerprint_is_not_the_value_it_started_from() {
    // walk every schema in this file
    for schema in [
        base::WireClient::SCHEMA_FINGERPRINT,
        added_field::WireClient::SCHEMA_FINGERPRINT,
        reordered::WireClient::SCHEMA_FINGERPRINT,
        projected::WireClient::SCHEMA_FINGERPRINT,
    ] {
        assert_ne!(schema, 0, "a schema fingerprinted as zero");
        assert_ne!(
            schema,
            fingerprint::SEED,
            "a schema fingerprinted as the seed, so nothing was folded in"
        );
    }
}

/// A row with one more field fingerprints differently
#[test]
fn an_added_field_changes_the_schema_fingerprint() {
    // the two rows differ only in that the second has a field the first does not
    assert_ne!(
        <base::Row as TableSchemaSupport>::SCHEMA_FINGERPRINT,
        <added_field::Row as TableSchemaSupport>::SCHEMA_FINGERPRINT,
        "a row that gained a field fingerprinted the same"
    );
    // and the schemas holding them differ for the same reason
    assert_ne!(
        base::WireClient::SCHEMA_FINGERPRINT,
        added_field::WireClient::SCHEMA_FINGERPRINT,
        "a schema whose row gained a field fingerprinted the same"
    );
}

/// The same fields in a different order fingerprint differently
///
/// This is the case that motivates the whole exchange. Both peers archive the same field names and
/// the same types, so nothing about either archive is malformed and `bytecheck` has nothing to
/// object to — the bytes are simply read back as the wrong fields.
#[test]
fn a_reordered_row_changes_the_schema_fingerprint() {
    assert_ne!(
        <base::Row as TableSchemaSupport>::SCHEMA_FINGERPRINT,
        <reordered::Row as TableSchemaSupport>::SCHEMA_FINGERPRINT,
        "a row whose fields were reordered fingerprinted the same"
    );
    assert_ne!(
        base::WireClient::SCHEMA_FINGERPRINT,
        reordered::WireClient::SCHEMA_FINGERPRINT,
        "a schema whose row was reordered fingerprinted the same"
    );
}

/// A projection declared on a table changes the schema fingerprint
///
/// The two schemas hold a table that fingerprints identically, which is what makes this test about
/// the projection and nothing else. They still have to disagree, because a projection adds a
/// variant to the generated response kinds enum and an archived enum's discriminants are wire
/// state.
#[test]
fn a_declared_projection_changes_the_schema_fingerprint() {
    // the tables are the same down to their constants, so nothing below is about the row
    assert_eq!(
        <base::Row as TableSchemaSupport>::SCHEMA_FINGERPRINT,
        <projected::Row as TableSchemaSupport>::SCHEMA_FINGERPRINT,
        "two identically declared rows fingerprinted differently"
    );
    assert_ne!(
        base::WireClient::SCHEMA_FINGERPRINT,
        projected::WireClient::SCHEMA_FINGERPRINT,
        "declaring a projection left the schema fingerprint where it was"
    );
}

/// A whole row is fingerprinted as the table it is
///
/// Every row is the identity projection of itself, and that projection borrows its table's
/// constant rather than folding the same fields a second time. If the two ever disagreed, a row
/// and its own projection would describe different schemas.
#[test]
fn the_identity_projection_borrows_its_tables_fingerprint() {
    assert_eq!(
        <base::Row as ShoalProjection>::SCHEMA_FINGERPRINT,
        <base::Row as TableSchemaSupport>::SCHEMA_FINGERPRINT
    );
}

/// A projection of a row fingerprints as something other than the row
#[test]
fn a_projection_does_not_fingerprint_as_its_row() {
    assert_ne!(
        <projected::RowKeys as ShoalProjection>::SCHEMA_FINGERPRINT,
        <projected::Row as ShoalProjection>::SCHEMA_FINGERPRINT,
        "a projection that drops a field fingerprinted as the whole row"
    );
}

/// The structural schema id is the fingerprint with the protocol version left out
///
/// Two nodes compare the id beside the wire versions they read
/// ([F38](../../docs/src/features/inter-node-transport.md)), so it has to move with the schema
/// and only with the schema. This pins both halves: the id is a real fold that differs from the
/// fingerprint, and every schema change the fingerprint sees, the id sees too.
#[test]
fn the_schema_id_is_the_fingerprint_without_the_version() {
    // the id is neither empty nor the fingerprint, because the fingerprint mixes the version
    assert_ne!(base::WireClient::SCHEMA_ID, 0);
    assert_ne!(base::WireClient::SCHEMA_ID, fingerprint::SEED);
    assert_ne!(
        base::WireClient::SCHEMA_ID,
        base::WireClient::SCHEMA_FINGERPRINT
    );
    // and it is exactly the same walk, with one mix taken out: replaying the fingerprint's walk
    // from the id's seed position reproduces neither, so the check is on the structure it sees
    let ids = [
        base::WireClient::SCHEMA_ID,
        added_field::WireClient::SCHEMA_ID,
        reordered::WireClient::SCHEMA_ID,
        projected::WireClient::SCHEMA_ID,
    ];
    for (i, a) in ids.iter().enumerate() {
        for (j, b) in ids.iter().enumerate() {
            assert_eq!(
                i == j,
                a == b,
                "schemas {i} and {j} disagree with their ids"
            );
        }
    }
}

/// A table's identity is the hash of its name, so it survives a reorder and differs by name
///
/// The schema id and the fingerprint move when a row is reordered; a table identity must not,
/// since it is what the control plane records a placement under and what P2 of the protocol
/// contract calls stable schema metadata. The reordered schema above is the same table under
/// the same name, so it has the same identity; a second table in one schema has another.
#[test]
fn table_ids_are_stable_across_a_reorder_and_distinct_by_name() {
    use shoal::shared::identity::TableId;
    use shoal::shared::traits::TableNameSupport;
    // the base and the reordered schema name one table the same way
    let base = <base::WireClient as QuerySupport>::table_ids();
    let reordered = <reordered::WireClient as QuerySupport>::table_ids();
    assert_eq!(base, reordered);
    assert_eq!(base.len(), 1);
    assert_eq!(base[0].0, "Row");
    // the identity is the hash of that name, from either side of the trait
    assert_eq!(base[0].1, TableId::of("Row"));
    assert_eq!(base::WireTableNames::Row.table_id(), TableId::of("Row"));
    // and a different name is a different identity, while the schema id still moved
    assert_ne!(TableId::of("Row"), TableId::of("Rows"));
    // the ids are frozen: a stream on disk is named by one, so a change to the hash or its seed
    // is a change to what every persisted table is called (F39)
    assert_eq!(
        TableId::of("Row").0,
        9_298_178_980_900_292_585,
        "TableId::of(\"Row\") moved"
    );
    assert_eq!(
        TableId::of("Note").0,
        5_620_453_994_926_889_807,
        "TableId::of(\"Note\") moved"
    );
    assert_ne!(
        <base::WireClient as QuerySupport>::SCHEMA_ID,
        <reordered::WireClient as QuerySupport>::SCHEMA_ID
    );
}

/// Opting a table in to datasets changes nothing either peer compares
///
/// `dataset` is read by the derive and nowhere else: a benchmark client built with it attaches
/// to a cluster whose node was built without it, so it must never reach the fingerprint, the
/// schema id or a table's identity (F66).
#[test]
fn opting_in_to_datasets_moves_no_fingerprint() {
    // the database's fingerprint and id are unchanged
    assert_eq!(
        base::WireClient::SCHEMA_FINGERPRINT,
        dataset_opted::WireClient::SCHEMA_FINGERPRINT,
        "opting in to datasets moved the schema fingerprint"
    );
    assert_eq!(
        <base::WireClient as QuerySupport>::SCHEMA_ID,
        <dataset_opted::WireClient as QuerySupport>::SCHEMA_ID,
        "opting in to datasets moved the schema id"
    );
    // and so is the row's own
    assert_eq!(
        <base::Row as TableSchemaSupport>::SCHEMA_FINGERPRINT,
        <dataset_opted::Row as TableSchemaSupport>::SCHEMA_FINGERPRINT,
        "opting in to datasets moved the row's fingerprint"
    );
}

/// Marking a field to aggregate changes nothing either peer compares
///
/// A term names its field by its position, which the row's fingerprint already pins, so a client built
/// with a field marked reads a node built without it, which refuses the field by name (F156).
#[test]
fn marking_a_field_to_aggregate_moves_no_fingerprint() {
    use shoal::aggregates::{AggregateFields, AggregateKind};
    // the database's fingerprint and id are unchanged
    assert_eq!(
        counted::TallyClient::SCHEMA_FINGERPRINT,
        counted_aggregate::TallyClient::SCHEMA_FINGERPRINT,
        "marking a field to aggregate moved the schema fingerprint"
    );
    assert_eq!(
        <counted::TallyClient as QuerySupport>::SCHEMA_ID,
        <counted_aggregate::TallyClient as QuerySupport>::SCHEMA_ID,
        "marking a field to aggregate moved the schema id"
    );
    // and so is the row's own
    assert_eq!(
        <counted::Row as TableSchemaSupport>::SCHEMA_FINGERPRINT,
        <counted_aggregate::Row as TableSchemaSupport>::SCHEMA_FINGERPRINT,
        "marking a field to aggregate moved the row's fingerprint"
    );
    // each marked field is named by its place among every field, and is the kind its type is
    assert_eq!(counted_aggregate::RowAggregate::Count.position(), 1);
    assert_eq!(counted_aggregate::RowAggregate::Measure.position(), 2);
    assert_eq!(counted_aggregate::RowAggregate::Measure.kind(), AggregateKind::Float(64));
    assert_eq!(counted_aggregate::RowAggregate::from_position(0), None);
    assert_eq!(
        <counted_aggregate::Row as shoal::traits::ShoalTableSupport>::aggregate_kind(1),
        Some(AggregateKind::Unsigned(32))
    );
    // and a row with none marked aggregates nothing
    assert_eq!(<counted::Row as shoal::traits::ShoalTableSupport>::aggregate_kind(1), None);
}

/// A schema that appends a table holds the schema it extends in its lineage
///
/// The lineage is what a rolling addition is judged by (F93): each element is the schema's id
/// after one more of its fields, so the last is the id itself, and a schema whose fields extend
/// another's has the other's lineage as its prefix. Both the structural id's lineage and the
/// fingerprint's hold this.
#[test]
fn an_appended_table_extends_the_lineage() {
    use shoal::shared::lineage;
    // the two lineages, structural and fingerprint, of the base and the appended build
    let base = <base::WireClient as QuerySupport>::SCHEMA_LINEAGE;
    let appended = <appended::WireClient as QuerySupport>::SCHEMA_LINEAGE;
    let base_prints = <base::WireClient as QuerySupport>::FINGERPRINT_LINEAGE;
    let appended_prints = <appended::WireClient as QuerySupport>::FINGERPRINT_LINEAGE;
    // one element a field, the last the id itself
    assert_eq!(base.len(), 1);
    assert_eq!(appended.len(), 2);
    assert_eq!(*base.last().unwrap(), <base::WireClient as QuerySupport>::SCHEMA_ID);
    assert_eq!(*appended.last().unwrap(), <appended::WireClient as QuerySupport>::SCHEMA_ID);
    assert_eq!(*base_prints.last().unwrap(), base::WireClient::SCHEMA_FINGERPRINT);
    assert_eq!(
        *appended_prints.last().unwrap(),
        appended::WireClient::SCHEMA_FINGERPRINT
    );
    // the base is where the appended build began, and the two are judged an append either way
    assert_eq!(&appended[..1], base);
    assert_eq!(&appended_prints[..1], base_prints);
    assert!(lineage::compatible(base, appended));
    assert!(lineage::compatible(appended, base));
    assert!(lineage::holds(appended, <base::WireClient as QuerySupport>::SCHEMA_ID));
    assert!(!lineage::holds(base, <appended::WireClient as QuerySupport>::SCHEMA_ID));
}

/// A schema whose row changed is another lineage, however small the change
///
/// An append is the one change made rolling; a field added to a row or a row reordered is a new
/// cluster and a restore, Q10's rule, so neither may pass for one.
#[test]
fn a_changed_row_is_another_lineage() {
    use shoal::shared::lineage;
    let base = <base::WireClient as QuerySupport>::SCHEMA_LINEAGE;
    for (name, other) in [
        ("added field", <added_field::WireClient as QuerySupport>::SCHEMA_LINEAGE),
        ("reordered", <reordered::WireClient as QuerySupport>::SCHEMA_LINEAGE),
        ("projected", <projected::WireClient as QuerySupport>::SCHEMA_LINEAGE),
    ] {
        assert!(!lineage::compatible(base, other), "{name} passed for an append");
    }
}

/// A table two builds share fingerprints the same in both, and a changed row does not
///
/// A snapshot's install, a scrub's digest and a backup's file are judged by the table's own
/// fingerprint since F93, so that copies of one table on two builds of a schema agree.
#[test]
fn a_shared_table_fingerprints_the_same_in_both_builds() {
    // the base table, as the base build and the appended build each fingerprint it
    let in_base = <base::WireClient as QuerySupport>::table_fingerprint("Row");
    let in_appended = <appended::WireClient as QuerySupport>::table_fingerprint("Row");
    assert!(in_base.is_some());
    assert_eq!(in_base, in_appended);
    // the appended table is the appended build's alone
    assert!(<appended::WireClient as QuerySupport>::table_fingerprint("Wide").is_some());
    assert_eq!(<base::WireClient as QuerySupport>::table_fingerprint("Wide"), None);
    // a row that gained a field and a table that answers a projection are other tables
    assert_ne!(
        in_base,
        <added_field::WireClient as QuerySupport>::table_fingerprint("Row")
    );
    assert_ne!(
        in_base,
        <projected::WireClient as QuerySupport>::table_fingerprint("Row")
    );
    // and the list names every table in the order the schema serves them
    let names: Vec<&str> = <appended::WireClient as QuerySupport>::table_fingerprints()
        .iter()
        .map(|(name, _)| *name)
        .collect();
    assert_eq!(names, ["Row", "Wide"]);
}

/// A bundle either build writes of the table they share reads under the other
///
/// Every query is archived behind a box (F93), so the appended table's far wider row moves no
/// query of a bundle: the shorter build reads the longer one's bundle of the base table, forwards
/// included, and refuses only a query of the table it lacks, as a query it cannot validate and
/// never as one it misreads.
#[test]
fn a_bundle_reads_across_an_append() {
    use shoal::shared::queries::Queries;
    // a bundle of two inserts into the shared table, written by each build
    let base_row = |sort: &str| base::Row {
        partition_key: "p".to_owned(),
        sort_key: sort.to_owned(),
        data: "d".to_owned(),
    };
    let appended_row = |sort: &str| appended::Row {
        partition_key: "p".to_owned(),
        sort_key: sort.to_owned(),
        data: "d".to_owned(),
    };
    let from_base = Queries::<base::WireClient>::default()
        .add(base_row("a"))
        .add(base_row("b"));
    let mut from_appended = Queries::<appended::WireClient>::default()
        .add(appended_row("a"))
        .add(appended_row("b"));
    // one bundle id for both, which is the only thing either build mints at random
    from_appended.id = from_base.id;
    let from_base = rkyv::to_bytes::<rkyv::rancor::Error>(&from_base).expect("a bundle archives");
    let from_appended =
        rkyv::to_bytes::<rkyv::rancor::Error>(&from_appended).expect("a bundle archives");
    // the two builds write the same bytes for the same queries of the shared table
    assert_eq!(from_base.as_slice(), from_appended.as_slice());
    // and each reads the other's
    let read = Queries::<appended::WireClient>::access(&from_base).expect("the longer reads it");
    assert_eq!(read.queries.len(), 2);
    assert!(matches!(read.queries[1], appended::ArchivedWireQueryKinds::Row(_)));
    let read = Queries::<base::WireClient>::access(&from_appended).expect("the shorter reads it");
    assert_eq!(read.queries.len(), 2);
    // a query of the appended table is one the shorter build cannot validate
    let wide = appended::Wide {
        id: 1,
        a: 2,
        b: 3,
        c: 4,
        d: 5,
        e: 6,
        f: 7,
        g: 8,
        h: 9,
    };
    let mixed = Queries::<appended::WireClient>::default()
        .add(appended_row("a"))
        .add(wide);
    let mixed = rkyv::to_bytes::<rkyv::rancor::Error>(&mixed).expect("a bundle archives");
    assert!(Queries::<base::WireClient>::access(&mixed).is_err());
    assert!(Queries::<appended::WireClient>::access(&mixed).is_ok());
}
