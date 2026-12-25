//! The client half of `#[shoal::db]` is complete, in a crate with no engine
//!
//! That this crate compiles at all is the structural half of the check. These are the
//! behavioural half: each one touches a different emission, so a `db(client)` that silently
//! skipped one more than it meant to cannot pass by producing nothing.
//!
//! None of it needs a server, and none of it can start one - `shoal::ShoalPool` does not exist
//! in this build.

use shoal::traits::{QuerySupport, RkyvSupport, ShoalQuerySupport};

use shoal_client_check::{CheckDbClient, CheckDbQueryKinds, Movie, Posters, Release};

/// A schema parses SHQL with no server anywhere in the process
///
/// Exercises the `parse` arm of the generated `QuerySupport` impl, which is the largest single
/// emission the client half keeps.
#[test]
fn a_schema_parses_shql_without_a_server() {
    // parse a get against the unsorted table
    let query = <CheckDbClient as QuerySupport>::parse("SELECT * FROM Movie WHERE id = 1;")
        .expect("a well formed select parses");
    // it came back as the variant naming the table it selected from
    assert!(matches!(query, CheckDbQueryKinds::Movie(_)));
}

/// A malformed query is refused rather than accepted
///
/// The error type is `ShqlParseError`, which lives in the protocol crate - a client that could
/// not name its own parse failures would not be much of a client.
#[test]
fn a_malformed_query_is_refused() {
    // a table nobody declared cannot be selected from
    let failed = <CheckDbClient as QuerySupport>::parse("SELECT * FROM Nonexistent WHERE id = 1;");
    assert!(failed.is_err(), "an unknown table parsed");
}

/// A query round trips through the wire format inside a crate with no runtime
///
/// Serialize, access and read the id back out, which is every step the client takes before a
/// socket is involved. Exercises `RkyvSupport` and `ShoalQuerySupport::response_query_id`'s
/// sibling machinery on the query side.
#[test]
fn a_query_round_trips_through_the_wire_format() {
    // build a query the same way the parser does
    let query = <CheckDbClient as QuerySupport>::parse("SELECT * FROM Movie WHERE id = 7;")
        .expect("a well formed select parses");
    // put it on the wire
    let bytes = RkyvSupport::serialize(&query).expect("a query this test built archives");
    assert!(!bytes.is_empty(), "a query serialized to nothing");
    // and read it back, which is a validating access rather than a cast - this is the step that
    // would fail if the archived layout and the reader disagreed across the new crate boundary
    <CheckDbQueryKinds as RkyvSupport>::access(&bytes)
        .expect("what we just serialized is readable");
    // and the query still knows which partition it asked for
    assert_eq!(query.partition_keys().len(), 1);
}

/// Every table and projection the schema declared is named
///
/// Exercises `table_names` and `projection_names`, and so the `TableNames` enum and the
/// projection enums, which are separate emissions from the client struct.
#[test]
fn every_table_and_projection_is_named() {
    // every table is named, in field order, a bucket's two in its place
    assert_eq!(
        <CheckDbClient as QuerySupport>::table_names(),
        &[
            "Movie",
            "MovieByKeyword",
            "Release",
            "PostersObjectMeta",
            "PostersStripeMeta"
        ]
    );
    // and the projection declared on the first of them is named against the table it projects
    let projections = <CheckDbClient as QuerySupport>::projection_names();
    assert!(
        projections.contains(&("MovieTitle", "Movie")),
        "the projection was not named: {projections:?}"
    );
}

/// The schema fingerprint is a real constant
///
/// Exercises `traits/fingerprint.rs`, which is the only emission that reaches into
/// `shoal::shared::protocol` - so this is what fails if the protocol paths are wrong in a client
/// build specifically.
#[test]
fn the_fingerprint_is_a_constant() {
    // a fingerprint of zero would mean nothing was mixed in
    assert_ne!(<CheckDbClient as QuerySupport>::SCHEMA_FINGERPRINT, 0);
}

/// The client half's schema id and fingerprint are frozen
///
/// The server half of a schema is checked by `shoal/tests/fingerprint.rs`; this is the same pin
/// taken from a crate that never sees the server half, so a change to how the client half walks
/// a schema is caught where it is built. Taken before the macro was refactored for buckets, which
/// moved neither value, taken again when CheckDb declared its bucket, which moved both (F79),
/// again when a bucket's stripe row gained its placement claim, what its commit changed and the
/// label it named before, which moved both (F88), again when it gained its owner (F92), and again
/// when it gained `lost` and the client wire moved to 5, which boxed the query enum's payloads (F93), and again when the
/// client wire moved to 6, every query naming its key beside its identity, which moved the fingerprint alone (item 453).
#[test]
fn the_client_halfs_ids_are_frozen() {
    // the structural id two nodes compare
    assert_eq!(
        <CheckDbClient as QuerySupport>::SCHEMA_ID,
        769_059_900_263_589_675,
        "CheckDb's schema id moved"
    );
    // and the fingerprint a client's hello carries
    assert_eq!(
        <CheckDbClient as QuerySupport>::SCHEMA_FINGERPRINT,
        736_783_212_071_324_584,
        "CheckDb's fingerprint moved"
    );
}

/// A schema with a bucket compiles, generates its tables and ids, and needs no engine
///
/// S2's `client_half_with_a_bucket_links_no_engine`. That this crate builds at all with a bucket
/// in its schema is the structural half, and `cargo check -p shoal-client-check
/// --no-default-features` is the stronger form, since it links nothing a workspace build unifies
/// in. This is the behavioural half: the bucket's name and identity, its two generated tables and
/// theirs, and SHQL refusing both by name, all in a build with no engine
/// ([F79](../../docs/src/features/bucket-schema.md)).
#[test]
fn client_half_with_a_bucket_links_no_engine() {
    use shoal::shared::identity::{BucketId, TableId};
    use shoal::shared::objects::BucketRows;
    use shoal::shared::traits::{BucketNameSupport, TableNameSupport};
    use shoal_client_check::{CheckDbBuckets, CheckDbTableNames, PostersStripeMeta};
    // the bucket is named after its marker, and identified by the hash of that name
    assert!(<CheckDbClient as QuerySupport>::HAS_BUCKETS);
    assert_eq!(
        <CheckDbClient as QuerySupport>::bucket_names(),
        &["Posters"]
    );
    assert_eq!(
        <CheckDbClient as QuerySupport>::bucket_ids(),
        vec![("Posters", BucketId::of("Posters"))]
    );
    assert_eq!(<Posters as BucketRows>::NAME, "Posters");
    assert_eq!(<Posters as BucketRows>::id(), BucketId::of("Posters"));
    assert_eq!(CheckDbBuckets::Posters.bucket_id(), BucketId::of("Posters"));
    assert_eq!(CheckDbBuckets::Posters.to_string(), "Posters");
    // its two tables are generated, each identified as any table is, and each says its bucket
    assert_eq!(
        <CheckDbClient as QuerySupport>::generated_tables(),
        &[
            ("PostersObjectMeta", "Posters"),
            ("PostersStripeMeta", "Posters")
        ]
    );
    assert_eq!(
        CheckDbTableNames::PostersObjectMeta.table_id(),
        TableId::of("PostersObjectMeta")
    );
    assert_eq!(
        CheckDbTableNames::PostersStripeMeta.bucket(),
        Some("Posters")
    );
    assert_eq!(CheckDbTableNames::Movie.bucket(), None);
    // a grant can name the declared tables and the bucket, and never a generated table
    let served = <CheckDbClient as QuerySupport>::served();
    assert_eq!(served.tables, ["Movie", "MovieByKeyword", "Release"]);
    assert_eq!(served.buckets, ["Posters"]);
    // the generated rows are real rows: one hashes its own three field key
    use shoal::traits::PartitionKeySupport;
    let stripe = PostersStripeMeta {
        consumer: 1,
        object: 2,
        stripe: 3,
        sequence: 0,
        labels: Vec::new(),
        length: 0,
        stamp: 0,
        fence: 0,
        tombstone: false,
        lost: false,
        pending: None,
        placement_epoch: 0,
        changed: Default::default(),
        prior: Default::default(),
        owner: 0,
    };
    assert_eq!(
        stripe.get_partition_key(),
        PostersStripeMeta::get_partition_key_from_values(&(1, 2, 3))
    );
    // and SHQL refuses both by name, saying they are the bucket's, never "unknown table"
    for table in ["PostersObjectMeta", "PostersStripeMeta"] {
        let refused = <CheckDbClient as QuerySupport>::parse(&format!(
            "SELECT * FROM {table} WHERE key = 1;"
        ))
        .expect_err("a query of a bucket's table parsed");
        let message = refused.to_string();
        assert!(
            message.contains("bucket Posters generated"),
            "{table} was refused as something else: {message}"
        );
        // and the table's name alone is blamed, by a scan as by a select (item 49)
        let scan = format!("SCAN {table}");
        let scanned = <CheckDbClient as QuerySupport>::parse_scan(&scan).expect_err("a scan of a bucket's table parsed");
        for error in [refused, scanned] {
            assert_eq!(&error.input[error.start..error.end], table, "{message}");
        }
    }
    // a bucket's tables are no benchmark's to load or drive
    use shoal::shared::dataset::DatasetSupport;
    let datasets: Vec<&str> = <CheckDbClient as DatasetSupport>::dataset_tables()
        .iter()
        .map(|(name, _)| *name)
        .collect();
    assert_eq!(datasets, ["Movie", "MovieByKeyword", "Release"]);
}

/// A row's fields can be described without a server
///
/// Exercises `TableSchemaSupport`, which is what the shql completion and the type validator are
/// built on, and which a TUI needs before it has connected to anything.
#[test]
fn a_tables_fields_are_described() {
    // the unsorted table describes the four fields it declared
    let fields = <CheckDbClient as QuerySupport>::table_fields("Movie")
        .expect("a declared table describes itself");
    let names: Vec<&str> = fields.iter().map(|field| field.name).collect();
    assert!(
        names.contains(&"id"),
        "the partition key is missing: {names:?}"
    );
    assert!(names.contains(&"title"), "a filter is missing: {names:?}");
    // and a table nobody declared describes nothing
    assert!(<CheckDbClient as QuerySupport>::table_fields("Nonexistent").is_none());
}

/// Every column says all it was declared to do and its type, with no engine
///
/// Reverted, a client can find neither an update field nor an aggregate one, nor any column's type.
#[test]
fn a_tables_columns_name_every_role_and_type() {
    use shoal::shared::queries::parser::ColumnRole::{Aggregate, Filter, Partition, Sort, Update};
    use shoal_client_check::ColumnCheckDbClient;
    // each column as its name, its roles, its type and whether it is optional
    let columns = <ColumnCheckDbClient as QuerySupport>::table_columns("Screening")
        .expect("a declared table describes its columns");
    let found: Vec<_> = columns
        .iter()
        .map(|column| (column.name, column.roles, column.type_name.as_str(), column.optional))
        .collect();
    // an option and a time each report their type's name, and a field with no role has none
    let expected: [(&str, &[_], &str, bool); 6] = [
        ("cinema", &[Partition], "u64", false),
        ("starts", &[Sort], "UtcDateTime", false),
        ("subtitle", &[Filter, Update], "String", true),
        ("ended", &[Update], "UtcDateTime", true),
        ("sold", &[Aggregate], "u32", false),
        ("note", &[], "String", false),
    ];
    assert_eq!(found, expected);
    // one role of several is found by asking for it
    assert!(columns[2].has_role(Update) && !columns[2].has_role(Aggregate));
    // and a table nobody declared has no columns
    assert!(<ColumnCheckDbClient as QuerySupport>::table_columns("Nonexistent").is_none());
}

/// A declared order's columns say how each takes part in it (F163)
#[test]
fn a_declared_orders_columns_name_their_part_in_it() {
    use shoal::shared::queries::parser::ColumnRole::{Cover, Order, Partition, Place};
    use shoal_client_check::OrderCheckDbClient;
    // the sensor places, the day orders newest first, and an entry covers the value
    let columns = <OrderCheckDbClient as QuerySupport>::table_columns("Reading")
        .expect("a declared table describes its columns");
    let roles: Vec<_> = columns.iter().map(|column| (column.name, column.roles)).collect();
    let expected: [(&str, &[_]); 3] = [
        ("sensor", &[Partition, Place]),
        ("day", &[Partition, Order { descending: true }]),
        ("value", &[Cover]),
    ];
    assert_eq!(roles, expected);
}

/// A where clause names no update field, and says so with no engine (item 28)
#[test]
fn a_where_refuses_an_update_field_by_its_role() {
    use shoal_client_check::ColumnCheckDbClient;
    // each field a where clause may not name, and what it is refused as
    for (field, why) in [
        ("ended", "'ended' is an update field of Screening"),
        ("sold", "'sold' is an aggregate field of Screening"),
        ("note", "'note' is a field of Screening with no role"),
        ("nope", "Unknown field 'nope'"),
    ] {
        let query = format!("SELECT * FROM Screening WHERE cinema = 1 AND {field} = 1;");
        let message = <ColumnCheckDbClient as QuerySupport>::parse(&query)
            .expect_err("a field with no part in a query was named in one")
            .to_string();
        assert!(message.contains(why), "{field} was refused as something else: {message}");
        // and only what a where clause may name is listed
        assert!(message.contains(r#"["cinema", "starts", "subtitle"]"#), "{message}");
    }
}

/// A row still hashes its own partition key
///
/// This is `PartitionKeySupport`, which is why `gxhash` cannot be gated behind the engine: a
/// client works out which partition a row belongs to without asking anybody.
#[test]
fn a_row_hashes_its_own_partition_key() {
    use shoal::traits::PartitionKeySupport;
    // two rows with the same partition key hash to the same partition
    let first = Movie {
        id: 42,
        title: "one".to_string(),
        watched: false,
        data: String::new(),
    };
    let second = Movie {
        id: 42,
        title: "another".to_string(),
        watched: true,
        data: "different".to_string(),
    };
    assert_eq!(first.get_partition_key(), second.get_partition_key());
    // and a different key lands somewhere else
    let third = Movie {
        id: 43,
        ..first.clone()
    };
    assert_ne!(first.get_partition_key(), third.get_partition_key());
}

/// A row keyed by several fields hashes to the partition its key's values name
///
/// The row is hashed field by field and the key as a tuple, and the client hashes both: a row to
/// learn where it is going, and a key to learn where to read it from. The two have to agree, and
/// this is the client build of that check
/// ([Resolved #92, #198](../../docs/src/appendix/resolved/composite-partition-key.md)).
#[test]
fn a_composite_key_hashes_the_same_from_a_row_and_from_its_values() {
    use shoal::traits::PartitionKeySupport;
    // a row and the tuple of its three key fields
    let row = Release {
        year: 1999,
        month: 3,
        id: 603,
        title: "The Matrix".to_string(),
    };
    assert_eq!(
        row.get_partition_key(),
        Release::get_partition_key_from_values(&(1999, 3, 603))
    );
    // and the same values in another order are another partition
    assert_ne!(
        row.get_partition_key(),
        Release::get_partition_key_from_values(&(603, 3, 1999))
    );
}

/// SHQL names a composite partition key by its fields, and binds to the query a typed get builds
///
/// No literal is a tuple, so each field is named by a clause of its own and the table's derive
/// builds the keys from them, in the order the fields are declared
/// ([Resolved #41](../../docs/src/appendix/resolved/shql-composite-partition-key.md)). The two
/// queries are compared as they go on the wire, so the keys, their hashes, their names and their
/// order are all held to the typed get's.
#[test]
fn shql_reads_a_composite_key() {
    use shoal_client_check::{ReleaseGet, SeatGet, WriteCheckDbClient, WriteCheckDbQueryKinds};
    /// Check that a statement binds to the get of these releases, in this order
    fn reads(statement: &str, keys: Vec<(u64, u64, u64)>) {
        let parsed = CheckDbClient::parse(statement)
            .unwrap_or_else(|error| panic!("'{statement}' was refused: {}", error.message));
        let typed = CheckDbQueryKinds::from(ReleaseGet::new(keys));
        assert_eq!(
            RkyvSupport::serialize(&parsed).expect("a parsed get archives").as_slice(),
            RkyvSupport::serialize(&typed).expect("a typed get archives").as_slice(),
            "'{statement}' bound to {parsed:?}"
        );
    }
    // a point on every field is one key, whatever order they are written in
    reads("SELECT * FROM Release WHERE year = 1999 AND month = 3 AND id = 603", vec![(1999, 3, 603)]);
    reads("SELECT * FROM Release WHERE id = 603 AND year = 1999 AND month = 3", vec![(1999, 3, 603)]);
    // sets are crossed in declaration order, the last field first to move and each set as written
    reads(
        "SELECT * FROM Release WHERE id IN (604, 603) AND year = 1999 AND month IN (3, 4)",
        vec![(1999, 3, 604), (1999, 3, 603), (1999, 4, 604), (1999, 4, 603)],
    );
    // and an OR of one field is the same set as an IN of it
    reads(
        "SELECT * FROM Release WHERE year = 1999 OR year = 2003 AND month = 3 AND id = 603",
        vec![(1999, 3, 603), (2003, 3, 603)],
    );
    // a sorted table's partition key is named beside its sort key, two types in one key
    let parsed = WriteCheckDbClient::parse(
        "SELECT * FROM Seat WHERE screen IN (2, 1) AND cinema = 7 AND row = 'c' AND number = 3 LIMIT 4",
    )
    .expect("a composite partition key and sort key parse together");
    let mut typed = SeatGet::new(vec![(7, 2), (7, 1)]).sort_keys(vec![("c".to_owned(), 3)]);
    typed.limit = Some(4);
    let typed = WriteCheckDbQueryKinds::from(typed);
    assert_eq!(
        RkyvSupport::serialize(&parsed).expect("a parsed get archives").as_slice(),
        RkyvSupport::serialize(&typed).expect("a typed get archives").as_slice(),
        "bound to {parsed:?}"
    );
}

/// A composite partition key named in part is refused naming every field it lacks, as is a range on
/// one of its fields and more keys than one query may name
///
/// A partition is found by the hash of its whole key, so a key missing a field names none
/// ([Resolved #41](../../docs/src/appendix/resolved/shql-composite-partition-key.md)).
#[test]
fn shql_refuses_a_composite_key_named_in_part() {
    use shoal::shared::queries::parser::PARTITION_KEY_PRODUCT_LIMIT;
    /// Why a statement was refused, and the part of it that was blamed
    fn refused(statement: &str) -> (String, String) {
        let error = CheckDbClient::parse(statement).expect_err("the statement bound");
        (error.message, statement[error.start..error.end].to_owned())
    }
    // one field left out, whichever it is, the clause that named part of the key blamed
    let (message, blamed) = refused("SELECT * FROM Release WHERE year = 1999 AND id = 603");
    assert!(message.contains("'month' is part of the composite partition key (year, month, id)"), "{message}");
    assert_eq!(blamed, "year");
    // two left out are both named
    let (message, blamed) = refused("SELECT * FROM Release WHERE month = 3 AND title = 'The Matrix'");
    assert!(message.contains("'year', 'id' are part of the composite partition key"), "{message}");
    assert_eq!(blamed, "month");
    // and a query naming none is told what the key is
    let (message, blamed) = refused("SELECT * FROM Release WHERE title = 'The Matrix' LIMIT 3");
    assert!(message.contains("Missing partition key") && message.contains("(year, month, id)"), "{message}");
    // the clause that has to name it blamed, and no more of the query (item 49)
    assert_eq!(blamed, "WHERE title = 'The Matrix'");
    // a partition is found by its exact key, so no field of one is given a range
    let (message, blamed) = refused("SELECT * FROM Release WHERE year = 1999 AND month > 3 AND id = 603");
    assert!(message.contains("'month'") && message.contains("cannot be given a range"), "{message}");
    assert_eq!(blamed, "month");
    // a value its field cannot hold
    let (message, _) = refused("SELECT * FROM Release WHERE year = 'x' AND month = 3 AND id = 603");
    assert!(message.contains("'year'"), "{message}");
    // the keys are counted before any is built: as many as the bound are taken, and one more field value is not
    let wide = |ids: usize| {
        let list = |count: usize| (0..count).map(|id| id.to_string()).collect::<Vec<_>>().join(", ");
        format!("SELECT * FROM Release WHERE year = 1 AND month IN ({}) AND id IN ({})", list(100), list(ids))
    };
    let most = PARTITION_KEY_PRODUCT_LIMIT / 100;
    let bound = CheckDbClient::parse(&wide(most)).expect("as many keys as the bound parse");
    assert_eq!(bound.partition_keys().len(), PARTITION_KEY_PRODUCT_LIMIT);
    let (message, _) = refused(&wide(most + 1));
    assert!(message.contains(&format!("100 on 'month' by {} on 'id'", most + 1)), "{message}");
    assert!(message.contains(&PARTITION_KEY_PRODUCT_LIMIT.to_string()), "{message}");
}

/// A composite sort key whose first field is a time is named by SHQL in a client-only build, a
/// point a field, and the sets on each crossed into the keys they name together
///
/// Resolved #207 and #42 in a crate with no engine: the sort key is neither a `String` nor one
/// field, and its time is `shoal::time`'s, read from the RFC 3339 string chrono prints
/// ([F131](../../docs/src/features/time-types.md)).
#[test]
fn shql_names_a_composite_sort_key_of_a_time() {
    use shoal::shared::queries::{SortSelect, SortedQuery};
    use shoal::time::UtcDateTime;
    use shoal_client_check::{KeyCheckDbClient, KeyCheckDbQueryKinds};
    // one start time, on either of two screens
    let parsed = <KeyCheckDbClient as QuerySupport>::parse(
        "SELECT * FROM Showing WHERE cinema = 1 AND starts = '2026-11-05T19:30:00Z' AND screen IN (2, 1);",
    )
    .expect("a composite key of a time and a number parses");
    let KeyCheckDbQueryKinds::Showing(SortedQuery::Get(get)) = parsed else {
        panic!("a showing get parsed as {parsed:?}");
    };
    let SortSelect::Keys(mut keys) = get.sort_select else {
        panic!("a composite key bound to {:?}", get.sort_select);
    };
    keys.sort();
    // the time, read as chrono reads it, paired with each screen
    let starts: UtcDateTime =
        shoal::serde_json::from_value(shoal::serde_json::json!("2026-11-05T19:30:00Z"))
            .expect("a time reads from its string");
    assert_eq!(keys, vec![(starts, 1), (starts, 2)]);
}

/// A client reads its tables' partitions as a scan's answer carries them, with no engine linked
///
/// The table derives link each row to the layout its partitions archive as, and the reader is
/// `shoal-proto`'s alone ([F132](../../docs/src/features/whole-partitions-in-answers.md)): a
/// sorted and an unsorted table's partitions, built from the layouts as the engine archives its
/// own, read into their rows.
#[test]
fn a_client_reads_its_tables_partitions_without_an_engine() {
    use shoal::rkyv::util::AlignedVec;
    use shoal::shared::partitions::{
        MaybeRow, SortedPartitionLayout, UnsortedPartitionLayout, PARTITION_LAYOUT,
    };
    use shoal::shared::protocol::scan::{padding_of, ChunkHead, PageExpect, PageKeys, PartitionPage};
    use shoal_client_check::MovieByKeyword;
    use std::collections::BTreeMap;
    /// A body of one whole partition, and what its answer says of it
    fn body_of(root: &AlignedVec, rows: u32, key: u64) -> (AlignedVec, PageExpect<'static>) {
        let mut body = AlignedVec::new();
        body.extend_from_slice(&ChunkHead::partition(root.len() as u32, rows, key).encode());
        body.extend_from_slice(root);
        body.extend_from_slice(&[0u8; 16][..padding_of(root.len())]);
        let expect = PageExpect {
            layout: PARTITION_LAYOUT,
            body_len: body.len() as u64,
            chunks: 1,
            partitions: 1,
            rows,
            reached: Some(key),
            max_body: body.len() as u64,
            cut: false,
            keys: PageKeys::ANY,
        };
        (body, expect)
    }
    // an unsorted table's partition
    let movie = Movie {
        id: 1,
        title: "Heat".into(),
        watched: true,
        data: "1995".into(),
    };
    let root = shoal::rkyv::to_bytes::<shoal::rkyv::rancor::Error>(&UnsortedPartitionLayout {
        key: 11,
        row: MaybeRow::Row(movie.clone()),
        size: 0,
    })
    .unwrap();
    let (body, expect) = body_of(&root, 1, 11);
    let page = PartitionPage::<Movie>::read(body, &expect).expect("a client reads an unsorted partition");
    assert_eq!(page.into_rows().unwrap(), vec![movie]);
    // and a sorted one, its rows in sort order
    let rows: Vec<MovieByKeyword> = ["Alien", "Brazil"]
        .iter()
        .map(|title| MovieByKeyword {
            keyword: "dystopia".into(),
            title: (*title).into(),
            movie_id: title.len() as u64,
        })
        .collect();
    let tree: BTreeMap<String, MaybeRow<MovieByKeyword>> = rows
        .iter()
        .map(|row| (row.title.clone(), MaybeRow::Row(row.clone())))
        .collect();
    let root = shoal::rkyv::to_bytes::<shoal::rkyv::rancor::Error>(&SortedPartitionLayout {
        key: 12,
        rows: tree,
        size: 0,
        check_disk: false,
        tombstones: 0,
    })
    .unwrap();
    let (body, expect) = body_of(&root, 2, 12);
    let page = PartitionPage::<MovieByKeyword>::read(body, &expect).expect("a client reads a sorted partition");
    assert_eq!(page.into_rows().unwrap(), rows);
}

/// A table's scan is a get without keys: it carries the get's filter, limit and projection, is
/// typed by what its rows come back as, and archives as a spec its table reads back
///
/// The derive generates `MovieScan` beside `MovieGet`
/// ([F143](../../docs/src/features/scan-rows.md)), in a build with no engine.
#[test]
fn a_scan_struct_carries_a_gets_filter_and_projection() {
    use shoal::shared::identity::TableId;
    use shoal::shared::queries::ScanSpec;
    use shoal::shared::traits::ShoalProjection;
    use shoal_client_check::{MovieByKeywordScan, MovieFilter, MovieProjection, MovieScan, MovieTitle};
    // a scan of every row, whole: the only kind answered in partitions
    let plain = MovieScan::new();
    assert!(plain.spec().is_plain());
    assert_eq!(plain.limit, None);
    assert!(!plain.partitions && plain.clone().partitions().partitions);
    // a get's filter, built as a get's is, a limit, and one of the table's projections
    let filter = MovieFilter {
        title: Some(vec!["Alien".to_owned(), "Aliens".to_owned()]),
        ..Default::default()
    };
    let scan = MovieScan::new().filters(filter).limit(10).projection::<MovieTitle>();
    assert_eq!(scan.limit, Some(10));
    let spec = scan.spec();
    assert_eq!(spec.projection, MovieProjection::MovieTitle);
    assert_eq!(spec.projection, <MovieTitle as ShoalProjection>::PROJECTION);
    assert!(!spec.is_plain());
    // a filter alone, or a projection alone, is not plain either
    assert!(!MovieScan::new().projection::<MovieTitle>().spec().is_plain());
    let only_filter = MovieScan::new().filters(MovieFilter {
        watched: Some(vec![true]),
        ..Default::default()
    });
    assert!(!only_filter.spec().is_plain());
    // the spec archives, and its table reads it back as it was written
    let bytes = RkyvSupport::serialize(&spec).expect("a spec archives");
    let read = ScanSpec::<Movie>::read(&bytes).expect("a spec its table reads");
    assert_eq!(read.projection, MovieProjection::MovieTitle);
    let titles = read.filters.expect("a filter").title.expect("titles");
    assert_eq!(titles, vec!["Alien".to_owned(), "Aliens".to_owned()]);
    // bytes that are no spec of the table are refused by name, never read
    assert!(ScanSpec::<Movie>::read(&[]).is_err());
    assert!(ScanSpec::<Movie>::read(&[0xff; 40]).is_err());
    assert!(ScanSpec::<Movie>::read(&bytes[..bytes.len() - 1]).is_err());
    // the scan names its table, and a sorted table has one too
    assert_eq!(MovieScan::<Movie>::table(), TableId::of("Movie"));
    assert_eq!(MovieScan::<MovieTitle>::table_name(), "Movie");
    assert_eq!(MovieByKeywordScan::new().limit(3).limit, Some(3));
}

/// A scan's null tests are written past its table's spec, where a build that knows none refuses the page by name, and
/// a scan with none is written as it always was ([F180](../../docs/src/features/null-tests.md))
///
/// [`ScanSpec::read`](shoal::shared::queries::ScanSpec::read) is what a build before them reads a page's spec by.
#[test]
fn a_scans_null_tests_are_refused_by_a_build_that_knows_none() {
    use shoal::shared::queries::{NullTests, ScanSpec};
    use shoal::shared::traits::QuerySupport;
    use shoal_client_check::{
        ColumnCheckDbClient, FilmGroup, FilmScan, Screening, ScreeningFilter, ScreeningGroup, ScreeningScan, Seat, SeatGroup, SeatScan,
        WriteCheckDbClient,
    };
    // a scan with none is its archived spec and nothing else
    let plain = ScreeningScan::new();
    let archive = RkyvSupport::serialize(&plain.spec()).expect("a spec archives").to_vec();
    assert!(plain.is_plain());
    assert_eq!(plain.spec_bytes().unwrap(), archive);
    assert!(!NullTests::carried(&archive));
    // with some, beside a filter or not, the page is no spec of its table's to a build that knows none
    let filter = || ScreeningFilter { subtitle: Some(vec![Some("Extended".to_owned())]), ..Default::default() };
    for scan in [
        ScreeningScan::new().is_null(ScreeningGroup::Ended),
        ScreeningScan::new().is_not_null(ScreeningGroup::Ended).is_null(ScreeningGroup::Subtitle),
        ScreeningScan::new().filters(filter()).is_not_null(ScreeningGroup::Ended),
    ] {
        assert!(!scan.is_plain());
        let bytes = scan.spec_bytes().expect("its spec");
        assert_eq!(
            ScanSpec::<Screening>::read(&bytes).err(),
            Some("a scan's spec is not its table's filter and projection")
        );
        // and to this one it is that spec and those tests
        let (archive, nulls) = NullTests::split(&bytes).expect("its tests");
        assert_eq!(nulls, scan.nulls);
        let read = ScanSpec::<Screening>::read(archive).expect("its spec alone");
        assert_eq!(read.filters.is_some(), scan.filters.is_some());
    }
    let seat = SeatScan::new().is_null(SeatGroup::TakenBy).spec_bytes().expect("its spec");
    assert!(ScanSpec::<Seat>::read(&seat).is_err());
    // a statement writes what the typed scan does, of a field with a role or with none
    let spec = |query: &str| WriteCheckDbClient::parse_scan(query).unwrap_or_else(|error| panic!("{query}: {error}")).spec;
    let film = FilmScan::new().is_not_null(FilmGroup::Tagline).is_null(FilmGroup::Note);
    assert_eq!(spec("SCAN Film WHERE tagline IS NOT NULL AND note IS NULL"), film.spec_bytes().unwrap());
    assert_eq!(spec("SCAN Seat WHERE taken_by IS NULL"), seat);
    // a field that is never without a value is refused by name either way
    let why = ScreeningScan::new().is_null(ScreeningGroup::Note).spec_bytes().expect_err("it is refused");
    assert!(why.contains("'note' always has a value"), "{why}");
    let twice = ScreeningScan::new().is_null(ScreeningGroup::Ended).is_null(ScreeningGroup::Ended);
    assert!(twice.spec_bytes().expect_err("it is refused").contains("'ended' for a value twice"));
    let said = |query: &str| ColumnCheckDbClient::parse_scan(query).expect_err(query);
    let error = said("SCAN Screening WHERE cinema IS NOT NULL");
    assert!(error.message.contains("'cinema' always has a value"), "{}", error.message);
    assert!(error.message.contains(r#"["subtitle", "ended"]"#), "{}", error.message);
    // and a misspelt one is offered the nearest that may be tested
    let query = "SCAN Screening WHERE endde IS NULL";
    let error = said(query);
    assert!(error.message.contains("no field 'endde'"), "{}", error.message);
    assert_eq!(error.fix.and_then(|fix| fix.apply(query)).as_deref(), Some("SCAN Screening WHERE ended IS NULL"));
}

/// A client reads a scan's answer in rows, the rows a get's answer carries, with no engine linked
///
/// The reader is `shoal-proto`'s alone ([F143](../../docs/src/features/scan-rows.md)): chunks of
/// whole rows and of a projection, read into the rows and into each row's partition.
#[test]
fn a_client_reads_a_scans_rows_without_an_engine() {
    use shoal::rkyv::util::AlignedVec;
    use shoal::shared::protocol::scan::{padding_of, ChunkHead, PageExpect, PageKeys, RowsPage};
    use shoal::shared::responses::{GetRows, RowGroup};
    use shoal_client_check::MovieTitle;
    // one chunk of some rows, as a shard writes it
    fn chunk_of(root: &AlignedVec, rows: u32, through: u64) -> AlignedVec {
        let head = ChunkHead::rows(u32::try_from(root.len()).unwrap(), rows, Some(through));
        let mut body = AlignedVec::new();
        body.extend_from_slice(&head.encode());
        body.extend_from_slice(root);
        body.resize(body.len() + padding_of(root.len()), 0);
        body
    }
    let expect_of = |body: &AlignedVec, partitions: u32, rows: u32, reached: u64| PageExpect {
        layout: 0,
        body_len: body.len() as u64,
        chunks: 1,
        partitions,
        rows,
        reached: Some(reached),
        max_body: body.len() as u64,
        cut: false,
        keys: PageKeys::ANY,
    };
    // whole rows of two partitions
    let movies = vec![
        Movie {
            id: 1,
            title: "Alien".to_owned(),
            watched: true,
            data: "x".repeat(40),
        },
        Movie {
            id: 2,
            title: "Brazil".to_owned(),
            watched: false,
            data: String::new(),
        },
    ];
    let got = GetRows {
        rows: movies.clone(),
        groups: vec![RowGroup { partition: 5, len: 1 }, RowGroup { partition: 9, len: 1 }],
    };
    let root = shoal::rkyv::to_bytes::<shoal::rkyv::rancor::Error>(&got).unwrap();
    let body = chunk_of(&root, 2, 9);
    let expect = expect_of(&body, 2, 2, 9);
    let page = RowsPage::<Movie>::read(body, &expect).expect("a client reads whole rows");
    let keys: Vec<u64> = page.keyed_rows().map(|(key, _)| key).collect();
    assert_eq!(keys, vec![5, 9]);
    assert_eq!(page.into_rows().unwrap(), movies);
    // and a projection's
    let titles = vec![MovieTitle {
        id: 1,
        title: "Alien".to_owned(),
    }];
    let got = GetRows {
        rows: titles.clone(),
        groups: vec![RowGroup { partition: 5, len: 1 }],
    };
    let root = shoal::rkyv::to_bytes::<shoal::rkyv::rancor::Error>(&got).unwrap();
    let body = chunk_of(&root, 1, 5);
    let expect = expect_of(&body, 1, 1, 5);
    let page = RowsPage::<MovieTitle>::read(body, &expect).expect("a client reads a projection");
    assert_eq!(page.into_rows().unwrap(), titles);
    // a body that says it is partitions, or holds another count, hands out nothing
    let body = chunk_of(&root, 1, 5);
    let mut wrong = expect_of(&body, 1, 1, 5);
    wrong.rows = 2;
    assert!(RowsPage::<MovieTitle>::read(body, &wrong).is_err());
}

/// A client drives a scan of every table kind with no engine linked
///
/// The driver is `shoal-client`'s alone ([F145](../../docs/src/features/scan-driver.md)). There
/// is no node here to scan, so that this compiles is the check: a scan of an unsorted table as
/// its rows and as a projection, of a sorted one in partitions, split in parts, resumed from a
/// token, with every setting a builder has.
#[test]
fn a_client_scans_its_tables_without_an_engine() {
    use shoal::aggregates::{Aggregates, Partial};
    use shoal::shared::protocol::read::ReadLevel;
    use shoal::{Errors, Shoal};
    use shoal_client_check::{MovieAggregate, MovieByKeywordScan, MovieScan, MovieTitle};
    /// Every way a client asks a scan, never run
    async fn drive(client: &Shoal<CheckDbClient>) -> Result<usize, Errors> {
        // an unsorted table's rows, a row at a time
        let mut scan = client
            .scan(MovieScan::new())
            .level(ReadLevel::One)
            .page(100, 0, 0)
            .streams_per_shard(1)
            .start()
            .await?;
        let mut rows = 0;
        while let Some(movie) = scan.next().await {
            let _: Movie = movie?;
            rows += 1;
        }
        let token = scan.checkpoint();
        // a projection of them, resumed from a token, a page at a time
        let mut titles = client.resume(&token, MovieScan::new().projection::<MovieTitle>())?.start().await?;
        while let Some(page) = titles.next_page().await {
            rows += page?.len();
        }
        // a sorted table in partitions, cut in parts
        for part in client.scan(MovieByKeywordScan::new().partitions()).split(4) {
            let mut scan = part.start().await?;
            while scan.next().await.transpose()?.is_some() {
                rows += 1;
            }
            rows += usize::try_from(scan.stats().pages).unwrap_or(0);
        }
        // an aggregate of them: a count, and the sum and greatest of their ids, a partial a page,
        // folded whole or a page at a time and resumed (F156)
        let asked = || Aggregates::new().sum(MovieAggregate::Id).max(MovieAggregate::Id);
        let mut sums = client.aggregate(MovieScan::new(), asked()).start().await?;
        let total: Partial = sums.total().await?;
        rows += usize::try_from(total.rows).unwrap_or(0);
        let _ = (total.average(MovieAggregate::Id), total.max(MovieAggregate::Id), sums.terms());
        let token = sums.checkpoint();
        let mut resumed = client.resume_aggregate(&token, MovieScan::new(), asked())?.start().await?;
        while let Some(partial) = resumed.next().await {
            rows += usize::try_from(partial?.rows).unwrap_or(0);
        }
        Ok(rows)
    }
    // naming it is what compiles it
    let _ = drive;
}

/// A client lists a bucket with no engine linked ([F159](../../docs/src/features/client-listing.md))
///
/// There is no node here to list, so that this compiles is the check: a bucket listed by its handle
/// and by its id, an entry's fields and its ETag read, a page at a time, resumed from a token, and a
/// listing's entry read from a page of its own kind by the client's reader.
#[test]
fn a_client_lists_a_bucket() {
    use shoal::client::ListedObject;
    use shoal::shared::objects::BucketRows;
    use shoal::shared::protocol::read::ReadLevel;
    use shoal::{Errors, Shoal};
    /// Every way a client lists a bucket, never run
    async fn list(client: &Shoal<CheckDbClient>) -> Result<usize, Errors> {
        // by its handle, an object at a time, at `One`
        let mut listing = client.bucket::<Posters>().list().level(ReadLevel::One).start().await?;
        let mut objects = 0;
        while let Some(object) = listing.next().await {
            let object: ListedObject = object?;
            let _ = (object.etag(), object.path, object.size, object.modified_ms, object.content_type);
            objects += 1;
        }
        // resumed from its checkpoint, by the bucket's id, a page at a time
        let token = listing.checkpoint();
        drop(listing);
        let mut rest = client.objects(Posters::id()).resume_listing(&token)?.start().await?;
        while let Some(page) = rest.next_page().await {
            objects += page?.len();
        }
        drop(rest);
        // and by its id alone, cut in parts
        for part in client.listing(Posters::id()).split(2) {
            let mut part = part.start().await?;
            while part.next().await.transpose()?.is_some() {
                objects += 1;
            }
        }
        Ok(objects)
    }
    // naming it is what compiles it
    let _ = list;
}

/// A client steps through keys a caller names in a build with no engine
/// ([F149](../../docs/src/features/key-steps.md))
///
/// The helper is the client's alone: that a schema's own get drives it here, with no `ShoalPool`
/// in the build, is the check, and its defaults are the ones its page names.
#[test]
fn a_client_steps_through_keys_without_an_engine() {
    use shoal_client_check::MovieGet;
    // never called, since no server can start here: that it compiles against the client is the check
    #[allow(dead_code)]
    async fn steps(client: &shoal::client::Shoal<CheckDbClient>) -> Result<Vec<u64>, shoal::Errors> {
        let mut steps = client
            .step_keys::<Movie>(vec![3u64, 1, 2], |keys| MovieGet::new(keys).into())
            .chunk(2)
            .window(2);
        let mut found = Vec::new();
        while let Some(rows) = steps.next().await {
            let rows = rows?;
            assert!(rows.rows().iter().all(|movie| movie.id == *rows.key()));
            found.push(rows.into_key());
        }
        Ok(found)
    }
    assert_eq!(shoal::client::KEY_STEP_CHUNK, 64);
    assert_eq!(shoal::client::KEY_STEP_WINDOW, 4);
}

/// A client with no engine compiles a declared table and its ordered scan, and computes the tablets
/// and bounds a node reads by ([F163](../../docs/src/features/declared-order.md))
#[test]
fn a_client_compiles_a_declared_order_and_its_scan() {
    use shoal::traits::{PartitionKeySupport, ShoalUnsortedTable};
    use shoal_client_check::{Reading, ReadingOrder, ReadingPlacement, ReadingScan};
    use shoal::shared::order::OrderedTable;
    use shoal::shared::placement::tablet_of;
    // a sensor's days a week apart, newest first, under one of the spread's tablets
    let scan = ReadingScan::under(ReadingPlacement { sensor: 7 })
        .from(ReadingOrder { day: 307 })
        .to(ReadingOrder { day: 300 })
        .limit(10);
    let tablets = scan.tablets();
    assert!(!tablets.is_empty() && tablets.len() <= 2, "{tablets:?}");
    // every day of the sensor is in one of the scan's tablets, and its entry inside a bound when it is
    for day in 295u32..310 {
        let row = Reading { sensor: 7, day, value: 1.0 };
        let id = row.get_partition_key();
        let tablet = tablet_of(id) as u16;
        assert!(tablets.contains(&tablet), "{tablet} is none of {tablets:?}");
        let (mut key, mut cover) = (Vec::new(), Vec::new());
        assert!(row.order_entry(id, &mut key, &mut cover).expect("an entry"));
        let (lower, upper) = scan.bounds(tablet);
        let inside = key.as_slice() >= lower.as_slice() && key.as_slice() < upper.as_slice();
        assert_eq!(inside, (301..=307).contains(&day), "day {day}");
    }
    assert_eq!(Reading::SPREAD, 2);
    // and a get and a delete of a key name it beside its identity, by the bytes its row's key encodes to,
    // which a node holds the partition's row to ([item 441](../../docs/src/appendix/resolved/key-named-beside-its-identity.md))
    use shoal::shared::queries::UnsortedQuery;
    use shoal_client_check::{OrderCheckDbQueryKinds, ReadingDelete, ReadingGet};
    let row = Reading { sensor: 7, day: 300, value: 1.0 };
    let id = row.get_partition_key();
    let mut key = Vec::new();
    assert!(row.order_key(id, &mut key));
    for query in [
        OrderCheckDbQueryKinds::from(ReadingGet::new(vec![(7, 300)])),
        OrderCheckDbQueryKinds::from(ReadingDelete::new(7, 300)),
    ] {
        // the schema's one table, so every query is a reading's
        let OrderCheckDbQueryKinds::Reading(query) = query;
        assert_eq!(query.names_error(), None);
        let named = match &query {
            UnsortedQuery::Get(get) => get.names.names(id, &key),
            UnsortedQuery::Delete { names, .. } => names.names(id, &key),
            other => panic!("not a query built here: {other:?}"),
        };
        assert!(named, "{query:?}");
    }
}

/// A client with no engine reads a declared table in order: its entries and its whole rows, merged over a
/// spread, checkpointed and resumed ([F167](../../docs/src/features/client-ordered-scan.md))
#[test]
fn a_client_scans_a_declared_order() {
    use shoal::shared::protocol::read::ReadLevel;
    use shoal::{Errors, Shoal};
    use shoal_client_check::{OrderCheckDbClient, ReadingEntry, ReadingOrder, ReadingPlacement, ReadingScan};
    /// Every way a client reads a declared order, never run
    async fn read(client: &Shoal<OrderCheckDbClient>) -> Result<usize, Errors> {
        // a sensor's entries between two days, at `Quorum`
        let scan = ReadingScan::under(ReadingPlacement { sensor: 7 }).from(ReadingOrder { day: 307 });
        let mut entries = client.ordered(scan).level(ReadLevel::Quorum).page(50, 0, 0).start().await?;
        let mut read = 0;
        while let Some(entry) = entries.next().await {
            let entry: ReadingEntry = entry?;
            let _ = (entry.sensor, entry.day, entry.value);
            read += 1;
        }
        // its checkpoint resumed, and the same sensor's whole rows
        let token = entries.checkpoint();
        drop(entries);
        let mut rest = client
            .ordered(ReadingScan::under(ReadingPlacement { sensor: 7 }).from(ReadingOrder { day: 307 }))
            .resume_from(&token)?
            .start()
            .await?;
        while rest.next().await.is_some() {
            read += 1;
        }
        drop(rest);
        let mut rows = client.ordered_rows(ReadingScan::under(ReadingPlacement { sensor: 7 }).rows())?.start().await?;
        while let Some(row) = rows.next().await {
            let _ = row?.value;
            read += 1;
        }
        Ok(read)
    }
    let _ = read;
}

/// The bytes a query goes on the wire as
///
/// # Arguments
///
/// * `query` - The query to serialize
fn wire(query: &shoal_client_check::WriteCheckDbQueryKinds) -> Vec<u8> {
    RkyvSupport::serialize(query).expect("a query this test built archives").to_vec()
}

/// Bind a write that is refused, and return its message and the text it blames
///
/// # Arguments
///
/// * `statement` - The write to bind
fn write_refused<S: QuerySupport>(statement: &str) -> (String, &str) {
    match S::parse_write(statement) {
        Ok(_) => panic!("'{statement}' bound"),
        Err(error) => (error.message, &statement[error.start..error.end]),
    }
}

/// Each write binds to the query a caller builds by hand, down to its bytes, with no engine
#[test]
fn a_write_binds_to_the_typed_query() {
    use shoal_client_check::{Film, FilmDelete, FilmUpdate, Seat, SeatDelete, SeatUpdate, WriteCheckDbClient, WriteCheckDbQueryKinds};
    use std::collections::HashMap;
    // bind a statement and check it against the typed query
    let check = |statement: &str, typed: WriteCheckDbQueryKinds| {
        let bound = WriteCheckDbClient::parse_write(statement).unwrap_or_else(|error| panic!("'{statement}': {error}"));
        assert_eq!(wire(&bound), wire(&typed), "'{statement}' bound to {bound:?}");
    };
    // a row of lists and maps, its optional fields left out being empty, with a whole number for a float
    check(
        "INSERT INTO Film (title, id, rating, genres, titles) VALUES ('It''s', 1, 8, ['a', 'b'], {'fr': 'C''est'})",
        Film {
            id: 1,
            title: "It's".to_owned(),
            rating: 8.0,
            genres: vec!["a".to_owned(), "b".to_owned()],
            titles: HashMap::from([("fr".to_owned(), "C'est".to_owned())]),
            tagline: None,
            note: None,
        }
        .into(),
    );
    // a field set to null is set to nothing, and a field not named is left alone
    let update = FilmUpdate {
        partition_key: 1,
        rating: Some(7.5),
        genres: Some(vec![]),
        titles: None,
        tagline: Some(None),
    };
    check("UPDATE Film SET tagline = null, rating = 7.5, genres = [] WHERE id = 1", update.into());
    check("DELETE FROM Film WHERE id = 1", FilmDelete::new(1).into());
    // a sorted table whose keys are each of two fields, named in any order
    check(
        "INSERT INTO Seat (cinema, screen, row, number, taken_by) VALUES (1, 2, 'c', 3, 'sam')",
        Seat {
            cinema: 1,
            screen: 2,
            row: "c".to_owned(),
            number: 3,
            taken_by: Some("sam".to_owned()),
        }
        .into(),
    );
    let update = SeatUpdate {
        partition_key: (1, 2),
        sort_key: ("c".to_owned(), 3),
        taken_by: Some(None),
    };
    check(
        "UPDATE Seat SET taken_by = null WHERE number = 3 AND row = 'c' AND screen = 2 AND cinema = 1",
        update.into(),
    );
    check(
        "DELETE FROM Seat WHERE cinema = 1 AND screen = 2 AND row = 'c' AND number = 3",
        SeatDelete::new(1, 2, "c".to_owned(), 3).into(),
    );
}

/// A statement built with no text binds as its text would, and is held to the same rules
#[test]
fn a_write_binds_without_text() {
    use shoal::shared::queries::parser::{ParsedInsert, ParsedUpdate, ParsedWrite, WriteField};
    use shoal_client_check::WriteCheckDbClient;
    // a row filled in field by field, as an import fills one
    let insert = |fields: Vec<WriteField>| {
        ParsedWrite::Insert(ParsedInsert {
            table: "Seat".into(),
            fields,
            if_absent: false,
        })
    };
    let fields = vec![
        WriteField::new("cinema", 1),
        WriteField::new("screen", 2),
        WriteField::new("row", "c"),
        WriteField::new("number", 3),
    ];
    let built = insert(fields.clone());
    let bound = WriteCheckDbClient::bind_write(&built).expect("a whole row binds");
    let parsed = WriteCheckDbClient::parse_write(&built.to_string()).expect("a printed row binds");
    assert_eq!(wire(&bound), wire(&parsed));
    // a field named twice, and a value past the cap, are refused though no parser saw them
    let mut twice = fields.clone();
    twice.push(WriteField::new("row", "d"));
    let error = WriteCheckDbClient::bind_write(&insert(twice)).expect_err("a field named twice bound");
    assert_eq!((error.message.as_str(), error.span), ("'row' is named twice", None));
    let mut deep = fields;
    let nested = (0..40).fold(shoal::serde_json::json!([]), |inner, _| shoal::serde_json::json!([inner]));
    deep.push(WriteField::new("taken_by", nested));
    let error = WriteCheckDbClient::bind_write(&insert(deep)).expect_err("a value nested too deep bound");
    assert!(error.message.contains("nests more than 32"), "{error}");
    // and an update that sets nothing is no update
    let nothing = ParsedWrite::Update(ParsedUpdate {
        table: "Film".into(),
        set: vec![],
        key: vec![WriteField::new("id", 1)],
        condition: vec![],
    });
    let error = WriteCheckDbClient::bind_write(&nothing).expect_err("an update of nothing bound");
    assert!(error.message.contains("sets no field"), "{error}");
}

/// A write with an `IF` binds to the conditional query a caller builds by hand, down to its bytes, in both kinds
/// of table and with no text behind it
#[test]
fn a_conditional_write_binds_to_the_typed_query() {
    use shoal::shared::queries::parser::{ParsedDelete, ParsedWrite, WriteField};
    use shoal::shared::queries::{ConditionalInsert, ConditionalWrite};
    use shoal_client_check::{
        FilmDelete, FilmFilter, FilmHeld, FilmUpdate, Seat, SeatDelete, SeatFilter, SeatUpdate, WriteCheckDbClient,
        WriteCheckDbQueryKinds,
    };
    // bind a statement and check it against the typed query
    let check = |statement: &str, typed: WriteCheckDbQueryKinds| {
        let bound = WriteCheckDbClient::parse_write(statement).unwrap_or_else(|error| panic!("'{statement}': {error}"));
        assert_eq!(wire(&bound), wire(&typed), "'{statement}' bound to {bound:?}");
    };
    // an insert held to no row having its key
    let seat = Seat {
        cinema: 1,
        screen: 2,
        row: "c".to_owned(),
        number: 3,
        taken_by: None,
    };
    check(
        "INSERT INTO Seat (cinema, screen, row, number) VALUES (1, 2, 'c', 3) IF NOT EXISTS",
        seat.if_absent().into(),
    );
    // an update held to every field its IF names, and one that sets the field it is held to
    let update = FilmUpdate {
        partition_key: 1,
        rating: Some(9.0),
        genres: None,
        titles: None,
        tagline: None,
    };
    let filters = FilmFilter {
        title: Some(vec!["It's".to_owned()]),
        rating: Some(vec![8.0]),
    };
    check(
        "UPDATE Film SET rating = 9.0 WHERE id = 1 IF rating = 8 AND title = 'It''s'",
        update.if_matches(filters).into(),
    );
    // a field the condition leaves out holds the row to nothing
    let title = || FilmFilter {
        title: Some(vec!["x".to_owned()]),
        rating: None,
    };
    let delete = || FilmDelete::new(1).if_matches(title()).into();
    check("DELETE FROM Film WHERE id = 1 IF title = 'x'", delete());
    // one that names any other field holds the row to a value of each, its filter fields among them (F174)
    let held = FilmHeld {
        title: Some("x".to_owned()),
        tagline: Some(None),
        ..FilmHeld::default()
    };
    check(
        "DELETE FROM Film WHERE id = 1 IF title = 'x' AND tagline = null",
        FilmDelete::new(1).if_holds(held).into(),
    );
    // a sorted table's, one held to a field having no value
    let free = || SeatFilter {
        taken_by: Some(vec![None]),
    };
    let take = SeatUpdate {
        partition_key: (1, 2),
        sort_key: ("c".to_owned(), 3),
        taken_by: Some(Some("sam".to_owned())),
    };
    let key = "cinema = 1 AND screen = 2 AND row = 'c' AND number = 3";
    check(
        &format!("UPDATE Seat SET taken_by = 'sam' WHERE {key} IF taken_by = null"),
        take.if_matches(free()).into(),
    );
    check(
        &format!("DELETE FROM Seat WHERE {key} IF taken_by = null"),
        SeatDelete::new(1, 2, "c".to_owned(), 3).if_matches(free()).into(),
    );
    // and one built with no text, whose empty condition is none rather than one any row meets
    let built = |condition: Vec<WriteField>| {
        let write = ParsedWrite::Delete(ParsedDelete {
            table: "Film".into(),
            key: vec![WriteField::new("id", 1)],
            condition,
        });
        WriteCheckDbClient::bind_write(&write)
    };
    let bound = built(vec![WriteField::new("title", "x")]).expect("a filter field binds");
    assert_eq!(wire(&bound), wire(&delete()));
    let bound = built(vec![]).expect("no condition binds");
    assert_eq!(wire(&bound), wire(&FilmDelete::new(1).into()));
    // held to the parser's rules though no parser saw it
    let twice = vec![WriteField::new("title", "x"), WriteField::new("title", "y")];
    let error = built(twice).expect_err("a field named twice bound");
    assert_eq!((error.message.as_str(), error.span), ("'title' is named twice", None));
}

/// A float is bound as it is written, its exponent with it, and one that is malformed is refused by the form it takes
/// ([Resolved #29](../../docs/src/appendix/resolved/shql-float-exponent.md))
#[test]
fn a_float_binds_with_its_exponent() {
    use shoal_client_check::{FilmFilter, FilmGet, WriteCheckDbClient};
    for (typed, float) in [("1e9", 1e9), ("2.5e-3", 2.5e-3), ("-1.5E+3", -1500.0), ("1e0", 1.0)] {
        // a read's filter is the typed query's, byte for byte
        let query = format!("SELECT * FROM Film WHERE id = 1 AND rating = {typed}");
        let bound = WriteCheckDbClient::parse(&query).unwrap_or_else(|error| panic!("'{query}': {error}"));
        let filter = FilmFilter {
            rating: Some(vec![float]),
            ..FilmFilter::default()
        };
        assert_eq!(wire(&bound), wire(&FilmGet::new(vec![1]).filters(filter).into()), "{query}");
        // and a write's value is
        let statement = format!("UPDATE Film SET rating = {typed} WHERE id = 1");
        let bound = WriteCheckDbClient::parse_write(&statement).unwrap_or_else(|error| panic!("'{statement}': {error}"));
        let plain = format!("UPDATE Film SET rating = {float:?} WHERE id = 1");
        let plain = WriteCheckDbClient::parse_write(&plain).unwrap_or_else(|error| panic!("'{plain}': {error}"));
        assert_eq!(wire(&bound), wire(&plain), "{statement}");
    }
    // a malformed one says what a float looks like
    let query = "SELECT * FROM Film WHERE id = 1 AND rating = .5";
    let error = WriteCheckDbClient::parse(query).expect_err("a float with no digit before its point bound");
    assert!(error.message.contains("a float has digits on both sides of its point, as 0.5 and 2.5e-3 do"), "{error}");
    assert_eq!(&query[error.start..error.end], ".5");
    // and a float is no whole number, however whole it is, which is said of all of it
    let query = "SELECT * FROM Film WHERE id = 1e9";
    let error = WriteCheckDbClient::parse(query).expect_err("a float bound to a whole number's field");
    assert!(error.message.contains("Type mismatch for field 'id'"), "{error}");
    assert_eq!(&query[error.start..error.end], "1e9");
}

/// An `IF` names any field but those of the key, which are refused by their role (F174)
#[test]
fn an_if_refuses_a_field_by_its_role() {
    use shoal_client_check::{OrderCheckDbClient, WriteCheckDbClient};
    // a key field, in an update and in a delete
    for statement in [
        "UPDATE Film SET rating = 1.0 WHERE id = 1 IF id = 1",
        "DELETE FROM Film WHERE id = 1 IF title = 'x' AND id = 1",
    ] {
        let (message, blamed) = write_refused::<WriteCheckDbClient>(statement);
        assert!(message.contains("'id' is a partition field of Film, which the WHERE names, and IF names any other field"), "{message}");
        assert!(message.contains(r#"["title", "rating", "genres", "titles", "tagline", "note"]"#), "{message}");
        assert_eq!(blamed, "id");
    }
    // a sort field
    let statement = "DELETE FROM Seat WHERE cinema = 1 AND screen = 2 AND row = 'c' AND number = 3 IF number = 3";
    let (message, _) = write_refused::<WriteCheckDbClient>(statement);
    assert!(message.contains("'number' is a sort field of Seat"), "{message}");
    // while an update field that is not a filter too, one with no role and one that holds a list are each taken
    for condition in ["tagline = 'x'", "note = 'x'", "genres = ['a', 'b']"] {
        let statement = format!("DELETE FROM Film WHERE id = 1 IF {condition}");
        WriteCheckDbClient::parse_write(&statement).unwrap_or_else(|error| panic!("'{statement}': {error}"));
    }
    // a name that is no field, and a value its field cannot hold
    let (message, blamed) = write_refused::<WriteCheckDbClient>("DELETE FROM Film WHERE id = 1 IF nope = 'x'");
    assert!(message.contains("Unknown field 'nope'"), "{message}");
    assert_eq!(blamed, "nope");
    let (message, blamed) = write_refused::<WriteCheckDbClient>("DELETE FROM Film WHERE id = 1 IF rating = 'x'");
    assert!(message.contains("Type mismatch for field 'rating'"), "{message}");
    assert_eq!(blamed, "'x'");
    // and a table that filters on nothing takes one on its other fields
    let statement = "DELETE FROM Reading WHERE sensor = 1 AND day = 2 IF value = 1.0";
    OrderCheckDbClient::parse_write(statement).expect("a table with no filter field takes a condition");
}

/// A `SET` names update fields alone, and any other field is refused by its role
#[test]
fn a_set_refuses_a_field_by_its_role() {
    use shoal_client_check::WriteCheckDbClient;
    // a key field
    let (message, blamed) = write_refused::<WriteCheckDbClient>("UPDATE Film SET id = 2 WHERE id = 1");
    assert!(message.contains("'id' is a partition field of Film, and SET names update fields alone"), "{message}");
    assert!(message.contains(r#"["rating", "genres", "titles", "tagline"]"#), "{message}");
    assert_eq!(blamed, "id");
    // a sort field
    let statement = "UPDATE Seat SET row = 'd' WHERE cinema = 1 AND screen = 2 AND row = 'c' AND number = 3";
    let (message, _) = write_refused::<WriteCheckDbClient>(statement);
    assert!(message.contains("'row' is a sort field of Seat"), "{message}");
    // a filter field that is not an update field too, where one that is both is set
    let (message, _) = write_refused::<WriteCheckDbClient>("UPDATE Film SET title = 'x' WHERE id = 1");
    assert!(message.contains("'title' is a filter field of Film"), "{message}");
    WriteCheckDbClient::parse_write("UPDATE Film SET rating = 1.0 WHERE id = 1").expect("a filter and update field is set");
    // a field with no role, and a name that is no field
    let (message, _) = write_refused::<WriteCheckDbClient>("UPDATE Film SET note = 'x' WHERE id = 1");
    assert!(message.contains("'note' is a field of Film with no role"), "{message}");
    let (message, _) = write_refused::<WriteCheckDbClient>("UPDATE Film SET nope = 'x' WHERE id = 1");
    assert!(message.contains("Unknown field 'nope'"), "{message}");
    // and a table with no update field has no update at all
    let (message, blamed) = write_refused::<CheckDbClient>("UPDATE Release SET title = 'x' WHERE id = 1");
    assert!(message.contains("Release has no update field"), "{message}");
    assert_eq!(blamed, "Release");
}

/// An `UPDATE` or a `DELETE` names its whole key and nothing else, and is told what it lacks
#[test]
fn a_write_names_its_whole_key() {
    use shoal_client_check::WriteCheckDbClient;
    // each kind of key in part: a composite partition key, a sort key left out, and a composite one in part
    let cases = [
        ("DELETE FROM Seat WHERE cinema = 1 AND row = 'c' AND number = 3", "lacks 'screen'"),
        ("DELETE FROM Seat WHERE cinema = 1 AND screen = 2", "lacks 'row', 'number'"),
        ("UPDATE Seat SET taken_by = 'x' WHERE cinema = 1 AND screen = 2 AND row = 'c'", "lacks 'number'"),
    ];
    for (statement, lacks) in cases {
        let (message, _) = write_refused::<WriteCheckDbClient>(statement);
        assert!(message.contains(lacks), "'{statement}' said: {message}");
    }
    let (message, _) = write_refused::<CheckDbClient>("DELETE FROM Release WHERE year = 1999");
    assert!(message.contains("lacks 'month', 'id'"), "{message}");
    let (message, _) = write_refused::<CheckDbClient>("DELETE FROM MovieByKeyword WHERE keyword = 'a'");
    assert!(message.contains("lacks 'title'"), "{message}");
    // an unsorted table's one key field is not named by a filter in its place
    for statement in [
        "DELETE FROM Film WHERE title = 'x'",
        "UPDATE Film SET rating = 1.0 WHERE id = 1 AND title = 'x'",
    ] {
        let (message, blamed) = write_refused::<WriteCheckDbClient>(statement);
        assert!(message.contains("'title' is a filter field of Film, and a write's WHERE names the row's key"), "{message}");
        assert_eq!(blamed, "title");
    }
}

/// An `INSERT` names every field that is not optional, and each value has to fit its field
#[test]
fn an_insert_names_every_field_it_needs() {
    use shoal_client_check::WriteCheckDbClient;
    // the optional fields are not asked for
    let (message, _) = write_refused::<WriteCheckDbClient>("INSERT INTO Film (id, titles) VALUES (1, {})");
    assert!(message.contains("lacks 'title', 'rating', 'genres'"), "{message}");
    assert!(!message.contains("tagline"), "{message}");
    // a field the table lacks
    let (message, blamed) = write_refused::<WriteCheckDbClient>("INSERT INTO Film (id, nope) VALUES (1, 2)");
    assert!(message.contains("Unknown field 'nope'"), "{message}");
    assert_eq!(blamed, "nope");
    // a value of the wrong type is blamed itself, in a row and in a key
    let statement = "INSERT INTO Film (id, title, rating, genres, titles) VALUES (1, 'x', 1.0, ['a', 2], {})";
    let (message, blamed) = write_refused::<WriteCheckDbClient>(statement);
    assert!(message.contains("Type mismatch for field 'genres'"), "{message}");
    assert_eq!(blamed, "['a', 2]");
    let (message, blamed) = write_refused::<WriteCheckDbClient>("DELETE FROM Film WHERE id = -1");
    assert!(message.contains("Type mismatch for field 'id'"), "{message}");
    assert_eq!(blamed, "-1");
}

/// A write names a table the schema has, never one a bucket generated, and a read never parses one
#[test]
fn a_write_names_a_table_a_client_may_write() {
    let (message, blamed) = write_refused::<CheckDbClient>("DELETE FROM Nope WHERE id = 1");
    assert_eq!((message.as_str(), blamed), ("Unknown table 'Nope'", "Nope"));
    let (message, blamed) = write_refused::<CheckDbClient>("DELETE FROM PostersObjectMeta WHERE id = 1");
    assert!(message.contains("a table bucket Posters generated"), "{message}");
    assert_eq!(blamed, "PostersObjectMeta");
    // text handed to the read parser never writes
    assert!(CheckDbClient::parse("DELETE FROM Movie WHERE id = 1").is_err());
}
