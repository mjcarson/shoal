//! The root traits that shoal is built upon that are shared between the client and server

use super::rearchive::Rearchive;
use deepsize2::DeepSizeOf;
use rkyv::de::Pool;
use rkyv::rancor::{Error, Strategy};
use rkyv::ser::allocator::ArenaHandle;
use rkyv::ser::sharing::Share;
use rkyv::ser::Serializer;
use rkyv::util::AlignedVec;
use rkyv::{Archive, Serialize};
use tracing::instrument;
use uuid::Uuid;

pub mod cover;
pub mod measure;
pub mod ordered_key;
mod sort_key;
mod sorted;
mod unsorted;

use crate::client::{Errors, QuerySuceededOpts, ShqlParseError};
use crate::shared::queries::parser::{
    offer_scan, ColumnInfo, FieldInfo, FieldRole, ParsedSelect, ParsedWrite, TypeValidator, WriteError};
use crate::shared::responses::{ArchivedResponseError, ResponseActionNames, ResponseError};

pub use cover::CoverValue;
pub use measure::{archived_len, ArchiveCount};
pub use ordered_key::{check_ordered_key, encode_archived_desc, encode_desc, OrderedKey, OrderedKeyError, OrderedReader};
pub use sort_key::{check_sort_key_order, SortKey};
pub use sorted::ShoalSortedTable;
pub use unsorted::{BytesApart, ShoalUnsortedTable};

/// Marker trait for Exists queries
///
/// This trait is used to constrain the `exists` method on the Shoal client
/// to only accept Exists queries at compile time, preventing incorrect usage.
pub trait ExistsQuery {}

/// A get whose rows can be asked for as totals, with none of them answered
/// ([F195](../../../docs/src/features/partition-totals.md))
///
/// This constrains the `total` method on the Shoal client to gets, and its aggregates to the get's own table.
pub trait TotalQuery {
    /// The row whose totals are asked
    type Row: ShoalTableSupport;
}

impl RkyvSupport for String {}

/// Nothing archives as nothing, which a table that declares no order names its keys by
/// ([item 441](../../../docs/src/appendix/resolved/key-named-beside-its-identity.md))
impl RkyvSupport for () {}

pub trait RkyvSupport: Archive
    + for<'a> Serialize<Strategy<Serializer<AlignedVec, ArenaHandle<'a>, Share>, rkyv::rancor::Error>>
    + Sized
{
    /// Archive this type to an aligned vec
    ///
    /// Fallible, because archiving is: a value whose archive would place a relative pointer
    /// further than its width reaches cannot be written, and a partition is the kind of value
    /// that grows until it does ([Resolved #16](../../../docs/src/appendix/resolved/hot-path-panics.md)).
    #[inline]
    fn serialize(&self) -> Result<AlignedVec, Error> {
        rkyv::to_bytes::<Error>(self)
    }

    /// Load our archived type from a slice
    ///
    /// # Arguments
    ///
    /// * `raw` - The raw bytes to load an archive from
    #[instrument(level = "trace", name = "RkyvSupport::access", skip_all, err(Debug))]
    fn access(raw: &[u8]) -> Result<&<Self as Archive>::Archived, rkyv::rancor::Error>
    where
        for<'a> <Self as Archive>::Archived: rkyv::bytecheck::CheckBytes<
            Strategy<
                rkyv::validation::Validator<
                    rkyv::validation::archive::ArchiveValidator<'a>,
                    rkyv::validation::shared::SharedValidator,
                >,
                rkyv::rancor::Error,
            >,
        >,
    {
        // load an archived type from a slice
        rkyv::access::<<Self as Archive>::Archived, rkyv::rancor::Error>(raw)
    }

    /// Deserialize our archived type
    #[inline]
    fn deserialize(archived: &<Self as Archive>::Archived) -> Result<Self, rkyv::rancor::Error>
    where
        <Self as Archive>::Archived: rkyv::Deserialize<Self, Strategy<Pool, rkyv::rancor::Error>>,
    {
        rkyv::deserialize::<Self, rkyv::rancor::Error>(archived)
    }
}

/// The traits for queries in shoal
pub trait ShoalQuerySupport: std::fmt::Debug + RkyvSupport + Sized + Send + Clone {
    /// Deserialize our response types
    ///
    /// # Arguments
    ///
    /// * `buff` - The buffer to deserialize into a response
    fn response_query_id(buff: &[u8]) -> Result<&Uuid, rkyv::rancor::Error>;

    /// Get the most rows this query asked for, if it set a limit
    ///
    /// A query split across shards has its limit applied on each of them as they scan,
    /// so this is what the shard collecting those shares trims their union back down
    /// to.
    fn limit(&self) -> Option<usize>;

    /// Get the partitions this query named, in the order it named them
    ///
    /// The rows of a get come back in this order, so the shard collecting the shares of a
    /// split query uses it to put them back together. A query that returns no rows names no
    /// partitions here.
    fn partition_keys(&self) -> &[u64];

    /// Get every partition this query reads, writes or checks, whatever its kind
    ///
    /// What a client routing by topology picks a node by
    /// ([F74](../../../docs/src/features/client-routing.md)); a write names its one partition
    /// here where [`ShoalQuerySupport::partition_keys`] names none.
    fn route_keys(&self) -> &[u64];

    /// Whether this query changes a table, and so is proposed through its group's leader
    fn is_write(&self) -> bool;
}

/// The traits ror responses from shoal
pub trait ShoalResponseSupport: std::fmt::Debug + RkyvSupport + Sized + Send {
    /// Get the index of a single [`<Self::ResponseKinds as Archive>::Archived`]
    fn get_index_archived(archived: &<Self as Archive>::Archived) -> usize;

    /// Get whether this is the last response in a response stream
    fn is_end_of_stream(archived: &<Self as Archive>::Archived) -> bool;

    /// Get the query id from the response
    ///
    /// # Arguments
    ///
    /// * `archived` - The archived type to get our query id from
    fn get_query_id(archived: &<Self as Archive>::Archived) -> Uuid;

    /// Merge another shards share of one queries answer into this one
    ///
    /// Both shares answer the same query, so they are always the same variant. A share
    /// of a different table's response would mean a query was routed to two different
    /// tables, which cannot happen, so it is ignored rather than guessed at.
    ///
    /// # Arguments
    ///
    /// * `other` - The other shards share of this queries answer
    fn merge(&mut self, other: Self);

    /// Put our rows back into the order the query named their partitions in
    ///
    /// Shares are merged in the order they arrive, which is whichever shard answered first.
    /// This is what makes the answer to a split query depend only on the query, and it has to
    /// run before the limit is applied or the rows kept would be the wrong ones.
    ///
    /// # Arguments
    ///
    /// * `order` - The partitions this query named, in the order it named them
    fn order_by_partitions(&mut self, order: &[u64]);

    /// Drop any rows past this queries limit
    ///
    /// # Arguments
    ///
    /// * `limit` - The most rows this query asked for
    fn truncate(&mut self, limit: usize);

    /// Get the index this response answers under
    ///
    /// The owned twin of [`ShoalResponseSupport::get_index_archived`]: a server framing a
    /// forwarded answer needs the index beside the bytes, and reading it back out of the archive
    /// it just sealed would mean validating what it wrote
    /// ([F38](../../../docs/src/features/inter-node-transport.md)).
    fn index(&self) -> usize;

    /// Get whether this response is the last of its stream
    fn end(&self) -> bool;
}

pub trait QuerySupport: 'static + Sized {
    /// A hash over every part of this database's schema that can reach the wire
    ///
    /// The two peers exchange this when a connection opens and refuse each other if it differs.
    /// It lives on this trait rather than on `ShoalDatabase` because this is the only trait both
    /// halves see: the client is generic over it, and the server reaches the identical constant
    /// through `<D as ShoalDatabase>::ClientType`.
    ///
    /// The strongest compile time guarantee available to this system is a runtime handshake
    /// field. No amount of client side typing helps when the peer was built from a different
    /// schema, because both sides are individually consistent and only their agreement is wrong.
    const SCHEMA_FINGERPRINT: u64;

    /// A hash over the structure of this database's schema alone
    ///
    /// [`QuerySupport::SCHEMA_FINGERPRINT`] with the protocol version left out. A client and a
    /// server compare the fingerprint, which moves when either the schema or the framing does,
    /// and that stays as it is. Two *nodes* compare this beside the wire versions they read and
    /// the capabilities they act on, so that a rolling upgrade can tell "different schema" from
    /// "newer transport" ([F38](../../../docs/src/features/inter-node-transport.md), the Q10
    /// contract). At M2 every one of the three has to match exactly.
    const SCHEMA_ID: u64;

    /// [`QuerySupport::SCHEMA_ID`] after each of this database's fields, in declaration order
    ///
    /// Its *lineage*. The last element is the id itself, so a schema that only appends tables
    /// or buckets to another holds that other's id at the position of its last field, and one
    /// lineage is then a prefix of the other. Two nodes, a joiner and a snapshot's install are
    /// admitted where that holds, and the cluster's committed schema moves along it by
    /// `ExtendSchema` alone ([F93](../../../docs/src/features/operations-and-the-real-cluster.md)).
    /// Every other change to a schema - a table inserted before another, a row changed - is
    /// another lineage, and a new cluster and a restore.
    const SCHEMA_LINEAGE: &'static [u64];

    /// [`QuerySupport::SCHEMA_FINGERPRINT`] after each of this database's fields
    ///
    /// What a client is admitted by: a node serves a client whose fingerprint its own lineage
    /// holds, so a client built from a prefix of the node's schema is served and a client built
    /// past it is refused, and clients are upgraded after their nodes.
    const FINGERPRINT_LINEAGE: &'static [u64];

    /// The different tables or types of queries we will handle
    type QueryKinds: ShoalQuerySupport;

    /// The different tables we can get responses from
    type ResponseKinds: ShoalResponseSupport;

    /// The different tables in this database
    type TableNames: TableNameSupport;

    /// Whether this database declares a bucket
    ///
    /// A bucket's generated tables are refused at the front door whoever asks
    /// ([F79](../../../docs/src/features/bucket-schema.md)). This is a constant so a schema that
    /// declares no bucket compiles that check away and pays nothing for it.
    const HAS_BUCKETS: bool;

    /// The different buckets in this database, an uninhabited enum when it declares none
    type BucketNames: BucketNameSupport;

    /// Make sure queries have succeeded based on some critiera
    ///
    /// # Arguments
    ///
    /// * `archived` - The archived query to check
    /// * `opts` - The options to use when validating query responses
    fn succeeded(
        archived: &<Self::ResponseKinds as Archive>::Archived,
        opts: QuerySuceededOpts,
    ) -> Result<(), Errors>;

    /// Get the kind of query this is a response to
    ///
    /// # Arguments
    ///
    /// * `archived` - The archived query to get the query kind for
    fn kind(archived: &<Self::ResponseKinds as Archive>::Archived) -> ResponseActionNames;

    /// Get the exists result from an Exists response
    ///
    /// # Arguments
    ///
    /// * `archived` - The archived response to get the exists result from
    fn get_exists(archived: &<Self::ResponseKinds as Archive>::Archived) -> Option<bool>;

    /// Get the totals this query answered with, if it asked for them
    /// ([F195](../../../docs/src/features/partition-totals.md))
    ///
    /// # Arguments
    ///
    /// * `archived` - The archived response to get the totals from
    fn get_total(
        archived: &<Self::ResponseKinds as Archive>::Archived,
    ) -> Option<&crate::shared::totals::ArchivedTotalAnswer>;

    /// The query for the totals of the rows a get would answer with
    /// ([F195](../../../docs/src/features/partition-totals.md))
    ///
    /// # Arguments
    ///
    /// * `query` - The get
    /// * `terms` - What is asked of its rows beside how many there are
    ///
    /// # Errors
    ///
    /// Why it has none: it is no get, or it asks for some of its rows alone.
    fn into_total(
        query: Self::QueryKinds,
        terms: &[crate::shared::aggregates::AggregateTerm],
    ) -> Result<Self::QueryKinds, &'static str>;

    /// Get the failure this query answered with, if it failed
    ///
    /// This is separate from [`QuerySupport::succeeded`] on purpose. `succeeded` answers "may I
    /// use this response", which depends on what the caller asked for, while this answers "did
    /// this query work", which does not.
    ///
    /// # Arguments
    ///
    /// * `archived` - The archived response to get the failure from
    fn error(
        archived: &<Self::ResponseKinds as Archive>::Archived,
    ) -> Option<&ArchivedResponseError>;

    /// Get why a conditional write was refused, if it was
    ///
    /// Like [`QuerySupport::error`], this answers whatever the caller's options are: a refusal
    /// is a definite answer that the write was not applied, and why
    /// ([F68](../../../docs/src/features/conditional-writes.md)).
    ///
    /// # Arguments
    ///
    /// * `archived` - The archived response to get the refusal from
    fn refusal(
        archived: &<Self::ResponseKinds as Archive>::Archived,
    ) -> Option<crate::shared::queries::ConditionRefusal>;

    /// Parse a SHQL (Shoal Query Language) string into a query
    ///
    /// This takes a `SELECT` and nothing else, so text handed to it never writes. A write is
    /// [`QuerySupport::parse_write`]'s, and a scan [`QuerySupport::parse_scan`]'s.
    ///
    /// # Syntax
    ///
    /// ```text
    /// SELECT * FROM <table_name> WHERE <partition_key> = '<value>';
    /// ```
    ///
    /// # Arguments
    ///
    /// * `query` - The SHQL query string to parse
    fn parse(query: &str) -> Result<Self::QueryKinds, ShqlParseError> {
        // one with no WHERE may be meant as a scan of the whole table
        let parsed = ParsedSelect::new(query).map_err(|error| offer_scan::<Self>(error, query))?;
        // a total is no rows, and a cluster may not answer one yet, which its own call asks first (F195)
        if let (Some(first), Some(last)) = (parsed.aggregates.first(), parsed.aggregates.last()) {
            return Err(ShqlParseError::new(
                "A SELECT of aggregates answers a total and no rows, so it is sent by itself, with total_shql",
                first.start,
                last.end,
                query,
            ));
        }
        Self::bind_select(&parsed, query)
    }

    /// Bind a parsed SHQL `SELECT` to the get it asks for, whatever it asks of that get's rows
    ///
    /// # Arguments
    ///
    /// * `parsed` - The statement
    /// * `query` - Its text, for pointing at what cannot be bound
    ///
    /// # Errors
    ///
    /// A table this schema does not have, or a condition or a projection the table does not.
    fn bind_select(parsed: &ParsedSelect, query: &str) -> Result<Self::QueryKinds, ShqlParseError>;

    /// Bind the aggregates of a parsed SHQL `SELECT` to the fields of its table, with the table's name
    /// ([F195](../../../docs/src/features/partition-totals.md))
    ///
    /// # Arguments
    ///
    /// * `parsed` - The statement
    /// * `query` - Its text, for pointing at what cannot be bound
    ///
    /// # Errors
    ///
    /// A table this schema does not have, or an aggregate that is not one a total answers.
    fn bind_aggregates(
        parsed: &ParsedSelect,
        query: &str,
    ) -> Result<(&'static str, crate::shared::queries::ShqlAggregate), ShqlParseError>;

    /// Parse a SHQL `SELECT` of aggregates into the query for the total it asks
    /// ([F195](../../../docs/src/features/partition-totals.md))
    ///
    /// ```text
    /// SELECT COUNT(*), SUM(<field>) FROM <table_name> WHERE <partition_key> = '<value>' [AND ...];
    /// ```
    ///
    /// Its `WHERE` is any `SELECT`'s. `MIN`, `MAX` and `AVG` of a field are the others it may ask.
    ///
    /// # Arguments
    ///
    /// * `query` - The SHQL statement to parse
    ///
    /// # Errors
    ///
    /// A statement that is not a well formed `SELECT` of aggregates of one of this schema's tables.
    fn parse_total(query: &str) -> Result<crate::shared::queries::ShqlTotal<Self::QueryKinds>, ShqlParseError> {
        // one with no WHERE may be meant as a scan of the whole table
        let parsed = ParsedSelect::new(query).map_err(|error| offer_scan::<Self>(error, query))?;
        if parsed.aggregates.is_empty() {
            return Err(ShqlParseError::new("This SELECT asks for rows and no aggregate of them", 0, query.len(), query));
        }
        // the get of the rows it is of, and what it asks of them
        let get = Self::bind_select(&parsed, query)?;
        let (table_name, aggregate) = Self::bind_aggregates(&parsed, query)?;
        let query = Self::into_total(get, &aggregate.terms).map_err(|why| ShqlParseError::new(why, 0, query.len(), query))?;
        Ok(crate::shared::queries::ShqlTotal { query, table_name, aggregate })
    }

    /// Bind a parsed SHQL write to the typed query it asks for
    /// ([F188](../../../docs/src/features/shql-writes.md))
    ///
    /// The query is the one its row, `{Row}Update` or `{Row}Delete` converts into. This takes the
    /// statement rather than its text, so one built from a file's fields is bound as a typed one is.
    ///
    /// # Arguments
    ///
    /// * `statement` - The write to bind
    ///
    /// # Errors
    ///
    /// A table or a field this schema lacks, a field the clause may not name, refused by its role, a key
    /// named in part, an insert that lacks a field, and a value its field cannot hold.
    fn bind_write(statement: &ParsedWrite) -> Result<Self::QueryKinds, WriteError>;

    /// Parse a SHQL `INSERT`, `UPDATE` or `DELETE` into the typed query it asks for
    ///
    /// # Arguments
    ///
    /// * `statement` - The SHQL statement to parse
    ///
    /// # Errors
    ///
    /// A malformed statement, and everything [`QuerySupport::bind_write`] refuses.
    fn parse_write(statement: &str) -> Result<Self::QueryKinds, ShqlParseError> {
        // parse the statement, then bind it, pointing any refusal back into its text
        let parsed = ParsedWrite::new(statement)?;
        Self::bind_write(&parsed).map_err(|error| error.into_parse_error(statement))
    }

    /// Parse a SHQL `SCAN` statement into a scan of the table it names
    ///
    /// ```text
    /// SCAN <table_name> [WHERE <filter_field> = '<value>'] [LIMIT <n>];
    /// ```
    ///
    /// Its `WHERE` compares filter fields only, and tests any optional field for a value (F196): a partition key or a sort key named is a get's, and
    /// is refused by name ([F146](../../../docs/src/features/shql-scan.md)).
    ///
    /// # Arguments
    ///
    /// * `query` - The SHQL statement to parse
    ///
    /// # Errors
    ///
    /// A statement that is not a well formed scan of one of this schema's tables.
    fn parse_scan(query: &str) -> Result<crate::shared::queries::ShqlScan, ShqlParseError>;

    /// Parse a SHQL ordered `SCAN <table> UNDER ..` into an ordered scan of the declared table it names
    /// ([F169](../../../docs/src/features/shql-ordered-scan.md))
    ///
    /// # Arguments
    ///
    /// * `query` - The SHQL statement to parse
    ///
    /// # Errors
    ///
    /// A statement that is not a well formed ordered scan of one of this schema's declared tables.
    fn parse_ordered(query: &str) -> Result<crate::shared::queries::ShqlOrdered, ShqlParseError>;

    /// Get the names of every table in this database
    ///
    /// These are the names that can follow `FROM` in a query, apart from the tables a bucket
    /// generated, which are listed here too, in their bucket's place, since they are tables the
    /// node serves and replicates; [`QuerySupport::generated_tables`] names those.
    fn table_names() -> &'static [&'static str];

    /// Get each table's own fingerprint, paired with its name, in the order of `table_names`
    ///
    /// A table's name, the type it is declared as, its row's and its projections' constants, and
    /// for a table a bucket generated the layout its rows nest, with nothing of the schema around
    /// it. Two builds whose schemas only append to each other agree on every table they share, so
    /// a snapshot's install, a scrub's digest and a backup's file are judged by this
    /// ([F93](../../../docs/src/features/operations-and-the-real-cluster.md)).
    fn table_fingerprints() -> &'static [(&'static str, u64)];

    /// Get one table's own fingerprint by its name, or `None` for a table this schema lacks
    ///
    /// # Arguments
    ///
    /// * `table` - The table's name
    fn table_fingerprint(table: &str) -> Option<u64> {
        // the schemas of this database are a handful of tables, so a scan is enough
        Self::table_fingerprints()
            .iter()
            .find(|(name, _)| *name == table)
            .map(|(_, fingerprint)| *fingerprint)
    }

    /// Get one table's own fingerprint by its identity, or `None` for a table this schema lacks
    ///
    /// # Arguments
    ///
    /// * `table` - The table's identity, the hash of its name
    fn table_fingerprint_of(table: crate::shared::identity::TableId) -> Option<u64> {
        // a table's identity is the hash of its name, so hash each name and compare
        Self::table_fingerprints()
            .iter()
            .find(|(name, _)| crate::shared::identity::TableId::of(name) == table)
            .map(|(_, fingerprint)| *fingerprint)
    }

    /// Get every table a bucket generated, paired with the bucket that generated it
    ///
    /// No client's query reaches one of these: they are refused at the front door and by the
    /// SHQL parser, and no table grant can name them
    /// ([S2](../../../docs/src/object-storage/buckets.md#what-the-macro-generates)).
    fn generated_tables() -> &'static [(&'static str, &'static str)];

    /// Get the name of every bucket in this database, in the order the schema declares them
    fn bucket_names() -> &'static [&'static str];

    /// Get the stable identity of every bucket in this database, paired with its name
    ///
    /// The hash of the bucket's marker's name, never its position, as a table's identity is.
    fn bucket_ids() -> Vec<(&'static str, crate::shared::identity::BucketId)>;

    /// Get the queries the object layer runs on a bucket's `ObjectMeta` table, by its identity
    ///
    /// `#[shoal::db]` hands out one for each bucket a schema declares, so a node serves an object
    /// operation without naming the schema ([F80](../../../docs/src/features/object-wire.md)).
    /// `None` for an identity the schema does not declare.
    ///
    /// # Arguments
    ///
    /// * `bucket` - The bucket's identity
    fn object_queries(
        bucket: crate::shared::identity::BucketId,
    ) -> Option<&'static dyn crate::shared::objects::ObjectOps<Self>>
    where
        Self: Sized,
    {
        // a schema with no bucket serves no object
        let _ = bucket;
        None
    }

    /// Get what a grant on this database can name
    ///
    /// The tables a client can query, the tables buckets generated, which a grant is refused for
    /// naming, and the buckets ([F79](../../../docs/src/features/bucket-schema.md)).
    fn served() -> crate::shared::grants::Served<'static> {
        // the tables buckets generated, which no table grant may name
        let generated = Self::generated_tables();
        // every other table, which is what a client can query
        let tables = Self::table_names()
            .iter()
            .copied()
            .filter(|table| !generated.iter().any(|(name, _)| name == table))
            .collect();
        crate::shared::grants::Served {
            tables,
            generated: generated.to_vec(),
            buckets: Self::bucket_names().to_vec(),
            // no schema declares a volume set or a file tree until M30 and M36 do (F198)
            volume_sets: Vec::new(),
            trees: Vec::new(),
        }
    }

    /// Get the stable identity of every table in this database, paired with its name
    ///
    /// The identities the control plane records when a placement is initialized and that every
    /// node compares its own against ([F39](../../../docs/src/features/membership.md)): a
    /// table's identity is the hash of its name, never its position in the schema, so a table
    /// added ahead of another moves nothing. In the order the schema declares them.
    fn table_ids() -> Vec<(&'static str, crate::shared::identity::TableId)>;

    /// Get the name of every projection in this database, paired with the table it projects
    ///
    /// These are the names that can stand in place of the `*` in a query. They are not scoped
    /// to a table here because the projection is parsed before the `FROM` clause that names
    /// the table, so completion has to offer all of them and binding is what rejects a
    /// projection of the wrong table.
    fn projection_names() -> &'static [(&'static str, &'static str)];

    /// Get the fields for a table and the role each one plays in a query
    ///
    /// # Arguments
    ///
    /// * `table` - The name of the table to get fields for
    fn table_fields(table: &str) -> Option<Vec<FieldInfo>>;

    /// Get every column of a table: its name, every role it was declared with and its type
    ///
    /// # Arguments
    ///
    /// * `table` - The name of the table to get columns for
    fn table_columns(table: &str) -> Option<Vec<ColumnInfo>>;

    /// Get the type validator for a single field in a table
    ///
    /// # Arguments
    ///
    /// * `table` - The name of the table this field is in
    /// * `field` - The name of the field to get a validator for
    fn table_field_validator(table: &str, field: &str) -> Option<TypeValidator>;

    /// Get the table name from a query
    ///
    /// # Arguments
    ///
    /// * `query` - The query to get the table name for
    fn query_table_name(query: &Self::QueryKinds) -> Self::TableNames;

    /// Get the table name from a query still in the buffer it arrived in
    ///
    /// A coordinator forwarding a query to another node never deserializes it, and needs the
    /// table to answer a failure in the right variant if the peer never answers.
    ///
    /// # Arguments
    ///
    /// * `archived` - The archived query to get the table name for
    fn archived_query_table(archived: &<Self::QueryKinds as Archive>::Archived)
        -> Self::TableNames;

    /// Build the failure a query is answered with when nothing else can answer it
    ///
    /// A query that was forwarded to a node that went away is owed exactly one response, and the
    /// only thing the origin knows about it is which table it named and where in the stream it
    /// sat. This builds that response in the table's own variant, so the client reads it through
    /// [`QuerySupport::error`] like any other failure.
    ///
    /// # Arguments
    ///
    /// * `table` - The table the query named
    /// * `id` - The bundle the query arrived in
    /// * `index` - The index the answer is owed under
    /// * `end` - Whether the query was the last of its stream
    /// * `error` - What to answer with
    fn failed(
        table: Self::TableNames,
        id: Uuid,
        index: usize,
        end: bool,
        error: ResponseError,
    ) -> Self::ResponseKinds;

    /// Get the table name from an archived response
    ///
    /// # Arguments
    ///
    /// * `archived` - The archived response to get the table name for
    fn response_table_name(
        archived: &<Self::ResponseKinds as Archive>::Archived,
    ) -> Self::TableNames;

    /// Format an archived response into column headers and row values
    ///
    /// Returns `Some((headers, rows))` for Get responses with data,
    /// `None` for non-Get responses or empty results.
    fn format_response(
        archived: &<Self::ResponseKinds as Archive>::Archived,
    ) -> Option<(Vec<&'static str>, Vec<Vec<String>>)>;
}

pub trait TableNameSupport:
    std::fmt::Display + std::fmt::Debug + PartialEq + Eq + Ord + std::hash::Hash + Clone + Copy + Send
{
    /// Get the stable identity of this table
    ///
    /// The hash of the table's name, which is stable across builds, peers and restarts where
    /// this enum's discriminant is not ([F39](../../../docs/src/features/membership.md)).
    fn table_id(&self) -> crate::shared::identity::TableId;

    /// Get where this table sits among [`QuerySupport::table_names`]
    ///
    /// The order the schema declares its tables in, so a table's name is
    /// `table_names()[table.position()]`. This build's layout and nothing more: it moves when a
    /// table is added ahead of another, so it indexes what a node compiled for itself, such as
    /// what a principal may do to each table ([F77](../../../docs/src/features/authorization.md)),
    /// and never reaches a peer, a file or the wire.
    fn position(&self) -> usize;

    /// Get the bucket that generated this table, or `None` for a table the schema declared
    ///
    /// A generated table is refused at the front door whoever asks, so this is what the
    /// coordinating shard reads before a query is routed
    /// ([F79](../../../docs/src/features/bucket-schema.md)).
    fn bucket(&self) -> Option<&'static str>;

    /// Whether this table declares an order, and so keeps an order index on each shard
    /// ([F163](../../../docs/src/features/declared-order.md))
    fn declares_order(&self) -> bool {
        // no table declares one unless its derive says it does
        false
    }
}

/// The buckets a database declares, one variant a bucket
///
/// Generated by `#[shoal::db]` beside the table enum, and uninhabited for a schema that declares
/// no bucket ([S2](../../../docs/src/object-storage/buckets.md#what-the-macro-generates)).
pub trait BucketNameSupport:
    std::fmt::Display + std::fmt::Debug + PartialEq + Eq + Ord + std::hash::Hash + Clone + Copy + Send
{
    /// Get the stable identity of this bucket, the hash of its name
    ///
    /// What a pool binding and an object frame name a bucket by, never the variant's position.
    fn bucket_id(&self) -> crate::shared::identity::BucketId;

    /// Get where this bucket sits among [`QuerySupport::bucket_names`]
    ///
    /// This build's layout and nothing more, as a table's position is: it indexes what a node
    /// compiled for itself, such as what a principal may do to each bucket, and never reaches a
    /// peer, a file or the wire.
    fn position(&self) -> usize;

    /// Get this bucket's name, which is its marker's
    fn name(&self) -> &'static str;
}

/// How a table's rows and keys hash to the partition they live in
///
/// A partition key is hashed from a row or from a key's values, the two ways frozen in
/// `shoal/tests/partition_keys.rs`, and from nothing else. There is no archived variant: one
/// hashed a string without the terminator `Hash for str` writes and wrote every integer but a
/// `u64` or a `u32` as a `u64`, so it disagreed with the live hash for most key types and had no
/// caller
/// ([Resolved #93](../../../docs/src/appendix/resolved/archived-partition-hash.md)). Code holding
/// an archived row deserializes it, or reads the key its client hashed, as routing does.
pub trait PartitionKeySupport: std::fmt::Debug + Clone + RkyvSupport + Sized {
    /// The partition key type for this data
    type PartitionKey;

    /// The name of this table
    fn name() -> &'static str;

    /// Get this rows partition key
    fn get_partition_key(&self) -> u64;

    /// Calculate the partition key for this row for this rows sort key
    ///
    /// # Arguments
    ///
    /// * `sort` - The sort key to build our partition key from
    fn get_partition_key_from_values(sort: &Self::PartitionKey) -> u64;
}

/// Schema information for a table
pub trait TableSchemaSupport {
    /// A hash over this table's name, fields, types and the roles they play in a query
    ///
    /// This is one input to the `SCHEMA_FINGERPRINT` the two peers exchange when a connection
    /// opens. It is required rather than defaulted on purpose: a default would let a hand written
    /// implementation silently opt out of the only check that catches a peer built from a
    /// different but structurally similar schema.
    const SCHEMA_FINGERPRINT: u64;

    /// Get the type validator for a given field name
    fn get_field_validator(field_name: &str) -> Option<TypeValidator>;

    /// Get the role of a field (partition, sort, or filter)
    fn get_field_role(field_name: &str) -> Option<FieldRole>;

    /// Get all valid field names
    fn field_names() -> Vec<&'static str>;

    /// Get every column of this table, in declaration order, with every role it was declared with
    ///
    /// What a column is for, where [`TableSchemaSupport::get_field_role`] is only what a where clause
    /// binds it as. None of it reaches the schema fingerprint.
    fn columns() -> Vec<ColumnInfo>;

    /// Get every field in this table paired with the role it plays in a query
    ///
    /// Fields with no role cannot be used in a where clause, so they come back with a role of
    /// `None` rather than being skipped. Callers that are building a list of usable fields
    /// should filter those out.
    fn fields() -> Vec<FieldInfo> {
        // pair each of our field names with its role
        Self::field_names()
            .into_iter()
            .map(|name| FieldInfo {
                name,
                role: Self::get_field_role(name),
            })
            .collect()
    }
}

/// Support for formatting table rows as displayable strings
///
/// This trait is implemented for archived table types to enable
/// formatting query results as ASCII tables.
pub trait TableRowFormat {
    /// Get the column headers for this table
    fn headers() -> Vec<&'static str>;

    /// Convert this row's field values to strings for display
    ///
    /// Each is text that [`read_typed`](crate::shared::queries::parser::read_typed) reads back as the field's value, or refuses
    /// ([F186](../../../docs/src/features/typed-grid-values.md)).
    fn row_values(&self) -> Vec<String>;

    /// Convert some of this row's field values to strings, as [`TableRowFormat::row_values`] does, reading
    /// none of the others
    ///
    /// A name the row has no field of is left out.
    ///
    /// # Arguments
    ///
    /// * `names` - The fields, in the order their values are wanted
    fn values_of(&self, names: &[&str]) -> Vec<String>;
}

/// The core traits that all tables require
pub trait ShoalTableSupport:
    std::fmt::Debug
    + Clone
    + RkyvSupport
    + PartitionKeySupport
    + Sized
    + DeepSizeOf
    + TableSchemaSupport
{
    /// The updates that can be applied to this table
    type Update: RkyvSupport + std::fmt::Debug + Clone;

    /// The server facing updates that can be applied to this table (just the updates no keys)
    type UpdateData: RkyvSupport + std::fmt::Debug + Clone;

    /// Any filters to apply when listing/crawling rows
    ///
    /// A conditional write carries these through a tablet group's log and every replica
    /// validates and decodes them at apply, so they are archivable, checkable and decodable
    /// wherever a table is ([F68](../../../docs/src/features/conditional-writes.md)).
    type Filters: RkyvSupport<
            Archived: for<'a> rkyv::bytecheck::CheckBytes<
                Strategy<
                    rkyv::validation::Validator<
                        rkyv::validation::archive::ArchiveValidator<'a>,
                        rkyv::validation::shared::SharedValidator,
                    >,
                    rkyv::rancor::Error,
                >,
            > + rkyv::Deserialize<Self::Filters, Strategy<Pool, rkyv::rancor::Error>>,
        > + std::fmt::Debug
        + Clone;

    /// What a conditional write expects of any of a row's fields: `{Row}Held`, one value for each field it names
    ///
    /// Beside [`ShoalTableSupport::Filters`] rather than part of it, since a get's filter is on every read's wire
    /// and names filter fields alone. It is carried, validated and decoded wherever a condition's filters are. Its
    /// default names no field, which any row meets
    /// ([F190](../../../docs/src/features/conditions-on-any-field.md)).
    type Held: RkyvSupport<
            Archived: for<'a> rkyv::bytecheck::CheckBytes<
                Strategy<
                    rkyv::validation::Validator<
                        rkyv::validation::archive::ArchiveValidator<'a>,
                        rkyv::validation::shared::SharedValidator,
                    >,
                    rkyv::rancor::Error,
                >,
            > + rkyv::Deserialize<Self::Held, Strategy<Pool, rkyv::rancor::Error>>,
        > + std::fmt::Debug
        + Clone
        + Default;

    /// A filter's long fields' values held for lookup, built once for every row the filter is held to
    /// ([O207](../../../docs/src/appendix/optimizations.md#o207-a-filter-of-many-values-is-matched-by-a-search-of-every-value-for-every-row))
    ///
    /// `{Row}FilterSet`: a [`Lookup`](crate::shared::filters::Lookup) for each filter field of a type
    /// the derive knows by name, none while its values are few enough to search in a line. Its default
    /// holds none, so a filter held to it is searched in a line throughout, as a single row's is.
    type FilterSet: Default + std::fmt::Debug + Send + Sync + 'static;

    /// The subsets of this tables rows that a get can ask to be answered with
    ///
    /// This is a unit enum naming every projection declared for this table, plus the whole
    /// row itself. It is what a get carries over the wire, and what the database matches on
    /// to pick the row type a scan builds. Its default is the whole row, so a get that never
    /// names a projection behaves exactly as it did before projections existed.
    type Projection: RkyvSupport + std::fmt::Debug + Clone + Copy + Default + PartialEq + Eq + Send;

    /// The fields of this table a scan's aggregate may name: `{Row}Aggregate` for a row with a field
    /// marked `#[shoal(aggregate)]`, and [`NoAggregates`](crate::shared::aggregates::NoAggregates)
    /// otherwise ([F156](../../../docs/src/features/shard-aggregates.md))
    type Aggregates: crate::shared::aggregates::AggregateFields;

    /// The value of the field at a position where it lies archived: none for a position no aggregate may
    /// name, and `Some(None)` for an option's empty row
    ///
    /// # Arguments
    ///
    /// * `position` - The field's position among the row's fields
    /// * `row` - The archived row
    fn aggregate_value(
        _position: u16,
        _row: &<Self as rkyv::Archive>::Archived,
    ) -> Option<Option<crate::shared::aggregates::Number>> {
        None
    }

    /// The value of the field at a position of a resident row, the same one
    /// [`ShoalTableSupport::aggregate_value`] reads of its archive
    /// ([F195](../../../docs/src/features/partition-totals.md))
    ///
    /// # Arguments
    ///
    /// * `position` - The field's position among the row's fields
    fn aggregate_native(&self, _position: u16) -> Option<Option<crate::shared::aggregates::Number>> {
        None
    }

    /// What kind of number the field at a position is, if a scan's aggregate may name it
    ///
    /// # Arguments
    ///
    /// * `position` - The field's position among the row's fields
    fn aggregate_kind(position: u16) -> Option<crate::shared::aggregates::AggregateKind> {
        <Self::Aggregates as crate::shared::aggregates::AggregateFields>::from_position(position)
            .map(crate::shared::aggregates::AggregateFields::kind)
    }

    /// Every field of this table by name, which a scan is grouped by or counts: `{Row}Group`
    /// ([F191](../../../docs/src/features/grouped-aggregates.md))
    type Groups: crate::shared::groups::GroupFields;

    /// Every field of this table's rows by position: its name, and what kind of key its values are if a scan can
    /// be grouped by it (F191)
    fn group_fields() -> &'static [crate::shared::groups::GroupFieldInfo] {
        &[]
    }

    /// The value of the field at a position as a group's key, where it lies archived: none for a position of no
    /// field, or of one whose values are no keys (F191)
    ///
    /// # Arguments
    ///
    /// * `position` - The field's position among the row's fields
    /// * `row` - The archived row
    fn group_key(
        _position: u16,
        _row: &<Self as rkyv::Archive>::Archived,
    ) -> Option<crate::shared::groups::GroupKeyRef<'_>> {
        None
    }

    /// Whether a row has a value for the field at a position, which only an empty option has not: none for a
    /// position of no field (F191)
    ///
    /// # Arguments
    ///
    /// * `position` - The field's position among the row's fields
    /// * `row` - The archived row
    fn has_value(_position: u16, _row: &<Self as rkyv::Archive>::Archived) -> Option<bool> {
        None
    }

    /// Whether a resident row has a value for the field at a position, the same answer
    /// [`ShoalTableSupport::has_value`] reads of its archive
    /// ([F196](../../../docs/src/features/null-tests.md))
    ///
    /// # Arguments
    ///
    /// * `position` - The field's position among the row's fields
    fn has_value_native(&self, _position: u16) -> Option<bool> {
        None
    }

    /// Swap every field an update sets with this row's own, so the row holds the update's values and the
    /// update the row's ([item 378](../../../docs/src/appendix/resolved/update-row-bound.md))
    ///
    /// Swapping twice leaves both as they were, so a row is measured as an update would leave it with
    /// nothing cloned: swap, measure, swap again.
    ///
    /// # Arguments
    ///
    /// * `update` - The update's values, which take the row's in their place
    fn swap_update(&mut self, update: &mut Self::UpdateData);

    /// What this row's archive measures, at least its exact length and the same on every copy that holds
    /// the row ([`archived_len`], item 378)
    ///
    /// # Errors
    ///
    /// A row whose archive cannot be written.
    fn archived_len(&self) -> Result<usize, rkyv::rancor::Error>;

    /// Hold a filter's long fields' values for lookup, once for every row it is held to (O207)
    ///
    /// A scan builds it once a page and a get once on each shard. A field whose values are no more
    /// than its type's cut-over, or whose type the derive does not know, is left to its line search.
    ///
    /// # Arguments
    ///
    /// * `filter` - The filter whose values are held
    fn filter_set(filter: &Self::Filters) -> Self::FilterSet;

    /// Whether a row passes a filter, each field held as a set looked up and the rest searched in a line
    /// (O207)
    ///
    /// # Arguments
    ///
    /// * `filter` - The filter to apply
    /// * `set` - The filter's values held for lookup, built from this same filter
    /// * `row` - The row to filter
    fn is_filtered_by(filter: &Self::Filters, set: &Self::FilterSet, row: &Self) -> bool;

    /// Whether a row where it lies archived passes a filter, each field held as a set looked up and the
    /// rest searched in a line (O207)
    ///
    /// # Arguments
    ///
    /// * `filter` - The filter to apply
    /// * `set` - The filter's values held for lookup, built from this same filter
    /// * `row` - The archived row to filter
    fn is_filtered_archived_by(
        filter: &Self::Filters,
        set: &Self::FilterSet,
        row: &<Self as rkyv::Archive>::Archived,
    ) -> bool;

    /// Determine if a row should be filtered, every field's values searched in a line
    ///
    /// This is what a conditional write and an unsorted exists judge their one row by: a lookup built
    /// for one row never pays for itself (O207).
    ///
    /// # Arguments
    ///
    /// * `filters` - The filters to apply
    /// * `row` - The row to filter
    fn is_filtered(filter: &Self::Filters, row: &Self) -> bool {
        // a set that holds nothing searches every field in a line
        Self::is_filtered_by(filter, &Self::FilterSet::default(), row)
    }

    /// Determine if a row should be filtered, every field's values searched in a line
    ///
    /// # Arguments
    ///
    /// * `filters` - The filters to apply
    /// * `row` - The row to filter
    fn is_filtered_archived(
        filter: &Self::Filters,
        row: &<Self as rkyv::Archive>::Archived,
    ) -> bool {
        // a set that holds nothing searches every field in a line
        Self::is_filtered_archived_by(filter, &Self::FilterSet::default(), row)
    }

    /// Whether a row holds every value a condition expects of it (F190)
    ///
    /// # Arguments
    ///
    /// * `held` - The fields the condition names, and what each has to hold
    /// * `row` - The row to judge
    fn is_held(held: &Self::Held, row: &Self) -> bool;

    /// Whether an archived row holds every value a condition expects of it (F190)
    ///
    /// Each field named is read out of the archive and compared as [`ShoalTableSupport::is_held`] compares it, by its
    /// own type's equality, so a row is judged alike whether it is resident or still in its archive. No other field
    /// is read.
    ///
    /// # Arguments
    ///
    /// * `held` - The fields the condition names, and what each has to hold
    /// * `row` - The archived row to judge
    fn is_held_archived(held: &Self::Held, row: &<Self as rkyv::Archive>::Archived) -> bool;

    /// Whether a row holds every value a condition expects of it, a `NaN` being held by any other (F185)
    ///
    /// # Arguments
    ///
    /// * `held` - The fields the condition names, and what each has to hold
    /// * `row` - The row to judge
    fn is_held_same(held: &Self::Held, row: &Self) -> bool;

    /// Whether an archived row holds every value a condition expects of it, a `NaN` being held by any other (F185)
    ///
    /// Each field named is read out of the archive and compared as [`ShoalTableSupport::is_held_same`] compares it.
    ///
    /// # Arguments
    ///
    /// * `held` - The fields the condition names, and what each has to hold
    /// * `row` - The archived row to judge
    fn is_held_same_archived(held: &Self::Held, row: &<Self as rkyv::Archive>::Archived) -> bool;

    /// Whether a condition names a value with a `NaN` in it, which [`ShoalTableSupport::is_held`] says no row holds and
    /// [`ShoalTableSupport::is_held_same`] says one may (F185)
    ///
    /// # Arguments
    ///
    /// * `held` - The fields the condition names, and what each has to hold
    fn names_nan(held: &Self::Held) -> bool;
}

/// A subset of a tables row that a get can be answered with instead of the whole row
///
/// A projection is built from a row rather than read from one, so the two ways a partition can
/// be held each get their own constructor: a resident partition holds rows, and a partition
/// still in the archive it was read from holds their archived forms. Building from the archived
/// form is the reason projections are worth having at all, since it copies only the fields the
/// projection named instead of every field the row has.
///
/// A whole row is the identity projection of itself, which is what keeps a projected get and an
/// unprojected one the same code path. `from_row` on a row is a clone and `from_archived` on a
/// row is the deserialize a get has always done, so the unprojected path costs what it always
/// did once these are inlined.
///
/// ~~A projection has to carry its rows partition key, because the shard collecting the shares of
/// a split get puts the rows back in the order the query named their partitions in, and it asks
/// each row which partition it came from to do it.~~ **No longer true.** A get's answer carries
/// the index of the partitions its rows came from
/// ([F27](../../../docs/src/features/grouped-responses.md)), so nothing asks a row where it came
/// from and a projection is free to leave its table's partition key out.
///
/// So this trait does not require `PartitionKeySupport`, which it did until
/// [Resolved #365](../../../docs/src/appendix/resolved/projection-without-its-partition-key.md),
/// and the derive refused a projection that marked no partition field. A projection that marks
/// its row's partition key still implements it, held to its row's key by type. **Nothing generic
/// over a projection may ask it for a partition key**: a get's rows are ordered by its answer's
/// groups, and a scan's by its page's partitions.
pub trait ShoalProjection:
    std::fmt::Debug + Clone + RkyvSupport + Rearchive + Sized + Send + 'static
{
    /// The table whose rows this projects
    type Row: ShoalTableSupport;

    /// A hash over this projection's name, fields, types and order
    ///
    /// A projection reaches the wire because each one adds a variant to the generated response
    /// kinds enum, and an archived enum's discriminants are wire state. So a projection that was
    /// added, removed or reshaped has to move the database's fingerprint the same way a table
    /// does.
    const SCHEMA_FINGERPRINT: u64;

    /// Which of its tables projections this type is
    ///
    /// This is what a get carries over the wire, and what the database matches on to pick this
    /// type back up when the query reaches the shard that answers it.
    const PROJECTION: <Self::Row as ShoalTableSupport>::Projection;

    /// How to borrow this projection out of a resident row, when it *is* that row
    ///
    /// The identity projection of a row is the row, so a get that named no projection can be
    /// answered with the rows a partition already holds instead of with copies of them — which
    /// is the whole of [O2](../../../docs/src/appendix/optimizations.md)'s resident half. Every
    /// other projection is a strict subset of its row and has to be built, so this is `None`.
    ///
    /// **A projection cannot lie about this.** The only impl that sets it is the one the table
    /// derive writes on the row itself, where `Self::Row = Self` is what makes `|row| row`
    /// type-check at all. A projection that tried would not compile, so this is a claim the
    /// compiler checks rather than one a reviewer has to.
    const IDENTITY: Option<fn(&Self::Row) -> &Self> = None;

    /// How to borrow this projection out of a row that is still in an archive, when it *is* that row
    ///
    /// The archived twin of [`ShoalProjection::IDENTITY`], and it exists for the same reason: a
    /// get that named no projection can be answered out of the archive a partition was read from
    /// instead of out of rows materialized from it, which is
    /// [O40](../../../docs/src/appendix/optimizations.md) and the open half of O2. Every other
    /// projection is a strict subset of its row — its archived form is a *different* type with
    /// different fields — so this is `None`, and such a get builds its rows as it always did.
    ///
    /// **A projection cannot lie about this either.** Only the impl the table derive writes on the
    /// row itself can set it, where `Self::Row = Self` is what makes the identity function
    /// type-check. The two constants are set and cleared together.
    const ARCHIVED_IDENTITY: Option<
        fn(&<Self::Row as Archive>::Archived) -> &<Self as Archive>::Archived,
    > = None;

    /// Build this projection from a resident row
    ///
    /// # Arguments
    ///
    /// * `row` - The row to project
    fn from_row(row: &Self::Row) -> Self;

    /// Build this projection from a row that is still in the archive it was read from
    ///
    /// Only the fields this projection named are read out of the archive, so a projection of a
    /// wide row skips deserializing every field it left out.
    ///
    /// # Arguments
    ///
    /// * `row` - The archived row to project
    fn from_archived(row: &<Self::Row as Archive>::Archived) -> Self;
}

#[cfg(test)]
mod tests {
    //! What [`RkyvSupport::access`] refuses, which is the check every peer runs on what it reads
    //! ([Resolved #368 and #470](../../../docs/src/appendix/resolved/archived-map-counts.md))
    use super::RkyvSupport;
    use rkyv::{Archive, Deserialize, Serialize};
    use std::collections::{BTreeMap, HashMap};

    /// How many entries each map holds
    ///
    /// Forty puts a B-tree past one leaf, so its inner nodes' entries are counted too, and leaves
    /// a hash table's capacity several buckets above its count, so a count raised by one is still
    /// below it and only a count of its full buckets can refuse it.
    const ENTRIES: u64 = 40;

    /// One map of each kind rkyv archives, as a row's map fields would hold them
    #[derive(Archive, Serialize, Deserialize, Debug)]
    struct Maps {
        /// A B-tree, which archives as `ArchivedBTreeMap`
        tree: BTreeMap<u64, u64>,
        /// A hash map, which archives as `ArchivedHashMap` over a swiss table
        hash: HashMap<u64, u64>,
    }

    impl RkyvSupport for Maps {}

    /// The archived bytes of a `Maps` of [`ENTRIES`] entries a map
    fn archived() -> rkyv::util::AlignedVec {
        // the same entries in both maps
        let tree: BTreeMap<u64, u64> = (0..ENTRIES).map(|key| (key, key * 7)).collect();
        let hash: HashMap<u64, u64> = tree.iter().map(|(key, value)| (*key, *value)).collect();
        RkyvSupport::serialize(&Maps { tree, hash }).expect("two maps archive")
    }

    /// Where a map's stored count lies in its archive, checked to hold the count it should
    ///
    /// Both maps archive as a four byte relative pointer and then their count: the B-tree's to
    /// its root, the hash table's to its buckets.
    ///
    /// # Arguments
    ///
    /// * `bytes` - The archive the map lies in
    /// * `map` - The archived map, wherever it lies in `bytes`
    fn count_at<M>(bytes: &[u8], map: &M) -> usize {
        // the map's offset in its archive, its count four bytes past it
        let at = std::ptr::from_ref(map) as usize - bytes.as_ptr() as usize + 4;
        assert_eq!(
            bytes[at..at + 4],
            (ENTRIES as u32).to_le_bytes(),
            "a map's count lies after its pointer"
        );
        at
    }

    /// Change a map's stored count and assert its archive is refused, and for what
    ///
    /// # Arguments
    ///
    /// * `bytes` - A valid archive of a `Maps`
    /// * `at` - Where the map's count lies
    /// * `why` - What rkyv's refusal says
    fn refused(bytes: &rkyv::util::AlignedVec, at: usize, why: &str) {
        // a count one below its entries, and one above
        for count in [ENTRIES - 1, ENTRIES + 1] {
            let mut changed = bytes.clone();
            changed[at..at + 4].copy_from_slice(&(count as u32).to_le_bytes());
            match Maps::access(&changed) {
                Ok(_) => panic!("a map holding {ENTRIES} entries and counting {count} validated"),
                Err(error) => {
                    let said = error.to_string();
                    assert!(said.contains(why), "a count of {count} refused for {said:?}, not {why:?}");
                }
            }
        }
    }

    /// A B-tree whose stored count is not the entries its nodes hold is refused at validation
    ///
    /// rkyv 0.8.12 checked each node and never the count, and its iterator counts down from the
    /// count, so a count below the entries overflowed it (item 368). Since 0.8.18 its check sums
    /// every leaf's and inner node's entries and refuses a count that is not their total.
    #[test]
    fn an_archived_b_tree_whose_count_is_not_its_entries_is_refused() {
        // a valid archive, read back whole
        let bytes = archived();
        let maps = Maps::access(&bytes).expect("an archive of two maps validates");
        assert_eq!(maps.tree.iter().count(), ENTRIES as usize);
        // its B-tree's count, lowered and raised
        let at = count_at(&bytes, &maps.tree);
        refused(&bytes, at, "B-tree map claimed to have");
    }

    /// A hash table whose stored count is not its full buckets is refused at validation
    ///
    /// rkyv 0.8.12 checked the count only against the capacity, and its iterator walks control
    /// bytes until the count is spent, so a count above the full buckets read past them (item
    /// 470). Since 0.8.18 its check counts the full buckets and refuses a count that is not theirs.
    #[test]
    fn an_archived_hash_map_whose_count_is_not_its_full_buckets_is_refused() {
        // a valid archive, read back whole
        let bytes = archived();
        let maps = Maps::access(&bytes).expect("an archive of two maps validates");
        assert_eq!(maps.hash.iter().count(), ENTRIES as usize);
        // its hash table's count, lowered and raised
        let at = count_at(&bytes, &maps.hash);
        refused(&bytes, at, "different number of elements");
    }
}
