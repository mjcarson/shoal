//! A `SHOW` of a table's largest or busiest partitions, bound to a schema
//! ([F193](../../../../docs/src/features/hot-partitions.md))

use std::time::Duration;

use super::parser::{rename_table, ColumnRole, ParsedShow, ShowBy};
use crate::client::ShqlParseError;
use crate::shared::identity::TableId;
use crate::shared::protocol::partitions::{PartitionRow, PartitionWeight, PartitionsAsk, PartitionsBy};
use crate::shared::traits::QuerySupport;

/// A SHQL `SHOW` statement bound to a schema's table, each partition it answers drawn as a row of
/// [`ShqlShow::headers`]
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ShqlShow {
    /// The table whose partitions it shows
    pub table: TableId,
    /// The table's name
    pub table_name: &'static str,
    /// The table's partition fields, in the order it declares them
    pub keys: Vec<&'static str>,
    /// What the partitions are ranked by
    pub by: ShowBy,
    /// The most partitions it shows
    pub limit: u32,
}

impl ShqlShow {
    /// Parse a `SHOW` statement and bind it to one of a schema's tables by name
    ///
    /// # Arguments
    ///
    /// * `query` - The statement
    ///
    /// # Errors
    ///
    /// A statement that does not parse, and one that names a table the schema lacks or that a bucket generated,
    /// pointing at the table's name.
    pub fn parse<S: QuerySupport>(query: &str) -> Result<Self, ShqlParseError> {
        let parsed = ParsedShow::new(query)?;
        let (start, end) = parsed.table_span;
        let name = parsed.table_name.as_str();
        // a table a bucket generated is there, but no statement reaches it
        if let Some((_, bucket)) = S::generated_tables().iter().find(|(table, _)| *table == name) {
            let message = format!("'{name}' is a table bucket {bucket} generated, which no query reaches; it is reached through the bucket alone");
            return Err(ShqlParseError::new(message, start, end, query));
        }
        // the table by its name, and the fields that say which partition is which
        let found = S::table_ids().into_iter().find(|(table, _)| *table == name);
        let (Some((table_name, table)), Some(columns)) = (found, S::table_columns(name)) else {
            return Err(ShqlParseError::new(format!("Unknown table '{name}'"), start, end, query)
                .with_fix(rename_table::<S>(name, parsed.table_span)));
        };
        let keys = columns.iter().filter(|column| column.has_role(ColumnRole::Partition)).map(|column| column.name).collect();
        Ok(ShqlShow { table, table_name, keys, by: parsed.by, limit: parsed.limit })
    }

    /// What each node is asked for this statement
    ///
    /// # Arguments
    ///
    /// * `within` - How long a pass over the partitions may take, which a count of queries has no use for
    #[must_use]
    pub fn ask(&self, within: Duration) -> PartitionsAsk {
        // no time a statement or a session names is past what the wire has room for
        let ms = |time: Duration| u32::try_from(time.as_millis()).unwrap_or(u32::MAX);
        let by = match self.by {
            ShowBy::Largest => PartitionsBy::Bytes { within_ms: ms(within) },
            ShowBy::Busiest { window } => PartitionsBy::Queries { window_ms: ms(window) },
        };
        PartitionsAsk { table: self.table, by, limit: self.limit }
    }

    /// The names of what is said of each partition, after its key's fields
    #[must_use]
    pub const fn figures(&self) -> &'static [&'static str] {
        match self.by {
            ShowBy::Largest => &["bytes"],
            ShowBy::Busiest { .. } => &["queries", "reads", "writes", "per_second"],
        }
    }

    /// The name of each column a partition's values come under
    #[must_use]
    pub fn headers(&self) -> Vec<&'static str> {
        self.keys.iter().chain(self.figures()).copied().collect()
    }

    /// A partition as a row of [`ShqlShow::headers`], its key's fields null, as a row writes one, where no node
    /// holds a row to read them from
    ///
    /// # Arguments
    ///
    /// * `partition` - The partition
    /// * `counted_ms` - How long its queries were counted for, in milliseconds
    #[must_use]
    pub fn row(&self, partition: &PartitionRow, counted_ms: u32) -> Vec<String> {
        // a row is as wide as its headers whatever a node said of the key
        let mut row = partition.key.clone().unwrap_or_default();
        row.resize(self.keys.len(), "None".to_owned());
        match partition.weight {
            PartitionWeight::Bytes(bytes) => row.push(bytes.to_string()),
            weight @ PartitionWeight::Queries { reads, writes } => {
                // tenths by integers, so a figure is said the same everywhere
                let tenths = weight.rank().saturating_mul(10_000) / u64::from(counted_ms.max(1));
                row.extend([weight.rank().to_string(), reads.to_string(), writes.to_string()]);
                row.push(format!("{}.{}", tenths / 10, tenths % 10));
            }
        }
        row
    }
}
