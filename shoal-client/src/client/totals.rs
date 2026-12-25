//! A partition's totals, folded by the shard that holds it
//! ([F179](../../../docs/src/features/partition-totals.md))
//!
//! A total is of the rows a get would answer with, and none of them is sent. A get of several partitions answers one
//! total of them all, and is served at the level a get is.
//!
//! # Invariants
//!
//! **No total is sent to a cluster below [`TOTALS_WIRE_VERSION`].** A node of an older build cannot read the query
//! and ends the connection, and every query on it, so the activated wire is read first, once a client.
//!
//! **An answer is held to what was asked** before it is handed on: its terms, and what so many rows could come to.

use std::sync::atomic::Ordering;

use rkyv::de::Pool;
use rkyv::rancor::Strategy;
use rkyv::Archive;
use shoal_proto::client::Errors;
use shoal_proto::shared::aggregates::{AggregateKind, AggregateTerm, Aggregates, Partial};
use shoal_proto::shared::protocol::{ProtocolError, TOTALS_WIRE_VERSION};
use shoal_proto::shared::queries::ShqlTotal;
use shoal_proto::shared::responses::ResponseActionNames;
use shoal_proto::shared::traits::{QuerySupport, ShoalTableSupport, TotalQuery};
use tracing::instrument;

use super::running::Gate;
use super::{SendOptions, Shoal};

/// The gate of a partition's totals
const TOTALS: Gate = Gate {
    wire: TOTALS_WIRE_VERSION,
    what: "a partition's totals are answered",
};

impl<S: QuerySupport> Shoal<S>
where
    <S::ResponseKinds as Archive>::Archived: rkyv::Deserialize<S::ResponseKinds, Strategy<Pool, rkyv::rancor::Error>>,
    for<'a> <<S as QuerySupport>::ResponseKinds as Archive>::Archived: rkyv::bytecheck::CheckBytes<
        Strategy<
            rkyv::validation::Validator<
                rkyv::validation::archive::ArchiveValidator<'a>,
                rkyv::validation::shared::SharedValidator,
            >,
            rkyv::rancor::Error,
        >,
    >,
{
    /// Ask for totals of the rows a get would answer with: how many there are, and sums, leasts and greatests of
    /// their fields, folded where they lie, with no row sent
    ///
    /// Partitions with no row the get keeps count none, and every other total of them is none.
    ///
    /// # Arguments
    ///
    /// * `query` - The get, a table's `{Row}Get` with no limit; its projection says nothing here
    /// * `aggregates` - What is asked beside the count
    ///
    /// # Examples
    ///
    /// ```ignore
    /// let total = client
    ///     .total(MovieGet::new(vec![1999]), Aggregates::new().sum(MovieAggregate::Revenue))
    ///     .await?;
    /// println!("{} movies earned {:?}", total.rows, total.sum(MovieAggregate::Revenue));
    /// ```
    ///
    /// # Errors
    ///
    /// A get with a limit, more terms than a total carries, a cluster that has not activated
    /// [`TOTALS_WIRE_VERSION`], a partition that could not be read, or an integer sum past 128 bits.
    pub async fn total<Q: TotalQuery + Into<S::QueryKinds>>(
        &self,
        query: Q,
        aggregates: Aggregates<<Q::Row as ShoalTableSupport>::Aggregates>,
    ) -> Result<Partial, Errors> {
        self.total_with(query, aggregates, &self.read_options).await
    }

    /// [`Shoal::total`] with the read served as the options say
    ///
    /// # Arguments
    ///
    /// * `query` - The get
    /// * `aggregates` - What is asked beside the count
    /// * `options` - How the read is served
    ///
    /// # Errors
    ///
    /// As [`Shoal::total`] does.
    #[instrument(name = "Shoal::total", skip_all, err(Debug))]
    pub async fn total_with<Q: TotalQuery + Into<S::QueryKinds>>(
        &self,
        query: Q,
        aggregates: Aggregates<<Q::Row as ShoalTableSupport>::Aggregates>,
        options: &SendOptions,
    ) -> Result<Partial, Errors> {
        // what a total cannot carry is refused by name, before anything is sent
        aggregates.check().map_err(|why| Errors::Config(why.to_owned()))?;
        let query = S::into_total(query.into(), aggregates.terms()).map_err(|why| Errors::Config(why.to_owned()))?;
        self.send_total(query, aggregates.terms(), <Q::Row as ShoalTableSupport>::aggregate_kind, options).await
    }

    /// Ask for the total a SHQL `SELECT` of aggregates names, which the statement's
    /// [`aggregate`](ShqlTotal::aggregate) reads as a row
    ///
    /// # Arguments
    ///
    /// * `total` - The statement, as `QuerySupport::parse_total` bound it
    ///
    /// # Errors
    ///
    /// As [`Shoal::total`] does.
    pub async fn total_shql(&self, total: ShqlTotal<S::QueryKinds>) -> Result<Partial, Errors> {
        self.total_shql_with(total, &self.read_options).await
    }

    /// [`Shoal::total_shql`] with the read served as the options say
    ///
    /// # Arguments
    ///
    /// * `total` - The statement, as `QuerySupport::parse_total` bound it
    /// * `options` - How the read is served
    ///
    /// # Errors
    ///
    /// As [`Shoal::total`] does.
    #[instrument(name = "Shoal::total_shql", skip_all, err(Debug))]
    pub async fn total_shql_with(&self, total: ShqlTotal<S::QueryKinds>, options: &SendOptions) -> Result<Partial, Errors> {
        self.send_total(total.query, &total.aggregate.terms, total.aggregate.kind_of, options).await
    }

    /// Ask for the total a SHQL `SELECT` of aggregates names, from its text
    ///
    /// # Arguments
    ///
    /// * `query` - The statement: `SELECT COUNT(*), SUM(f), MIN(f), MAX(f), AVG(f) FROM <table> WHERE <keys>`
    ///
    /// # Errors
    ///
    /// A statement that is no well formed `SELECT` of aggregates of one of the schema's tables, and as
    /// [`Shoal::total`] does.
    pub async fn total_text(&self, query: &str) -> Result<Partial, Errors> {
        self.total_shql(S::parse_total(query)?).await
    }

    /// Send a total's query and hold its answer to what was asked
    ///
    /// # Arguments
    ///
    /// * `query` - The query
    /// * `terms` - What it asks
    /// * `kind_of` - The kind of number the table's field at a position is, if an aggregate may name it
    /// * `options` - How the read is served
    ///
    /// # Errors
    ///
    /// As [`Shoal::total`] does, and an answer no total of these terms could be.
    async fn send_total(
        &self,
        query: S::QueryKinds,
        terms: &[AggregateTerm],
        kind_of: fn(u16) -> Option<AggregateKind>,
        options: &SendOptions,
    ) -> Result<Partial, Errors> {
        // a cluster never goes back to a wire before one it activated, so a yes is kept
        if !self.totals_served.load(Ordering::Relaxed) {
            self.is_served(TOTALS).await?;
            self.totals_served.store(true, Ordering::Relaxed);
        }
        let response = self.send_one_with(query, options).await?;
        let answer = response.get_total().ok_or_else(|| Errors::UnexpectedResponseKind {
            expected: ResponseActionNames::Total,
            actual: response.kind(),
        })?;
        let answered = answer.partial().map_err(Errors::Protocol)?;
        // another query's total, or one no rows could come to, is never handed on
        let malformed = |why| Errors::Protocol(ProtocolError::MalformedScan(why));
        if answered.terms != terms {
            return Err(malformed("a total was answered for other terms than it asked"));
        }
        Partial::judged(answered.rows, terms, answered.values, kind_of).map_err(malformed)
    }
}
