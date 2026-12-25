//! A borrowing handle that sends every bundle at one latency level
//!
//! [`Shoal::at`] names a level once for a run of sends, rather than a [`SendOptions`] each; every bundle sent
//! through the handle carries it in two of its frame's header flag bits, which a server built before levels keeps
//! and never reads ([F173](../../../../docs/src/features/latency-levels-on-the-wire.md)).

use rkyv::de::Pool;
use rkyv::rancor::Strategy;
use rkyv::Archive;
use shoal_proto::client::Errors;
use shoal_proto::shared::levels::LatencyLevel;
use shoal_proto::shared::queries::Queries;
use shoal_proto::shared::traits::QuerySupport;

use super::{SendOptions, Shoal, ShoalQueryStream, ShoalResponse, ShoalResultStream};

/// A client's sends at one latency level, borrowed from the client
///
/// A [`Shoal`] is not `Clone`, since its drop stops its connections' proxy, so the handle borrows it. Every send
/// takes the client's own options, its default read level among them, with the level beside them.
pub struct At<'a, S: QuerySupport> {
    /// The client the bundles go through
    client: &'a Shoal<S>,
    /// The client's options with the level set, which every send through the handle uses
    options: SendOptions,
}

impl<S: QuerySupport> Shoal<S> {
    /// Send at a latency level: every bundle sent through the handle asks for it
    ///
    /// Critical needs the `critical` grant on every table a bundle names, which `all` never implies, and is
    /// refused by name without it; Standard and Bulk need nothing past what the queries do. A bundle that names
    /// none is served at Standard ([F173](../../../../docs/src/features/latency-levels-on-the-wire.md)).
    ///
    /// # Arguments
    ///
    /// * `level` - The level
    ///
    /// # Examples
    ///
    /// ```ignore
    /// use shoal::client::LatencyLevel;
    ///
    /// let answer = client.at(LatencyLevel::Critical).send_one(MovieGet::new(7)).await?;
    /// ```
    #[must_use]
    pub fn at(&self, level: LatencyLevel) -> At<'_, S> {
        At {
            client: self,
            options: self.read_options.clone().latency(level),
        }
    }
}

impl<S: QuerySupport> At<'_, S> {
    /// The level this handle sends at
    #[must_use]
    pub fn level(&self) -> Option<LatencyLevel> {
        self.options.latency
    }

    /// Send a bundle at this handle's level, as [`Shoal::send_with`] does with the client's options
    ///
    /// # Arguments
    ///
    /// * `queries` - The queries to execute
    ///
    /// # Errors
    ///
    /// What [`Shoal::send_with`] refuses.
    pub async fn send(&self, queries: Queries<S>) -> Result<ShoalResultStream<S>, Errors> {
        self.client.send_with(queries, &self.options).await
    }

    /// Send a bundle at this handle's level and collect every answer, as [`Shoal::exec_with`] does
    ///
    /// # Arguments
    ///
    /// * `queries` - The queries to execute
    ///
    /// # Errors
    ///
    /// What [`Shoal::exec_with`] refuses.
    pub async fn exec(&self, queries: Queries<S>) -> Result<Vec<ShoalResponse<S>>, Errors>
    where
        <S::ResponseKinds as Archive>::Archived:
            rkyv::Deserialize<S::ResponseKinds, Strategy<Pool, rkyv::rancor::Error>>,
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
        self.client.exec_with(queries, &self.options).await
    }

    /// Send one query at this handle's level and wait for its answer, as [`Shoal::send_one_with`] does
    ///
    /// # Arguments
    ///
    /// * `query` - The query to execute
    ///
    /// # Errors
    ///
    /// What [`Shoal::send_one_with`] refuses.
    pub async fn send_one<Q: Into<S::QueryKinds>>(&self, query: Q) -> Result<ShoalResponse<S>, Errors>
    where
        <S::ResponseKinds as Archive>::Archived:
            rkyv::Deserialize<S::ResponseKinds, Strategy<Pool, rkyv::rancor::Error>>,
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
        self.client.send_one_with(query, &self.options).await
    }

    /// Open a stream whose every bundle goes at this handle's level, as [`Shoal::stream_with`] does
    ///
    /// # Errors
    ///
    /// What [`Shoal::stream_with`] refuses.
    pub fn stream(&self) -> Result<(ShoalQueryStream<S>, ShoalResultStream<S>), Errors> {
        self.client.stream_with(self.options.clone())
    }
}
