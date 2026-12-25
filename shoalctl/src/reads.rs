//! A statement that reads, read to its end
//!
//! A tab reads a page each time its view asks for one. An [export](crate::exports) and a [script](crate::script) want every
//! row, so they share what is here: each page is handed to a [`RowSink`], and the next is asked for only once it was taken.

use rkyv::Archive;
use shoal::client::partitions::ClusterPartitions;
use shoal::client::scans::{PageFacts, Scan};
use shoal::client::Errors;
use shoal::shared::aggregates::Partial;
use shoal::shared::groups::Groups;
use shoal::shared::queries::{ShqlAggregate, ShqlScan, ShqlShow, ShqlTotal};
use shoal::traits::QuerySupport;

use crate::components::{Statement, refusal, written_key};
use crate::session::Session;

/// How many rows are taken at a time of an answer held whole, and asked for at a time of an ordered scan
pub(crate) const ROWS_AT_ONCE: usize = 1_000;

/// The names of an answer's columns, and its rows
pub(crate) type Answer = (Vec<&'static str>, Vec<Vec<String>>);

/// Where the rows of a statement go
pub(crate) trait RowSink: Send {
    /// Take some rows
    ///
    /// # Arguments
    ///
    /// * `rows` - The rows
    fn rows(&mut self, rows: &[Vec<String>]) -> impl Future<Output = Result<(), String>> + Send;

    /// Hear what a page was
    ///
    /// # Arguments
    ///
    /// * `facts` - What it was
    fn read(&mut self, _facts: &PageFacts) {}

    /// Hear what the rows do not say of themselves, such as a member that did not answer
    ///
    /// # Arguments
    ///
    /// * `said` - What there is to say
    fn caution(&mut self, _said: &str) {}
}

/// The most identities of partitions with no key that are said
const UNNAMED_SAID: usize = 3;

/// Read a table's largest or busiest partitions, as rows and what there is to say of them all
///
/// # Arguments
///
/// * `session` - What to read through, and how
/// * `show` - The statement
///
/// # Errors
///
/// What it was refused as.
pub(crate) async fn read_show<S>(session: &Session<S>, show: &ShqlShow) -> Result<(Vec<Vec<String>>, Option<String>), Errors>
where
    S: QuerySupport + Send + Sync + 'static,
{
    let found = session.show(show).await?;
    let rows = found.rows.iter().map(|row| show.row(row, found.window_ms)).collect();
    Ok((rows, cautions(&found)))
}

/// What there is to say of partitions beside their rows, if there is anything: what was not read, not counted or
/// not named
///
/// # Arguments
///
/// * `found` - The partitions
fn cautions(found: &ClusterPartitions) -> Option<String> {
    let mut said = Vec::new();
    // what is missing altogether first, since it may hide the largest
    for (node, why) in &found.unreached {
        said.push(format!("{node} did not answer: {why}"));
    }
    if !found.silent_shards.is_empty() {
        let shards: Vec<String> = found.silent_shards.iter().map(|(node, shard)| format!("{shard} of {node}")).collect();
        said.push(format!("no answer in time from shard {}", shards.join(", ")));
    }
    for (node, left) in &found.tablets_left {
        said.push(format!("{node} ran out of time with {left} tablets to go: SET DEADLINE gives it longer"));
    }
    if found.undercount > 0 {
        said.push(format!("a partition may have {} more queries than are shown", found.undercount));
    }
    // a row with no key is known by its identity alone, which its cells do not say
    let unnamed: Vec<u64> = found.rows.iter().filter(|row| row.key.is_none()).map(|row| row.id).collect();
    if !unnamed.is_empty() {
        let ids: Vec<String> = unnamed.iter().take(UNNAMED_SAID).map(|id| format!("{id:016x}")).collect();
        let more = if unnamed.len() > UNNAMED_SAID { ", ..." } else { "" };
        said.push(format!("{} with no key hold no row: {}{more}", unnamed.len(), ids.join(", ")));
    }
    (!said.is_empty()).then(|| said.join("; "))
}

/// Hand every page of a scan to a sink
///
/// # Arguments
///
/// * `running` - The scan, started
/// * `sink` - Where its rows go
async fn pages<S, K>(mut running: Scan<'_, S, Vec<String>>, sink: &mut K) -> Result<(), String>
where
    S: QuerySupport + Send + Sync + 'static,
    K: RowSink,
{
    while let Some(page) = running.next_page_with_facts().await {
        let (rows, facts) = page.map_err(|error| refusal(&error))?;
        sink.rows(&rows).await?;
        sink.read(&facts);
    }
    Ok(())
}

/// Fold an aggregate to its end and hand its total to a sink
///
/// # Arguments
///
/// * `session` - What to read through, and how
/// * `scan` - The statement
/// * `aggregate` - What it asks
/// * `sink` - Where its total goes
async fn total<S, K>(session: &Session<S>, scan: ShqlScan, aggregate: &ShqlAggregate, sink: &mut K) -> Result<(), String>
where
    S: QuerySupport + Send + Sync + 'static,
    K: RowSink,
{
    let said = |error: Errors| refusal(&error);
    // one by group, or of a count that is not of rows, folds groups
    let rows = if aggregate.group.is_some() {
        let mut running: Scan<'_, S, Groups> = session.scan(|shoal| shoal.groups_shql(scan)).map_err(said)?.start().await.map_err(said)?;
        let mut total = running.no_groups().map_err(said)?;
        while let Some(page) = running.next_page_with_facts().await {
            let (pages, facts) = page.map_err(said)?;
            for groups in pages {
                total.fold(groups).map_err(|error| format!("its groups did not fold: {error}"))?;
            }
            sink.read(&facts);
        }
        aggregate.rows_keyed(&total, None, written_key)
    } else {
        let mut running: Scan<'_, S, Partial> = session.scan(|shoal| shoal.aggregate_shql(scan)).map_err(said)?.start().await.map_err(said)?;
        let mut total = Partial::empty(running.terms());
        while let Some(page) = running.next_page_with_facts().await {
            let (partials, facts) = page.map_err(said)?;
            for partial in &partials {
                total.fold(partial).map_err(|error| format!("its partials did not fold: {error}"))?;
            }
            sink.read(&facts);
        }
        vec![aggregate.row(&total)]
    };
    sink.rows(&rows).await
}

/// Read a `SCAN`, an ordered `SCAN` or a `LIST` to its end, a page taken before the next is asked for, or a `SHOW`
///
/// # Arguments
///
/// * `session` - What to read through, and how
/// * `statement` - The statement
/// * `sink` - Where its rows go
///
/// # Errors
///
/// What it was refused as, why its rows were not taken, or that it is a statement of another kind.
pub(crate) async fn read_pages<S, K>(session: &Session<S>, statement: Statement<S>, sink: &mut K) -> Result<(), String>
where
    S: QuerySupport + Send + Sync + 'static,
    K: RowSink,
{
    let said = |error: Errors| refusal(&error);
    match statement {
        Statement::Scan(scan) => match scan.aggregate.clone() {
            Some(aggregate) => total(session, scan, &aggregate, sink).await,
            None => pages(session.scan(|shoal| shoal.scan_shql(scan)).map_err(said)?.start().await.map_err(said)?, sink).await,
        },
        // it is answered whole, and what its rows do not say is told apart from them
        Statement::Show(show) => {
            let (rows, caution) = read_show(session, &show).await.map_err(said)?;
            sink.rows(&rows).await?;
            if let Some(caution) = caution {
                sink.caution(&caution);
            }
            Ok(())
        }
        Statement::List(list) => pages(session.scan(|shoal| shoal.list_shql(list)).map_err(said)?.start().await.map_err(said)?, sink).await,
        Statement::Ordered(ordered) => {
            let mut running = session.ordered(|shoal| shoal.ordered_shql(ordered)).map_err(said)?.start().await.map_err(said)?;
            while let Some(rows) = running.next_page(ROWS_AT_ONCE).await {
                sink.rows(&rows.map_err(said)?).await?;
            }
            Ok(())
        }
        // a SELECT is answered whole, and nothing else reads
        Statement::Get(_) | Statement::Total(_) | Statement::Write(..) | Statement::Source(_) | Statement::Import(_) | Statement::Set(_) | Statement::Explain { .. } | Statement::Watch { .. } => {
            Err("only a SCAN or a LIST is read a page at a time".to_owned())
        }
    }
}

/// Ask for the total a `SELECT` of aggregates names, handing it back as the one row it is drawn as
/// ([F179](../../docs/src/features/partition-totals.md))
///
/// # Arguments
///
/// * `session` - What to read through, and how
/// * `total` - The statement
///
/// # Returns
///
/// The row, a value a column of the statement's, and how many rows it is of.
///
/// # Errors
///
/// What it was refused as.
pub(crate) async fn read_total<S>(session: &Session<S>, total: ShqlTotal<S::QueryKinds>) -> Result<(Vec<String>, u64), Errors>
where
    S: QuerySupport + Send + Sync + 'static,
    S::QueryKinds: Send,
    <S::ResponseKinds as Archive>::Archived:
        Send + rkyv::Deserialize<S::ResponseKinds, rkyv::rancor::Strategy<rkyv::de::Pool, rkyv::rancor::Error>>,
    for<'a> <<S as QuerySupport>::ResponseKinds as Archive>::Archived: rkyv::bytecheck::CheckBytes<
            rkyv::rancor::Strategy<
                rkyv::validation::Validator<
                    rkyv::validation::archive::ArchiveValidator<'a>,
                    rkyv::validation::shared::SharedValidator,
                >,
                rkyv::rancor::Error,
            >,
        >,
{
    let aggregate = total.aggregate.clone();
    let folded = session.total(total).await?;
    Ok((aggregate.row(&folded), folded.rows))
}

/// Send a `SELECT`, handing back its answer, or nothing where it found no row
///
/// # Arguments
///
/// * `session` - What to read through, and how
/// * `query` - The query
///
/// # Errors
///
/// What it was refused as.
pub(crate) async fn read_get<S>(session: &Session<S>, query: S::QueryKinds) -> Result<Option<Answer>, String>
where
    S: QuerySupport + Send + Sync + 'static,
    S::QueryKinds: Send,
    S::ResponseKinds: Send,
    <S::ResponseKinds as Archive>::Archived:
        Send + rkyv::Deserialize<S::ResponseKinds, rkyv::rancor::Strategy<rkyv::de::Pool, rkyv::rancor::Error>>,
    for<'a> <<S as QuerySupport>::ResponseKinds as Archive>::Archived: rkyv::bytecheck::CheckBytes<
            rkyv::rancor::Strategy<
                rkyv::validation::Validator<
                    rkyv::validation::archive::ArchiveValidator<'a>,
                    rkyv::validation::shared::SharedValidator,
                >,
                rkyv::rancor::Error,
            >,
        >,
{
    match session.read(query).await {
        Ok(response) => response.format_response().ok_or_else(|| "it was answered with no rows".to_owned()).map(Some),
        // one that finds nothing is an error of the client's
        Err(Errors::QueryDidNotSucceed { .. }) => Ok(None),
        Err(error) => Err(refusal(&error)),
    }
}
