//! What the session is connected to: what the status bar says of it, and dialling it again once it is lost
//!
//! A client finds that its node went as it next sends something, so a UI nobody is typing in would say nothing of it. The
//! client's own readers know at once ([`Shoal::link`]), so a task follows them, dials the node again until it answers, and
//! posts what came of it. The bar draws what was posted, so a frame asks a node nothing.
//!
//! # Invariants
//!
//! **Nothing is sent again.** A query that was running as the node went fails as it would have, and is the user's to run again.
//!
//! **A connection let go of for its age is no loss.** The pool may have none open for a moment while its node is well, so a
//! loss is said only once dialling again has not mended it within [`GRACE`].

use kanal::AsyncSender;
use rkyv::Archive;
use shoal::client::{ConnectError, Errors, LinkFacts, Shoal};
use shoal::shared::protocol::ProtocolError;
use shoal::shared::protocol::admin::{AdminKind, AdminOutcome, AdminRequest};
use shoal::shared::protocol::handshake::RefusalReason;
use shoal::shared::tls::TlsError;
use shoal::traits::QuerySupport;
use std::io::ErrorKind;
use std::sync::Arc;
use std::time::{Duration, Instant};
use tokio::task::AbortHandle;
use tokio::time::{sleep, timeout};
use tracing::{Level, event};
use uuid::Uuid;

use crate::{AppEvent, tasks};

/// How long dialling again has to mend a connection before it is said to be lost
pub const GRACE: Duration = Duration::from_millis(250);

/// How long is left between two dials within the grace, and before a connection just made is followed
const SOON: Duration = Duration::from_millis(50);

/// How long is left between two dials of a node that is gone
const AGAIN: Duration = Duration::from_secs(1);

/// How long is left between two dials of a node that refused this client for what it is, which only a person mends
const LASTING: Duration = Duration::from_secs(30);

/// How long a connection that came back is said to have
const BACK: Duration = Duration::from_secs(10);

/// The wire a node's cluster runs at
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Wire {
    /// The one its members have activated
    Active(u64),
    /// None, the node being in no cluster
    Standalone,
}

/// What became of the connection
#[derive(Debug, Clone)]
pub enum Change {
    /// It is open, as its handshake settled
    Up(LinkFacts),
    /// It was lost, and is being dialled again
    Lost {
        /// When
        since: Instant,
        /// Why the last dial failed, if one has yet
        why: Option<String>,
    },
    /// The wire was read
    Wire(Wire),
}

/// Whether the connection is there
#[derive(Debug, Clone)]
enum State {
    /// It is
    Up,
    /// It is not
    Lost {
        /// Since when
        since: Instant,
        /// Why the last dial failed, if one has yet
        why: Option<String>,
    },
    /// It is again
    Back {
        /// Since when
        at: Instant,
        /// How long it was not
        after: Duration,
    },
}

/// How the status bar draws the connection
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Tone {
    /// As something that is as it should be
    Plain,
    /// As something wrong
    Lost,
    /// As something put right
    Back,
}

/// What is known of the connection the session sends through
#[derive(Debug, Clone)]
pub struct Link {
    /// What the last handshake settled, if one has been
    facts: Option<LinkFacts>,
    /// The wire, once it was read
    wire: Option<Wire>,
    /// The fingerprint of the schema both ends were built from
    schema: u64,
    /// Whether it is there
    state: State,
}

impl Link {
    /// A connection that is open
    ///
    /// # Arguments
    ///
    /// * `facts` - What its handshake settled, if that is known
    /// * `schema` - The fingerprint of the schema
    #[must_use]
    pub fn new(facts: Option<LinkFacts>, schema: u64) -> Self {
        Link { facts, wire: None, schema, state: State::Up }
    }

    /// The connection a client has now
    ///
    /// # Arguments
    ///
    /// * `client` - The client
    #[must_use]
    pub fn of<S: QuerySupport>(client: &Shoal<S>) -> Self {
        Link::new(client.link().borrow().latest.clone(), S::SCHEMA_FINGERPRINT)
    }

    /// Take in what became of it
    ///
    /// # Arguments
    ///
    /// * `change` - What did
    /// * `now` - The time
    pub fn change(&mut self, change: Change, now: Instant) {
        match change {
            Change::Up(facts) => {
                self.facts = Some(facts);
                // only a loss that was said is said to be over
                if let State::Lost { since, .. } = self.state {
                    self.state = State::Back { at: now, after: now.saturating_duration_since(since) };
                }
            }
            Change::Lost { since, why } => self.state = State::Lost { since, why },
            Change::Wire(wire) => self.wire = Some(wire),
        }
    }

    /// Whether what is said of it moves with no event: how long it has been lost, or that it came back
    #[must_use]
    pub fn moving(&self) -> bool {
        match self.state {
            State::Up => false,
            State::Lost { .. } => true,
            // one frame past its end, which is the one that stops saying so
            State::Back { at, .. } => at.elapsed() < BACK + Duration::from_secs(1),
        }
    }

    /// What to say of it, the longest first and each after it with less, and how
    ///
    /// # Arguments
    ///
    /// * `now` - The time
    #[must_use]
    pub fn said(&self, now: Instant) -> (Vec<String>, Tone) {
        let Some(facts) = &self.facts else { return (Vec::new(), Tone::Plain) };
        let addr = facts.addr;
        match &self.state {
            State::Lost { since, why } => {
                let lost = format!("lost {} ago", lasted(now.saturating_duration_since(*since)));
                let mut said = Vec::from([format!("{addr} {lost}, redialling"), format!("{addr} {lost}"), lost]);
                if let Some(why) = why {
                    said.insert(0, format!("{}: {why}", said[0]));
                }
                (said, Tone::Lost)
            }
            State::Back { at, after } if now.saturating_duration_since(*at) < BACK => {
                let back = format!("back after {}", lasted(*after));
                (vec![format!("{addr} {back}"), back], Tone::Back)
            }
            _ => {
                let principal = facts.principal.as_deref().unwrap_or("nobody");
                let encrypted = if facts.encrypted { "TLS" } else { "no TLS" };
                let mut longest = format!("{addr} as {principal}  {encrypted}");
                let mut said = vec![addr.to_string(), longest.clone()];
                // the wire is not known until it is read, and is left out until then
                let wire = self.wire.map(|wire| match wire {
                    Wire::Active(wire) => format!("wire {wire}"),
                    Wire::Standalone => "standalone".to_owned(),
                });
                let schema = format!("schema {:08x}", self.schema >> 32);
                for part in wire.into_iter().chain([schema]) {
                    longest = format!("{longest}  {part}");
                    said.push(longest.clone());
                }
                said.reverse();
                (said, Tone::Plain)
            }
        }
    }
}

/// How long something lasted, in the one or two units that tell it
///
/// # Arguments
///
/// * `time` - How long
fn lasted(time: Duration) -> String {
    let seconds = time.as_secs();
    match seconds {
        0..60 => format!("{seconds}s"),
        60..3_600 => format!("{}m {:02}s", seconds / 60, seconds % 60),
        _ => format!("{}h {:02}m", seconds / 3_600, seconds % 3_600 / 60),
    }
}

/// Why a node could not be connected to, in words
///
/// # Arguments
///
/// * `error` - What the client said
#[must_use]
pub fn why(error: &Errors) -> String {
    let Errors::Handshake(refused) = error else { return format!("{error:?}") };
    match refused {
        ConnectError::Io(error) if error.kind() == ErrorKind::ConnectionRefused => "connection refused".to_owned(),
        ConnectError::Io(error) if hung_up(error.kind()) => "it hung up on the handshake".to_owned(),
        ConnectError::Io(error) => error.to_string(),
        ConnectError::AuthRequired(_) | ConnectError::Protocol(ProtocolError::Refused { reason: RefusalReason::NoCommonAuthMechanism }) => {
            "it asks for a login".to_owned()
        }
        // which of the two was wrong is what the server will not say
        ConnectError::AuthFailed { .. } => "it refused the user or the password".to_owned(),
        ConnectError::Protocol(ProtocolError::SchemaMismatch { ours, theirs }) => {
            format!("it serves another schema, {theirs:016x} and not {ours:016x}")
        }
        other => other.to_string(),
    }
}

/// Whether a connection ended as one does whose other end wanted no more of it
///
/// # Arguments
///
/// * `kind` - How it ended
pub(crate) fn hung_up(kind: ErrorKind) -> bool {
    matches!(kind, ErrorKind::UnexpectedEof | ErrorKind::ConnectionReset | ErrorKind::BrokenPipe)
}

/// Whether a refusal is of what this client is, and not of a node that is gone or starting
///
/// # Arguments
///
/// * `error` - What the client said
fn lasting(error: &Errors) -> bool {
    match error {
        Errors::Handshake(ConnectError::Tls(error)) => !matches!(error, TlsError::Closed),
        Errors::Handshake(refused) => {
            matches!(refused, ConnectError::Protocol(_) | ConnectError::AuthRequired(_) | ConnectError::AuthFailed { .. })
        }
        _ => false,
    }
}

/// The task that follows a client's connection, stopped as this is dropped
pub struct Following {
    /// What its events are sent under, which tells them from those of one stopped since
    pub sent: Uuid,
    /// The task
    task: AbortHandle,
}

impl Drop for Following {
    /// Stop following
    fn drop(&mut self) {
        self.task.abort();
    }
}

/// Follow a client's connection, and dial it again whenever it is lost
///
/// # Arguments
///
/// * `client` - The client
/// * `app_tx` - Where to post what becomes of it
pub fn follow<S>(client: &Arc<Shoal<S>>, app_tx: &AsyncSender<AppEvent<S>>) -> Following
where
    S: QuerySupport + Send + Sync + 'static,
    S::TableNames: Send,
    S::QueryKinds: Send,
    S::ResponseKinds: Send,
    <S::ResponseKinds as Archive>::Archived: Send,
{
    let sent = Uuid::new_v4();
    let following = keep(client.clone(), app_tx.clone(), sent);
    // the bar goes on saying what it last did, and the next query still dials for itself
    let panicked = |said: String| async move { event!(Level::ERROR, msg = "the connection is no longer followed", said) };
    Following { sent, task: tasks::spawn(following, panicked) }
}

/// Say what becomes of a client's connection, and dial it again whenever it is lost, until the UI is gone
///
/// # Arguments
///
/// * `client` - The client
/// * `app_tx` - Where to post it
/// * `sent` - What to post it under
async fn keep<S>(client: Arc<Shoal<S>>, app_tx: AsyncSender<AppEvent<S>>, sent: Uuid)
where
    S: QuerySupport + Send + Sync + 'static,
    S::TableNames: Send,
    S::QueryKinds: Send,
    S::ResponseKinds: Send,
    <S::ResponseKinds as Archive>::Archived: Send,
{
    let mut state = client.link();
    loop {
        // it is open, as it was found or as it was dialled again
        let latest = state.borrow_and_update().latest.clone();
        if let Some(facts) = latest
            && app_tx.send(AppEvent::Link { sent, change: Change::Up(facts) }).await.is_err()
        {
            return;
        }
        // a node that came back may be of another build, so its wire is read each time
        read_wire(&client, &app_tx, sent);
        // a server that takes a connection only to drop it is not dialled in a spin
        sleep(SOON).await;
        if state.wait_for(|state| state.open == 0).await.is_err() {
            return;
        }
        if !dial(&client, &app_tx, sent).await {
            return;
        }
    }
}

/// Dial a client's node until it answers, saying that it is lost once that has taken longer than the grace
///
/// Returns whether there is still a UI to say it to.
///
/// # Arguments
///
/// * `client` - The client
/// * `app_tx` - Where to post that it is lost
/// * `sent` - What to post it under
async fn dial<S>(client: &Shoal<S>, app_tx: &AsyncSender<AppEvent<S>>, sent: Uuid) -> bool
where
    S: QuerySupport,
{
    let since = Instant::now();
    let mut state = client.link();
    let say = |why| app_tx.send(AppEvent::Link { sent, change: Change::Lost { since, why } });
    loop {
        // a dial may hang on a host that is gone, so the loss is said while it does
        let mut dialling = std::pin::pin!(client.redial());
        let left = GRACE.saturating_sub(since.elapsed());
        let dialled = match timeout(left, &mut dialling).await {
            Ok(dialled) => dialled,
            Err(_) if left.is_zero() => dialling.await,
            Err(_) => {
                if say(None).await.is_err() {
                    return false;
                }
                dialling.await
            }
        };
        let Err(error) = dialled else {
            event!(Level::INFO, msg = "connected again", after = ?since.elapsed());
            return true;
        };
        // what no dial will mend is said at once, and dialled seldom, since each is a login that fails in the node's log
        let lasting = lasting(&error);
        let pause = if lasting { LASTING } else if since.elapsed() < GRACE { SOON } else { AGAIN };
        if pause != SOON {
            event!(Level::WARN, msg = "the connection is lost", why = why(&error));
            if say(Some(why(&error))).await.is_err() {
                return false;
            }
        }
        // a query may dial meanwhile, and what it connected is as good
        if timeout(pause, state.wait_for(|state| state.open > 0)).await.is_ok() {
            return true;
        }
    }
}

/// Read the wire of a client's node, and post it if it has one to say
///
/// It has a task of its own that nothing stops, since an admin read that is dropped leaves its answer nowhere to go.
///
/// # Arguments
///
/// * `client` - The client
/// * `app_tx` - Where to post it
/// * `sent` - What to post it under
fn read_wire<S>(client: &Arc<Shoal<S>>, app_tx: &AsyncSender<AppEvent<S>>, sent: Uuid)
where
    S: QuerySupport + Send + Sync + 'static,
    S::TableNames: Send,
    S::QueryKinds: Send,
    S::ResponseKinds: Send,
    <S::ResponseKinds as Archive>::Archived: Send,
{
    let (client, app_tx) = (client.clone(), app_tx.clone());
    let reading = async move {
        let request = AdminRequest { op: Uuid::new_v4(), expected_version: 0, kind: AdminKind::Members };
        let wire = match client.admin(&request).await.map(|response| response.outcome) {
            Ok(Ok(AdminOutcome::Read(members))) => members["wire"]["activated"].as_u64().map(Wire::Active),
            // a node in no cluster has no members to read, and its topology says as much
            Ok(Err(_)) => client.topology().filter(|topology| topology.members.is_empty()).map(|_| Wire::Standalone),
            _ => None,
        };
        if let Some(wire) = wire {
            let _ = app_tx.send(AppEvent::Link { sent, change: Change::Wire(wire) }).await;
        }
    };
    tasks::spawn(reading, |said| async move { event!(Level::ERROR, msg = "the wire was not read", said) });
}

#[cfg(test)]
mod tests {
    use super::*;
    use shoal::shared::auth::AuthError;

    /// A connection as a principal, with a wire
    ///
    /// # Arguments
    ///
    /// * `principal` - The principal
    /// * `encrypted` - Whether it is encrypted
    fn link(principal: Option<&str>, encrypted: bool) -> Link {
        let addr = "10.0.0.1:12000".parse().expect("an address");
        let facts = LinkFacts { addr, principal: principal.map(str::to_owned), encrypted };
        Link::new(Some(facts), 0x3fa9_c1d2_0000_0001)
    }

    /// What is said drops the schema first and then the wire, and names the node, the principal and TLS to the last but one
    #[test]
    fn the_schema_goes_before_the_wire() {
        let now = Instant::now();
        let mut admin = link(Some("admin"), true);
        // nothing is said of a wire that was not read
        assert_eq!(admin.said(now).0[0], "10.0.0.1:12000 as admin  TLS  schema 3fa9c1d2");
        admin.change(Change::Wire(Wire::Active(29)), now);
        let said = [
            "10.0.0.1:12000 as admin  TLS  wire 29  schema 3fa9c1d2",
            "10.0.0.1:12000 as admin  TLS  wire 29",
            "10.0.0.1:12000 as admin  TLS",
            "10.0.0.1:12000",
        ];
        assert_eq!(admin.said(now), (said.map(str::to_owned).to_vec(), Tone::Plain));
        // a node that asked for neither is said to have
        let mut nobody = link(None, false);
        nobody.change(Change::Wire(Wire::Standalone), now);
        assert_eq!(nobody.said(now).0[1], "10.0.0.1:12000 as nobody  no TLS  standalone");
    }

    /// A loss says since when and why, its return says how long it was, and only a loss that was said has one
    #[test]
    fn a_loss_is_said_and_so_is_its_end() {
        let lost = Instant::now();
        let after = |seconds| lost + Duration::from_secs(seconds);
        let mut link = link(Some("admin"), true);
        let facts = link.facts.clone().expect("it has facts");
        // connecting again within the grace says nothing
        link.change(Change::Up(facts.clone()), after(1));
        assert!(!link.moving());
        assert_eq!(link.said(after(1)).1, Tone::Plain);
        link.change(Change::Lost { since: lost, why: Some("connection refused".to_owned()) }, after(2));
        assert!(link.moving());
        let (said, tone) = link.said(after(12));
        assert_eq!((said[0].as_str(), tone), ("10.0.0.1:12000 lost 12s ago, redialling: connection refused", Tone::Lost));
        assert_eq!(said.last().unwrap(), "lost 12s ago");
        assert_eq!(link.said(after(75)).0[2], "10.0.0.1:12000 lost 1m 15s ago");
        link.change(Change::Up(facts), after(3_700));
        assert_eq!(link.said(after(3_701)).0[0], "10.0.0.1:12000 back after 1h 01m");
        // and then it is as it was
        assert_eq!(link.said(after(3_710)).0[1], "10.0.0.1:12000 as admin  TLS");
    }

    /// A login, a certificate or a schema that is refused is not dialled again as a node that is gone is
    #[test]
    fn a_refusal_that_lasts_is_told_from_a_node_that_is_gone() {
        let refused = [
            ConnectError::AuthRequired(AuthError::NoCredentials),
            ConnectError::AuthFailed { msg: "authentication failed".to_owned() },
            ConnectError::Protocol(ProtocolError::SchemaMismatch { ours: 1, theirs: 2 }),
            ConnectError::Tls(TlsError::UnsupportedCipher),
        ];
        for error in refused.map(Errors::Handshake) {
            assert!(lasting(&error), "{error:?}");
        }
        let gone = [
            ConnectError::Io(ErrorKind::ConnectionRefused.into()),
            ConnectError::HandshakeTimeout,
            // a node that stops part way through a handshake is only gone
            ConnectError::Tls(TlsError::Closed),
        ];
        for error in gone.map(Errors::Handshake) {
            assert!(!lasting(&error), "{error:?}");
        }
        assert_eq!(why(&Errors::Handshake(ConnectError::Io(ErrorKind::ConnectionRefused.into()))), "connection refused");
    }
}
