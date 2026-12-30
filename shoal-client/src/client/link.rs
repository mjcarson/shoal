//! What a client is connected to, as its connections open and close
//!
//! A pool finds a dead connection only as it is asked for one, so a client nobody is asking anything of does not know that its
//! server went. The reader of each connection does, at once. So each connection opened through the client's endpoints is
//! counted from the end of its handshake until its reader stops, and what the handshake settled is kept
//! ([`Shoal::link`](super::Shoal::link)). Nothing here is reached by a send.

use std::net::SocketAddr;
use std::sync::Arc;
use tokio::sync::watch;

/// What one connection's handshake settled
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LinkFacts {
    /// The server that answered
    pub addr: SocketAddr,
    /// Who the server took this client for, or none if it asked for no proof
    ///
    /// A client that holds credentials is still nobody to a server that never asked for them.
    pub principal: Option<String>,
    /// Whether the connection is encrypted
    pub encrypted: bool,
}

/// The connections a client holds through its endpoints
///
/// Those it keeps to each member of a cluster, which its queries are routed over, are no part of it.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct LinkState {
    /// How many are open
    pub open: usize,
    /// What the handshake of the last to open settled, kept once it has closed
    pub latest: Option<LinkFacts>,
}

/// Where a client's connections are counted
#[derive(Clone)]
pub(crate) struct LinkBoard {
    /// The state, and whoever is waiting for it to change
    state: Arc<watch::Sender<LinkState>>,
}

impl LinkBoard {
    /// A board with no connection counted
    pub(crate) fn new() -> Self {
        LinkBoard { state: Arc::new(watch::Sender::new(LinkState::default())) }
    }

    /// Follow the state
    pub(crate) fn subscribe(&self) -> watch::Receiver<LinkState> {
        self.state.subscribe()
    }

    /// Count a connection, until what is returned is dropped
    ///
    /// # Arguments
    ///
    /// * `facts` - What its handshake settled
    pub(crate) fn open(&self, facts: LinkFacts) -> OpenLink {
        self.state.send_modify(|state| {
            state.open += 1;
            state.latest = Some(facts);
        });
        OpenLink { board: self.clone() }
    }
}

/// One counted connection, held by whatever reads it
///
/// A guard and not a pair of calls, so a reader that is stopped part way is counted out too.
pub(crate) struct OpenLink {
    /// Where it is counted
    board: LinkBoard,
}

impl Drop for OpenLink {
    /// Count the connection out
    fn drop(&mut self) {
        self.board.state.send_modify(|state| state.open -= 1);
    }
}

#[cfg(test)]
mod tests {
    use super::{LinkBoard, LinkFacts, LinkState};

    /// A connection is counted while its guard is held, and what the last one settled outlives it
    #[test]
    fn a_connection_is_counted_while_it_is_read() {
        let board = LinkBoard::new();
        let mut state = board.subscribe();
        assert_eq!(*state.borrow_and_update(), LinkState::default());
        // two open, as the second of which it is known
        let facts = |name: &str| LinkFacts {
            addr: "127.0.0.1:12000".parse().expect("an address"),
            principal: Some(name.to_owned()),
            encrypted: true,
        };
        let first = board.open(facts("first"));
        let second = board.open(facts("second"));
        assert!(state.has_changed().expect("the board is there"));
        assert_eq!(*state.borrow_and_update(), LinkState { open: 2, latest: Some(facts("second")) });
        // and both close, each saying so
        drop(second);
        assert_eq!(state.borrow_and_update().open, 1);
        drop(first);
        assert!(state.has_changed().expect("the board is there"));
        assert_eq!(*state.borrow_and_update(), LinkState { open: 0, latest: Some(facts("second")) });
    }
}
