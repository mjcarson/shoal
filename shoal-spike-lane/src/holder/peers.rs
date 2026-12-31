//! A forwarding holder's lanes to its peers: glommio connections, opened on first use and kept
//!
//! A forward is journalled by the holder that takes it and sent on to each peer it names as a
//! `Write` frame ([W17](../../../docs/src/future-work/volumes/writer-lane.md#forwarding-large-writes-optional)).
//! A peer is another holder, so its lane is what a writer's is: a TCP connection, Nagle off, and
//! when the holder has certificates its own leaf presented through the product's peer handshake
//! (`shoal::server::peer::tls::connect`), the peer named by its address as [`crate::lane`] names
//! a holder, and the records handed to the kernel. One request at a time a lane, so a peer gets as
//! many lanes as forwards to it are in flight: an idle one is taken, or a new one opened, and given
//! back after a good answer; a lane that failed or was refused is dropped. No `RefCell` borrow is
//! held across an await.

use std::cell::{Cell, RefCell};
use std::collections::HashMap;
use std::net::SocketAddr;
use std::os::fd::AsRawFd;
use std::sync::Arc;
use std::time::Duration;

use color_eyre::eyre::eyre;
use futures::{AsyncReadExt, AsyncWriteExt};
use glommio::net::TcpStream;
use rustls::client::ClientConnectionData;
use rustls::ClientConfig;
use shoal::shared::tls::{peer_client_config, server_name, Established, PeerTlsOptions, TlsClientOptions};

use super::io;
use crate::wire::{Header, Kind, PositionStatus, HEADER_LEN};

/// How long a peer is given to accept a lane before its position is answered unreachable
const CONNECT_TIMEOUT: Duration = Duration::from_secs(5);

/// What a holder presents to its peers and trusts them by
struct PeerDial {
    /// The client config, the holder's own leaf in it
    config: Arc<ClientConfig>,
    /// The authority a peer's leaf is checked against, by the address it is dialled at
    options: TlsClientOptions,
}

/// One lane to a peer
struct PeerLane {
    /// The connection, kTLS holding its records when the holder has certificates
    stream: TcpStream,
    /// What rustls kept of the session, held for the life of the connection
    _session: Option<Established<ClientConnectionData>>,
}

/// What one copy's send came to
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Sent {
    /// What became of the write at the peer
    pub status: PositionStatus,
    /// Whether the whole frame went out on a lane, whatever the peer answered
    pub wrote: bool,
}

/// Every peer's lanes not in use, and how many were opened
pub struct Peers {
    /// What the lanes present and trust, or none for plain TCP
    dial: Option<PeerDial>,
    /// The lanes not in use, by the peer's address
    idle: RefCell<HashMap<SocketAddr, Vec<PeerLane>>>,
    /// Lanes opened since the holder started
    opened: Cell<u64>,
}

impl Peers {
    /// A holder's peers, dialled with its own leaf when it has certificates
    ///
    /// # Arguments
    ///
    /// * `tls` - The holder's certificate, key and authority, or none for plain TCP
    ///
    /// # Errors
    ///
    /// When the files cannot be read or rustls refuses them.
    pub fn new(tls: Option<&PeerTlsOptions>) -> color_eyre::Result<Self> {
        // the holder's own leaf, presented to every peer, and the authority it checks them by
        let dial = match tls {
            Some(options) => Some(PeerDial {
                config: peer_client_config(options).map_err(|error| eyre!("the holder's peer tls: {error}"))?,
                options: TlsClientOptions::new(options.ca.clone()),
            }),
            None => None,
        };
        Ok(Peers {
            dial,
            idle: RefCell::new(HashMap::new()),
            opened: Cell::new(0),
        })
    }

    /// Lanes opened to peers since the holder started
    #[must_use]
    pub fn opened(&self) -> u64 {
        self.opened.get()
    }

    /// Open a lane to a peer: the connection, Nagle off, then the handshake and kTLS if asked
    ///
    /// # Arguments
    ///
    /// * `addr` - Where the peer listens
    ///
    /// # Errors
    ///
    /// When the peer does not accept in time or the handshake fails.
    async fn open(&self, addr: SocketAddr) -> std::io::Result<PeerLane> {
        let mut stream = TcpStream::connect_timeout(addr, CONNECT_TIMEOUT)
            .await
            .map_err(|error| io::failed(&format!("connecting to the peer at {addr}"), error))?;
        // Nagle off before any handshake, as Shoal sets it
        io::set_nodelay(stream.as_raw_fd())?;
        let session = match &self.dial {
            Some(dial) => {
                // the peer named by its address, as a writer names a holder
                let name = server_name(&dial.options, &addr).map_err(|error| io::failed("the peer's name", error))?;
                let session = shoal::server::peer::tls::connect(&mut stream, dial.config.clone(), name)
                    .await
                    .map_err(|error| io::failed(&format!("the TLS handshake with {addr}"), error))?;
                Some(session)
            }
            None => None,
        };
        self.opened.set(self.opened.get() + 1);
        Ok(PeerLane {
            stream,
            _session: session,
        })
    }

    /// Send one whole `Write` frame to a peer and read its answer
    ///
    /// # Arguments
    ///
    /// * `addr` - Where the peer listens
    /// * `frame` - The write, as a whole frame
    pub async fn send(&self, addr: SocketAddr, frame: &[u8]) -> Sent {
        // an idle lane, the borrow dropped before anything awaits, or a new one
        let idle = self.idle.borrow_mut().get_mut(&addr).and_then(Vec::pop);
        let mut lane = match idle {
            Some(lane) => lane,
            None => match self.open(addr).await {
                Ok(lane) => lane,
                Err(error) => {
                    eprintln!("x24-holder: a peer is unreachable: {error}");
                    return Sent {
                        status: PositionStatus::Unreachable,
                        wrote: false,
                    };
                }
            },
        };
        // the frame whole, then the answer's header and its body
        if let Err(error) = lane.stream.write_all(frame).await {
            eprintln!("x24-holder: a lane to the peer at {addr} failed: {error}");
            return Sent {
                status: PositionStatus::Unreachable,
                wrote: false,
            };
        }
        let answer = match read_answer(&mut lane.stream).await {
            Ok(answer) => answer,
            Err(error) => {
                eprintln!("x24-holder: a lane to the peer at {addr} failed before it answered: {error}");
                return Sent {
                    status: PositionStatus::Unreachable,
                    wrote: true,
                };
            }
        };
        match answer {
            // written: the lane goes back for the next forward to this peer
            (Kind::Written, _) => {
                self.idle.borrow_mut().entry(addr).or_default().push(lane);
                Sent {
                    status: PositionStatus::Written,
                    wrote: true,
                }
            }
            // anything else is a refusal, after which the peer may have ended the lane, so it is dropped
            (kind, body) => {
                eprintln!(
                    "x24-holder: the peer at {addr} answered {kind:?}: {}",
                    String::from_utf8_lossy(&body)
                );
                Sent {
                    status: PositionStatus::Refused,
                    wrote: true,
                }
            }
        }
    }
}

/// Read one answer from a peer: its header, then its body
///
/// # Arguments
///
/// * `stream` - The lane
///
/// # Errors
///
/// When the lane fails, or the header is not one the spike speaks.
async fn read_answer(stream: &mut TcpStream) -> std::io::Result<(Kind, Vec<u8>)> {
    // the header, its length bounded by its decode before the body is sized by it
    let mut bytes = [0u8; HEADER_LEN];
    stream.read_exact(&mut bytes).await?;
    let header = Header::decode(&bytes).map_err(|error| io::failed("the peer answered", error))?;
    let mut body = vec![0u8; header.len as usize];
    stream.read_exact(&mut body).await?;
    Ok((header.kind, body))
}
