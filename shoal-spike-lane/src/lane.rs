//! A writer's lanes to a holder: connections under the product's mutual kTLS or plain TCP, one
//! request at a time each, pooled a holder
//!
//! X8's `shoal-spike-small/src/lane.rs`, copied with TLS made optional. A lane is what a client's
//! lane to an object executor would be ([W14](../../docs/src/future-work/volumes/prerequisites.md)):
//! a TCP connection, Nagle off, and when certificates are given its handshake rustls's and its
//! records the kernel's (`shoal::client::tls::connect`), presenting a leaf the holder checks against
//! the authority it was issued by. A holder gets a pool of lanes, enough that no request waits for
//! one while another is busy. x24-writer, X27 and X35 drive the holder through [`Pool`], and a
//! writer forwards through one holder with [`Pool::forward`].

use std::net::SocketAddr;
use std::path::PathBuf;
use std::sync::{Arc, Mutex};

use color_eyre::eyre::{bail, eyre, WrapErr};
use rustls::ClientConfig;
use shoal::shared::tls::{peer_client_config, PeerTlsOptions, TlsClientOptions};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;
use tokio::sync::Semaphore;

use crate::wire::{
    decode_read_out, forward_frame, write_frame, ForwardHead, ForwardOut, Header, HolderStats, Kind, Label, Position,
    ProbeOut, ReadHead, Request, WriteHead, FUA, HEADER_LEN,
};

/// A program's lanes' TLS from its three paths: all of them, or none for plain TCP
///
/// # Arguments
///
/// * `cert` - Its certificate
/// * `key` - Its key
/// * `ca` - The authority its peers are signed by
///
/// # Errors
///
/// When some of the three are given and not all.
pub fn tls_options(
    cert: Option<PathBuf>,
    key: Option<PathBuf>,
    ca: Option<PathBuf>,
) -> color_eyre::Result<Option<PeerTlsOptions>> {
    // every path or none: half a TLS setup is refused rather than run as plain TCP
    match (cert, key, ca) {
        (Some(cert), Some(key), Some(ca)) => Ok(Some(PeerTlsOptions {
            cert,
            key,
            ca,
            bind_identity: false,
        })),
        (None, None, None) => Ok(None),
        _ => Err(eyre!("--cert, --key and --ca are given together or not at all")),
    }
}

/// What a writer presents to the holders and trusts them by
#[derive(Clone)]
pub struct LaneTls {
    /// The client config, the writer's leaf in it
    pub config: Arc<ClientConfig>,
    /// The authority a holder's leaf is checked against, by the address it is dialled at
    pub options: TlsClientOptions,
}

impl LaneTls {
    /// The writer's TLS from its leaf and the holders' authority
    ///
    /// # Arguments
    ///
    /// * `options` - The writer's certificate and key, and the authority
    ///
    /// # Errors
    ///
    /// When the files cannot be read or rustls refuses them.
    pub fn load(options: &PeerTlsOptions) -> color_eyre::Result<Self> {
        let config = peer_client_config(options).map_err(|error| eyre!("the writer's tls: {error}"))?;
        Ok(LaneTls {
            config,
            options: TlsClientOptions::new(options.ca.clone()),
        })
    }
}

/// One lane to a holder
pub struct Lane {
    /// The connection, kTLS holding its records when it has TLS
    stream: TcpStream,
    /// What rustls kept of the session, held for the life of the connection, when it has TLS
    _session: Option<shoal::shared::tls::Established<rustls::client::ClientConnectionData>>,
}

impl Lane {
    /// Open a lane to a holder
    ///
    /// # Arguments
    ///
    /// * `addr` - Where the holder listens
    /// * `tls` - What the writer presents and trusts, or none for plain TCP
    ///
    /// # Errors
    ///
    /// When the holder does not accept or the handshake fails.
    pub async fn open(addr: SocketAddr, tls: Option<&LaneTls>) -> color_eyre::Result<Lane> {
        let mut stream = TcpStream::connect(addr)
            .await
            .wrap_err_with(|| format!("connecting to the holder at {addr}"))?;
        stream.set_nodelay(true)?;
        // the handshake, then kTLS, as the product's client does it, when certificates are given
        let session = match tls {
            Some(tls) => Some(
                shoal::client::tls::connect(&mut stream, &tls.config, &tls.options, &addr)
                    .await
                    .map_err(|error| eyre!("the TLS handshake with {addr}: {error}"))?,
            ),
            None => None,
        };
        Ok(Lane {
            stream,
            _session: session,
        })
    }

    /// Send one whole frame and read the holder's answer
    ///
    /// # Arguments
    ///
    /// * `frame` - The request's frame
    ///
    /// # Errors
    ///
    /// When the lane fails or the answer is not a frame the spike speaks.
    pub async fn call(&mut self, frame: &[u8]) -> color_eyre::Result<(Kind, Vec<u8>)> {
        self.stream.write_all(frame).await?;
        // the answer's header, then its body
        let mut bytes = [0u8; HEADER_LEN];
        self.stream.read_exact(&mut bytes).await?;
        let header = Header::decode(&bytes).map_err(|error| eyre!("the holder answered {error}"))?;
        let mut body = vec![0u8; header.len as usize];
        self.stream.read_exact(&mut body).await?;
        Ok((header.kind, body))
    }
}

/// A holder's lanes, each in use by one request at a time
pub struct Pool {
    /// The holder's name
    pub name: String,
    /// Where it listens
    pub addr: SocketAddr,
    /// What the lanes present and trust, or none for plain TCP
    tls: Option<LaneTls>,
    /// The lanes not in use
    idle: Mutex<Vec<Lane>>,
    /// One permit a lane not in use
    free: Semaphore,
}

/// A lane taken from a pool, given back when dropped
pub struct Taken {
    /// The pool it came from
    pool: Arc<Pool>,
    /// The lane, until it is given back
    lane: Option<Lane>,
    /// Whether a call on it failed, so it is replaced rather than given back
    broken: bool,
}

impl Pool {
    /// Open a pool of lanes to a holder
    ///
    /// # Arguments
    ///
    /// * `name` - The holder's name
    /// * `addr` - Where it listens
    /// * `lanes` - How many lanes
    /// * `tls` - What the lanes present and trust, or none for plain TCP
    ///
    /// # Errors
    ///
    /// When a lane cannot be opened.
    pub async fn open(name: &str, addr: SocketAddr, lanes: usize, tls: Option<&LaneTls>) -> color_eyre::Result<Pool> {
        // every lane opened now, so no request pays a handshake
        let mut idle = Vec::with_capacity(lanes);
        for _ in 0..lanes {
            idle.push(Lane::open(addr, tls).await?);
        }
        Ok(Pool {
            name: name.to_string(),
            addr,
            tls: tls.cloned(),
            idle: Mutex::new(idle),
            free: Semaphore::new(lanes),
        })
    }

    /// Take a lane, waiting for one to be given back if every lane is in use
    pub async fn take(self: &Arc<Self>) -> Taken {
        let permit = self.free.acquire().await.expect("the pool is never closed");
        permit.forget();
        let lane = self.idle.lock().expect("not poisoned").pop();
        Taken {
            pool: self.clone(),
            lane,
            broken: false,
        }
    }

    /// Send a request on a lane of this pool and read its answer, refusing an error answer
    ///
    /// # Arguments
    ///
    /// * `frame` - The request's frame
    /// * `expect` - The kind of answer that means it was done
    ///
    /// # Errors
    ///
    /// When the lane fails or the holder answers otherwise.
    pub async fn call(self: &Arc<Self>, frame: &[u8], expect: Kind) -> color_eyre::Result<Vec<u8>> {
        let mut lane = self.take().await;
        let (kind, body) = lane.call(frame).await?;
        if kind == Kind::Error {
            bail!("{} refused: {}", self.name, String::from_utf8_lossy(&body));
        }
        if kind != expect {
            bail!("{} answered {kind:?} where {expect:?} was expected", self.name);
        }
        Ok(body)
    }

    /// Write blocks, answered once journalled, or once synced when `fua` is set
    ///
    /// # Arguments
    ///
    /// * `head` - What the write names; its FUA flag is set from `fua`
    /// * `payload` - Its blocks, exactly as many bytes as the head names
    /// * `fua` - Whether the holder answers only once its journal's sync covers the write
    ///
    /// # Errors
    ///
    /// When the payload is not the head's blocks, or the holder refuses or cannot be reached.
    pub async fn write(self: &Arc<Self>, head: &WriteHead, payload: &[u8], fua: bool) -> color_eyre::Result<()> {
        // the payload is exactly the head's blocks, and the flag is the caller's
        if payload.len() != head.payload_len() {
            bail!("{} bytes of payload for {} blocks", payload.len(), head.blocks);
        }
        let flags = if fua { head.flags | FUA } else { head.flags & !FUA };
        let head = WriteHead { flags, ..*head };
        self.call(&write_frame(&head, payload), Kind::Written).await?;
        Ok(())
    }

    /// Write blocks here and have this holder send them on to its peers: one position for this
    /// holder, then one a peer in the order named
    ///
    /// # Arguments
    ///
    /// * `head` - What the write names; its FUA flag is set from `fua`, and every peer gets it
    /// * `payload` - Its blocks, exactly as many bytes as the head names
    /// * `fua` - Whether each position answers only once its journal's sync covers the write
    /// * `peers` - The holders this one sends the write on to
    ///
    /// # Errors
    ///
    /// When the payload is not the head's blocks, the forward names too many peers, or this holder
    /// refuses or cannot be reached. A peer's refusal or failure is answered in its position.
    pub async fn forward(
        self: &Arc<Self>,
        head: &WriteHead,
        payload: &[u8],
        fua: bool,
        peers: &[SocketAddr],
    ) -> color_eyre::Result<Vec<Position>> {
        // the payload is exactly the head's blocks, and the flag is the caller's
        if payload.len() != head.payload_len() {
            bail!("{} bytes of payload for {} blocks", payload.len(), head.blocks);
        }
        let flags = if fua { head.flags | FUA } else { head.flags & !FUA };
        let head = WriteHead { flags, ..*head };
        let forward = ForwardHead::new(peers.to_vec());
        // one frame to this holder, answered with every position
        let body = self.call(&forward_frame(&forward, &head, payload), Kind::Forwarded).await?;
        let out = ForwardOut::decode(&body, peers.len() + 1).map_err(|error| eyre!("{}'s forward: {error}", self.name))?;
        Ok(out.positions)
    }

    /// Sync the holder's journal, so every write it answered before is durable
    ///
    /// # Errors
    ///
    /// When the holder refuses or cannot be reached.
    pub async fn flush(self: &Arc<Self>) -> color_eyre::Result<()> {
        self.call(&Request::Flush.frame(), Kind::Flushed).await?;
        Ok(())
    }

    /// Read blocks of one stripe: each block's label and bytes, `(0, 0)` and zeros where never
    /// written
    ///
    /// # Arguments
    ///
    /// * `head` - What the read names
    ///
    /// # Errors
    ///
    /// When the holder refuses or cannot be reached, or answers something other than the blocks.
    pub async fn read(self: &Arc<Self>, head: &ReadHead) -> color_eyre::Result<Vec<(Label, Vec<u8>)>> {
        let body = self.call(&Request::Read(*head).frame(), Kind::ReadOut).await?;
        decode_read_out(&body, head.blocks).map_err(|error| eyre!("{}'s read: {error}", self.name))
    }

    /// The holder's counters
    ///
    /// # Errors
    ///
    /// When the holder cannot be asked.
    pub async fn stats(self: &Arc<Self>) -> color_eyre::Result<HolderStats> {
        let body = self.call(&Request::Stats.frame(), Kind::StatsOut).await?;
        HolderStats::decode(&body).map_err(|error| eyre!("{}'s counters: {error}", self.name))
    }

    /// The holder's device's sync floor
    ///
    /// # Arguments
    ///
    /// * `count` - How many overwrites and syncs it is taken over
    ///
    /// # Errors
    ///
    /// When the holder cannot be asked.
    pub async fn probe(self: &Arc<Self>, count: u32) -> color_eyre::Result<ProbeOut> {
        let body = self.call(&Request::Probe { count }.frame(), Kind::ProbeOut).await?;
        ProbeOut::decode(&body).map_err(|error| eyre!("{}'s probe: {error}", self.name))
    }
}

impl Taken {
    /// Send one whole frame on this lane and read the answer
    ///
    /// # Arguments
    ///
    /// * `frame` - The request's frame
    ///
    /// # Errors
    ///
    /// When there is no lane or the call fails, after which the lane is replaced.
    pub async fn call(&mut self, frame: &[u8]) -> color_eyre::Result<(Kind, Vec<u8>)> {
        // a lane lost to an earlier failure is opened again here
        if self.lane.is_none() {
            self.lane = Some(Lane::open(self.pool.addr, self.pool.tls.as_ref()).await?);
        }
        let lane = self.lane.as_mut().expect("a lane was just opened");
        let answer = lane.call(frame).await;
        // a failed call, or a refusal, which may have ended the lane at the holder, is not given back
        if !matches!(answer, Ok((kind, _)) if kind != Kind::Error) {
            self.broken = true;
        }
        answer
    }
}

impl Drop for Taken {
    /// Give the lane back, or leave its place empty to be opened again if it broke
    fn drop(&mut self) {
        let lane = self.lane.take().filter(|_| !self.broken);
        if let Some(lane) = lane {
            self.pool.idle.lock().expect("not poisoned").push(lane);
        }
        // the permit returns either way; a missing lane is opened by whoever takes its place
        self.pool.free.add_permits(1);
    }
}
