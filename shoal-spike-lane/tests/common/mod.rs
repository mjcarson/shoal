//! What X24's tests share: fresh directories, holders in process, their counters once settled, and
//! the lanes' mutual TLS minted a test
//!
//! Each holder runs on an executor of its own, on a fresh directory under the target's scratch
//! space (`target/` takes direct I/O; a tmpfs scratchpad does not), with a small `io_memory`.

#![allow(dead_code)]

use std::collections::HashMap;
use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use shoal::shared::tls::PeerTlsOptions;
use shoal_spike_lane::holder::{self, Geometry, HolderConf, InPlaceSync};
use shoal_spike_lane::lane::Pool;
use shoal_spike_lane::wire::HolderStats;

/// The memory a test's executor registers for I/O buffers; past it, buffers come from the heap
pub const IO_MEMORY: usize = 1 << 20;

/// A directory under the target's scratch space no other run names, not yet made
///
/// # Arguments
///
/// * `name` - What the test calls it
pub fn fresh_dir(name: &str) -> PathBuf {
    // the process and the moment, so two runs or two tests never share one
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .expect("after the epoch")
        .as_nanos();
    PathBuf::from(env!("CARGO_TARGET_TMPDIR")).join(format!("x24-{name}-{}-{nanos}", std::process::id()))
}

/// A holder's configuration on a directory at any free port of the loopback address
///
/// # Arguments
///
/// * `dir` - Its directory
/// * `ring_bytes` - Its journal's length
/// * `in_place` - How its applies are made durable
/// * `tls` - Its TLS, or none for plain TCP
/// * `geometry` - How it cuts every stripe
pub fn conf(
    dir: &Path,
    ring_bytes: u64,
    in_place: InPlaceSync,
    tls: Option<PeerTlsOptions>,
    geometry: Geometry,
) -> HolderConf {
    HolderConf {
        listen: "127.0.0.1:0".parse().expect("an address"),
        dir: dir.to_path_buf(),
        cpu: None,
        ring_bytes,
        io_memory: IO_MEMORY,
        in_place,
        geometry,
        tls,
    }
}

/// Start a holder in process, answering where it listens
///
/// # Arguments
///
/// * `dir` - Its directory
/// * `ring_bytes` - Its journal's length
/// * `in_place` - How its applies are made durable
/// * `tls` - Its TLS, or none for plain TCP
pub fn start(dir: &Path, ring_bytes: u64, in_place: InPlaceSync, tls: Option<PeerTlsOptions>) -> SocketAddr {
    // X24's geometry, 1 MiB stripes of 4 KiB units
    start_at(dir, ring_bytes, in_place, tls, Geometry::OneMib4k)
}

/// Start a holder in process at a geometry, answering where it listens
///
/// # Arguments
///
/// * `dir` - Its directory
/// * `ring_bytes` - Its journal's length
/// * `in_place` - How its applies are made durable
/// * `tls` - Its TLS, or none for plain TCP
/// * `geometry` - How it cuts every stripe
pub fn start_at(
    dir: &Path,
    ring_bytes: u64,
    in_place: InPlaceSync,
    tls: Option<PeerTlsOptions>,
    geometry: Geometry,
) -> SocketAddr {
    // its executor runs on until the test binary ends
    let (addr, _executor) =
        holder::spawn(conf(dir, ring_bytes, in_place, tls, geometry)).expect("the holder starts");
    addr
}

/// The holder's counters once nothing is pending: every record applied and synced
///
/// # Arguments
///
/// * `pool` - The lanes to the holder
pub async fn settled(pool: &Arc<Pool>) -> HolderStats {
    let deadline = Instant::now() + Duration::from_secs(60);
    loop {
        // asked again until the applier has caught up
        let stats = pool.stats().await.expect("the holder's counters");
        if stats.pending_now == 0 {
            return stats;
        }
        assert!(Instant::now() < deadline, "{} records still pending after a minute", stats.pending_now);
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
}

/// The lanes' mutual TLS: an authority, and a leaf each for the holders and the writer
pub struct Certificates {
    /// Where the files are
    pub dir: PathBuf,
    /// Each leaf, its key and the authority, by the name it was minted for
    leaves: HashMap<String, PeerTlsOptions>,
}

impl Certificates {
    /// A leaf minted for a name
    ///
    /// # Arguments
    ///
    /// * `name` - The name it was minted for
    #[must_use]
    pub fn leaf(&self, name: &str) -> PeerTlsOptions {
        self.leaves.get(name).cloned().unwrap_or_else(|| panic!("no leaf was minted for {name}"))
    }
}

/// Mint an authority and a leaf a name for 127.0.0.1, written to a directory of their own
///
/// Every leaf names the loopback address, so any of them serves a holder its writer and its peers
/// dial, and presents itself as a client to a holder it dials.
///
/// # Arguments
///
/// * `dir` - Where the files go, apart from any holder's directory
/// * `names` - A leaf for each: every holder and the writer
pub fn certificates(dir: &Path, names: &[&str]) -> Certificates {
    std::fs::create_dir_all(dir).expect("a directory for the certificates");
    // the authority every leaf chains to
    let ca_key = rcgen::KeyPair::generate().expect("an authority's key");
    let mut ca_params = rcgen::CertificateParams::new(Vec::<String>::new()).expect("an authority's params");
    ca_params.is_ca = rcgen::IsCa::Ca(rcgen::BasicConstraints::Unconstrained);
    let ca = ca_params.self_signed(&ca_key).expect("an authority");
    let ca_path = dir.join("ca.pem");
    std::fs::write(&ca_path, ca.pem()).expect("the authority is written");
    // a leaf a name, named for the loopback address a lane dials, signed by the authority
    let leaves = names
        .iter()
        .map(|name| {
            let key = rcgen::KeyPair::generate().expect("a leaf's key");
            let params = rcgen::CertificateParams::new(vec!["127.0.0.1".to_string(), "localhost".to_string()])
                .expect("a leaf's params");
            let cert = params.signed_by(&key, &ca, &ca_key).expect("a leaf");
            let cert_path = dir.join(format!("{name}.pem"));
            let key_path = dir.join(format!("{name}-key.pem"));
            std::fs::write(&cert_path, cert.pem()).expect("the leaf is written");
            std::fs::write(&key_path, key.serialize_pem()).expect("the key is written");
            let options = PeerTlsOptions {
                cert: cert_path,
                key: key_path,
                ca: ca_path.clone(),
                bind_identity: false,
            };
            ((*name).to_string(), options)
        })
        .collect();
    Certificates {
        dir: dir.to_path_buf(),
        leaves,
    }
}
