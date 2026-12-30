//! A holder: a lane journal and lane chunks on one glommio executor, one a host
//!
//! ```sh
//! x24-holder --listen 172.16.2.4:13500 --dir /xfs/shoal-x24-holder --cpu 1 \
//!     --ring-bytes 1073741824 --io-memory 134217728 --in-place-sync each \
//!     --cert tls/cert.pem --key tls/key.pem --ca tls/ca.pem
//! ```
//!
//! It refuses a directory that holds anything, writes its journal ahead before it listens, and
//! serves until it is stopped. Its lanes are mutual kTLS when all three of `--cert`, `--key` and
//! `--ca` are given, and plain TCP when none is.

use std::net::SocketAddr;
use std::path::PathBuf;

use clap::Parser;
use color_eyre::eyre::eyre;
use shoal::shared::tls::PeerTlsOptions;
use shoal_spike_lane::holder::{self, HolderConf, InPlaceSync};

/// The allocator every Shoal server program in this workspace runs with
#[global_allocator]
static GLOBAL: mimalloc::MiMalloc = mimalloc::MiMalloc;

/// Run one holder
#[derive(Parser, Debug)]
#[command(author, version, about)]
struct Args {
    /// Where it listens: its host's address and the holders' port, 13500
    #[clap(long)]
    listen: SocketAddr,
    /// The directory its journal and chunks go in: absent or empty, never wiped
    #[clap(long)]
    dir: PathBuf,
    /// The cpu its executor is pinned to; unbound when not given
    #[clap(long)]
    cpu: Option<usize>,
    /// The length of the journal, at least a whole stripe's record (1 MiB and a block)
    #[clap(long)]
    ring_bytes: u64,
    /// The memory its executor's ring registers for I/O buffers
    #[clap(long)]
    io_memory: usize,
    /// How an apply round is made durable: `each` syncs every chunk, `batch` shares a flush
    #[clap(long, default_value = "each")]
    in_place_sync: String,
    /// Its certificate, for mutual kTLS lanes, with `--key` and `--ca`
    #[clap(long)]
    cert: Option<PathBuf>,
    /// Its key, with `--cert` and `--ca`
    #[clap(long)]
    key: Option<PathBuf>,
    /// The authority its lanes' peers are signed by, with `--cert` and `--key`
    #[clap(long)]
    ca: Option<PathBuf>,
}

/// The lanes' TLS: all three paths, or none for plain TCP
///
/// # Arguments
///
/// * `cert` - The holder's certificate
/// * `key` - Its key
/// * `ca` - The authority its peers are signed by
///
/// # Errors
///
/// When some of the three are given and not all.
fn tls_of(cert: Option<PathBuf>, key: Option<PathBuf>, ca: Option<PathBuf>) -> color_eyre::Result<Option<PeerTlsOptions>> {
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

/// Run the holder until its process is stopped
fn main() -> color_eyre::Result<()> {
    // parse what we were asked to do
    let args = Args::parse();
    color_eyre::install()?;
    let in_place = InPlaceSync::from_name(&args.in_place_sync)
        .ok_or_else(|| eyre!("--in-place-sync is each or batch, not {}", args.in_place_sync))?;
    holder::run(HolderConf {
        listen: args.listen,
        dir: args.dir,
        cpu: args.cpu,
        ring_bytes: args.ring_bytes,
        io_memory: args.io_memory,
        in_place,
        tls: tls_of(args.cert, args.key, args.ca)?,
    })
}

#[cfg(test)]
mod tests {
    use super::{tls_of, Args};
    use clap::CommandFactory;
    use std::path::PathBuf;

    /// Every argument has one name
    #[test]
    fn every_argument_has_one_name() {
        Args::command().debug_assert();
    }

    /// The lanes' TLS is all three paths or none
    #[test]
    fn tls_is_all_three_paths_or_none() {
        let path = || Some(PathBuf::from("x.pem"));
        assert!(tls_of(path(), path(), path()).expect("all three").is_some());
        assert!(tls_of(None, None, None).expect("none").is_none());
        assert!(tls_of(path(), path(), None).is_err());
        assert!(tls_of(None, None, path()).is_err());
    }
}
