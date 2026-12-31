//! A holder: a lane journal and lane chunks on one glommio executor, one a host
//!
//! ```sh
//! x24-holder --listen 172.16.2.4:13500 --dir /xfs/shoal-x24-holder --cpu 1 \
//!     --ring-bytes 1073741824 --io-memory 134217728 --in-place-sync each --geometry 1m4k \
//!     --cert tls/cert.pem --key tls/key.pem --ca tls/ca.pem
//! ```
//!
//! It cuts every stripe by one geometry, `1m4k` unless given (X25's `4m64k` and `4m4k` besides).
//! It refuses a directory that holds anything, writes its journal ahead before it listens, and
//! serves until it is stopped. Its lanes are mutual kTLS when all three of `--cert`, `--key` and
//! `--ca` are given, and plain TCP when none is.

use std::net::SocketAddr;
use std::path::PathBuf;

use clap::Parser;
use color_eyre::eyre::eyre;
use shoal_spike_lane::holder::{self, Geometry, HolderConf, InPlaceSync};
use shoal_spike_lane::lane::tls_options;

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
    /// The directory its journal and chunks go in: absent or empty, never wiped; a relative one is
    /// taken from the working directory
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
    /// How every stripe is cut: `1m4k` (1 MiB of 4 KiB units), `4m64k` or `4m4k`
    #[clap(long, default_value = "1m4k")]
    geometry: String,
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

/// Run the holder until its process is stopped
fn main() -> color_eyre::Result<()> {
    // parse what we were asked to do
    let args = Args::parse();
    color_eyre::install()?;
    let in_place = InPlaceSync::from_name(&args.in_place_sync)
        .ok_or_else(|| eyre!("--in-place-sync is each or batch, not {}", args.in_place_sync))?;
    let geometry = Geometry::from_name(&args.geometry)
        .ok_or_else(|| eyre!("--geometry is 1m4k, 4m64k or 4m4k, not {}", args.geometry))?;
    // the directory made absolute, since glommio opens a directory by a relative path as if from
    // no directory at all and fails the first chunk's directory sync with EBADF
    let dir = std::path::absolute(&args.dir).map_err(|error| eyre!("--dir {}: {error}", args.dir.display()))?;
    holder::run(HolderConf {
        listen: args.listen,
        dir,
        cpu: args.cpu,
        ring_bytes: args.ring_bytes,
        io_memory: args.io_memory,
        in_place,
        geometry,
        tls: tls_options(args.cert, args.key, args.ca)?,
    })
}

#[cfg(test)]
mod tests {
    use super::Args;
    use clap::CommandFactory;
    use shoal_spike_lane::lane::tls_options;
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
        assert!(tls_options(path(), path(), path()).expect("all three").is_some());
        assert!(tls_options(None, None, None).expect("none").is_none());
        assert!(tls_options(path(), path(), None).is_err());
        assert!(tls_options(None, None, path()).is_err());
    }
}
