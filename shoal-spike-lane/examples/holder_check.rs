//! Drive a running holder once: a write, a flush, a read checked block by block, its counters and
//! its device's sync floor
//!
//! ```sh
//! cargo run --release -p shoal-spike-lane --example holder_check -- --addr 127.0.0.1:13500
//! ```
//!
//! The lane is plain TCP unless `--cert`, `--key` and `--ca` are all given, as the holder's are.
//! It writes four blocks into stripe `--stripe` of volume 1 under writer number `--writer`, so a
//! second check against the same holder takes another writer or stripe.

use std::net::SocketAddr;
use std::path::PathBuf;
use std::sync::Arc;

use clap::Parser;
use color_eyre::eyre::eyre;
use shoal::shared::tls::PeerTlsOptions;
use shoal_spike_lane::bytes::{fill_blocks, make_block};
use shoal_spike_lane::lane::{LaneTls, Pool};
use shoal_spike_lane::wire::{Label, ReadHead, WriteHead};

/// Check a running holder
#[derive(Parser, Debug)]
#[command(author, version, about)]
struct Args {
    /// Where the holder listens
    #[clap(long)]
    addr: SocketAddr,
    /// The stripe of volume 1 the check writes
    #[clap(long, default_value_t = 0)]
    stripe: u64,
    /// The writer number its write carries
    #[clap(long, default_value_t = 1)]
    writer: u64,
    /// The writer's certificate, with `--key` and `--ca`
    #[clap(long)]
    cert: Option<PathBuf>,
    /// Its key
    #[clap(long)]
    key: Option<PathBuf>,
    /// The authority the holder's leaf is signed by
    #[clap(long)]
    ca: Option<PathBuf>,
}

/// Write, flush, read back and report
#[tokio::main(flavor = "current_thread")]
async fn main() -> color_eyre::Result<()> {
    // parse what we were asked to do
    let args = Args::parse();
    color_eyre::install()?;
    let tls = match (args.cert, args.key, args.ca) {
        (Some(cert), Some(key), Some(ca)) => Some(LaneTls::load(&PeerTlsOptions {
            cert,
            key,
            ca,
            bind_identity: false,
        })?),
        (None, None, None) => None,
        _ => return Err(eyre!("--cert, --key and --ca are given together or not at all")),
    };
    let pool = Arc::new(Pool::open("holder", args.addr, 1, tls.as_ref()).await?);
    let before = pool.stats().await?;
    // four blocks written back, then flushed
    let label = Label::new(args.writer, 1);
    let head = WriteHead::new(1, args.stripe, 8, 4, label);
    let mut payload = vec![0u8; head.payload_len()];
    fill_blocks(1, args.stripe, label, 8, &mut payload);
    pool.write(&head, &payload, false).await?;
    pool.flush().await?;
    // read back with a block either side, which must be zeros or an older write
    let blocks = pool.read(&ReadHead::new(1, args.stripe, 7, 6)).await?;
    for (offset, (read, bytes)) in blocks.iter().enumerate() {
        let block = 7 + offset as u32;
        if head.covers(block) {
            if *read != label || *bytes != make_block(1, args.stripe, label, block) {
                return Err(eyre!("block {block} read {read}, not {label}'s bytes"));
            }
        } else if *read >= label {
            return Err(eyre!("block {block}, never written by this check, read {read}"));
        }
    }
    // what the holder did for it, and its device's sync floor
    let after = pool.stats().await?;
    let probe = pool.probe(100).await?;
    println!("x24 holder at {}: a write of 4 blocks, a flush and a read of 6 checked", args.addr);
    println!("  since the check began: {:?}", after.since(&before));
    println!("  sync floor over 100 overwrites: p50 {} µs, max {} µs", probe.p50_ns / 1_000, probe.max_ns / 1_000);
    Ok(())
}
