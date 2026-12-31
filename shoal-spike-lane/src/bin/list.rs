//! X25's listing: a holder's chunks read as a rebuild, a backfill or a light scrub lists them, timed
//!
//! ```sh
//! sync && echo 3 | sudo tee /proc/sys/vm/drop_caches
//! x25-list --dir /xfs/x25/4m64k/chunks --geometry 4m64k --depth 32 --cpu 1 --out list.json
//! ```
//!
//! It reads the directory, then every chunk's header and entry blocks with direct I/O, `--depth` at
//! a time, checks each header against `--geometry`, and reports the time a stripe and projected a
//! TiB, the bytes read, the labels found and the space the chunks take. Run it on a directory no
//! holder is writing, after the page cache is dropped, for a cold listing. A chunk of another
//! geometry, or one it cannot read, ends it non-zero after its report.

use std::path::PathBuf;

use clap::Parser;
use color_eyre::eyre::{bail, eyre, WrapErr};
use shoal_spike_lane::list::{self, ListConf};
use shoal_spike_lane::wire::Geometry;

/// The allocator every Shoal program in this workspace runs with
#[global_allocator]
static GLOBAL: mimalloc::MiMalloc = mimalloc::MiMalloc;

/// List a holder's chunks and time it
#[derive(Parser, Debug)]
#[command(author, version, about)]
struct Args {
    /// The chunks directory: a holder's `<dir>/chunks`
    #[clap(long)]
    dir: PathBuf,
    /// The geometry its chunks were made at: `1m4k`, `4m64k` or `4m4k`
    #[clap(long)]
    geometry: String,
    /// How many chunks are read at once
    #[clap(long, default_value_t = 1)]
    depth: usize,
    /// The cpu the executor is pinned to; unbound when not given
    #[clap(long)]
    cpu: Option<usize>,
    /// The memory the executor's ring registers for I/O buffers
    #[clap(long, default_value_t = 16 << 20)]
    io_memory: usize,
    /// Where the report is written, as JSON
    #[clap(long)]
    out: Option<PathBuf>,
}

/// List, report, and end non-zero if a chunk was refused
fn main() -> color_eyre::Result<()> {
    // parse what we were asked to do
    let args = Args::parse();
    color_eyre::install()?;
    let geometry = Geometry::from_name(&args.geometry)
        .ok_or_else(|| eyre!("--geometry is 1m4k, 4m64k or 4m4k, not {}", args.geometry))?;
    // the listing on its executor
    let report = list::run(&ListConf {
        dir: args.dir,
        geometry,
        depth: args.depth,
        cpu: args.cpu,
        io_memory: args.io_memory,
    })?;
    // the summary for a person, then the whole report
    eprintln!(
        "x25-list: {} {} stripes at depth {} in {:.3} s: {:.1} µs a stripe, {:.1} s a TiB; {} bytes read; {} of {} blocks labelled, the highest {}; {:.0} bytes allocated a chunk of {}; {} refused",
        report.stripes,
        report.geometry,
        report.depth,
        report.secs,
        report.us_a_stripe,
        report.secs_a_tib,
        report.bytes_read,
        report.labelled_blocks,
        report.blocks,
        report.highest_label,
        report.allocated_a_chunk,
        report.chunk_len,
        report.refused
    );
    for error in &report.errors {
        eprintln!("  {error}");
    }
    if let Some(out) = &args.out {
        let json = shoal::serde_json::to_string_pretty(&report)?;
        std::fs::write(out, json).wrap_err_with(|| format!("writing {}", out.display()))?;
    }
    if report.refused > 0 {
        bail!("{} chunks were refused", report.refused);
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::Args;
    use clap::{CommandFactory, Parser};

    /// Every argument has one name, and the directory and geometry are required
    #[test]
    fn every_argument_has_one_name() {
        Args::command().debug_assert();
        assert!(Args::try_parse_from(["x25-list", "--dir", "/tmp/chunks"]).is_err());
        let args = Args::try_parse_from(["x25-list", "--dir", "/tmp/chunks", "--geometry", "4m4k"]).expect("arguments");
        assert_eq!((args.depth, args.cpu), (1, None));
    }
}
