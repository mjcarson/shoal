//! X24's writer: lane writes numbered, fanned out or forwarded, flushed every N, timed and read back
//!
//! ```sh
//! x24-writer --holder titan=172.16.2.4:13500 --holder hyperion=172.16.2.5:13500 \
//!     --holder europa=172.16.2.3:13500 --send forward --via europa --mode back --flush-every 64 \
//!     --depth 32 --blocks 1 --stripes 64 --warmup 5 --window 30 --iface enp5s0 \
//!     --cert tls/writer.pem --key tls/writer-key.pem --ca tls/ca.pem --out fwd-back-d32-b1.json
//! ```
//!
//! X25 runs it at a holder's geometry (`--geometry`), fills a volume in order (`--place fill`) and
//! times reads in place of writes (`--op read`):
//!
//! ```sh
//! x24-writer --holder h=127.0.0.1:13511 --geometry 4m64k --place fill --blocks 256 --stripes 2048 \
//!     --writes 8192 --mode back --depth 32 --warmup 0 --window 3600 --skip-read-back
//! x24-writer --holder h=127.0.0.1:13511 --geometry 4m64k --op read --stripes 2048 --depth 32
//! ```
//!
//! It opens `--depth` lanes to every holder, reads each holder's counters, runs that many workers
//! to the window's end (or to `--writes`), lets the holders' applies settle, reads their counters
//! again, and reads every block it wrote back from every holder. It prints a summary on stderr and
//! writes the whole report as JSON to `--out`; a write some holder did not take, or a block that
//! did not read back as written, ends it non-zero after the report. Its lanes are mutual kTLS when
//! all three of `--cert`, `--key` and `--ca` are given, and plain TCP when none is.

use std::path::PathBuf;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use clap::Parser;
use color_eyre::eyre::{bail, eyre, WrapErr};
use shoal_spike_lane::lane::tls_options;
use shoal_spike_lane::wire::Geometry;
use shoal_spike_lane::writer::{self, HolderAddr, Mode, Op, Placing, Sending, WriterConf};

/// The allocator every Shoal program in this workspace runs with
#[global_allocator]
static GLOBAL: mimalloc::MiMalloc = mimalloc::MiMalloc;

/// Write to X24's holders and time it
#[derive(Parser, Debug)]
#[command(author, version, about)]
struct Args {
    /// A holder as `name=addr`, once a holder; a forward names the rest to its via holder by these
    /// addresses, so give each as its peers reach it
    #[clap(long = "holder", required = true)]
    holders: Vec<HolderAddr>,
    /// How a write reaches the holders: `fan` to every one, or `forward` through one
    #[clap(long, default_value = "fan")]
    send: String,
    /// The holder a forward goes to, by name; the first holder when not given
    #[clap(long)]
    via: Option<String>,
    /// When a write is durable: `through` marks every write FUA, `back` none
    #[clap(long, default_value = "back")]
    mode: String,
    /// Under `back`, flush every holder after each write whose number is a multiple of this
    #[clap(long, default_value_t = 0)]
    flush_every: u64,
    /// Writes in flight, one a worker, and lanes to each holder
    #[clap(long, default_value_t = 1)]
    depth: usize,
    /// The writer number every label carries; the Unix time in milliseconds when not given, so a
    /// later run on the same holders outranks an earlier one
    #[clap(long)]
    writer_number: Option<u64>,
    /// What a write's stripe and first block are drawn from, with its number
    #[clap(long, default_value_t = 0x5EED)]
    seed: u64,
    /// The volume every write names
    #[clap(long, default_value_t = 1)]
    volume: u64,
    /// How many stripes the writes land in
    #[clap(long, default_value_t = 64)]
    stripes: u64,
    /// The blocks of every write or read, 1 to 256 of 4 KiB
    #[clap(long, default_value_t = 1)]
    blocks: u32,
    /// How the holders cut every stripe: `1m4k`, `4m64k` or `4m4k`, which each must report
    #[clap(long, default_value = "1m4k")]
    geometry: String,
    /// Where write numbers land: `random`, drawn from each number, or `fill`, in order over the volume
    #[clap(long = "place", default_value = "random")]
    placing: String,
    /// What the run times: `write`, or `read` of what an earlier run wrote
    #[clap(long, default_value = "write")]
    op: String,
    /// Seconds from the first write before answers are counted
    #[clap(long, default_value_t = 5.0)]
    warmup: f64,
    /// Seconds answers are counted for after the warm-up
    #[clap(long, default_value_t = 30.0)]
    window: f64,
    /// The writes to send at most, which ends the run before its window does
    #[clap(long)]
    writes: Option<u64>,
    /// Leave out reading every block back from every holder after the run
    #[clap(long)]
    skip_read_back: bool,
    /// The host's interface whose byte counters are read around the run
    #[clap(long)]
    iface: Option<String>,
    /// Where the whole report is written, as JSON
    #[clap(long)]
    out: Option<PathBuf>,
    /// The writer's runtime threads
    #[clap(long, default_value_t = 4)]
    threads: usize,
    /// The writer's certificate, for mutual kTLS lanes, with `--key` and `--ca`
    #[clap(long)]
    cert: Option<PathBuf>,
    /// Its key, with `--cert` and `--ca`
    #[clap(long)]
    key: Option<PathBuf>,
    /// The authority the holders are signed by, with `--cert` and `--key`
    #[clap(long)]
    ca: Option<PathBuf>,
}

/// A writer's configuration from its arguments
///
/// # Arguments
///
/// * `args` - The arguments
///
/// # Errors
///
/// When a name is not a way of sending, a mode, a geometry, a placing or an op, the via holder is not
/// one of the holders or is given to a fan, a time is not a number of seconds, or only some TLS paths
/// are given.
fn conf_of(args: &Args) -> color_eyre::Result<WriterConf> {
    // the two ways named, and the via holder by its name
    let sending =
        Sending::from_name(&args.send).ok_or_else(|| eyre!("--send is fan or forward, not {}", args.send))?;
    let mode = Mode::from_name(&args.mode).ok_or_else(|| eyre!("--mode is through or back, not {}", args.mode))?;
    let geometry = Geometry::from_name(&args.geometry)
        .ok_or_else(|| eyre!("--geometry is 1m4k, 4m64k or 4m4k, not {}", args.geometry))?;
    let placing =
        Placing::from_name(&args.placing).ok_or_else(|| eyre!("--place is random or fill, not {}", args.placing))?;
    let op = Op::from_name(&args.op).ok_or_else(|| eyre!("--op is write or read, not {}", args.op))?;
    let via = match (&args.via, sending) {
        (Some(_), Sending::Fan) => return Err(eyre!("--via is for --send forward")),
        (Some(name), Sending::Forward) => args
            .holders
            .iter()
            .position(|holder| holder.name == *name)
            .ok_or_else(|| eyre!("--via {name} is not one of the holders"))?,
        (None, _) => 0,
    };
    // the times as durations, and the writer number from the clock unless given
    let seconds = |name: &str, value: f64| {
        Duration::try_from_secs_f64(value).map_err(|error| eyre!("--{name} {value} is not seconds: {error}"))
    };
    let writer_number = match args.writer_number {
        Some(number) => number,
        None => u64::try_from(SystemTime::now().duration_since(UNIX_EPOCH)?.as_millis())?,
    };
    Ok(WriterConf {
        holders: args.holders.clone(),
        sending,
        via,
        mode,
        flush_every: args.flush_every,
        depth: args.depth,
        writer_number,
        seed: args.seed,
        volume: args.volume,
        stripes: args.stripes,
        blocks: args.blocks,
        geometry,
        placing,
        op,
        warmup: seconds("warmup", args.warmup)?,
        window: seconds("window", args.window)?,
        writes: args.writes,
        read_back: !args.skip_read_back,
        iface: args.iface.clone(),
        tls: tls_options(args.cert.clone(), args.key.clone(), args.ca.clone())?,
    })
}

/// Run the writer, report, and end non-zero if any holder missed a write or read back wrong
fn main() -> color_eyre::Result<()> {
    // parse what we were asked to do, refused whole before anything is dialled
    let args = Args::parse();
    color_eyre::install()?;
    let conf = conf_of(&args)?;
    conf.check()?;
    // the run, on a runtime of its own
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(args.threads.max(1))
        .enable_all()
        .build()?;
    let report = runtime.block_on(writer::run(conf))?;
    // the summary for a person, then the whole report for x24-run
    eprintln!("{}", report.show());
    if let Some(out) = &args.out {
        let json = shoal::serde_json::to_string_pretty(&report)?;
        std::fs::write(out, json).wrap_err_with(|| format!("writing {}", out.display()))?;
    }
    if !report.passed() {
        bail!("a holder missed a write, or a block did not read back as written");
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::{conf_of, Args};
    use clap::{CommandFactory, Parser};
    use shoal_spike_lane::wire::Geometry;
    use shoal_spike_lane::writer::{Mode, Op, Placing, Sending};

    /// Every argument has one name
    #[test]
    fn every_argument_has_one_name() {
        Args::command().debug_assert();
    }

    /// Holders are given as `name=addr`, the via holder by its name, and a via given to a fan or
    /// naming no holder is refused
    #[test]
    fn arguments_make_a_configuration() {
        let base = ["x24-writer", "--holder", "a=127.0.0.1:13500", "--holder", "b=127.0.0.1:13501"];
        let parse = |more: &[&str]| Args::try_parse_from(base.iter().chain(more)).expect("arguments");
        // forward through b, write-back with a flush every 64
        let conf = conf_of(&parse(&["--send", "forward", "--via", "b", "--flush-every", "64", "--writer-number", "9"]))
            .expect("a configuration");
        assert_eq!((conf.sending, conf.via, conf.mode), (Sending::Forward, 1, Mode::Back));
        assert_eq!((conf.flush_every, conf.writer_number), (64, 9));
        assert_eq!(conf.holders[1].name, "b");
        assert!(conf.read_back && conf.tls.is_none());
        // a fan through the default, its writer number from the clock
        let fan = conf_of(&parse(&["--mode", "through", "--skip-read-back"])).expect("a configuration");
        assert_eq!((fan.sending, fan.via, fan.mode), (Sending::Fan, 0, Mode::Through));
        assert!(fan.writer_number > 1_700_000_000_000 && !fan.read_back);
        // X24's geometry and writes unless told, X25's by name
        assert_eq!((fan.geometry, fan.placing, fan.op), (Geometry::OneMib4k, Placing::Random, Op::Write));
        let filled = conf_of(&parse(&["--geometry", "4m64k", "--place", "fill", "--blocks", "256"])).expect("a fill");
        assert_eq!((filled.geometry, filled.placing, filled.blocks), (Geometry::FourMib64k, Placing::Fill, 256));
        let reads = conf_of(&parse(&["--geometry", "4m4k", "--op", "read"])).expect("reads");
        assert_eq!((reads.geometry, reads.op), (Geometry::FourMib4k, Op::Read));
        // refusals
        assert!(conf_of(&parse(&["--via", "a"])).is_err());
        assert!(conf_of(&parse(&["--send", "forward", "--via", "c"])).is_err());
        assert!(conf_of(&parse(&["--send", "sideways"])).is_err());
        assert!(conf_of(&parse(&["--geometry", "2m8k"])).is_err());
        assert!(conf_of(&parse(&["--place", "sideways"])).is_err());
        assert!(conf_of(&parse(&["--op", "erase"])).is_err());
        assert!(conf_of(&parse(&["--warmup=-1"])).is_err());
        assert!(conf_of(&parse(&["--cert", "x.pem"])).is_err());
        assert!(Args::try_parse_from(["x24-writer", "--holder", "127.0.0.1:13500"]).is_err());
        assert!(Args::try_parse_from(["x24-writer"]).is_err());
    }
}
