//! X41's first half: a scan answer written where it was read, against the same answer written after
//! a hop to another shard, in process
//! ([X41](../../docs/src/future-work/scans/spikes.md#x41-a-scan-answers-hop-between-shards-priced))
//!
//! A connection lands on whichever shard accepted it, so a page's answer is read and encoded on the
//! shard hosting its tablet and written by the connection's own shard, unless they are one. The hop
//! moves buffers and copies nothing; what it can cost is a wake across cores and a core writing
//! bytes another core wrote. This prices the second against the first on two pinned glommio
//! executors: a host that fills a 4 MiB body as an encode would, and either writes it to a
//! connection of its own (`here`) or hands it over a kanal channel, as shards hand each other pages,
//! to a writer that writes it to its own connection (`hop`). Each write is 256 KiB data frames behind
//! a head of 32 bytes, one vectored write a frame, to a sink on a third cpu that reads and drops what
//! it is sent. Unpaced: every byte goes as fast as the loopback takes it, so the bytes `here` writes
//! are as warm as they will ever be, the hop's best case to lose against.
//!
//! ```text
//! shoal-spike hop [--host N] [--writer N] [--sink N] [--rounds N] [--bodies N] [--share BYTES/S]
//! ```

use std::io::{IoSlice, Read};
use std::time::Instant;

use futures::AsyncWriteExt;
use glommio::net::TcpStream;
use glommio::{LocalExecutorBuilder, Placement};
use shoal::server::step_clock::thread_cpu_ns;

/// The calling thread's own cpu, nanoseconds
fn cpu_ns() -> u64 {
    // a Linux thread always has its own cpu clock
    thread_cpu_ns().expect("the thread's own cpu clock")
}

/// A body's bytes: a scan answer's data frames
const FRAME: usize = 256 << 10;

/// The frames of a body: 4 MiB, the most a page's answer asks
const FRAMES: usize = 16;

/// A data frame's head, as the wire puts one before each frame
const HEAD: usize = 32;

/// What the run is asked for
struct Args {
    /// The cpu the host fills each body on, and writes it from `here`
    host: usize,
    /// The cpu the writer writes each body from after a hop
    writer: usize,
    /// The cpu the sink reads on
    sink: usize,
    /// The rounds, each side once a round, their order alternating
    rounds: usize,
    /// The bodies a side writes a round
    bodies: usize,
    /// The rate the difference is priced at, bytes a second: the default link share of a gigabit
    share: f64,
}

impl Args {
    /// Read the arguments
    ///
    /// # Arguments
    ///
    /// * `args` - What followed `hop`
    fn parse(args: &[String]) -> Self {
        let mut parsed = Args {
            host: 10,
            writer: 11,
            sink: 14,
            rounds: 8,
            bodies: 256,
            share: 31_250_000.0,
        };
        let mut args = args.iter();
        while let Some(flag) = args.next() {
            let value = args.next().unwrap_or_else(|| panic!("{flag} takes a value"));
            match flag.as_str() {
                "--host" => parsed.host = value.parse().expect("a cpu"),
                "--writer" => parsed.writer = value.parse().expect("a cpu"),
                "--sink" => parsed.sink = value.parse().expect("a cpu"),
                "--rounds" => parsed.rounds = value.parse().expect("a count"),
                "--bodies" => parsed.bodies = value.parse().expect("a count"),
                "--share" => parsed.share = value.parse().expect("bytes a second"),
                other => panic!("hop does not take {other}"),
            }
        }
        parsed
    }
}

/// A body, its frames' buffers
type Body = Vec<Vec<u8>>;

/// Pin the calling thread to one cpu
///
/// # Arguments
///
/// * `cpu` - The cpu
fn pin(cpu: usize) {
    // SAFETY: a zeroed cpu set is a valid empty set, and the call reads it whole
    unsafe {
        let mut set: libc::cpu_set_t = std::mem::zeroed();
        libc::CPU_SET(cpu, &mut set);
        libc::sched_setaffinity(0, std::mem::size_of::<libc::cpu_set_t>(), &set);
    }
}

/// A sink on a cpu of its own: every connection read and what it is sent dropped
///
/// # Arguments
///
/// * `cpu` - The cpu its threads read on
fn sink(cpu: usize) -> std::net::SocketAddr {
    let listener = std::net::TcpListener::bind("127.0.0.1:0").expect("a loopback listener");
    let addr = listener.local_addr().expect("the listener's address");
    std::thread::spawn(move || {
        for conn in listener.incoming() {
            let Ok(mut conn) = conn else { return };
            std::thread::spawn(move || {
                pin(cpu);
                let mut buffer = vec![0u8; 1 << 20];
                while matches!(conn.read(&mut buffer), Ok(read) if read > 0) {}
            });
        }
    });
    addr
}

/// Fill a body as an encode writes its rows: every byte, from the filling core
///
/// # Arguments
///
/// * `body` - The body
/// * `seed` - What sets this body's bytes apart
fn fill(body: &mut Body, seed: u64) {
    let mut word = seed.wrapping_mul(0x9E37_79B9_7F4A_7C15) | 1;
    for frame in body.iter_mut() {
        for chunk in frame.chunks_exact_mut(8) {
            word ^= word << 13;
            word ^= word >> 7;
            word ^= word << 17;
            chunk.copy_from_slice(&word.to_le_bytes());
        }
    }
}

/// Write a body's frames, each behind its head in one vectored write, and the writing thread's own
/// cpu for it
///
/// # Arguments
///
/// * `stream` - The connection
/// * `body` - The body
async fn write_body(stream: &mut TcpStream, body: &Body) -> u64 {
    let head = [0u8; HEAD];
    let before = cpu_ns();
    for frame in body {
        let mut slices = [IoSlice::new(&head), IoSlice::new(frame)];
        let mut bufs = &mut slices[..];
        while !bufs.is_empty() {
            let written = stream.write_vectored(bufs).await.expect("the sink takes the frame");
            assert!(written > 0, "the sink took nothing");
            IoSlice::advance_slices(&mut bufs, written);
        }
    }
    cpu_ns() - before
}

/// What one side cost a round
#[derive(Debug, Clone, Copy, Default)]
struct Round {
    /// The writing thread's own cpu for the writes, nanoseconds
    write_ns: u64,
    /// The writer's own cpu taking each body off the channel, nanoseconds; none `here`
    take_ns: u64,
    /// The host's own cpu handing each body over, nanoseconds; none `here`
    hand_ns: u64,
    /// The bytes written
    bytes: u64,
    /// The round's wall
    wall_ns: u64,
}

impl Round {
    /// The cpu a gibibyte, nanoseconds: the writes and the hop's own
    fn per_gib(&self) -> f64 {
        (self.write_ns + self.take_ns + self.hand_ns) as f64 * f64::from(1u32 << 30) / self.bytes as f64
    }

    /// The writes' cpu a gibibyte alone, nanoseconds
    fn write_per_gib(&self) -> f64 {
        self.write_ns as f64 * f64::from(1u32 << 30) / self.bytes as f64
    }
}

/// Run X41's first half
///
/// # Arguments
///
/// * `args` - What followed `hop`
pub fn main(args: &[String]) {
    let args = Args::parse(args);
    let addr = sink(args.sink);
    // the host hands bodies to the writer and takes them back, so no round allocates
    let (to_writer, from_host) = kanal::bounded_async::<Body>(1);
    let (to_host, from_writer) = kanal::bounded_async::<(Body, u64, u64)>(1);
    let writer = LocalExecutorBuilder::new(Placement::Fixed(args.writer))
        .name("hop-writer")
        .spawn(move || async move {
            let mut stream = TcpStream::connect(addr).await.expect("the sink accepts");
            stream.set_nodelay(true).expect("nodelay");
            loop {
                // taking a body off the channel, its wake across cores among it
                let before = cpu_ns();
                let Ok(body) = from_host.recv().await else { return };
                let take = cpu_ns() - before;
                let wrote = write_body(&mut stream, &body).await;
                if to_host.send((body, take, wrote)).await.is_err() {
                    return;
                }
            }
        })
        .expect("the writer's executor");
    let (rounds, bodies) = (args.rounds, args.bodies);
    let host = LocalExecutorBuilder::new(Placement::Fixed(args.host))
        .name("hop-host")
        .spawn(move || async move {
            let mut stream = TcpStream::connect(addr).await.expect("the sink accepts");
            stream.set_nodelay(true).expect("nodelay");
            let mut body: Body = (0..FRAMES).map(|_| vec![0u8; FRAME]).collect();
            let mut results = Vec::new();
            for round in 0..rounds {
                // the sides' order alternating by round
                let order = if round % 2 == 0 { ["here", "hop"] } else { ["hop", "here"] };
                for side in order {
                    let mut cost = Round::default();
                    let started = Instant::now();
                    for index in 0..bodies {
                        fill(&mut body, (round * bodies + index) as u64);
                        if side == "here" {
                            cost.write_ns += write_body(&mut stream, &body).await;
                        } else {
                            let before = cpu_ns();
                            to_writer.send(body).await.expect("the writer takes the body");
                            cost.hand_ns += cpu_ns() - before;
                            let (back, take, wrote) = from_writer.recv().await.expect("the writer gives it back");
                            cost.take_ns += take;
                            cost.write_ns += wrote;
                            body = back;
                        }
                        cost.bytes += (FRAMES * (FRAME + HEAD)) as u64;
                    }
                    cost.wall_ns = u64::try_from(started.elapsed().as_nanos()).unwrap_or(u64::MAX);
                    results.push((round, side, cost));
                }
            }
            drop(to_writer);
            results
        })
        .expect("the host's executor");
    let results = host.join().expect("the host ran");
    let _ = writer.join();
    report(&args, &results);
}

/// Print each side's rounds, their medians and ranges, and X41's rule against them
///
/// # Arguments
///
/// * `args` - What was run
/// * `results` - Each round's sides
fn report(args: &Args, results: &[(usize, &str, Round)]) {
    println!(
        "X41 in process: host cpu {}, writer cpu {}, sink cpu {}; {} rounds of {} bodies of {} MiB a side",
        args.host,
        args.writer,
        args.sink,
        args.rounds,
        args.bodies,
        FRAMES * FRAME >> 20
    );
    println!("| Round | Side | Writes, ms of cpu a GiB | Hop, ms of cpu a GiB | Wall, GiB/s |");
    println!("| --- | --- | --- | --- | --- |");
    for (round, side, cost) in results {
        let gib = cost.bytes as f64 / f64::from(1u32 << 30);
        println!(
            "| {} | {side} | {:.1} | {:.2} | {:.2} |",
            round + 1,
            cost.write_per_gib() / 1e6,
            (cost.take_ns + cost.hand_ns) as f64 * f64::from(1u32 << 30) / cost.bytes as f64 / 1e6,
            gib / (cost.wall_ns as f64 / 1e9)
        );
    }
    // a side's cpu a gibibyte over its rounds, median and range
    let side = |name: &str| {
        let mut values: Vec<f64> = results.iter().filter(|(_, side, _)| *side == name).map(|(_, _, cost)| cost.per_gib()).collect();
        values.sort_by(f64::total_cmp);
        let median = if values.len() % 2 == 0 {
            (values[values.len() / 2 - 1] + values[values.len() / 2]) / 2.0
        } else {
            values[values.len() / 2]
        };
        (median, values[0], values[values.len() - 1])
    };
    let (here, here_low, here_high) = side("here");
    let (hop, hop_low, hop_high) = side("hop");
    let ratio = hop / here;
    // the difference as a share of a core at the rate a scan's answers leave a node by default
    let core = (hop - here) / 1e9 * args.share / f64::from(1u32 << 30);
    println!(
        "\nhere {:.1} ms a GiB [{:.1}, {:.1}]; hop {:.1} [{:.1}, {:.1}]; the hop {ratio:.3} times, {:.2}% of a core at {:.1} MB/s",
        here / 1e6,
        here_low / 1e6,
        here_high / 1e6,
        hop / 1e6,
        hop_low / 1e6,
        hop_high / 1e6,
        core * 100.0,
        args.share / 1e6
    );
    println!(
        "X41's rule: the hop at least 1.25 times {}; the difference at least 2% of a core {}",
        ratio >= 1.25,
        core >= 0.02
    );
}
