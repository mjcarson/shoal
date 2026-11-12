//! The two programs of M24's exit against each other on this machine
//! ([M24's exit](../../docs/src/future-work/scans/m24-exit.md))
//!
//! `m24-node` is started as the lab starts it, a standalone node that requires a principal, and
//! `m24-exit` loads it, runs every way an arm scans beside a short cell, runs a scan alone, and
//! proves a principal without `scan` is refused. What the lab's rounds depend on is held here:
//! every way hands out each row it should once, a capture's windows are cut at its scan, and the
//! node writes its own scan figures where nothing reads them over the wire.

use shoal_spike_scan::exit::Capture;
use std::io::{BufRead, BufReader};
use std::path::Path;
use std::process::{Child, Command, Stdio};

/// The line a node prints once it serves
const READY: &str = "SHOAL_NODE_SERVING";

/// A node that is stopped when its test ends, however it ends
struct Node {
    /// The node's process
    child: Child,
}

impl Drop for Node {
    /// Stop the node and wait for it
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

/// A port nothing listens on, as the kernel hands one out
fn free_port() -> u16 {
    let listener = std::net::TcpListener::bind("127.0.0.1:0").expect("a loopback port binds");
    listener.local_addr().expect("a bound listener has an address").port()
}

/// Start a standalone node that requires a principal, and wait until it serves
///
/// # Arguments
///
/// * `dir` - Where its storage, its configuration and its figures go
/// * `port` - The port it listens on
fn start_node(dir: &Path, port: u16) -> Node {
    // two shards, an owner granted everything and a reader granted `read` alone
    let conf = format!(
        "resources:\n  cores: 2\n  memory: 512Mi\n\
         networking:\n  interface: 127.0.0.1\n  port: {port}\n\
         auth:\n  required: true\n  users:\n    owner: {{password: owner-password}}\n    reader: {{password: reader-password}}\n\
         \x20 grants:\n    owner:\n      tables:\n        '*': [all]\n    reader:\n      tables:\n        '*': [read]\n\
         storage:\n  default:\n    filesystem:\n      latency_sensitive:\n        path: {root}\n      throughput_sensitive:\n        path: {root}\n\
         tracing:\n  level: Warn\n",
        root = dir.join("store").display(),
    );
    std::fs::create_dir_all(dir.join("store")).expect("the store's directory is made");
    std::fs::write(dir.join("shoal.yml"), conf).expect("the configuration is written");
    let mut child = Command::new(env!("CARGO_BIN_EXE_m24-node"))
        .arg("--conf")
        .arg(dir.join("shoal.yml"))
        .arg("--figures")
        .arg(dir.join("figures.jsonl"))
        .stdout(Stdio::piped())
        .spawn()
        .expect("the node starts");
    // its log shares its output, so read lines until the one that says it serves
    let stdout = child.stdout.take().expect("the node's output is piped");
    let node = Node { child };
    let mut lines = BufReader::new(stdout).lines();
    let mut seen = Vec::new();
    let serving = lines.by_ref().map_while(Result::ok).any(|line| {
        let ready = line.starts_with(READY);
        seen.push(line);
        ready
    });
    assert!(serving, "the node did not start: {seen:?}");
    // and keep reading what it logs after, so it never blocks on a full pipe
    std::thread::spawn(move || lines.for_each(drop));
    node
}

/// Run the driver and hand back what it printed, failing the test if it failed
///
/// # Arguments
///
/// * `dir` - Where the password files are
/// * `port` - The node's port
/// * `user` - Who to drive it as
/// * `args` - The driver's command and its own arguments
fn exit(dir: &Path, port: u16, user: &str, args: &[&str]) -> String {
    let output = Command::new(env!("CARGO_BIN_EXE_m24-exit"))
        .arg(args[0])
        .args(["--addr", &format!("127.0.0.1:{port}"), "--user", user])
        .arg("--password-file")
        .arg(dir.join(format!("{user}.pw")))
        .args(&args[1..])
        .output()
        .expect("the driver runs");
    let printed = String::from_utf8_lossy(&output.stdout).into_owned();
    assert!(
        output.status.success(),
        "m24-exit {args:?} failed: {printed}{}",
        String::from_utf8_lossy(&output.stderr)
    );
    printed
}

/// Every way an arm scans hands out each row it should once beside a running cell, a scan alone
/// does too, a reader is refused a scan by name, and the node wrote its own scan figures
#[test]
fn every_way_of_the_exit_reads_its_rows_once_beside_the_cell() {
    let dir = tempfile::tempdir().expect("a scratch directory is made");
    let port = free_port();
    let node = start_node(dir.path(), port);
    std::fs::write(dir.path().join("owner.pw"), "owner-password\n").expect("a password file is written");
    std::fs::write(dir.path().join("reader.pw"), "reader-password\n").expect("a password file is written");
    // a small load: a cell of two thousand rows and three thousand tagged rows of a hundred bytes
    let rows = ["--cell-rows", "2000", "--tagged-rows", "3000", "--width", "100"];
    let mut load = vec!["load"];
    load.extend(rows);
    assert!(exit(dir.path(), port, "owner", &load).contains("\"tagged_rows\":3000"));
    // each way beside a cell of four in flight: a second of warmup and of each window
    let windows = ["--depth", "4", "--warmup", "1", "--before", "2", "--during", "2", "--after", "1"];
    for (index, way) in ["cell", "rows", "partitions", "filtered", "projected"].into_iter().enumerate() {
        let out = dir.path().join(format!("{way}.json"));
        let (out_arg, index_arg) = (out.display().to_string(), index.to_string());
        let mut run = vec!["run", "--way", way, "--label", way, "--out", &out_arg, "--arm-index", &index_arg];
        run.extend(rows);
        run.extend(windows);
        exit(dir.path(), port, "owner", &run);
        let capture: Capture = serde_json::from_slice(&std::fs::read(&out).expect("a capture is written"))
            .expect("a capture reads back");
        // the cell ran through every window and nothing it asked failed
        assert!(capture.before.read.count > 0 && capture.before.insert.count > 0, "{way}: no cell before");
        assert!(capture.after.read.count + capture.after.insert.count > 0, "{way}: no cell after");
        assert_eq!(capture.before.failed + capture.during.failed + capture.after.failed, 0, "{way}");
        assert_eq!((capture.marks.before, capture.marks.scan), (1, 3), "{way}");
        assert!(capture.marks.after >= capture.marks.scan && capture.marks.end >= capture.marks.after, "{way}");
        match capture.scan {
            // a control scans nothing, over its fixed window
            None => assert_eq!((way, capture.marks.after), ("cell", 5)),
            // every other way handed out each of its rows once
            Some(scan) => {
                assert!(scan.whole(), "{way}: {scan:?}");
                let expected = if way == "filtered" { 30 } else { 3000 };
                assert_eq!(scan.rows, expected, "{way}");
                assert!(scan.pages >= 1 && scan.bytes > 0, "{way}: {scan:?}");
                // a filter reads every row to keep a hundredth of them
                assert_eq!(scan.rows_read, 3000, "{way}");
            }
        }
    }
    // a scan alone has no cell and no windows around it
    let out = dir.path().join("alone.json");
    let out_arg = out.display().to_string();
    let mut run = vec!["run", "--way", "rows", "--alone", "--label", "alone", "--out", &out_arg];
    run.extend(rows);
    exit(dir.path(), port, "owner", &run);
    let capture: Capture = serde_json::from_slice(&std::fs::read(&out).expect("a capture is written"))
        .expect("a capture reads back");
    assert!(capture.alone && capture.scan.as_ref().is_some_and(|scan| scan.whole()));
    assert_eq!(capture.before.read.count + capture.during.read.count + capture.during.insert.count, 0);
    // a reader gets a row by its key and is refused a scan, naming the privilege
    assert!(exit(dir.path(), port, "reader", &["refused"]).contains("scan"));
    // and the node wrote its own figures, a scan's pages among them
    std::thread::sleep(std::time::Duration::from_millis(1500));
    let figures = std::fs::read_to_string(dir.path().join("figures.jsonl")).expect("the figures are written");
    let last: serde_json::Value =
        serde_json::from_str(figures.lines().last().expect("a line of figures")).expect("a line of figures is json");
    assert_eq!(last["walks"].as_array().map(Vec::len), Some(2), "{last}");
    assert!(last["evictions"].is_array() && last["unix_ms"].as_u64().is_some(), "{last}");
    assert!(figures.contains("\"answered\""), "the node's figures name no page a client was answered");
    drop(node);
}
