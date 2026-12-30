//! A test run again as a child that is the command, over a stub node in the parent, since its streams and its status are a process's

use clap::Parser;
use shoalctl::cli::{self, Cli};
use std::process::{Command, Stdio};
use tempfile::TempDir;

use crate::films::EditDbClient;

/// Set in the child a test runs itself again as, to the arguments of the command it is
const CHILD: &str = "SHOALCTL_SCRIPT_CHILD";

/// What the child writes before the command begins, since the test harness writes to stdout too
const BEGINS: &str = "=== the command begins ===\n";

/// What parts one argument from the next
const PART: &str = "\u{1f}";

/// What a command came to
pub struct Came {
    /// Its exit status
    pub status: Option<i32>,
    /// What it wrote to stdout
    pub stdout: String,
    /// What it wrote to stderr
    pub stderr: String,
}

/// Be the command, if this is the child
pub async fn command() {
    let Ok(args) = std::env::var(CHILD) else { return };
    let cli = Cli::parse_from(std::iter::once("shoalctl").chain(args.split(PART)));
    print!("{BEGINS}");
    std::io::Write::flush(&mut std::io::stdout()).expect("stdout is open");
    cli::run::<EditDbClient>(&cli.project, cli.tui).await.expect("it ran");
    // the harness is given no chance to say that the test passed
    std::process::exit(0);
}

/// Run a test of this file again as a command
///
/// # Arguments
///
/// * `test` - The test
/// * `addr` - The node to connect to
/// * `args` - The command's arguments
/// * `stdin` - What it is given on stdin
pub async fn shoalctl(test: &str, addr: &str, args: &[&str], stdin: &str) -> Came {
    let home = TempDir::new().expect("a directory");
    let given = home.path().join("stdin");
    std::fs::write(&given, stdin).expect("a file");
    let args = [&["--addr", addr], args].concat().join(PART);
    let mut child = Command::new(std::env::current_exe().expect("this program"));
    child
        .args(["--exact", test, "--nocapture", "--test-threads", "1"])
        .env(CHILD, args)
        // a config or a history of the user's own is none of the test's
        .envs(["XDG_STATE_HOME", "XDG_CONFIG_HOME", "HOME"].map(|name| (name, home.path())))
        .stdin(Stdio::from(std::fs::File::open(&given).expect("the file")));
    // the node is this process's, so waiting for the child must not hold a thread of the runtime
    let ran = tokio::task::spawn_blocking(move || child.output()).await.expect("no panic").expect("it ran");
    let stdout = String::from_utf8(ran.stdout).expect("text");
    let stderr = String::from_utf8(ran.stderr).expect("text");
    let (_, stdout) = stdout.split_once(BEGINS).unwrap_or_else(|| panic!("it never began: {stdout}{stderr}"));
    Came { status: ran.status.code(), stdout: stdout.to_owned(), stderr }
}
