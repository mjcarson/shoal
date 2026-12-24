//! shoalctl's connection to a node of its own: logged in to over TLS by the loader's `tui`, and dialled again under a UI as the
//! node is restarted
//!
//! What the status bar says as a node goes and comes is tested over a stub in shoalctl's own tests. This is that the next query
//! is answered with nobody restarting the UI, and that a login is the node's to accept.

use crossterm::event::{Event, KeyCode, KeyEvent, KeyModifiers};
use ratatui::Terminal;
use ratatui::backend::TestBackend;
use shoal::ShoalPool;
use shoal::client::{ClientOptions, Shoal};
use shoal::server::conf::{Auth, Conf, Networking};
use shoal::shared::auth::Credentials;
use shoal::shared::grants::{EVERY_TABLE, Privileges};
use shoalctl::app::App;
use std::io::{BufRead, BufReader, Read, Write};
use std::net::SocketAddr;
use std::path::Path;
use std::process::{Child, Command, Output, Stdio};
use std::sync::Arc;
use std::time::Duration;
use tempfile::TempDir;
use tmdb_dataset::{Tmdb, TmdbClient};

mod posters;

/// How long the node's start, and each thing the UI is to say, is waited for
const PATIENCE: Duration = Duration::from_secs(60);

/// The one user the nodes accept
const USER: &str = "admin";

/// Their password
const PASSWORD: &str = "hunter2-and-more";

/// The config of a node that asks for a login
///
/// # Arguments
///
/// * `dir` - Where it keeps its files
fn locked(dir: &Path) -> Conf {
    let auth = Auth::default().required(true).user(USER, PASSWORD).grant(USER, EVERY_TABLE, Privileges::ALL);
    posters::conf(dir).auth(auth)
}

/// A node that is a process of its own, killed as this is dropped, which is how one goes
///
/// A pool that exits in this process leaves its sockets open behind it, so no client of it would be told.
struct Node {
    /// The process
    process: Child,
    /// Where it serves
    addr: SocketAddr,
}

impl Node {
    /// Start a node that asks for a login, and wait until it serves
    ///
    /// # Arguments
    ///
    /// * `dir` - Where it keeps its files and its config
    /// * `port` - The port it listens on, or zero for one of its own
    fn start(dir: &Path, port: u16) -> Self {
        let data = dir.join("data");
        std::fs::create_dir_all(&data).expect("a directory for its data");
        let mut conf = locked(&data);
        conf.networking = Networking::default().port(port);
        // json is yaml too
        let path = dir.join("shoal.yml");
        std::fs::write(&path, serde_json::to_string(&conf).expect("a config is written")).expect("its config is there");
        let mut command = Command::new(env!("CARGO_BIN_EXE_tmdb-dataset-node"));
        command.arg("serve").arg("--conf").arg(&path).stdout(Stdio::piped());
        let mut process = command.spawn().expect("the node runs");
        // it says where once it does, and ends its output where it cannot
        let mut lines = BufReader::new(process.stdout.take().expect("its output")).lines().map_while(Result::ok);
        let serving = lines.find_map(|line| line.strip_prefix("SHOAL_NODE_SERVING ").map(str::to_owned));
        let addr = serving.expect("the node never served").trim().parse().expect("an address");
        Node { process, addr }
    }
}

impl Drop for Node {
    /// Kill the node, and wait until its port is free
    fn drop(&mut self) {
        let _ = self.process.kill();
        let _ = self.process.wait();
    }
}

/// A UI typed into and drawn in memory, its connection followed as it is while it runs
struct Screen {
    /// The UI
    app: App<TmdbClient>,
    /// What it is drawn on
    terminal: Terminal<TestBackend>,
}

impl Screen {
    /// Draw the UI, and hand back its screen, a line a row
    fn drawn(&mut self) -> String {
        self.terminal.draw(|frame| self.app.render(frame)).expect("failed to draw");
        let buffer = self.terminal.backend().buffer();
        let line = |y| (0..buffer.area.width).map(|x| buffer[(x, y)].symbol()).collect::<String>() + "\n";
        (0..buffer.area.height).map(line).collect()
    }

    /// Handle events until the screen says something
    ///
    /// # Arguments
    ///
    /// * `text` - What
    async fn until(&mut self, text: &str) {
        let waiting = async {
            while !self.drawn().contains(text) {
                self.app.step(&mut self.terminal).await.expect("failed to draw");
            }
        };
        let waited = tokio::time::timeout(PATIENCE, waiting).await;
        assert!(waited.is_ok(), "`{text}` never came:\n{}", self.drawn());
    }

    /// Run a statement, its preview confirmed where it has one
    ///
    /// # Arguments
    ///
    /// * `statement` - The statement
    fn run(&mut self, statement: &str) {
        self.app.query_focused = true;
        self.app.tabs.clear_query();
        let key = |code| Event::Key(KeyEvent::new(code, KeyModifiers::NONE));
        for typed in statement.chars() {
            self.app.handle_event(key(KeyCode::Char(typed)));
        }
        self.app.tabs.tabs[0].completion.close();
        self.app.handle_event(key(KeyCode::Enter));
        if self.app.tabs.tabs[0].preview.is_some() {
            self.app.handle_event(key(KeyCode::Enter));
        }
        assert!(self.app.tabs.tabs[0].error.is_none(), "{:?}", self.app.tabs.tabs[0].error);
    }
}

/// A node restarted under the UI is dialled again, logged in to again, and answers the next query, with the UI as it was
#[tokio::test(flavor = "multi_thread")]
async fn a_restarted_node_answers_the_next_query() {
    // a directory on a real filesystem, since direct IO is off on a tmpfs
    let dir = TempDir::new_in(env!("CARGO_TARGET_TMPDIR")).expect("a directory for the node");
    let node = Node::start(dir.path(), 0);
    let addr = node.addr;
    let options = ClientOptions::new().credentials(Credentials::scram(USER, PASSWORD));
    let shoal = Shoal::<TmdbClient>::with_options(addr, options).await.expect("failed to connect");
    let mut app = App::new(Arc::new(shoal));
    app.follow_link();
    let mut screen = Screen { app, terminal: Terminal::new(TestBackend::new(150, 30)).expect("a terminal in memory") };
    // the node is in no cluster, which it is asked once
    screen.until(&format!("{addr} as {USER}  no TLS  standalone  schema ")).await;
    screen.run("INSERT INTO MovieByKeyword (keyword, order, title, id) VALUES ('heist', 'heat', 'Heat', 949)");
    screen.until("inserted").await;
    // the node goes with nothing asked of it, and the bar says so
    drop(node);
    screen.until(&format!("{addr} lost ")).await;
    screen.until("redialling: connection refused").await;
    // and comes back where it was
    let _node = Node::start(dir.path(), addr.port());
    screen.until(&format!("{addr} back after ")).await;
    // the first query after it is answered, from what the node kept
    screen.run("SELECT * FROM MovieByKeyword WHERE keyword = 'heist'");
    screen.until("949").await;
    assert!(screen.app.tabs.tabs[0].error.is_none());
    screen.until(&format!("{addr} as {USER}  no TLS  standalone")).await;
}

/// The loader's `tui`, in a home with no config of the user's in it and no password in its environment
///
/// # Arguments
///
/// * `program` - What to run, the loader or something that runs it
/// * `home` - The home, which is the working directory too
fn command(program: &str, home: &Path) -> Command {
    let mut command = Command::new(program);
    command.envs(["HOME", "XDG_CONFIG_HOME", "XDG_STATE_HOME"].map(|name| (name, home)));
    command.env_remove("SHOAL_PASSWORD").current_dir(home);
    command
}

/// The path of the loader
const LOADER: &str = env!("CARGO_BIN_EXE_tmdb-dataset-loader");

/// What a command said on stderr
///
/// # Arguments
///
/// * `ran` - What came of it
fn said(ran: &Output) -> String {
    String::from_utf8_lossy(&ran.stderr).into_owned()
}

/// A node that asks for a login and serves TLS is reached by its address, its password read from the environment or typed with no
/// echo, and each thing left out or wrong is said by name
#[test]
fn a_login_over_tls_by_address() {
    if !shoal::shared::tls::ktls::is_available() {
        eprintln!("SKIPPING a_login_over_tls_by_address: the 'tls' kernel module is not loaded. run 'sudo modprobe tls'");
        return;
    }
    let dir = TempDir::new_in(env!("CARGO_TARGET_TMPDIR")).expect("a directory for the node");
    let home = TempDir::new().expect("a home");
    // a certificate that is its own authority, and another that is nobody's
    let issue = |name: &str| {
        let issued = rcgen::generate_simple_self_signed(vec![name.to_owned()]).expect("a certificate");
        let (cert, key) = (home.path().join(format!("{name}.pem")), home.path().join(format!("{name}.key")));
        std::fs::write(&cert, issued.cert.pem()).expect("it is written");
        std::fs::write(&key, issued.key_pair.serialize_pem()).expect("its key is written");
        (cert, key)
    };
    let ((ca, key), (stranger, _)) = (issue("db.test"), issue("stranger.test"));
    let mut conf = locked(dir.path());
    conf.networking = conf.networking.tls(&ca, &key);
    let mut pool = ShoalPool::<Tmdb>::start(conf).expect("the node started");
    let addr = pool.ready(PATIENCE).expect("the node is ready").to_string();
    let (ca, stranger) = (ca.to_str().expect("a path of text"), stranger.to_str().expect("a path of text"));
    let count = ["-e", "SCAN COUNT(*) FROM MovieByKeyword"];
    let tls = ["--ca", ca, "--server-name", "db.test"];
    // each is a command of its own, and those refused take the pool's five seconds, so they are run at once
    let run = |password: Option<&str>, args: &[&str]| {
        let mut command = command(LOADER, home.path());
        command.args(["tui", "--addr", &addr]).args(args).args(count).stdin(Stdio::null());
        command.envs(password.map(|password| ("SHOAL_PASSWORD", password)));
        command.stdout(Stdio::piped()).stderr(Stdio::piped()).spawn().expect("the loader runs")
    };
    let login = [&["--user", USER], &tls[..]].concat();
    let right = run(Some(PASSWORD), &login);
    let refused = [
        (run(Some("wrong"), &login), "it refused the user or the password"),
        (run(None, &tls), "it asks for a login: name a user with --user"),
        (run(Some(PASSWORD), &["--user", USER]), "name its certificate authority with --ca"),
        (run(Some(PASSWORD), &["--user", USER, "--ca", stranger, "--server-name", "db.test"]), "the TLS handshake failed"),
    ];
    let right = right.wait_with_output().expect("it ended");
    assert_eq!((String::from_utf8_lossy(&right.stdout).as_ref(), right.status.success()), ("COUNT(*)\n0\n", true), "{}", said(&right));
    for (child, says) in refused {
        let ran = child.wait_with_output().expect("it ended");
        assert_eq!(ran.status.code(), Some(1));
        assert!(said(&ran).contains(says) && said(&ran).contains(&addr), "not `{says}`: {}", said(&ran));
        assert!(!said(&ran).contains(PASSWORD));
    }
    // typed at a terminal, once it is asked for: `script` is one, and hands back whatever is on it
    let mut typed = command("script", home.path());
    let line = format!("exec timeout --foreground 30 '{LOADER}' tui --addr {addr} {} -e '{}'", login.join(" "), count[1]);
    let mut child = typed.args(["-qec", &line, "/dev/null"]).stdin(Stdio::piped()).stdout(Stdio::piped()).spawn().expect("script runs");
    let (mut keys, mut screen) = (child.stdin.take().expect("its keys"), child.stdout.take().expect("its screen"));
    let (mut wrote, mut some, mut asked) = (Vec::new(), [0u8; 4096], false);
    while let Ok(read @ 1..) = screen.read(&mut some) {
        wrote.extend_from_slice(&some[..read]);
        if !asked && String::from_utf8_lossy(&wrote).contains(&format!("password of {USER} at {addr}: ")) {
            asked = true;
            keys.write_all(format!("{PASSWORD}\r").as_bytes()).expect("it is typed");
        }
    }
    let wrote = String::from_utf8_lossy(&wrote).into_owned();
    assert!(child.wait().expect("it ended").success() && asked, "{wrote}");
    assert!(wrote.contains("COUNT(*)") && !wrote.contains(PASSWORD), "{wrote}");
    // with no terminal there is nobody to ask, which `setsid` is run with none of
    let mut nobody = command("setsid", home.path());
    nobody.args(["-w", LOADER, "tui", "--addr", &addr]).args(&login).args(count).stdin(Stdio::null());
    let ran = nobody.output().expect("setsid runs");
    assert!(!ran.status.success() && said(&ran).contains("set SHOAL_PASSWORD"), "{}", said(&ran));
    pool.exit().expect("the node stopped");
}
