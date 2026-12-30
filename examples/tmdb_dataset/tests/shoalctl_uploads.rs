//! A file of a gigabyte uploaded in shoalctl to a standalone node, a chunk of it held at a time
//!
//! What is refused, and what is left by an upload that is cancelled, is tested over a stub node in shoalctl's own tests. This is
//! that a real node holds what the file did, and what it cost the UI's process, so the node is in a process of its own: this
//! test's binary, started again.

use crossterm::event::{Event, KeyCode, KeyEvent, KeyModifiers};
use ratatui::Terminal;
use ratatui::backend::TestBackend;
use shoal::ShoalPool;
use shoal::client::Shoal;
use shoal::shared::checksum::Crc64;
use shoalctl::app::App;
use shoalctl::uploads::CHUNK;
use std::fs::File;
use std::io::{Read, Write};
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::sync::Arc;
use std::time::{Duration, Instant};
use tempfile::TempDir;
use tmdb_dataset::{Posters, Tmdb, TmdbClient};

mod posters;

/// How long the node's start is waited for
const PATIENCE: Duration = Duration::from_secs(60);

/// How long the upload is waited for, the node and the UI being a debug build of each
const UPLOAD_PATIENCE: Duration = Duration::from_secs(600);

/// How long the file is
const SIZE: usize = 1 << 30;

/// Names the directory a process started to be the node keeps its files in
const NODE_ENV: &str = "SHOAL_UPLOAD_NODE";

/// Be the node, until what started this closes its end of the input
///
/// # Arguments
///
/// * `dir` - Where to keep its files, and say its address
fn serve(dir: &Path) {
    let mut pool = ShoalPool::<Tmdb>::start(posters::conf_with_a_device(dir)).expect("the node started");
    let addr = pool.ready(PATIENCE).expect("the node is ready").to_string();
    // whole at its own name, so it is never read in part
    std::fs::write(dir.join("addr.part"), addr).expect("the address");
    std::fs::rename(dir.join("addr.part"), dir.join("addr")).expect("the address");
    let _ = std::io::stdin().read(&mut [0]);
    pool.exit().expect("the node stopped");
}

/// A node in a process of its own, ended with this
struct Node {
    /// The process
    child: Child,
    /// Where it listens
    addr: String,
}

impl Node {
    /// Start this binary again as the node
    ///
    /// # Arguments
    ///
    /// * `test` - The name of the test to start it as
    /// * `dir` - Where it keeps its files
    fn start(test: &str, dir: &Path) -> Self {
        let mut child = Command::new(std::env::current_exe().expect("this binary"))
            .args([test, "--exact", "--nocapture"])
            .env(NODE_ENV, dir)
            .stdin(Stdio::piped())
            .stdout(Stdio::null())
            .spawn()
            .expect("the node's process");
        let started = Instant::now();
        loop {
            if let Ok(addr) = std::fs::read_to_string(dir.join("addr")) {
                return Node { child, addr };
            }
            let ended = child.try_wait().expect("the node's process");
            assert!(ended.is_none() && started.elapsed() < PATIENCE, "the node never started: {ended:?}");
            std::thread::sleep(Duration::from_millis(50));
        }
    }
}

impl Drop for Node {
    /// End the process, however the test did
    fn drop(&mut self) {
        // its files are removed with it, so it need not stop well
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

/// A figure of this process's memory, in bytes
///
/// # Arguments
///
/// * `name` - The kernel's name for it
fn memory(name: &str) -> usize {
    let status = std::fs::read_to_string("/proc/self/status").expect("this process's status");
    let line = status.lines().find_map(|line| line.strip_prefix(name)?.strip_prefix(':')).expect("the figure");
    let kib: usize = line.trim().trim_end_matches(" kB").parse().expect("a number of KiB");
    kib << 10
}

/// Write a file of a gigabyte no two blocks of which are the same, returning its CRC-64/NVME
///
/// # Arguments
///
/// * `path` - The file
fn write_reel(path: &Path) -> u64 {
    let mut block: Vec<u8> = (0..1u32 << 20).map(|at| (at.wrapping_mul(0x9e37_79b1) >> 24) as u8).collect();
    let (mut file, mut crc) = (File::create(path).expect("a file"), Crc64::new());
    for at in 0..SIZE / block.len() {
        // each page says which it is, so a chunk in another's place shows
        for (page, bytes) in block.chunks_mut(4_096).enumerate() {
            bytes[..8].copy_from_slice(&((at << 8 | page) as u64).to_le_bytes());
        }
        crc.update(&block);
        file.write_all(&block).expect("the file");
    }
    crc.finish()
}

/// A gigabyte is uploaded with no more than a chunk of it held, and what the node holds is what the file did
#[test]
fn a_gigabyte_is_uploaded_a_chunk_at_a_time() {
    if let Some(dir) = std::env::var_os(NODE_ENV) {
        return serve(&PathBuf::from(dir));
    }
    // a directory on a real filesystem, since direct IO is off on a tmpfs, and the file is too large for one
    let dir = TempDir::new_in(env!("CARGO_TARGET_TMPDIR")).expect("a directory");
    let node = Node::start("a_gigabyte_is_uploaded_a_chunk_at_a_time", dir.path());
    let reel = dir.path().join("reel.bin");
    let checksum = write_reel(&reel);
    let runtime = tokio::runtime::Runtime::new().expect("a runtime for the UI");
    runtime.block_on(async {
        let shoal = Arc::new(Shoal::<TmdbClient>::new(&node.addr).await.expect("failed to connect"));
        let mut terminal = Terminal::new(TestBackend::new(170, 50)).expect("a terminal in memory");
        let mut app = App::new(shoal.clone());
        let press = |app: &mut App<TmdbClient>, code| app.handle_event(Event::Key(KeyEvent::new(code, KeyModifiers::NONE)));
        app.query_focused = true;
        app.tabs.clear_query();
        app.handle_event(Event::Paste("LIST Posters".to_owned()));
        app.tabs.tabs[0].completion.close();
        press(&mut app, KeyCode::Enter);
        app.query_focused = false;
        while app.tabs.tabs[0].elapsed().is_some() {
            app.step(&mut terminal).await.expect("failed to draw");
        }
        // dropped on the terminal, and sent once it was previewed
        app.handle_event(Event::Paste(reel.to_str().expect("a path of text").to_owned()));
        while !app.tabs.tabs[0].previewing_upload() {
            assert!(app.tabs.tabs[0].uploading_from(), "its path was not asked for");
            app.step(&mut terminal).await.expect("failed to draw");
        }
        // the most this process holds is measured from here
        std::fs::write("/proc/self/clear_refs", "5").expect("the peak starts again");
        let before = memory("VmRSS");
        let started = Instant::now();
        press(&mut app, KeyCode::Enter);
        while app.transfers.uploading() > 0 {
            assert!(started.elapsed() < UPLOAD_PATIENCE, "the upload never ended");
            app.step(&mut terminal).await.expect("failed to draw");
        }
        let (took, held) = (started.elapsed(), memory("VmHWM").saturating_sub(before));
        terminal.draw(|frame| app.render(frame)).expect("failed to draw");
        let shown = terminal.backend().to_string();
        println!("{SIZE} bytes in {took:?}, holding {held} more at most");
        assert!(shown.contains("1 object uploaded, 1.0 GiB sent"), "{shown}");
        // a chunk, and as much again for its way through the file's reader, the client and the UI itself
        assert!(held < 2 * CHUNK, "it held {held} bytes more");
        let info = shoal.bucket::<Posters>().stat("reel.bin").await.expect("the object");
        // its node knows no checksum of an object on a device, so what it holds is read back, each range of the one object
        assert_eq!((info.size, info.checksum), (SIZE as u64, 0));
        let mut crc = Crc64::new();
        while crc.len() < info.size {
            let range = shoal.bucket::<Posters>().read_range("reel.bin", crc.len(), 4 << 20, None).await;
            let (now, bytes) = range.expect("a range of it");
            assert_eq!((now.object, now.content_version), (info.object, info.content_version));
            crc.update(&bytes);
        }
        assert_eq!(crc.finish(), checksum);
    });
}
