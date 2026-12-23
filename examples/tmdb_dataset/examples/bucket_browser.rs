//! Open shoalctl on a standalone node of its own with a bucket of 10,000 posters in 100 directories
//!
//! `LIST Posters` browses them, and `samples/` has a JSON, a text, a binary object, a PNG and a JPEG to preview. The node has a
//! device, so a file of any length can be uploaded. It, its files and the posters are gone once the UI is closed:
//!
//! ```bash
//! cargo run -p tmdb-dataset --example bucket_browser
//! ```

use shoal::ShoalPool;
use shoal::client::Shoal;
use std::sync::Arc;
use std::time::Duration;
use tempfile::TempDir;
use tmdb_dataset::{Tmdb, TmdbClient};

#[path = "../tests/posters/mod.rs"]
mod posters;

/// Start the node, fill its bucket and run the UI on it
fn main() -> shoalctl::Result<()> {
    // under the working directory, since direct IO is off on the tmpfs that /tmp often is
    let dir = TempDir::new_in(".")?;
    let mut pool = ShoalPool::<Tmdb>::start(posters::conf_with_a_device(dir.path())).expect("the node started");
    let addr = pool.ready(Duration::from_secs(60)).expect("the node is ready").to_string();
    let runtime = tokio::runtime::Runtime::new()?;
    let closed = runtime.block_on(async {
        let shoal = Arc::new(Shoal::<TmdbClient>::new(&addr).await.expect("failed to connect"));
        println!("putting {} posters...", posters::POSTERS);
        posters::fill(&shoal).await;
        posters::fill_samples(&shoal).await;
        shoalctl::run(shoal).await
    });
    // the client goes before its node does
    drop(runtime);
    pool.exit().expect("the node stopped");
    closed
}
