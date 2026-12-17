//! A Shoal node serving M26's exit's schema, the program its side cluster's inventory names as its
//! `server:`
//!
//! ```sh
//! m26-node serve --conf shoal.yml
//! ```
//!
//! It has no settings of its own: every host runs it under the unit the bench's deploy installs,
//! against the `shoal.yml` the deployment rendered for that node. One switch is read from its
//! environment, for o190-beside-the-cell's A/B on the lab: `M26_RESIDENT_WHOLE=1` arms
//! `faults::capture_resident_whole`, so a listing shares a row held as its archive's bytes whole, as
//! every listing did before O190, and both sides of the A/B run one build.

/// The allocator every Shoal server program in this workspace runs with
#[global_allocator]
static GLOBAL: mimalloc::MiMalloc = mimalloc::MiMalloc;

/// The environment variable that arms a listing's capture of resident rows whole (o190-beside-the-cell)
const RESIDENT_WHOLE: &str = "M26_RESIDENT_WHOLE";

/// Serve or claim a node of the exit's schema
fn main() -> Result<(), shoal::server::ServerError> {
    // side A of o190-beside-the-cell: a recently read row shared whole, as before O190, on every shard
    if std::env::var(RESIDENT_WHOLE).is_ok_and(|value| value == "1") {
        shoal::server::faults::capture_resident_whole(true);
        eprintln!("m26-node: {RESIDENT_WHOLE}=1, so a listing shares a resident row whole, as before O190");
    }
    shoal::server::node::main::<shoal_spike_scan::listlab::ListLab>()
}
