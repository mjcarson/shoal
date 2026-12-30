//! The X45 spike: an image drawn in a terminal by each graphics protocol, detected, watched and timed
//!
//! X45 asks which crate and which protocols shoalctl should draw an object's image with, on the
//! terminals its operators use, inside tmux and zellij and over ssh, and what that costs. The one
//! candidate is `ratatui-image`, and there are three commands:
//!
//! - **gen**: the seeded images everything else is fed: a photograph of about 4 MiB as a PNG, a flat
//!   screenshot of about 4 MiB as a PNG, and the photograph as a JPEG
//! - **show**: detects the terminal and draws an image in a pane beside a list, as shoalctl's preview
//!   would, then redraws, moves the cursor, narrows the pane and closes it. `lab/matrix.sh` takes a
//!   screenshot of each stage
//! - **time**: decodes, scales, encodes and draws for each protocol into a writer that only counts
//!
//! What it does not measure: how long a terminal takes to paint. The lab's terminals are software
//! rendered, so a time taken from one is not an operator's.

mod counting;
mod images;
mod naming;
mod show;
mod timing;

use clap::{Parser, Subcommand};
use std::path::PathBuf;

/// The X45 spike's command line
#[derive(Parser)]
struct Args {
    /// What to run
    #[command(subcommand)]
    command: Command,
}

/// What the spike can run
#[derive(Subcommand)]
enum Command {
    /// Write the seeded images into a folder
    Gen {
        /// The folder to write them in
        dir: PathBuf,
    },
    /// Detect this terminal and draw an image in it, a stage at a time
    Show(show::ShowArgs),
    /// Time an image's decode, scale, encode and draw for every protocol
    Time {
        /// The image to time
        file: PathBuf,
        /// How many rounds to take of each figure
        #[arg(long, default_value_t = 20)]
        rounds: usize,
    },
}

/// Run the command asked for
fn main() -> color_eyre::Result<()> {
    color_eyre::install()?;
    // run whichever command we were given
    match Args::parse().command {
        Command::Gen { dir } => images::write_all(&dir),
        Command::Show(args) => show::run(&args),
        Command::Time { file, rounds } => timing::run(&file, rounds),
    }
}
