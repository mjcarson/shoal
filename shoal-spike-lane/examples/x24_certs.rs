//! X24's certificates for the lab: an authority and a leaf a name, each naming the addresses its
//! peers dial
//!
//! ```sh
//! x24_certs --dir target/lab/x24/tls europa=172.16.2.10 titan=172.16.2.4 hyperion=172.16.2.5 \
//!     loop=127.0.0.11,127.0.0.12,127.0.0.13 writer=172.16.2.10,172.16.2.4
//! ```
//!
//! Every side of x24-run runs under the product's mutual kTLS, as the object store's lanes do by
//! default. A writer and a via holder check each holder's certificate by the IP they dialled
//! (`shoal::shared::tls::server_name`), so a leaf names every address its holder listens at; as a
//! client a leaf is checked by its chain alone. The keys are made as `tests/common/mod.rs` makes
//! them. It writes `ca.pem`, and `<name>.pem` and `<name>-key.pem` a name, and refuses a
//! directory that already holds an authority, so a run's leaves never chain to two of them.

use std::net::IpAddr;
use std::path::{Path, PathBuf};

use clap::Parser;
use color_eyre::eyre::{bail, eyre, WrapErr};

/// Mint X24's authority and leaves
#[derive(Parser, Debug)]
#[command(author, version, about)]
struct Args {
    /// The directory the PEMs go in, made if absent
    #[clap(long)]
    dir: PathBuf,
    /// A leaf as `name=ip[,ip...]`, once a leaf
    #[clap(required = true)]
    leaves: Vec<String>,
}

/// One leaf to mint: its file name and the addresses it names
#[derive(Debug, Clone, PartialEq, Eq)]
struct Leaf {
    /// The name its files take
    name: String,
    /// The addresses its holder is dialled at
    addrs: Vec<IpAddr>,
}

/// A leaf from its `name=ip[,ip...]` spelling
///
/// # Arguments
///
/// * `text` - The spelling
///
/// # Errors
///
/// When there is no `=`, the name is empty or not a plain file name, or an address is not an IP.
fn leaf_of(text: &str) -> color_eyre::Result<Leaf> {
    // the name before the first '=', a plain file name
    let (name, addrs) = text
        .split_once('=')
        .ok_or_else(|| eyre!("{text:?} is not name=ip[,ip...]"))?;
    if name.is_empty() || !name.chars().all(|c| c.is_ascii_alphanumeric() || c == '-' || c == '_') {
        bail!("{name:?} in {text:?} is not a plain name");
    }
    // every address after it, each an IP the leaf's holder is dialled at
    let addrs = addrs
        .split(',')
        .map(|addr| {
            addr.trim()
                .parse::<IpAddr>()
                .map_err(|error| eyre!("{addr:?} in {text:?} is not an IP address: {error}"))
        })
        .collect::<color_eyre::Result<Vec<_>>>()?;
    Ok(Leaf {
        name: name.to_string(),
        addrs,
    })
}

/// Write one file, saying which when it cannot be written
///
/// # Arguments
///
/// * `path` - Where it goes
/// * `contents` - What it holds
///
/// # Errors
///
/// When the file cannot be written.
fn write(path: &Path, contents: &str) -> color_eyre::Result<()> {
    std::fs::write(path, contents).wrap_err_with(|| format!("writing {}", path.display()))
}

/// Mint the authority and every leaf into the directory
fn main() -> color_eyre::Result<()> {
    // parse what we were asked to mint, every leaf before anything is written
    let args = Args::parse();
    color_eyre::install()?;
    let leaves = args
        .leaves
        .iter()
        .map(|text| leaf_of(text))
        .collect::<color_eyre::Result<Vec<_>>>()?;
    std::fs::create_dir_all(&args.dir).wrap_err_with(|| format!("making {}", args.dir.display()))?;
    let ca_path = args.dir.join("ca.pem");
    if ca_path.exists() {
        bail!("{} holds an authority already; mint into an empty directory", args.dir.display());
    }
    // the authority every leaf chains to, as the tests mint it
    let ca_key = rcgen::KeyPair::generate()?;
    let mut ca_params = rcgen::CertificateParams::new(Vec::<String>::new())?;
    ca_params.is_ca = rcgen::IsCa::Ca(rcgen::BasicConstraints::Unconstrained);
    let ca = ca_params.self_signed(&ca_key)?;
    write(&ca_path, &ca.pem())?;
    // a leaf a name, naming each address its holder is dialled at, signed by the authority
    for leaf in &leaves {
        let key = rcgen::KeyPair::generate()?;
        let names: Vec<String> = leaf.addrs.iter().map(ToString::to_string).collect();
        let params = rcgen::CertificateParams::new(names)?;
        let cert = params.signed_by(&key, &ca, &ca_key)?;
        write(&args.dir.join(format!("{}.pem", leaf.name)), &cert.pem())?;
        write(&args.dir.join(format!("{}-key.pem", leaf.name)), &key.serialize_pem())?;
        println!("{}: {}", leaf.name, leaf.addrs.iter().map(ToString::to_string).collect::<Vec<_>>().join(", "));
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::leaf_of;

    /// A leaf is a plain name and one or more IP addresses
    #[test]
    fn a_leaf_is_a_name_and_its_addresses() {
        // one address, and several
        let one = leaf_of("titan=172.16.2.4").expect("a leaf");
        assert_eq!((one.name.as_str(), one.addrs.len()), ("titan", 1));
        let loops = leaf_of("loop=127.0.0.11,127.0.0.12,127.0.0.13").expect("a leaf");
        assert_eq!(loops.addrs.len(), 3);
        // refusals
        assert!(leaf_of("titan").is_err());
        assert!(leaf_of("=172.16.2.4").is_err());
        assert!(leaf_of("../x=172.16.2.4").is_err());
        assert!(leaf_of("titan=titan.lan").is_err());
    }
}
