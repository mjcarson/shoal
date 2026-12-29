//! What a deployment minted and has to remember between runs
//!
//! Kept on the operator's machine under `~/.shoal/clusters/<name>/`, or under
//! `$SHOAL_DEPLOY_HOME/<name>/`: the cluster's certificate authority and its key, the admin
//! password, and a record of every node that was deployed with the identity its claim printed.
//! The directory is `0700` and every secret in it `0600`. Losing it loses the authority, and so
//! the ability to issue a leaf to a node added later; it does not lose the cluster.

use color_eyre::eyre::{eyre, WrapErr};
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;
use std::io::Write;
use std::os::unix::fs::{OpenOptionsExt, PermissionsExt};
use std::path::{Path, PathBuf};
use uuid::Uuid;

/// The environment variable that overrides where every cluster's state lives
pub const HOME_ENV: &str = "SHOAL_DEPLOY_HOME";

/// The environment variable naming which of the inventory's users a command connects as, the
/// admin if it is unset ([F77](../../../docs/src/features/authorization.md))
pub const USER_ENV: &str = "SHOAL_DEPLOY_USER";

/// The environment variable that overrides the admin password
pub const PASSWORD_ENV: &str = "SHOAL_ADMIN_PASSWORD";

/// One node the deployment placed, as its claim reported it
#[derive(Serialize, Deserialize, Debug, Clone, PartialEq, Eq)]
pub struct NodeRecord {
    /// The node id its directory was claimed with
    pub node: String,
    /// The address it was deployed to advertise
    pub address: String,
    /// What ssh reaches it through
    pub target: String,
}

/// The schema a cluster was deployed from, so the tools can find its programs without the project
///
/// Written when the node program was built from a project ([F63](../../../docs/src/features/shoaladm.md)):
/// `shoalctl -i <inventory>` run anywhere looks for `<package>-<db>-ctl` under the installed
/// programs by these two names.
#[derive(Serialize, Deserialize, Debug, Clone, PartialEq, Eq)]
pub struct SchemaRecord {
    /// The package the schema is in
    pub package: String,
    /// The `#[shoal::db]` struct
    pub db: String,
}

/// Everything a deployment remembers about its cluster
#[derive(Serialize, Deserialize, Debug, Clone, PartialEq, Eq, Default)]
pub struct ClusterRecord {
    /// The cluster id the bootstrapping node minted
    pub cluster: Option<String>,
    /// Every node deployed, by name
    pub nodes: BTreeMap<String, NodeRecord>,
    /// The operation `Initialize` was sent as, once it was decided
    ///
    /// Written before the request goes out, so a run that dies after sending it resends the
    /// same operation and is answered `Repeated` rather than refused as a second placement.
    pub initialize_op: Option<Uuid>,
    /// Whether `Initialize` was answered
    #[serde(default)]
    pub initialized: bool,
    /// The schema the node program was built from, when it was built from a project
    ///
    /// Absent in a record written before F63, and for a cluster deployed from a built `server`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub schema: Option<SchemaRecord>,
    /// The file name the node program has on every host, decided at bootstrap and kept
    ///
    /// A unit names the program by this, so it never changes for a deployed cluster whatever
    /// the inventory later says about where the program comes from. Absent in a record written
    /// before F63, and learned from a host's unit then.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub program: Option<String>,
    /// Whether the cluster was bootstrapped with plaintext peer lanes, which it keeps for its life
    /// ([F103](../../../docs/src/features/plaintext-peer-lanes.md))
    ///
    /// Absent in a record written before F103, whose every cluster ran mutual TLS.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub plaintext_lanes: bool,
    /// The wire version through which the inventory's grants of what a bootstrap held out (`scan`, `critical`,
    /// `standard`) were
    /// last made: 0 from a bootstrap's `Initialize` until its grants are made, then the wire they were made at, which
    /// the next activation grants on from ([Resolved #530](../../../docs/src/appendix/resolved/seeded-grants-on-crossing.md))
    ///
    /// Absent in a record written before item 530, whose next activation grants on from the wire it found active.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub seeded_through: Option<u8>,
}

impl ClusterRecord {
    /// Refuse an inventory whose peer lanes are not the kind the cluster was bootstrapped with
    ///
    /// A TLS node and a plaintext one never form a lane: each reads the other's first bytes as a
    /// frame it cannot parse. So no rolling change between the two exists, and every command that
    /// renders a deployed node's file, replaces its program or adds a node asks this first
    /// ([F103](../../../docs/src/features/plaintext-peer-lanes.md)).
    ///
    /// # Arguments
    ///
    /// * `inventory` - The inventory the command was given
    ///
    /// # Errors
    ///
    /// When the cluster is deployed and the inventory names the other kind of lane.
    pub fn judge_lanes(&self, inventory: &super::inventory::Inventory) -> color_eyre::Result<()> {
        // a cluster not yet deployed takes whatever its bootstrap is given
        if !self.initialized && self.nodes.is_empty() {
            return Ok(());
        }
        // the kind it was bootstrapped with, and the kind the inventory names
        let kind = |plaintext: bool| if plaintext { "plaintext" } else { "mutual TLS" };
        if self.plaintext_lanes != inventory.plaintext_lanes {
            return Err(eyre!(
                "{} was bootstrapped with {} peer lanes and the inventory names {}: a node of one \
                 never forms a lane with a node of the other, so the lanes change only with a new \
                 cluster (`destroy`, then `bootstrap`)",
                inventory.name,
                kind(self.plaintext_lanes),
                kind(inventory.plaintext_lanes)
            ));
        }
        Ok(())
    }
}

/// A cluster's local state directory
#[derive(Debug, Clone)]
pub struct State {
    /// The directory
    dir: PathBuf,
}

impl State {
    /// Where a cluster's state lives
    ///
    /// # Arguments
    ///
    /// * `name` - The cluster's name
    ///
    /// # Errors
    ///
    /// When neither the override nor `HOME` is set.
    pub fn locate(name: &str) -> color_eyre::Result<Self> {
        // the override wins, otherwise the operator's home
        let root = match std::env::var_os(HOME_ENV) {
            Some(root) => PathBuf::from(root),
            None => match std::env::var_os("HOME") {
                Some(home) => PathBuf::from(home).join(".shoal").join("clusters"),
                None => return Err(eyre!("neither {HOME_ENV} nor HOME is set")),
            },
        };
        Ok(State {
            dir: root.join(name),
        })
    }

    /// The state directory
    #[must_use]
    pub fn dir(&self) -> &Path {
        &self.dir
    }

    /// Whether anything has been deployed from this state
    #[must_use]
    pub fn exists(&self) -> bool {
        self.dir.join("cluster.json").is_file()
    }

    /// Create the directory, private to the operator
    ///
    /// # Errors
    ///
    /// When the directory cannot be created or its permissions set.
    pub fn create(&self) -> color_eyre::Result<()> {
        // make the directory and everything above it
        std::fs::create_dir_all(&self.dir)
            .wrap_err_with(|| format!("failed to create {}", self.dir.display()))?;
        // and keep it to ourselves, since it holds a private key and a password
        std::fs::set_permissions(&self.dir, std::fs::Permissions::from_mode(0o700))?;
        Ok(())
    }

    /// Read the cluster record, or an empty one if nothing was deployed
    ///
    /// # Errors
    ///
    /// When the record exists and cannot be read.
    pub fn record(&self) -> color_eyre::Result<ClusterRecord> {
        // no record is a cluster that has not been deployed yet
        let path = self.dir.join("cluster.json");
        if !path.is_file() {
            return Ok(ClusterRecord::default());
        }
        let raw = std::fs::read_to_string(&path)?;
        serde_json::from_str(&raw).wrap_err_with(|| format!("{} is not a cluster record", path.display()))
    }

    /// Write the cluster record whole
    ///
    /// # Arguments
    ///
    /// * `record` - The record
    ///
    /// # Errors
    ///
    /// When it cannot be written.
    pub fn save(&self, record: &ClusterRecord) -> color_eyre::Result<()> {
        // write beside it and rename, so a crash leaves the old record or the new one
        let raw = serde_json::to_string_pretty(record)?;
        write_private(&self.dir.join("cluster.json"), raw.as_bytes())
    }

    /// Read a secret, if it has been written
    ///
    /// # Arguments
    ///
    /// * `name` - The file under the state directory
    ///
    /// # Errors
    ///
    /// When it exists and cannot be read.
    pub fn read_secret(&self, name: &str) -> color_eyre::Result<Option<String>> {
        // a secret that is not there has not been minted yet
        let path = self.dir.join(name);
        if !path.is_file() {
            return Ok(None);
        }
        Ok(Some(std::fs::read_to_string(path)?))
    }

    /// Write a secret, readable only by the operator
    ///
    /// # Arguments
    ///
    /// * `name` - The file under the state directory
    /// * `contents` - What to write
    ///
    /// # Errors
    ///
    /// When it cannot be written.
    pub fn write_secret(&self, name: &str, contents: &str) -> color_eyre::Result<()> {
        write_private(&self.dir.join(name), contents.as_bytes())
    }

    /// The admin password: the override if set, else the one minted for this cluster
    ///
    /// Minted the first time it is asked for, from two random UUIDs, and kept.
    ///
    /// # Errors
    ///
    /// When the minted password cannot be read or written.
    pub fn password(&self) -> color_eyre::Result<String> {
        // an operator who names a password gets that one
        if let Ok(password) = std::env::var(PASSWORD_ENV) {
            if !password.is_empty() {
                return Ok(password);
            }
        }
        // otherwise the one this cluster already has
        if let Some(password) = self.read_secret("admin.password")? {
            return Ok(password.trim().to_string());
        }
        // or a new one, 244 random bits of it
        let password = format!("{}{}", Uuid::new_v4().simple(), Uuid::new_v4().simple());
        self.write_secret("admin.password", &password)?;
        Ok(password)
    }

    /// A user's password: the one minted for this cluster, or a new one the first time it is asked for
    ///
    /// Kept beside the admin's as `user-<name>.password`, readable by the operator alone
    /// ([F77](../../../docs/src/features/authorization.md)). The inventory holds every user's name
    /// to letters, digits, '-' and '_', so a name is never a path.
    ///
    /// # Arguments
    ///
    /// * `user` - The user, one of the inventory's `users`
    ///
    /// # Errors
    ///
    /// When the minted password cannot be read or written.
    pub fn user_password(&self, user: &str) -> color_eyre::Result<String> {
        let name = format!("user-{user}.password");
        // the one this cluster already has
        if let Some(password) = self.read_secret(&name)? {
            return Ok(password.trim().to_string());
        }
        // or a new one, as random as the admin's
        let password = format!("{}{}", Uuid::new_v4().simple(), Uuid::new_v4().simple());
        self.write_secret(&name, &password)?;
        Ok(password)
    }

    /// Delete the whole state directory
    ///
    /// # Errors
    ///
    /// When it exists and cannot be removed.
    pub fn delete(&self) -> color_eyre::Result<()> {
        // nothing to delete is not an error
        if self.dir.exists() {
            std::fs::remove_dir_all(&self.dir)
                .wrap_err_with(|| format!("failed to remove {}", self.dir.display()))?;
        }
        Ok(())
    }
}

/// Write a file readable only by its owner, atomically
///
/// # Arguments
///
/// * `path` - Where to write
/// * `contents` - What to write
fn write_private(path: &Path, contents: &[u8]) -> color_eyre::Result<()> {
    // write the whole file beside the target with owner-only permissions
    let partial = path.with_extension("partial");
    let mut file = std::fs::OpenOptions::new()
        .write(true)
        .create(true)
        .truncate(true)
        .mode(0o600)
        .open(&partial)
        .wrap_err_with(|| format!("failed to write {}", partial.display()))?;
    file.write_all(contents)?;
    file.sync_all()?;
    // then put it in place in one step
    std::fs::rename(&partial, path)
        .wrap_err_with(|| format!("failed to write {}", path.display()))?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The record round-trips, the password is minted once, and secrets are private
    #[test]
    fn state_is_private_and_minted_once() {
        // a state directory under this test's own temp dir
        let root = std::env::temp_dir().join(format!("shoaladm-state-{}", Uuid::new_v4()));
        let state = State {
            dir: root.join("lab"),
        };
        state.create().expect("a state dir");
        assert!(!state.exists());
        // the record round-trips
        let mut record = ClusterRecord::default();
        record.cluster = Some("c".into());
        record.nodes.insert(
            "a".into(),
            NodeRecord {
                node: "n".into(),
                address: "10.0.0.1".into(),
                target: "a".into(),
            },
        );
        state.save(&record).expect("a saved record");
        assert!(state.exists());
        assert_eq!(state.record().expect("a record"), record);
        // a record written before the schema was remembered reads back without one, and one
        // that remembers it reads it back
        let old = r#"{"cluster":"c","nodes":{},"initialize_op":null,"initialized":true}"#;
        let parsed: ClusterRecord = serde_json::from_str(old).expect("an old record");
        assert_eq!(parsed.schema, None);
        assert_eq!(parsed.program, None);
        record.program = Some("tmdb-dataset-Tmdb-node".into());
        record.schema = Some(SchemaRecord {
            package: "tmdb-dataset".into(),
            db: "Tmdb".into(),
        });
        state.save(&record).expect("a saved record");
        assert_eq!(state.record().expect("a record").schema, record.schema);
        // the password is minted once and kept, unless the override is set
        if std::env::var_os(PASSWORD_ENV).is_none() {
            let first = state.password().expect("a password");
            assert_eq!(first.len(), 64);
            assert_eq!(state.password().expect("the same password"), first);
        }
        // every file and the directory are the operator's alone
        let mode = |path: &Path| std::fs::metadata(path).unwrap().permissions().mode() & 0o777;
        assert_eq!(mode(state.dir()), 0o700);
        assert_eq!(mode(&state.dir().join("cluster.json")), 0o600);
        state.delete().expect("deleted");
        assert!(!state.dir().exists());
        std::fs::remove_dir_all(root).ok();
    }

    /// A deployed cluster keeps the kind of peer lanes it was bootstrapped with, and a record
    /// written before F103 is one of mutual TLS (F103)
    #[test]
    fn a_cluster_keeps_the_peer_lanes_it_was_bootstrapped_with() {
        // an inventory naming each kind of lane
        let server = std::env::current_exe().expect("the test binary");
        let inventory = |plaintext: bool| -> super::super::inventory::Inventory {
            serde_yaml::from_str(&format!(
                "server: {}\nname: lab\nplaintext_lanes: {plaintext}\nnodes:\n  - {{name: a, address: 10.0.0.1}}\n",
                server.display()
            ))
            .expect("an inventory")
        };
        // a cluster not yet deployed takes either
        let fresh = ClusterRecord::default();
        assert!(fresh.judge_lanes(&inventory(true)).is_ok());
        assert!(fresh.judge_lanes(&inventory(false)).is_ok());
        // a record written before F103 is a deployed cluster of mutual TLS, which refuses plaintext
        let old: ClusterRecord =
            serde_json::from_str(r#"{"cluster":"c","nodes":{},"initialize_op":null,"initialized":true}"#)
                .expect("an old record");
        assert!(!old.plaintext_lanes);
        assert!(old.judge_lanes(&inventory(false)).is_ok());
        let refused = old.judge_lanes(&inventory(true)).expect_err("a switch to plaintext");
        assert!(
            refused
                .to_string()
                .contains("bootstrapped with mutual TLS peer lanes and the inventory names plaintext"),
            "{refused}"
        );
        // one bootstrapped plaintext refuses TLS, and keeps its kind when it is written back
        let plaintext = ClusterRecord {
            initialized: true,
            plaintext_lanes: true,
            ..ClusterRecord::default()
        };
        assert!(plaintext.judge_lanes(&inventory(true)).is_ok());
        assert!(plaintext.judge_lanes(&inventory(false)).is_err());
        let written = serde_json::to_string(&plaintext).expect("written");
        assert_eq!(
            serde_json::from_str::<ClusterRecord>(&written).expect("read back"),
            plaintext
        );
    }
}
