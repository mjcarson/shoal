//! The terminal UI's own settings: the `shoalctl` section of the config file it shares with `shoaladm`
//!
//! ```yaml
//! default_inventory: /home/me/db/inventory.yml
//! shoalctl:
//!   keys: {preset: vim, bindings: {grid: {select_row: [x, V]}}}
//!   inventories:
//!     prod: {keys: {preset: plain}}
//! ```
//!
//! An entry of `inventories` is laid over the section for the cluster of that name, the `name` its
//! inventory gives it. Nothing here is needed: with no file, or no section, every setting is its
//! default. The whole section is checked when it is read, the entries of clusters that are not being
//! opened too, and a key or a value that means nothing is refused by name.
//!
//! A setting is added to [`Overrides`], where it is an `Option`, and to [`Settings`], where
//! [`SettingsFile::for_cluster`] resolves it.

use color_eyre::eyre::WrapErr;
use serde::Deserialize;
use shoaladm::config::Config;
use std::collections::BTreeMap;
use std::path::Path;

use crate::keymap::{Keymap, KeysConfig};

/// The settings that can be given for every cluster and for one, each absent where it is not given
#[derive(Debug, Clone, Default, PartialEq, Eq, Deserialize)]
#[serde(deny_unknown_fields, default)]
struct Overrides {
    /// The keys bound to each action
    keys: Option<KeysConfig>,
}

/// The `shoalctl` section of the config file
///
/// The settings of [`Overrides`] are written out again rather than flattened into it, since serde
/// cannot refuse an unknown key of a struct that flattens another.
#[derive(Debug, Clone, Default, PartialEq, Eq, Deserialize)]
#[serde(deny_unknown_fields, default)]
struct Section {
    /// The keys bound to each action
    keys: Option<KeysConfig>,
    /// What one cluster is given instead, by the cluster's name
    inventories: Option<BTreeMap<String, Option<Overrides>>>,
}

/// The config file, of which only the UI's section is read
///
/// The other keys are `shoaladm`'s, and [`Config`] refuses any that is unknown.
#[derive(Debug, Default, Deserialize)]
#[serde(default)]
struct File {
    /// The UI's section
    shoalctl: Option<Section>,
}

/// What the UI is opened with
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Settings {
    /// The keys bound to each action
    pub keymap: Keymap,
}

/// The settings a config file gives, for every cluster and for each it names
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct SettingsFile {
    /// The settings of a cluster the file does not name
    base: Settings,
    /// The settings of each cluster it does, with the file's own already under them
    inventories: BTreeMap<String, Settings>,
}

impl SettingsFile {
    /// Read the settings of the operator's config file, or the defaults if there is none
    ///
    /// # Errors
    ///
    /// When the file's location cannot be decided, or [`SettingsFile::read`] refuses it.
    pub fn load() -> color_eyre::Result<Self> {
        Self::read(&Config::path()?)
    }

    /// Read the settings of a config file, or the defaults if there is none
    ///
    /// # Arguments
    ///
    /// * `path` - The file
    ///
    /// # Errors
    ///
    /// When the file cannot be read, or holds a key or a value that means nothing, naming both it
    /// and the file.
    pub fn read(path: &Path) -> color_eyre::Result<Self> {
        // shoaladm's half first, which refuses a key that is neither's
        let config = Config::read(path)?;
        if config.shoalctl.is_none() {
            return Ok(Self::default());
        }
        // the section is read from the text, since an error then says which line it is on
        let raw = std::fs::read_to_string(path)
            .wrap_err_with(|| format!("failed to read {}", path.display()))?;
        let file: File = serde_yaml::from_str(&raw)
            .wrap_err_with(|| format!("{} has a setting shoalctl cannot take", path.display()))?;
        let section = file.shoalctl.unwrap_or_default();
        // the file's own settings, then each cluster's laid over them
        let own = Overrides { keys: section.keys };
        let base =
            Settings::resolve(&[&own]).wrap_err_with(|| format!("{}: shoalctl", path.display()))?;
        let mut inventories = BTreeMap::new();
        for (name, overrides) in section.inventories.unwrap_or_default() {
            let settings = Settings::resolve(&[&own, &overrides.unwrap_or_default()])
                .wrap_err_with(|| format!("{}: shoalctl: inventories: {name}", path.display()))?;
            inventories.insert(name, settings);
        }
        Ok(Self { base, inventories })
    }

    /// The settings to open a cluster with
    ///
    /// # Arguments
    ///
    /// * `name` - The cluster's name, if an inventory named one
    pub fn for_cluster(mut self, name: Option<&str>) -> Settings {
        name.and_then(|name| self.inventories.remove(name))
            .unwrap_or(self.base)
    }
}

impl Settings {
    /// Resolve every setting from the layers that may give it
    ///
    /// # Arguments
    ///
    /// * `layers` - The layers, each over the ones before it
    ///
    /// # Errors
    ///
    /// When a layer gives a setting a value it cannot have.
    fn resolve(layers: &[&Overrides]) -> color_eyre::Result<Self> {
        // the keys are laid action by action, rather than the last layer's taken whole
        let keys: Vec<&KeysConfig> = layers
            .iter()
            .filter_map(|layer| layer.keys.as_ref())
            .collect();
        Ok(Self {
            keymap: Keymap::layered(&keys)?,
        })
    }
}
