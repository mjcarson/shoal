//! The terminal UI's own settings: the `shoalctl` section of the config file it shares with `shoaladm`
//!
//! ```yaml
//! default_inventory: /home/me/db/inventory.yml
//! shoalctl:
//!   keys: {preset: vim, bindings: {grid: {select_row: [x, V]}}}
//!   theme: nord
//!   log_level: info
//!   deadline: 30s
//!   inventories:
//!     prod: {read_only: true, level: quorum}
//!     lab: {keys: {preset: plain}, accent: yellow}
//! ```
//!
//! An entry of `inventories` is laid over the section for the cluster of that name, the `name` its
//! inventory gives it. Nothing here is needed: with no file, or no section, every setting is its
//! default. The whole section is checked when it is read, the entries of clusters that are not being
//! opened too, and a key or a value that means nothing is refused by name.
//!
//! A setting is added to [`Overrides`], where it is an `Option`, and to [`Settings`], where
//! [`SettingsFile::for_cluster`] resolves it.

use color_eyre::eyre::{WrapErr, eyre};
use ratatui::style::Color;
use serde::Deserialize;
use shoaladm::config::Config;
use std::collections::BTreeMap;
use std::path::Path;
use std::time::Duration;

use crate::clipboard::ClipboardLimit;
use crate::guard::Access;
use crate::keymap::{Keymap, KeysConfig};
use crate::history::HistoryCap;
use crate::log::LogLevel;
use crate::resume::SessionCap;
use crate::session::{Reads, read_copies, read_deadline, read_level, read_page};
use crate::theme::{Choice, DIRECTORY, Themes};

/// How many sessions are kept and for how long, each absent where it is not given
#[derive(Debug, Clone, Default, PartialEq, Eq, Deserialize)]
#[serde(deny_unknown_fields, default)]
struct SessionsConfig {
    /// The most sessions kept, none at all where this is 0
    keep: Option<usize>,
    /// How long one is kept after it changed last: `36h`, `30d`, or `default` for as long as there is room
    max_age: Option<String>,
}

/// Read how long a session is kept
///
/// # Arguments
///
/// * `text` - The time, such as `36h` or `30d`
///
/// # Errors
///
/// How one is written, where this is not.
fn read_age(text: &str) -> Result<Duration, String> {
    let hours = text.strip_suffix('h').map(|number| (number, 1)).or_else(|| text.strip_suffix('d').map(|number| (number, 24)));
    let read = hours.and_then(|(number, each)| number.parse::<u64>().ok()?.checked_mul(each * 3_600));
    // one of none would let go of every session as the next began
    let seconds = read.filter(|seconds| *seconds > 0);
    seconds.map(Duration::from_secs).ok_or_else(|| format!("`{text}` is no age: write one such as 36h or 30d"))
}

/// Whether each tab of queries has an emoji beside its name, which it does unless a config says otherwise
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct TabEmoji(pub bool);

impl Default for TabEmoji {
    /// Every tab of queries has one
    fn default() -> Self {
        TabEmoji(true)
    }
}

/// The settings that can be given for every cluster and for one, each absent where it is not given
#[derive(Debug, Clone, Default, PartialEq, Eq, Deserialize)]
#[serde(deny_unknown_fields, default)]
struct Overrides {
    /// The keys bound to each action
    keys: Option<KeysConfig>,
    /// Whether every write is refused
    read_only: Option<bool>,
    /// The theme the UI is drawn in
    theme: Option<String>,
    /// The colour a session that can write is marked in
    accent: Option<String>,
    /// How much is logged
    log_level: Option<LogLevel>,
    /// How many of the queries run are kept
    history: Option<HistoryCap>,
    /// How many sessions are kept, and for how long
    sessions: Option<SessionsConfig>,
    /// The longest sequence the terminal is sent to copy a selection, in bytes
    clipboard_limit: Option<ClipboardLimit>,
    /// The level reads are served at: `one`, `quorum`, or `default` for each table's own
    level: Option<String>,
    /// The most rows a scan's page has
    page: Option<u32>,
    /// The copies a scan reads first: `followers`, `leaders`, `any`, or `default`
    copies: Option<String>,
    /// How long a query may take, and each page of a scan: `500ms`, `5s`, `2m`, or `default` for the node's own
    deadline: Option<String>,
    /// The one member everything is sent to, by its id or its address, or `any`
    node: Option<String>,
    /// Whether each tab of queries has an emoji beside its name
    tab_emoji: Option<bool>,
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
    /// Whether every write is refused
    read_only: Option<bool>,
    /// The theme the UI is drawn in
    theme: Option<String>,
    /// The colour a session that can write is marked in
    accent: Option<String>,
    /// How much is logged
    log_level: Option<LogLevel>,
    /// How many of the queries run are kept
    history: Option<HistoryCap>,
    /// How many sessions are kept, and for how long
    sessions: Option<SessionsConfig>,
    /// The longest sequence the terminal is sent to copy a selection, in bytes
    clipboard_limit: Option<ClipboardLimit>,
    /// The level reads are served at: `one`, `quorum`, or `default` for each table's own
    level: Option<String>,
    /// The most rows a scan's page has
    page: Option<u32>,
    /// The copies a scan reads first: `followers`, `leaders`, `any`, or `default`
    copies: Option<String>,
    /// How long a query may take, and each page of a scan: `500ms`, `5s`, `2m`, or `default` for the node's own
    deadline: Option<String>,
    /// The one member everything is sent to, by its id or its address, or `any`
    node: Option<String>,
    /// Whether each tab of queries has an emoji beside its name
    tab_emoji: Option<bool>,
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
    /// Whether the session may write, and the colour it is marked in if so
    pub access: Access,
    /// The theme the UI is drawn in
    pub theme: Choice,
    /// How much is logged
    pub log_level: LogLevel,
    /// How many of the queries run are kept
    pub history: HistoryCap,
    /// How many sessions are kept, and for how long
    pub sessions: SessionCap,
    /// The longest sequence the terminal is sent to copy a selection
    pub clipboard_limit: ClipboardLimit,
    /// How the session's statements are read until a `SET` says otherwise
    pub reads: Reads,
    /// The one member the session begins pinned to, by its id or its address
    pub node: Option<String>,
    /// Whether each tab of queries has an emoji beside its name
    pub tab_emoji: TabEmoji,
    /// Whether an import skips the rows it cannot read, which only an argument says
    pub skip_bad_rows: bool,
}

/// The settings a config file gives, for every cluster and for each it names
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct SettingsFile {
    /// The settings of a cluster the file does not name
    base: Settings,
    /// The settings of each cluster it does, with the file's own already under them
    inventories: BTreeMap<String, Settings>,
    /// The user's own themes, in the directory beside the file
    themes: Themes,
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

    /// Read the settings of a config file, or the defaults if there is none, and the user's own themes beside it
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
        // the themes are there with no config too, since an argument may name one
        let themes = path.parent().map(|dir| Themes::read(&dir.join(DIRECTORY))).unwrap_or_default();
        if config.shoalctl.is_none() {
            return Ok(Self { themes, ..Self::default() });
        }
        // the section is read from the text, since an error then says which line it is on
        let raw = std::fs::read_to_string(path)
            .wrap_err_with(|| format!("failed to read {}", path.display()))?;
        let file: File = serde_yaml::from_str(&raw)
            .wrap_err_with(|| format!("{} has a setting shoalctl cannot take", path.display()))?;
        let section = file.shoalctl.unwrap_or_default();
        // the file's own settings, then each cluster's laid over them
        let own = Overrides {
            keys: section.keys,
            read_only: section.read_only,
            theme: section.theme,
            accent: section.accent,
            log_level: section.log_level,
            history: section.history,
            sessions: section.sessions,
            clipboard_limit: section.clipboard_limit,
            level: section.level,
            page: section.page,
            copies: section.copies,
            deadline: section.deadline,
            node: section.node,
            tab_emoji: section.tab_emoji,
        };
        // each layer goes by where it is written, for a refusal to name
        let place = format!("{}: shoalctl", path.display());
        let base = Settings::resolve(&[(&place, &own)], &themes).wrap_err_with(|| place.clone())?;
        let mut inventories = BTreeMap::new();
        for (name, overrides) in section.inventories.unwrap_or_default() {
            let entry = format!("{place}: inventories: {name}");
            let overrides = overrides.unwrap_or_default();
            let settings = Settings::resolve(&[(&place, &own), (&entry, &overrides)], &themes)
                .wrap_err_with(|| entry.clone())?;
            inventories.insert(name, settings);
        }
        Ok(Self { base, inventories, themes })
    }

    /// The user's own themes, as their files were when the settings were read
    #[must_use]
    pub fn themes(&self) -> &Themes {
        &self.themes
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

/// What the last layer to give a setting says it is, none where that is `default`
///
/// # Arguments
///
/// * `layers` - The layers and where each is written, each over the ones before it
/// * `name` - The setting
/// * `of` - What a layer gives it, if it does
/// * `read` - What reads that
///
/// # Errors
///
/// When any layer gives it a value it cannot have.
fn last<'a, T>(
    layers: &'a [(&str, &Overrides)],
    name: &str,
    of: impl Fn(&'a Overrides) -> Option<&'a str>,
    read: impl Fn(&str) -> Result<T, String>,
) -> color_eyre::Result<Option<T>> {
    let mut said = None;
    for value in layers.iter().filter_map(|(_, layer)| of(layer)) {
        // one that means nothing is refused even where a later layer decides
        said = match value.eq_ignore_ascii_case("default") {
            true => None,
            false => Some(read(value).map_err(|why| eyre!("{name}: {why}"))?),
        };
    }
    Ok(said)
}

impl Settings {
    /// These settings for a session `--read-only` was given to
    ///
    /// The flag only ever takes writing away: no argument lifts a config's `read_only`.
    #[must_use]
    pub fn read_only(mut self) -> Self {
        self.access = Access::ReadOnly {
            by: "`--read-only` was given".to_owned(),
        };
        self
    }

    /// These settings with the theme `--theme` named, over the config's, if it was given
    ///
    /// # Arguments
    ///
    /// * `theme` - The theme's name
    /// * `themes` - The user's own themes
    ///
    /// # Errors
    ///
    /// The names there are, where this is none of them.
    pub fn themed(mut self, theme: Option<&str>, themes: &Themes) -> Result<Self, String> {
        if let Some(name) = theme {
            self.theme = themes.named(name)?;
        }
        Ok(self)
    }

    /// These settings, an import skipping the rows it cannot read if `--skip-bad-rows` was given
    ///
    /// # Arguments
    ///
    /// * `skip` - Whether it was
    #[must_use]
    pub fn skip_bad_rows(mut self, skip: bool) -> Self {
        self.skip_bad_rows = skip;
        self
    }

    /// Resolve every setting from the layers that may give it
    ///
    /// # Arguments
    ///
    /// * `layers` - The layers and where each is written, each over the ones before it
    /// * `themes` - The user's own themes
    ///
    /// # Errors
    ///
    /// When a layer gives a setting a value it cannot have.
    fn resolve(layers: &[(&str, &Overrides)], themes: &Themes) -> color_eyre::Result<Self> {
        // the keys are laid action by action, rather than the last layer's taken whole
        let keys: Vec<&KeysConfig> = layers
            .iter()
            .filter_map(|(_, layer)| layer.keys.as_ref())
            .collect();
        // a colour that means nothing is refused even where it would not be drawn
        let mut accent = None;
        for (_, layer) in layers {
            if let Some(name) = &layer.accent {
                let colour = name.parse::<Color>().map_err(|_| eyre!("accent: `{name}` is not a colour"))?;
                accent = Some(colour);
            }
        }
        // and so is a theme there is none of
        let mut theme = Choice::default();
        for name in layers.iter().filter_map(|(_, layer)| layer.theme.as_ref()) {
            theme = themes.named(name).map_err(|why| eyre!("theme: {why}"))?;
        }
        // the last layer that says whether the session may write decides it, and is what a refusal names
        let decided = layers
            .iter()
            .rev()
            .find_map(|(place, layer)| Some((place, layer.read_only?)));
        let access = match decided {
            Some((place, true)) => Access::ReadOnly {
                by: format!("`read_only` is set in {place}"),
            },
            _ => Access::Writes { accent },
        };
        // the last layer that says how much is logged decides it
        let log_level = layers.iter().rev().find_map(|(_, layer)| layer.log_level);
        // and so does the last that says how many queries are kept
        let history = layers.iter().rev().find_map(|(_, layer)| layer.history);
        // the sessions' two are each the last layer's to give it
        let mut sessions = SessionCap::default();
        sessions.keep = layers.iter().rev().find_map(|(_, layer)| layer.sessions.as_ref()?.keep).unwrap_or(sessions.keep);
        sessions.max_age = last(layers, "sessions: max_age", |layer| layer.sessions.as_ref()?.max_age.as_deref(), read_age)?;
        // and the last that says how much a terminal is sent to copy
        let clipboard_limit = layers.iter().rev().find_map(|(_, layer)| layer.clipboard_limit);
        // how the session reads: each checked in every layer that gives it, the last deciding
        let reads = Reads {
            level: last(layers, "level", |layer| layer.level.as_deref(), read_level)?,
            page: layers.iter().filter_map(|(_, layer)| layer.page).try_fold(None, |_, rows| {
                read_page(&rows.to_string()).map(Some).map_err(|why| eyre!("page: {why}"))
            })?,
            copies: last(layers, "copies", |layer| layer.copies.as_deref(), read_copies)?,
            deadline: last(layers, "deadline", |layer| layer.deadline.as_deref(), read_deadline)?,
        };
        // whether a member is there to be pinned to is found once one is connected to
        let node = last(layers, "node", |layer| layer.node.as_deref(), |name| Ok(name.to_owned()))?;
        // the last layer that says whether tabs have an emoji decides it
        let tab_emoji = layers.iter().rev().find_map(|(_, layer)| layer.tab_emoji).map(TabEmoji).unwrap_or_default();
        Ok(Self {
            keymap: Keymap::layered(&keys)?,
            access,
            theme,
            log_level: log_level.unwrap_or_default(),
            history: history.unwrap_or_default(),
            sessions,
            clipboard_limit: clipboard_limit.unwrap_or_default(),
            reads,
            // any member is none in particular
            node: node.filter(|name| !name.eq_ignore_ascii_case("any")),
            tab_emoji,
            // no config says this, since a file's bad rows are for whoever imports it to judge
            skip_bad_rows: false,
        })
    }
}
