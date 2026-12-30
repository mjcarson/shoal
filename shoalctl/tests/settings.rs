//! Tests for the UI's settings: what the config file's `shoalctl` section gives every cluster and one of
//! them, and what of it is refused

use crossterm::event::{KeyCode, KeyEvent, KeyModifiers};
use ratatui::style::Color;
use shoalctl::clipboard::ClipboardLimit;
use shoalctl::guard::{Access, WriteKind};
use shoalctl::history::HistoryCap;
use shoalctl::resume::SessionCap;
use shoalctl::keymap::{Action, Context, Keymap, KeysConfig, Preset, Resolved};
use shoalctl::log::LogLevel;
use shoal::shared::protocol::read::ReadLevel;
use shoal::shared::scan_lanes::Prefer;
use shoalctl::session::Reads;
use shoalctl::settings::{Settings, SettingsFile, TabEmoji};
use shoalctl::theme::{Builtin, Choice};
use std::path::PathBuf;
use std::time::Duration;
use tempfile::TempDir;

/// Write a config file somewhere it can be thrown away
///
/// # Arguments
///
/// * `contents` - What the file holds
fn config(contents: &str) -> (TempDir, PathBuf) {
    let dir = tempfile::tempdir().expect("a temp dir");
    let path = dir.path().join("config.yaml");
    std::fs::write(&path, contents).expect("a config written");
    (dir, path)
}

/// Read a config file's settings, which are taken
///
/// # Arguments
///
/// * `contents` - What the file holds
fn read(contents: &str) -> SettingsFile {
    let (_dir, path) = config(contents);
    SettingsFile::read(&path).expect("the settings were refused")
}

/// What a character does over an answer's rows
///
/// # Arguments
///
/// * `settings` - The settings the UI is opened with
/// * `c` - The character pressed
fn grid(settings: &Settings, c: char) -> Resolved {
    let key = KeyEvent::new(KeyCode::Char(c), KeyModifiers::NONE);
    settings
        .keymap
        .resolve(&[Context::Grid], &mut Vec::new(), key)
}

/// With no file, or one that says nothing of the UI, every setting is its default, for any cluster
#[test]
fn no_config_file_is_todays_keymap() {
    let dir = tempfile::tempdir().expect("a temp dir");
    let missing = SettingsFile::read(&dir.path().join("config.yaml")).expect("no file was refused");
    let files = [
        missing,
        read("default_inventory: lab.yml\n"),
        read("# nothing yet\n"),
        read("shoalctl:\n"),
        read("shoalctl: {}\n"),
        read("shoalctl:\n  keys:\n  inventories:\n"),
        read("shoalctl:\n  inventories:\n    prod:\n"),
    ];
    for file in files {
        for cluster in [None, Some("prod")] {
            let settings = file.clone().for_cluster(cluster);
            assert_eq!(settings, Settings::default());
            assert_eq!(settings.keymap, Keymap::default());
        }
    }
}

/// A user's own theme beside the config is named as any other, for every cluster or one, whatever is wrong with it
#[test]
fn a_users_own_theme_is_named() {
    let (dir, path) = config("shoalctl:\n  theme: mine\n  inventories:\n    prod: {theme: red}\n");
    let refused = format!("{:#}", SettingsFile::read(&path).expect_err("there are none"));
    assert!(refused.contains("theme: `mine`") && refused.contains("none of your own in"), "{refused}");
    std::fs::create_dir(dir.path().join("themes")).expect("the themes' directory");
    std::fs::write(dir.path().join("themes/mine.yaml"), "extends: nord").expect("a theme");
    std::fs::write(dir.path().join("themes/red.yaml"), "roles: {bordr: red}").expect("a theme");
    let file = SettingsFile::read(&path).expect("the settings were refused");
    for (cluster, theme) in [(None, "mine"), (Some("lab"), "mine"), (Some("prod"), "red")] {
        assert_eq!(file.clone().for_cluster(cluster).theme, Choice::Own(theme.to_owned()), "{cluster:?}");
    }
    // they are there for an argument to name with no config at all
    std::fs::remove_file(&path).expect("a remove");
    assert_eq!(SettingsFile::read(&path).expect("no file was refused").themes().all().len(), 2);
}

/// A cluster's theme is over the file's, and one there is none of is refused by name with those there are, whichever would be drawn
#[test]
fn a_clusters_theme_is_over_the_files() {
    let file = read("shoalctl:\n  theme: nord\n  inventories:\n    prod: {theme: high-contrast}\n    lab: {read_only: true}\n");
    for (cluster, theme) in [(None, Builtin::Nord), (Some("lab"), Builtin::Nord), (Some("prod"), Builtin::HighContrast)] {
        assert_eq!(file.clone().for_cluster(cluster).theme, theme.into(), "{cluster:?}");
    }
    for wrong in ["shoalctl:\n  theme: solarised\n", "shoalctl:\n  theme: solarised\n  inventories:\n    prod: {theme: nord}\n"] {
        let (_dir, path) = config(wrong);
        let refused = format!("{:#}", SettingsFile::read(&path).expect_err("it is no theme"));
        assert!(refused.contains("theme: `solarised`") && refused.contains("gruvbox-light"), "{refused}");
    }
}

/// A cluster's entry is laid over the file's own settings, and changes no other cluster's
#[test]
fn an_inventorys_setting_overrides_the_files_for_it_alone() {
    let file = read(
        "default_inventory: lab.yml\n\
         shoalctl:\n\
         \x20 keys:\n\
         \x20   bindings:\n\
         \x20     grid: {select_row: [V], select_all: [A]}\n\
         \x20 inventories:\n\
         \x20   prod:\n\
         \x20     keys:\n\
         \x20       preset: plain\n\
         \x20       bindings:\n\
         \x20         grid: {select_row: [Z]}\n",
    );
    // the cluster has its own key for the row, its own preset, and the file's key for the rest
    let prod = file.clone().for_cluster(Some("prod"));
    assert_eq!(grid(&prod, 'Z'), Resolved::Action(Action::SelectRow));
    assert_eq!(grid(&prod, 'V'), Resolved::Unbound);
    assert_eq!(grid(&prod, 'j'), Resolved::Unbound);
    assert_eq!(grid(&prod, 'A'), Resolved::Action(Action::SelectAll));
    // any other, and an address, have the file's
    for cluster in [None, Some("lab")] {
        let other = file.clone().for_cluster(cluster);
        assert_eq!(grid(&other, 'Z'), Resolved::Unbound);
        assert_eq!(grid(&other, 'V'), Resolved::Action(Action::SelectRow));
        assert_eq!(grid(&other, 'j'), Resolved::Action(Action::MoveDown));
        assert_eq!(grid(&other, 'A'), Resolved::Action(Action::SelectAll));
    }
    // and a preset alone is the whole of that preset
    let plain = read("shoalctl: {keys: {preset: plain}}\n").for_cluster(None);
    let preset = KeysConfig {
        preset: Some(Preset::Plain),
        ..KeysConfig::default()
    };
    assert_eq!(Ok(plain.keymap), Keymap::new(&preset));
}

/// A key or a value that means nothing is refused, naming it and the file, whichever cluster it is for
#[test]
fn an_unknown_key_or_bad_value_is_refused_by_name() {
    let mistakes = [
        ("{kyes: {}}", "kyes"),
        ("{keys: {presets: vim}}", "presets"),
        ("{keys: {preset: emacs}}", "emacs"),
        ("{keys: {bindings: {gird: {quit: [q]}}}}", "gird"),
        ("{keys: {bindings: {grid: {quti: [q]}}}}", "quti"),
        ("{keys: {bindings: {grid: {quit: [retrun]}}}}", "retrun"),
        ("{read_only: maybe}", "read_only"),
        ("{accent: mauvish}", "mauvish"),
        ("{log_level: loud}", "`loud` is not a level"),
        ("{history: some}", "history"),
        ("{history: -1}", "history"),
        ("{sessions: {keep: some}}", "keep"),
        ("{sessions: {kept: 5}}", "kept"),
        ("{sessions: {max_age: 30}}", "`30` is no age"),
        ("{sessions: {max_age: 0d}}", "`0d` is no age"),
        ("{sessions: {max_age: 99999999999999999999d}}", "is no age"),
        ("{clipboard_limit: lots}", "clipboard_limit"),
        // a colour is checked where it would not be drawn too
        ("{read_only: true, accent: mauvish}", "mauvish"),
        (
            "{keys: {bindings: {grid: {quit: [V], select_all: [V]}}}}",
            "'V' is bound to both",
        ),
    ];
    for (mistake, named) in mistakes {
        // in the file's own settings, and in those of a cluster nothing has opened
        for (contents, place) in [
            (format!("shoalctl: {mistake}\n"), "shoalctl"),
            (
                format!("shoalctl: {{inventories: {{prod: {mistake}}}}}\n"),
                "prod",
            ),
        ] {
            let (_dir, path) = config(&contents);
            let error = SettingsFile::read(&path).expect_err(&contents);
            let said = format!("{error:#}");
            assert!(said.contains(named), "{contents}{said}");
            assert!(said.contains(place), "{contents}{said}");
            assert!(said.contains(&path.display().to_string()), "{said}");
        }
    }
    // an inventory entry holds settings and no entries of its own
    let (_dir, path) = config("shoalctl: {inventories: {prod: {inventories: {}}}}\n");
    let error = SettingsFile::read(&path).expect_err("an entry within an entry");
    assert!(format!("{error:#}").contains("inventories"));
    // and a key that is neither tool's is shoaladm's to refuse, by name too
    let (_dir, path) = config("shoalclt: {}\n");
    let error = SettingsFile::read(&path).expect_err("a mistyped section");
    assert!(format!("{error:#}").contains("shoalclt"));
}

/// A cluster is read-only when its entry says so, or when the file does and its entry does not say
/// otherwise, and a refusal names the setting that decided it
#[test]
fn a_cluster_is_read_only_by_the_setting_named() {
    let (_dir, path) = config(
        "shoalctl:\n\
         \x20 accent: yellow\n\
         \x20 inventories:\n\
         \x20   prod: {read_only: true}\n\
         \x20   lab: {accent: '#ff8800'}\n",
    );
    let file = SettingsFile::read(&path).expect("the settings were refused");
    // the entry alone is read-only, and is what is named, with its file
    let prod = file.clone().for_cluster(Some("prod")).access;
    assert_eq!(prod.accent(), None);
    let said = prod.check(WriteKind::Insert).expect_err("an insert was taken").to_string();
    assert!(said.contains(&format!("`read_only` is set in {}: shoalctl: inventories: prod", path.display())), "{said}");
    // the others can write, each in its own accent or the file's
    assert_eq!(file.clone().for_cluster(Some("lab")).access.accent(), Some(Color::Rgb(255, 136, 0)));
    assert_eq!(file.clone().for_cluster(None).access.accent(), Some(Color::Yellow));
    // the file's own holds for a cluster whose entry does not say, and one that says may write
    let (_dir, path) = config(
        "shoalctl:\n\
         \x20 read_only: true\n\
         \x20 inventories:\n\
         \x20   prod: {accent: red}\n\
         \x20   lab: {read_only: false}\n",
    );
    let file = SettingsFile::read(&path).expect("the settings were refused");
    for cluster in [None, Some("prod"), Some("other")] {
        let access = file.clone().for_cluster(cluster).access;
        let by = format!("`read_only` is set in {}: shoalctl", path.display());
        assert_eq!(access, Access::ReadOnly { by });
    }
    let lab = file.for_cluster(Some("lab"));
    assert_eq!(lab.access, Access::Writes { accent: None });
    // which the flag takes away again, and is what is named then
    let said = lab.read_only().access.check(WriteKind::Upload).expect_err("an upload was taken");
    assert!(said.to_string().contains("--read-only"), "{said}");
}

/// The log is kept at the level a cluster's entry gives, or the file's, or the default where neither says
#[test]
fn a_cluster_is_logged_at_its_own_level() {
    let level = |name: &str| LogLevel::try_from(name.to_owned()).expect("a level was refused");
    let file = read("shoalctl: {log_level: warn, inventories: {prod: {log_level: debug}, lab: {}}}\n");
    assert_eq!(file.clone().for_cluster(Some("prod")).log_level, level("debug"));
    assert_eq!(file.clone().for_cluster(Some("lab")).log_level, level("warn"));
    assert_eq!(file.for_cluster(None).log_level, level("warn"));
    // which is what an operator needs to see why a connection ended, with none of the client's own steps
    assert_eq!(read("shoalctl: {}\n").for_cluster(None).log_level, level("info"));
}

/// As many of a cluster's queries are kept as its entry says, or the file, or 10,000 where neither does
#[test]
fn a_cluster_keeps_as_many_queries_as_it_says() {
    let file = read("shoalctl: {history: 50, inventories: {prod: {history: 0}, lab: {}}}\n");
    assert_eq!(file.clone().for_cluster(Some("prod")).history, HistoryCap(0));
    assert_eq!(file.clone().for_cluster(Some("lab")).history, HistoryCap(50));
    assert_eq!(file.for_cluster(None).history, HistoryCap(50));
    assert_eq!(read("shoalctl: {}\n").for_cluster(None).history, HistoryCap(10_000));
}

/// As many of a cluster's sessions are kept as its entry says, and for as long, each of the two the file's where it does not
#[test]
fn a_cluster_keeps_as_many_sessions_as_it_says() {
    let hours = |hours: u64| Some(Duration::from_secs(hours * 3_600));
    let file = read("shoalctl: {sessions: {keep: 20, max_age: 30d}, inventories: {prod: {sessions: {max_age: 36h}}, lab: {sessions: {keep: 0}}}}\n");
    assert_eq!(file.clone().for_cluster(Some("prod")).sessions, SessionCap { keep: 20, max_age: hours(36) });
    assert_eq!(file.clone().for_cluster(Some("lab")).sessions, SessionCap { keep: 0, max_age: hours(720) });
    assert_eq!(file.for_cluster(None).sessions, SessionCap { keep: 20, max_age: hours(720) });
    assert_eq!(read("shoalctl: {}\n").for_cluster(None).sessions, SessionCap { keep: 100, max_age: None });
}

/// Tabs have an emoji unless the file says not, and a cluster's own word is over the file's
#[test]
fn a_clusters_tabs_have_an_emoji_unless_it_says_not() {
    let file = read("shoalctl:\n  tab_emoji: false\n  inventories:\n    prod: {tab_emoji: true}\n    lab: {read_only: true}\n");
    for (cluster, emoji) in [(None, false), (Some("lab"), false), (Some("prod"), true)] {
        assert_eq!(file.clone().for_cluster(cluster).tab_emoji, TabEmoji(emoji), "{cluster:?}");
    }
    assert_eq!(read("shoalctl: {}\n").for_cluster(None).tab_emoji, TabEmoji(true));
}

/// A terminal is sent as much to copy as a cluster's entry says, or the file, or 100,000 bytes where neither does
#[test]
fn a_cluster_copies_as_much_as_it_says() {
    let file = read("shoalctl: {clipboard_limit: 5000, inventories: {prod: {clipboard_limit: 0}, lab: {}}}\n");
    assert_eq!(file.clone().for_cluster(Some("prod")).clipboard_limit, ClipboardLimit(0));
    assert_eq!(file.clone().for_cluster(Some("lab")).clipboard_limit, ClipboardLimit(5000));
    assert_eq!(file.for_cluster(None).clipboard_limit, ClipboardLimit(5000));
    assert_eq!(read("shoalctl: {}\n").for_cluster(None).clipboard_limit, ClipboardLimit(100_000));
}

/// A cluster's own level, page, copies, deadline and node are laid over the file's, one at a time, and `default` lifts one
#[test]
fn how_a_session_reads_is_given_a_cluster_at_a_time() {
    let file = read(
        "shoalctl:\n\
         \x20 level: quorum\n\
         \x20 page: 200\n\
         \x20 deadline: 5s\n\
         \x20 node: titan:12000\n\
         \x20 inventories:\n\
         \x20   prod: {level: default, copies: leaders, deadline: 500ms, node: any}\n",
    );
    let other = file.clone().for_cluster(Some("lab"));
    let own = Reads { level: Some(ReadLevel::Quorum), page: Some(200), copies: None, deadline: Some(Duration::from_secs(5)) };
    assert_eq!((other.reads, other.node.as_deref()), (own, Some("titan:12000")));
    let prod = file.for_cluster(Some("prod"));
    let laid =
        Reads { level: None, page: Some(200), copies: Some(Prefer::Leaders), deadline: Some(Duration::from_millis(500)) };
    assert_eq!((prod.reads, prod.node), (laid, None));
}

/// A value one of them cannot have is refused by its name, in the entry of a cluster not opened too
#[test]
fn a_wrong_way_to_read_is_refused_by_name() {
    for (setting, named) in [
        ("level: most", "level: `most`"),
        ("page: 0", "page: `0`"),
        ("page: 10001", "page: `10001`"),
        ("copies: some", "copies: `some`"),
        ("deadline: soon", "deadline: `soon`"),
        ("deadline: 5h", "deadline: `5h`"),
    ] {
        for contents in [format!("shoalctl: {{{setting}}}\n"), format!("shoalctl: {{inventories: {{prod: {{{setting}}}}}}}\n")] {
            let (_dir, path) = config(&contents);
            let refused = SettingsFile::read(&path).expect_err(setting);
            assert!(format!("{refused:#}").contains(named), "{refused:#}");
        }
    }
}
