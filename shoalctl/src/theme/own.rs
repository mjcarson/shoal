//! A user's own themes, each read from a file and read again when that changes
//!
//! A file under `themes/`, beside the config file, is the theme of its name. It names a built-in one to start from and the roles it changes:
//!
//! ```yaml
//! # ~/.config/shoal/themes/prod.yaml
//! extends: nord
//! roles:
//!   border: "#bf616a"
//!   header: yellow
//! ```
//!
//! **A mistake costs its own role alone.** That role has the colour of the theme extended, every other the file gives is taken, and each
//! mistake is kept to be shown, for as long as the file has it. A file there is no telling the theme extended of keeps what it gave last.
//!
//! The files are looked at every [`LOOK`], with nothing told of a change by the system, and read only where one is not as it was.

use kanal::AsyncSender;
use ratatui::style::Color;
use serde_yaml::{Mapping, Value};
use shoal::traits::QuerySupport;
use std::collections::BTreeMap;
use std::io::ErrorKind;
use std::os::unix::fs::MetadataExt;
use std::path::{Path, PathBuf};
use std::time::Duration;

use super::{Builtin, Depth, Role, Theme};
use crate::AppEvent;

/// How long the files are left between two looks at them, short enough that a save is drawn within a second
pub const LOOK: Duration = Duration::from_millis(500);

/// The directory the files are in, beside the config file
pub const DIRECTORY: &str = "themes";

/// A theme the UI can be asked for by its name
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub enum Choice {
    /// One that comes with the UI
    Builtin(Builtin),
    /// The user's own, by its file's name
    Own(String),
}

impl Default for Choice {
    /// The theme the UI starts with where nothing names one
    fn default() -> Self {
        Choice::Builtin(Builtin::default())
    }
}

impl From<Builtin> for Choice {
    /// Choose one that comes with the UI
    ///
    /// # Arguments
    ///
    /// * `theme` - The theme
    fn from(theme: Builtin) -> Self {
        Choice::Builtin(theme)
    }
}

impl Choice {
    /// The name a config or an argument calls it by
    #[must_use]
    pub fn name(&self) -> &str {
        match self {
            Choice::Builtin(theme) => theme.name(),
            Choice::Own(name) => name,
        }
    }
}

/// What tells a file from the same one written again, or from another put in its place
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct Stamp {
    /// The device and the file on it, which an editor that renames a new one into place changes
    file: (u64, u64),
    /// Its length
    size: u64,
    /// When what it holds was written last, in seconds and nanoseconds
    written: (i64, i64),
    /// When anything of it was changed last, which nothing can set back
    changed: (i64, i64),
}

impl Stamp {
    /// Stamp a file, if it is there to be read
    ///
    /// # Arguments
    ///
    /// * `path` - The file, or a link to it
    fn of(path: &Path) -> Option<Self> {
        let held = std::fs::metadata(path).ok().filter(std::fs::Metadata::is_file)?;
        Some(Stamp {
            file: (held.dev(), held.ino()),
            size: held.len(),
            written: (held.mtime(), held.mtime_nsec()),
            changed: (held.ctime(), held.ctime_nsec()),
        })
    }
}

/// A user's own theme, as its file has it
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Own {
    /// Its name, which is its file's
    name: String,
    /// The built-in theme it starts from, if that could be told
    extends: Option<Builtin>,
    /// Its colours, on a terminal that has every one, and none where there is nothing to draw it in
    theme: Option<Theme>,
    /// What is wrong with its file, each named
    mistakes: Vec<String>,
    /// The file as it was when it was read, and none once it is gone
    stamp: Option<Stamp>,
}

impl Own {
    /// Its name
    #[must_use]
    pub fn name(&self) -> &str {
        &self.name
    }

    /// What is wrong with its file, each mistake named
    #[must_use]
    pub fn mistakes(&self) -> &[String] {
        &self.mistakes
    }

    /// Whether its file is gone, and it is only drawn as it was last
    #[must_use]
    pub fn gone(&self) -> bool {
        self.stamp.is_none()
    }

    /// Whether there is anything to draw it in
    #[must_use]
    pub fn drawable(&self) -> bool {
        self.theme.is_some()
    }

    /// What it is, in a few words
    #[must_use]
    pub fn told(&self) -> String {
        let from = self.extends.map_or_else(|| "yours".to_owned(), |base| format!("yours, from {}", base.name()));
        match self.mistakes.len() {
            0 => from,
            1 => format!("{from}, with a mistake"),
            some => format!("{from}, with {some} mistakes"),
        }
    }

    /// Read a theme from what its file holds
    ///
    /// # Arguments
    ///
    /// * `name` - Its name
    /// * `text` - What the file holds
    fn parse(name: &str, text: &str) -> Self {
        let mut own = Own { name: name.to_owned(), extends: None, theme: None, mistakes: Vec::new(), stamp: None };
        let mut held = match serde_yaml::from_str::<Value>(text) {
            Ok(Value::Mapping(held)) => held,
            // an editor that empties a file before it writes it may be seen between the two
            Ok(Value::Null) => {
                own.mistakes.push("the file is empty".to_owned());
                return own;
            }
            Ok(_) => {
                own.mistakes.push("the file is no theme: it has `extends` and `roles`".to_owned());
                return own;
            }
            Err(error) => {
                own.mistakes.push(error.to_string());
                return own;
            }
        };
        // the theme it starts from, which is the default's where it names none
        match held.remove("extends") {
            None => own.extends = Some(Builtin::default()),
            Some(Value::String(base)) => match Builtin::named(&base) {
                Ok(base) => own.extends = Some(base),
                Err(why) => own.mistakes.push(format!("extends: {why}")),
            },
            Some(other) => own.mistakes.push(format!("extends: `{}` is no theme's name", written(&other))),
        }
        // the roles are read even with nothing to lay them over, so that every mistake is told at once
        let roles = match held.remove("roles") {
            None | Some(Value::Null) => Mapping::new(),
            Some(Value::Mapping(roles)) => roles,
            Some(_) => {
                own.mistakes.push("roles: it is a colour for each role, such as `border: yellow`".to_owned());
                Mapping::new()
            }
        };
        let mut theme = own.extends.map(Builtin::theme);
        for (role, colour) in &roles {
            match entry(role, colour) {
                Ok((role, colour)) => theme = theme.map(|theme| theme.with(role, colour)),
                Err(why) => own.mistakes.push(format!("roles: {why}")),
            }
        }
        // a key that is neither would be a role put a level too high, or one of them misspelt
        own.mistakes.extend(held.keys().map(|key| format!("`{}` is neither `extends` nor `roles`", written(key))));
        own.theme = theme;
        own
    }

    /// Read a theme from its file
    ///
    /// # Arguments
    ///
    /// * `name` - Its name
    /// * `path` - The file
    /// * `stamp` - The file as it was before this
    fn read(name: &str, path: &Path, stamp: Stamp) -> Self {
        let mut own = match std::fs::read_to_string(path) {
            // the name is the built-in's wherever it is used, so the file would never be drawn
            _ if Builtin::named(name).is_ok() => {
                let why = format!("`{name}` is the name of a theme that comes with shoalctl: give the file another");
                Own { name: name.to_owned(), extends: None, theme: None, mistakes: vec![why], stamp: None }
            }
            Ok(text) => Self::parse(name, &text),
            Err(error) => Own { name: name.to_owned(), extends: None, theme: None, mistakes: vec![error.to_string()], stamp: None },
        };
        own.stamp = Some(stamp);
        own
    }
}

/// A value of a file as it was written, near enough to be found there
///
/// # Arguments
///
/// * `value` - The value
fn written(value: &Value) -> String {
    match value {
        Value::String(text) => text.clone(),
        other => serde_yaml::to_string(other).unwrap_or_default().trim().to_owned(),
    }
}

/// Read the colour a file gives a role
///
/// # Arguments
///
/// * `role` - The role's name
/// * `colour` - The colour
///
/// # Errors
///
/// What is no role, or no colour, by its name.
fn entry(role: &Value, colour: &Value) -> Result<(Role, Color), String> {
    let name = written(role);
    let role = Role::named(&name).ok_or_else(|| format!("`{name}` is no role"))?;
    let given = match colour {
        // what follows a bare `#` is a comment, so the colour most often written is read as none
        Value::Null => return Err(format!("{name}: it has no colour: one that begins with `#` is written in quotes")),
        given => written(given),
    };
    let wanted = "write a name such as `yellow`, \"#rrggbb\", or an index up to 255";
    let colour = given.parse::<Color>().map_err(|_| format!("{name}: `{given}` is not a colour: {wanted}"))?;
    Ok((role, colour))
}

/// The user's own themes, as their files were when they were last read
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Themes {
    /// The directory they are in, if there is one to look in
    dir: Option<PathBuf>,
    /// The themes, by name
    all: Vec<Own>,
    /// Each file that was there, as it was before it was read
    stamps: BTreeMap<PathBuf, Stamp>,
}

/// The files of a directory that are themes, each as it is now
///
/// # Arguments
///
/// * `dir` - The directory, which need not be there
fn look(dir: &Path) -> BTreeMap<PathBuf, Stamp> {
    let entries = match std::fs::read_dir(dir) {
        Ok(entries) => entries,
        Err(error) => {
            // most have none
            if error.kind() != ErrorKind::NotFound {
                tracing::debug!(%error, dir = %dir.display(), "the themes could not be listed");
            }
            return BTreeMap::new();
        }
    };
    let paths = entries.filter_map(|entry| Some(entry.ok()?.path()));
    // what an editor keeps beside a file begins with a dot or ends in something else
    let named = paths.filter(|path| {
        let hidden = path.file_name().and_then(|name| name.to_str()).is_none_or(|name| name.starts_with('.'));
        !hidden && path.extension().is_some_and(|kind| kind == "yaml" || kind == "yml")
    });
    named.filter_map(|path| Some((path.clone(), Stamp::of(&path)?))).collect()
}

impl Themes {
    /// Read every theme of a directory
    ///
    /// # Arguments
    ///
    /// * `dir` - The directory, which need not be there
    #[must_use]
    pub fn read(dir: &Path) -> Self {
        // each is stamped before it is read, so what is written meanwhile is seen at the next look
        let stamps = look(dir);
        let mut all: Vec<Own> = Vec::new();
        for (path, stamp) in &stamps {
            let Some(name) = path.file_stem().and_then(|name| name.to_str()) else { continue };
            // the two endings are one name, and the first of them is read
            match all.iter_mut().find(|own| own.name == name) {
                Some(own) => own.mistakes.push(format!("{name}.yml is not read, since there is a {name}.yaml")),
                None => all.push(Own::read(name, path, *stamp)),
            }
        }
        all.sort_by(|one, other| one.name.cmp(&other.name));
        Themes { dir: Some(dir.to_owned()), all, stamps }
    }

    /// Every one, by name
    #[must_use]
    pub fn all(&self) -> &[Own] {
        &self.all
    }

    /// Whether there is a directory to look in
    #[must_use]
    pub fn looked_for(&self) -> bool {
        self.dir.is_some()
    }

    /// The user's own theme that is chosen, if one is and it was ever there
    ///
    /// # Arguments
    ///
    /// * `choice` - What is chosen
    #[must_use]
    pub fn own(&self, choice: &Choice) -> Option<&Own> {
        match choice {
            Choice::Builtin(_) => None,
            Choice::Own(name) => self.all.iter().find(|own| own.name == *name),
        }
    }

    /// Find a theme by its name, one that comes with the UI or a user's own
    ///
    /// One whose file has mistakes is found all the same.
    ///
    /// # Arguments
    ///
    /// * `name` - The name
    ///
    /// # Errors
    ///
    /// The names there are, where this is none of them.
    pub fn named(&self, name: &str) -> Result<Choice, String> {
        let why = match Builtin::named(name) {
            Ok(theme) => return Ok(theme.into()),
            Err(why) => why,
        };
        if self.all.iter().any(|own| own.name == name) {
            return Ok(Choice::Own(name.to_owned()));
        }
        // one that could never be drawn by its name is not offered
        let own: Vec<&str> = self.all.iter().map(Own::name).filter(|name| Builtin::named(name).is_err()).collect();
        Err(match (own.is_empty(), &self.dir) {
            (false, _) => format!("{why}, and of your own {}", own.join(", ")),
            (true, Some(dir)) => format!("{why}, and none of your own in {}", dir.display()),
            (true, None) => why,
        })
    }

    /// The colours of a theme, on a terminal that has every one, which are the default's where its file never gave any
    ///
    /// # Arguments
    ///
    /// * `choice` - The theme
    #[must_use]
    pub fn theme(&self, choice: &Choice) -> Theme {
        match choice {
            Choice::Builtin(theme) => theme.theme(),
            Choice::Own(_) => self.own(choice).and_then(|own| own.theme.clone()).unwrap_or_default(),
        }
    }

    /// The colours of a theme as they are drawn
    ///
    /// # Arguments
    ///
    /// * `choice` - The theme
    /// * `accent` - The user's own for what marks a session that can write, if their settings name one
    /// * `depth` - How many colours the terminal has
    #[must_use]
    pub fn worn(&self, choice: &Choice, accent: Option<Color>, depth: Depth) -> Theme {
        self.theme(choice).worn(accent, depth)
    }

    /// Take up the themes as they were read again, returning whether the one that is kept is not as it was
    ///
    /// A file there is nothing to draw of now, such as one half written, keeps the colours it gave last, and so does the kept theme once
    /// its file is gone.
    ///
    /// # Arguments
    ///
    /// * `read` - What was read
    /// * `kept` - The theme that is kept
    pub fn succeed(&mut self, read: Themes, kept: &Choice) -> bool {
        let before = std::mem::replace(self, read);
        for own in self.all.iter_mut().filter(|own| own.theme.is_none()) {
            own.theme = before.all.iter().find(|was| was.name == own.name).and_then(|was| was.theme.clone());
        }
        // what is drawn stays as it is, and is said to have no file
        if self.own(kept).is_none() && let Some(was) = before.own(kept) {
            self.all.push(Own { mistakes: vec!["its file is gone, and it is drawn as it was last".to_owned()], stamp: None, ..was.clone() });
            self.all.sort_by(|one, other| one.name.cmp(&other.name));
        }
        before.own(kept) != self.own(kept)
    }
}

/// Look at the files of some themes until the UI is gone, and post them each time one is not as it was
///
/// # Arguments
///
/// * `themes` - The themes as they were read last
/// * `app_tx` - Where the events of the UI are sent
pub async fn watch<S: QuerySupport>(themes: Themes, app_tx: AsyncSender<AppEvent<S>>) {
    let Themes { dir: Some(dir), mut stamps, .. } = themes else { return };
    while !app_tx.is_disconnected() && !app_tx.is_closed() {
        tokio::time::sleep(LOOK).await;
        // the disk is waited for on a thread that may
        let (at, seen) = (dir.clone(), stamps.clone());
        let looked = tokio::task::spawn_blocking(move || (look(&at) != seen).then(|| Themes::read(&at))).await;
        // a look that was lost is made again
        let Ok(Some(read)) = looked else { continue };
        stamps.clone_from(&read.stamps);
        // with the UI gone there is nobody to tell
        if app_tx.send(AppEvent::Themes { read: Ok(read) }).await.is_err() {
            return;
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The theme a file's text gives, which must be one
    ///
    /// # Arguments
    ///
    /// * `text` - What the file holds
    fn parsed(text: &str) -> (Theme, Vec<String>) {
        let own = Own::parse("mine", text);
        (own.theme.expect("there is a theme to draw"), own.mistakes)
    }

    /// A file that changes one role has every other as the theme it extends does, whichever of either
    #[test]
    fn one_role_is_changed_and_no_other() {
        for base in Builtin::ALL {
            for changed in Role::ALL {
                let (theme, mistakes) = parsed(&format!("extends: {}\nroles:\n  {}: \"#010203\"\n", base.name(), changed.name()));
                assert!(mistakes.is_empty(), "{mistakes:?}");
                assert_eq!(theme, base.theme().with(changed, Color::Rgb(1, 2, 3)), "{} of {}", changed.name(), base.name());
            }
        }
    }

    /// A colour is a name, a hex or an index, and a file that names no theme extends the default
    #[test]
    fn a_colour_is_written_in_three_ways() {
        let (theme, mistakes) = parsed("roles: {error: light red, border: '#0a0B0c', header: 208}");
        assert!(mistakes.is_empty(), "{mistakes:?}");
        let wanted = Theme::default().with(Role::Error, Color::LightRed).with(Role::Border, Color::Rgb(10, 11, 12));
        assert_eq!(theme, wanted.with(Role::Header, Color::Indexed(208)));
        // one that changes nothing is the theme it extends
        assert_eq!(parsed("extends: nord\nroles:\n"), (Builtin::Nord.theme(), Vec::new()));
    }

    /// Each mistake is named and costs its own role alone, the rest of the file being taken
    #[test]
    fn a_mistake_is_named_and_costs_its_role_alone() {
        let text = "extends: nord\nrole: 1\nroles:\n  eror: red\n  border: gren\n  muted: #112233\n  text: 256\n  header: yellow\n";
        let (theme, mistakes) = parsed(text);
        assert_eq!(theme, Builtin::Nord.theme().with(Role::Header, Color::Yellow));
        assert_eq!(mistakes.len(), 5, "{mistakes:?}");
        let wanted = ["`eror` is no role", "border: `gren` is not a colour", "muted: it has no colour", "text: `256` is not", "`role` is neither"];
        for (mistake, wanted) in mistakes.iter().zip(wanted) {
            assert!(mistake.contains(wanted), "{mistake}");
        }
        assert!(mistakes[2].contains("in quotes"), "{}", mistakes[2]);
    }

    /// With no telling what it extends there is nothing to draw, and every mistake is named all the same
    #[test]
    fn a_file_with_no_base_gives_no_theme() {
        let own = Own::parse("mine", "extends: norde\nroles: {eror: red}");
        assert!(!own.drawable() && own.mistakes.len() == 2, "{own:?}");
        assert!(own.mistakes[0].contains("norde") && own.mistakes[0].contains("gruvbox-light"), "{own:?}");
        for text in ["", "- 1", "roles: {error: red", "roles: {error: red, error: blue}", "extends: [nord]"] {
            let own = Own::parse("mine", text);
            assert!(!own.drawable() && own.mistakes.len() == 1, "{text}: {own:?}");
        }
        // roles that are none are a mistake of their own, over a theme that is known
        assert_eq!(parsed("roles: 3").1.len(), 1);
    }

    /// The files of a directory are its themes, by name, but for what is hidden, is no theme, or has the name of one that is built in
    #[test]
    fn the_files_of_a_directory_are_its_themes() {
        let home = tempfile::tempdir().expect("a directory");
        let dir = home.path().join(DIRECTORY);
        // with no directory there are none, and there may be one later
        let none = Themes::read(&dir);
        assert!(none.all().is_empty() && none.looked_for());
        assert!(none.named("prod").expect_err("there is none").contains("none of your own"));
        std::fs::create_dir(&dir).expect("the directory");
        for name in ["prod.yaml", "prod.yml", "lab.yml", "nord.yaml", ".lab.yaml", "lab.yaml~", "notes.txt"] {
            std::fs::write(dir.join(name), "extends: dracula").expect("a file");
        }
        let themes = Themes::read(&dir);
        assert_eq!(themes.all().iter().map(Own::name).collect::<Vec<_>>(), ["lab", "nord", "prod"]);
        assert!(themes.all()[0].mistakes().is_empty());
        assert!(!themes.all()[1].drawable() && themes.all()[1].mistakes()[0].contains("comes with shoalctl"));
        assert!(themes.all()[2].drawable() && themes.all()[2].mistakes()[0].contains("prod.yml is not read"));
        // a built-in keeps its name
        assert_eq!(themes.named("nord"), Ok(Builtin::Nord.into()));
        assert_eq!(themes.named("prod"), Ok(Choice::Own("prod".to_owned())));
        let refused = themes.named("prd").expect_err("there is none");
        assert!(refused.contains("one-dark") && refused.ends_with("of your own lab, prod"), "{refused}");
    }

    /// A file that is written again, or that another is renamed over, is not as it was, whatever its time and its length say
    #[test]
    fn a_file_put_in_its_place_is_seen() {
        let home = tempfile::tempdir().expect("a directory");
        let (path, other) = (home.path().join("prod.yaml"), home.path().join("prod.new"));
        std::fs::write(&path, "roles: {error: 1}").expect("a file");
        let time = std::fs::metadata(&path).and_then(|held| held.modified()).expect("its time");
        let before = look(home.path());
        assert_eq!(look(home.path()), before);
        // as long, and as old
        std::fs::write(&other, "roles: {error: 2}").expect("a file");
        std::fs::File::options().write(true).open(&other).and_then(|file| file.set_modified(time)).expect("its time set");
        std::fs::rename(&other, &path).expect("a rename");
        let renamed = look(home.path());
        assert_ne!(renamed, before);
        // and gone
        std::fs::remove_file(&path).expect("a remove");
        assert!(look(home.path()).is_empty());
    }

    /// A file that has nothing to draw keeps what it gave last, and so does one that is gone while its theme is kept
    #[test]
    fn what_was_drawn_last_is_kept() {
        let home = tempfile::tempdir().expect("a directory");
        let (path, kept) = (home.path().join("prod.yaml"), Choice::Own("prod".to_owned()));
        std::fs::write(&path, "extends: nord\nroles: {error: 208}").expect("a file");
        let mut themes = Themes::read(home.path());
        let drawn = themes.theme(&kept);
        assert_eq!(drawn, Builtin::Nord.theme().with(Role::Error, Color::Indexed(208)));
        // the same read again is no change
        assert!(!themes.succeed(Themes::read(home.path()), &kept));
        for text in ["", "extends: norde"] {
            std::fs::write(&path, text).expect("a file");
            assert!(themes.succeed(Themes::read(home.path()), &kept));
            assert_eq!((themes.theme(&kept), themes.own(&kept).expect("it is there").mistakes().len()), (drawn.clone(), 1), "{text}");
        }
        std::fs::remove_file(&path).expect("a remove");
        for changed in [true, false] {
            // it is said once, and stays for as long as it is kept
            assert_eq!(themes.succeed(Themes::read(home.path()), &kept), changed);
            assert_eq!(themes.theme(&kept), drawn);
            assert!(themes.own(&kept).expect("it is kept").mistakes()[0].contains("gone"));
        }
        // back, it is as its file has it
        std::fs::write(&path, "extends: dracula").expect("a file");
        assert!(themes.succeed(Themes::read(home.path()), &kept));
        assert_eq!(themes.theme(&kept), Builtin::Dracula.theme());
        // one that nothing keeps goes with its file
        std::fs::remove_file(&path).expect("a remove");
        assert!(!themes.succeed(Themes::read(home.path()), &Builtin::Nord.into()));
        assert!(themes.all().is_empty());
    }
}
