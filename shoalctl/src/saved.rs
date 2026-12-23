//! The queries saved under a name: the user's own, and those a project shares
//!
//! The user's own are kept for each inventory as its history is, in `queries/clusters/<name>.yml` or
//! `queries/addresses/<address>.yml` under the state directory. A project's are in [`PROJECT_FILE`] beside its inventory, for its
//! team to commit. Both are a map a person can write as well:
//!
//! ```yaml
//! # what to look at first when the cluster is slow
//! films with no title: SCAN Film WHERE title = '' LIMIT 100
//! ```
//!
//! **An edit changes the lines of its own entry and no other byte**, so comments and order are kept. A file laid out so that this
//! cannot be done is refused and left as it was, to be edited by hand. Each edit reads the file again under its lock, so what
//! another session or a `git pull` changed is never written over.
//!
//! Everything here waits for the disk, so the UI calls none of it from its event loop.

use serde_yaml::{Mapping, Value};
use std::fs::Permissions;
use std::io::Read as _;
use std::os::unix::fs::{MetadataExt, PermissionsExt};
use std::path::{Path, PathBuf};

use crate::files;
use crate::history::Place;

/// The file of a project's directory that its queries are in
pub const PROJECT_FILE: &str = "queries.yml";

/// The longest a name is, in bytes: a little under what yaml writes as a key on its entry's own line
const NAME_MAX: usize = 120;

/// Whose a saved query is
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Whose {
    /// The user's own, for one inventory
    Mine,
    /// The project's, for whoever works on it
    Project,
}

impl Whose {
    /// What a list calls it
    #[must_use]
    pub fn name(self) -> &'static str {
        match self {
            Whose::Mine => "mine",
            Whose::Project => "project",
        }
    }

    /// The other one
    #[must_use]
    pub fn other(self) -> Self {
        match self {
            Whose::Mine => Whose::Project,
            Whose::Project => Whose::Mine,
        }
    }

    /// Who may read and write its file, if it is made
    fn mode(self) -> u32 {
        match self {
            // a query may hold values nobody else should read
            Whose::Mine => 0o600,
            Whose::Project => 0o644,
        }
    }
}

/// A query saved under a name
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SavedQuery {
    /// Whose it is
    pub whose: Whose,
    /// Its name, which is one of its own among theirs
    pub name: String,
    /// The query
    pub query: String,
}

/// What was read of the saved queries
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Read {
    /// The queries, the user's own and then the project's, each in its file's order
    pub queries: Vec<SavedQuery>,
    /// Why a file could not be read, for each that could not
    pub problems: Vec<String>,
}

/// What came of saving a query
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Kept {
    /// It was saved, in this file
    Saved(PathBuf),
    /// Another query has the name, which is this one, and nothing was changed
    Taken(String),
}

/// The files saved queries are in, or why there is none of each
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Files {
    /// The user's own
    mine: Result<PathBuf, String>,
    /// The project's
    project: Result<PathBuf, String>,
}

impl Default for Files {
    /// No files, as for a program that reads nothing of the user's
    fn default() -> Self {
        let why = "this program keeps none".to_owned();
        Files { mine: Err(why.clone()), project: Err(why) }
    }
}

impl Files {
    /// Find an inventory's and a project's files, reading neither
    ///
    /// # Arguments
    ///
    /// * `place` - What the user's own are for
    /// * `project` - The project's directory, or why there is none
    #[must_use]
    pub fn open(place: Place<'_>, project: Result<PathBuf, String>) -> Self {
        let project = project.and_then(|dir| project_file(&dir));
        match shoaladm::config::state_dir() {
            Ok(state) => Files { mine: Ok(mine(&state, place)), project },
            Err(error) => Files { mine: Err(error.to_string()), project },
        }
    }

    /// Find an inventory's file in a state directory and a project's in its own
    ///
    /// # Arguments
    ///
    /// * `state` - The state directory
    /// * `place` - What the user's own are for
    /// * `project` - The project's directory
    #[must_use]
    pub fn open_in(state: &Path, place: Place<'_>, project: &Path) -> Self {
        Files { mine: Ok(mine(state, place)), project: project_file(project) }
    }

    /// Where one's queries are kept
    ///
    /// # Arguments
    ///
    /// * `whose` - Whose
    ///
    /// # Errors
    ///
    /// When they are kept nowhere, saying why.
    pub fn place(&self, whose: Whose) -> Result<&Path, &str> {
        let place = match whose {
            Whose::Mine => &self.mine,
            Whose::Project => &self.project,
        };
        place.as_deref().map_err(String::as_str)
    }

    /// Read every saved query, and why any file could not be read
    #[must_use]
    pub fn read(&self) -> Read {
        let mut read = Read::default();
        for whose in [Whose::Mine, Whose::Project] {
            let path = match self.place(whose) {
                Ok(path) => path,
                // working outside a project is no fault, and having nowhere for one's own is
                Err(_) if whose == Whose::Project => continue,
                Err(why) => {
                    read.problems.push(why.to_owned());
                    continue;
                }
            };
            let entries = match std::fs::read_to_string(path) {
                Ok(text) => entries(&text),
                // nothing was saved yet
                Err(error) if error.kind() == std::io::ErrorKind::NotFound => continue,
                Err(error) => Err(error.to_string()),
            };
            match entries {
                Ok(entries) => {
                    read.queries.extend(entries.into_iter().map(|(name, query)| SavedQuery { whose, name, query }));
                }
                Err(why) => read.problems.push(format!("{}: {why}", path.display())),
            }
        }
        read
    }

    /// Save a query, in the place of one of its name only if that is the one it is meant to replace
    ///
    /// # Arguments
    ///
    /// * `saved` - The query
    /// * `over` - The query that has its name, as the user was shown it, if they were
    ///
    /// # Errors
    ///
    /// When its name is longer than a line of its file may name, there is nowhere to save it, its file cannot be read or
    /// written, or it is to be edited by hand.
    pub fn save(&self, saved: &SavedQuery, over: Option<&str>) -> Result<Kept, String> {
        // any other is written over several lines, which no later edit could tell from another entry's
        if saved.name.len() > NAME_MAX || saved.name.contains(char::is_control) {
            return Err(format!("a name is one line of at most {NAME_MAX} bytes"));
        }
        let mut taken = None;
        let path = self.change(saved.whose, |entries| {
            match entries.iter_mut().find(|(name, _)| *name == saved.name) {
                Some((_, query)) if *query == saved.query => return None,
                // only what the user saw is replaced, whoever saved it since
                Some((_, query)) if over != Some(query.as_str()) => {
                    taken = Some(query.clone());
                    return None;
                }
                Some((_, query)) => query.clone_from(&saved.query),
                None => entries.push((saved.name.clone(), saved.query.clone())),
            }
            Some(&saved.name)
        })?;
        Ok(taken.map_or(Kept::Saved(path), Kept::Taken))
    }

    /// Delete a saved query, if it is still the one it was
    ///
    /// # Arguments
    ///
    /// * `saved` - The query
    ///
    /// # Errors
    ///
    /// When another query has its name by now, its file cannot be read or written, or it is to be edited by hand.
    pub fn remove(&self, saved: &SavedQuery) -> Result<(), String> {
        let mut changed = false;
        self.change(saved.whose, |entries| {
            // one that is gone already is as it was to be
            let at = entries.iter().position(|(name, _)| *name == saved.name)?;
            if entries[at].1 != saved.query {
                changed = true;
                return None;
            }
            entries.remove(at);
            Some(&saved.name)
        })?;
        match changed {
            true => Err(format!("`{}` was changed since it was read, and was not deleted", saved.name)),
            false => Ok(()),
        }
    }

    /// Change one entry of a file, handing back where the file is
    ///
    /// # Arguments
    ///
    /// * `whose` - Whose file
    /// * `change` - Changes the entries, handing back the name of the one it changed, or none if it changed nothing
    fn change<'a>(
        &self,
        whose: Whose,
        change: impl FnOnce(&mut Vec<(String, String)>) -> Option<&'a String>,
    ) -> Result<PathBuf, String> {
        let path = self.place(whose)?;
        // a link is followed, so that the file it names is the one replaced
        let path = path.canonicalize().unwrap_or_else(|_| path.to_path_buf());
        let said = |error: std::io::Error| format!("{}: {error}", path.display());
        // held until the file is replaced, so no other session's edit is lost to this one
        let mut file = files::locked(&path, whose.mode()).map_err(said)?;
        let mut text = String::new();
        file.read_to_string(&mut text).map_err(said)?;
        let mut wanted = entries(&text).map_err(|why| format!("{}: {why}", path.display()))?;
        let Some(name) = change(&mut wanted) else { return Ok(path) };
        let edited = edit(&text, name, &wanted).ok_or_else(|| {
            format!("{} is laid out so that `{name}` cannot be changed alone: edit it by hand", path.display())
        })?;
        // it keeps who may read it, which for a project's may be anybody
        let mode = file.metadata().map_err(said)?.mode() & 0o777;
        files::replace(&path, edited.as_bytes(), Permissions::from_mode(mode)).map_err(said)?;
        Ok(path)
    }
}

/// Where the user's own queries for an inventory are
///
/// # Arguments
///
/// * `state` - The state directory
/// * `place` - What they are for
fn mine(state: &Path, place: Place<'_>) -> PathBuf {
    place.under(&state.join("queries"), "yml")
}

/// Where a project's queries are, if the directory is a project's
///
/// # Arguments
///
/// * `dir` - The directory
///
/// # Errors
///
/// When nothing in the directory says it is a project's, so that no file is left in one that is not.
fn project_file(dir: &Path) -> Result<PathBuf, String> {
    let marks = [PROJECT_FILE, shoaladm::config::PROJECT_INVENTORY, "Cargo.toml"];
    match marks.iter().any(|mark| dir.join(mark).is_file()) {
        true => Ok(dir.join(PROJECT_FILE)),
        false => Err(format!("{} is no project: it holds none of {}", dir.display(), marks.join(", "))),
    }
}

/// Read a file's text as its names and their queries, in its order
///
/// # Arguments
///
/// * `text` - The text
///
/// # Errors
///
/// When it is anything but a map of names to queries.
fn entries(text: &str) -> Result<Vec<(String, String)>, String> {
    // a file of nothing but comments holds none
    let map: Option<Mapping> = serde_yaml::from_str(text).map_err(|error| error.to_string())?;
    let read = map.unwrap_or_default().into_iter().map(|entry| match entry {
        (Value::String(name), Value::String(query)) => Ok((name, query)),
        (Value::String(name), _) => Err(format!("`{name}` is not a query's text")),
        (name, _) => Err(format!("{name:?} is not a name: put it in quotes")),
    });
    read.collect()
}

/// Whether a line is the first of an entry, rather than more of one, a comment or a document's mark
///
/// # Arguments
///
/// * `line` - The line
fn begins(line: &str) -> bool {
    let marks = line.starts_with("---") || line.starts_with("...") || line.starts_with('%');
    line.starts_with(|c: char| !c.is_whitespace() && c != '#') && !marks
}

/// Edit a file's text so that it reads as wanted, changing the lines of one entry alone
///
/// This is none where the text's layout does not allow it.
///
/// # Arguments
///
/// * `text` - The text
/// * `name` - The name of the entry that is added, changed or no longer there
/// * `wanted` - What the text is to read as
fn edit(text: &str, name: &str, wanted: &[(String, String)]) -> Option<String> {
    let lines: Vec<&str> = text.split_inclusive('\n').collect();
    // each entry's first line, which are in the order the entries are read in
    let starts: Vec<usize> = (0..lines.len()).filter(|at| begins(lines[*at])).collect();
    let held = entries(text).ok()?;
    let written = match wanted.iter().find(|(wanted, _)| wanted == name) {
        Some((name, query)) => {
            let mut entry = Mapping::new();
            entry.insert(Value::String(name.clone()), Value::String(query.clone()));
            serde_yaml::to_string(&entry).ok()?
        }
        None => String::new(),
    };
    let mut edited = String::with_capacity(text.len() + written.len());
    if let Some(at) = held.iter().position(|(held, _)| held == name) {
        // its lines end with the last that is indented, so a comment over the next entry stays that entry's
        let start = *starts.get(at)?;
        let next = starts.get(at + 1).copied().unwrap_or(lines.len());
        let more = |line: &&str| line.starts_with([' ', '\t']) && !line.trim().is_empty();
        let end = (start + 1..next).rev().find(|at| more(&lines[*at])).map_or(start + 1, |last| last + 1);
        edited.extend(lines[..start].iter().copied());
        edited.push_str(&written);
        edited.extend(lines[end..].iter().copied());
    } else {
        edited.push_str(text);
        // the last line may have been left without its end
        if !edited.is_empty() && !edited.ends_with('\n') {
            edited.push('\n');
        }
        edited.push_str(&written);
    }
    // a layout that this misread reads back as something else, and is never written
    (entries(&edited).ok()? == wanted).then_some(edited)
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A file as a person writes one: comments, quotes, a query over several lines and one to be left alone
    const WRITTEN: &str = "\
# ours

films: SCAN Film   # every one
# the next is long
'by: title': |-
  SELECT * FROM Film

  WHERE id = 1

# last
other: \"SCAN Film LIMIT 1\"
";

    /// Set or take out an entry of a text
    ///
    /// # Arguments
    ///
    /// * `text` - The text
    /// * `name` - The entry's name
    /// * `query` - Its query, or none to take it out
    fn set(text: &str, name: &str, query: Option<&str>) -> Option<String> {
        let mut wanted = entries(text).expect("the text reads");
        let at = wanted.iter().position(|(held, _)| held == name);
        match (at, query) {
            (Some(at), Some(query)) => wanted[at].1 = query.to_owned(),
            (None, Some(query)) => wanted.push((name.to_owned(), query.to_owned())),
            (Some(at), None) => drop(wanted.remove(at)),
            (None, None) => {}
        }
        edit(text, name, &wanted)
    }

    /// An entry is changed, taken out and added by its own lines, and every other byte stays
    #[test]
    fn an_edit_changes_its_own_lines_alone() {
        let long = "'by: title': |-\n  SELECT * FROM Film\n\n  WHERE id = 1\n";
        assert_eq!(
            set(WRITTEN, "by: title", Some("SCAN Film")).unwrap(),
            WRITTEN.replace(long, "'by: title': SCAN Film\n")
        );
        assert_eq!(set(WRITTEN, "by: title", None).unwrap(), WRITTEN.replace(long, ""));
        assert_eq!(set(WRITTEN, "films", None).unwrap(), WRITTEN.replace("films: SCAN Film   # every one\n", ""));
        assert_eq!(set(WRITTEN, "new", Some("LIST Posters")).unwrap(), format!("{WRITTEN}new: LIST Posters\n"));
        // a last line with no end is ended first
        assert_eq!(set("a: b", "c", Some("d")).unwrap(), "a: b\nc: d\n");
        // the first entry goes in a file that is empty or holds a comment
        assert_eq!(set("", "a", Some("b")).unwrap(), "a: b\n");
        assert_eq!(set("# none yet\n", "a", Some("b")).unwrap(), "# none yet\na: b\n");
        // and the last leaves one that still reads
        assert_eq!(set("a: b\n", "a", None).unwrap(), "");
    }

    /// Any query, and any name of one line, reads back as it was saved, whatever yaml would make of it bare
    #[test]
    fn any_text_reads_back() {
        let long = "'".repeat(NAME_MAX);
        let names = ["yes", "1", "null", "- a", "# a", "a: b", "'", "\"", "é", " a ", "{a}", "%a", "---", "? a", long.as_str()];
        let queries = ["a\nb", "a\n\n b\n", " a\nb", "\n", ""];
        let mut file = String::new();
        for name in names {
            for query in names.into_iter().chain(queries) {
                file = set(&file, name, Some(query)).unwrap_or_else(|| panic!("{name:?} as {query:?} in {file}"));
            }
        }
        let read: Vec<String> = entries(&file).unwrap().into_iter().map(|(name, _)| name).collect();
        assert_eq!(read, names);
    }

    /// A layout whose entries are not lines of their own is not edited, rather than edited wrong
    #[test]
    fn a_layout_that_cannot_be_edited_is_refused() {
        for text in ["{a: b, c: d}\n", "? a\n: b\nc: d\n"] {
            assert_eq!(set(text, "a", Some("e")), None, "{text}");
            assert_eq!(set(text, "new", Some("e")).is_some(), !text.starts_with('{'), "{text}");
        }
    }

    /// A file that is no map of names to queries says what is wrong with it
    #[test]
    fn what_is_no_query_is_named() {
        for (text, says) in [
            ("- a\n", "sequence"),
            ("a: 1\n", "`a` is not a query's text"),
            ("a: {b: c}\n", "`a` is not a query's text"),
            ("1: a\n", "put it in quotes"),
            ("a: b\na: c\n", "duplicate"),
        ] {
            let why = entries(text).unwrap_err();
            assert!(why.contains(says), "{text}: {why}");
        }
        assert_eq!(entries("# nothing\n").unwrap(), []);
    }
}
