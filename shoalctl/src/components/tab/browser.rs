//! A bucket browsed as a tree of its paths: one directory at a time, its entries under a cursor
//!
//! A listing hands a bucket's objects out in no order, with no prefix and no delimiter
//! ([F159](../../../../docs/src/features/client-listing.md)). So the tree is built from the whole of it, each object
//! filed under its path's directories as its page comes, and what a directory counts is of the objects read so far
//! until the listing has ended, which the view says.
//!
//! # Invariants
//!
//! **A path is split on `/` and never cleaned up**, so joining the names back gives the object's own path: `a//b`, `/a`,
//! `a/` and `a` are four objects. Every object action names its object by that path.
//!
//! **The cursor is on an entry, not on a row.** Entries come in between others as pages do, and an action taken from
//! the cursor is of the entry it was put on.
//!
//! **A mark is on an entry too, whichever directory is shown.** One inside a marked directory adds nothing to it, so what is
//! marked is counted, and downloaded or deleted, once.
//!
//! **A directory is listed in the one it is in only while it holds something.** One whose last object is deleted leaves the tree,
//! and comes back if another lands in it, at the place it had.

use ratatui::{
    Frame,
    layout::{Constraint, Layout, Rect},
    style::Modifier,
    text::{Line, Span},
    widgets::{Block, Borders, Paragraph},
};
use shoal::client::ListedObject;
use shoal::shared::identity::BucketId;
use shoaladm::bench::provenance::rfc3339;
use shoaladm::wizard::view::human_bytes;
use std::cmp::Ordering;
use std::collections::{BTreeSet, HashMap, HashSet};
use std::sync::Arc;
use std::time::{Duration, UNIX_EPOCH};
use unicode_width::{UnicodeWidthChar, UnicodeWidthStr};

use super::grid::{CellKind, cell_style, cut, pad};
use super::delete_objects::DeletePreview;
use super::download::{DownloadPrompt, Picked, PickedObject};
use super::laid::beside;
use super::preview::Preview;
use super::progress::Progress;
use super::upload::{UploadPreview, UploadPrompt};
use crate::keymap::Action;
use crate::theme::{Role, Theme};
use crate::transfers::Change;
use crate::uploads::Upload;

/// How many objects of a bucket are read before a key is waited for to read as many more, as decided with the user
/// (2026-12-23)
pub const BUCKET_PAUSE: u64 = 1_000_000;

/// The narrowest a name is drawn while there is another column to let go
const NAME_WIDTH: usize = 24;

/// What is drawn before the name of an entry that is marked
const MARK: &str = "* ";

/// The columns of the screen between two columns
const GAP: usize = 2;

/// The place of a tree's root among its directories
const ROOT: usize = 0;

/// How far the listing a tree is built from has got
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ListingState {
    /// More objects are being read
    Reading,
    /// More are read once they are asked for
    Paused,
    /// Every object was read
    Done,
    /// It ended before its last object: it was cancelled, replaced or refused
    Stopped,
}

/// An object, as its listing described it
#[derive(Debug, Clone)]
struct Object {
    /// The last part of its path, which is empty where the path ends in a `/`
    name: Box<str>,
    /// Its length in bytes
    size: u64,
    /// When it was created, in milliseconds since the Unix epoch
    created_ms: u64,
    /// When it was last changed, in milliseconds since the Unix epoch
    modified_ms: u64,
    /// Its media type, shared with every other object of the same one
    content_type: Arc<str>,
}

/// A directory: what every path that goes on past the same `/` has in common
#[derive(Debug, Clone, Default)]
struct Directory {
    /// The place of the directory it is in, a root's its own
    parent: usize,
    /// Its part of the path, with no `/`
    name: Box<str>,
    /// The place of each directory in it that holds something, in the order they first did
    directories: Vec<usize>,
    /// The place of each there ever was in it, by its name
    named: HashMap<Box<str>, usize>,
    /// The objects in it and in no directory of it, in the order they were read
    objects: Vec<Object>,
    /// How many objects are under it, at any depth
    count: u64,
    /// How many bytes those hold
    bytes: u64,
    /// When the latest of them was changed
    modified_ms: u64,
}

/// A bucket's objects by the directories of their paths
///
/// The directories are one list that names its own entries by their places, so a path of any depth is walked and
/// dropped without recursion.
#[derive(Debug, Clone)]
struct Tree {
    /// Every directory, the root first
    directories: Vec<Directory>,
    /// Each content type there is, held once
    types: HashSet<Arc<str>>,
}

impl Tree {
    /// A tree of no objects
    fn new() -> Self {
        Tree { directories: vec![Directory::default()], types: HashSet::new() }
    }

    /// File an object under its path's directories, each counting it, and return where it was put
    ///
    /// # Arguments
    ///
    /// * `listed` - The object
    fn add(&mut self, listed: ListedObject) -> usize {
        // everything before the last `/` is directories, however many of their names are empty
        let (directories, name) = match listed.path.rsplit_once('/') {
            Some((directories, name)) => (Some(directories), name),
            None => (None, listed.path.as_str()),
        };
        let mut at = ROOT;
        self.count(at, &listed);
        for part in directories.into_iter().flat_map(|directories| directories.split('/')) {
            let parent = at;
            at = self.within(parent, part);
            // it is in the other's from its first object on
            if self.directories[at].count == 0 {
                self.directories[parent].directories.push(at);
            }
            self.count(at, &listed);
        }
        // most of a bucket is of a few types, so each is held once
        let content_type = match self.types.get(listed.content_type.as_str()) {
            Some(held) => held.clone(),
            None => {
                let held: Arc<str> = listed.content_type.as_str().into();
                self.types.insert(held.clone());
                held
            }
        };
        self.directories[at].objects.push(Object {
            name: name.into(),
            size: listed.size,
            created_ms: listed.created_ms,
            modified_ms: listed.modified_ms,
            content_type,
        });
        at
    }

    /// The place of the directory an object's path is in, if anything was filed there, and the object's name in it
    ///
    /// # Arguments
    ///
    /// * `path` - The object's path
    fn directory_of<'a>(&self, path: &'a str) -> Option<(usize, &'a str)> {
        let Some((directories, name)) = path.rsplit_once('/') else {
            return Some((ROOT, path));
        };
        let mut at = ROOT;
        for part in directories.split('/') {
            at = *self.directories[at].named.get(part)?;
        }
        Some((at, name))
    }

    /// Take objects out of a directory, returning the place each of its objects has now, if any was taken
    ///
    /// The directories it is in count them still, until [`Tree::recount`].
    ///
    /// # Arguments
    ///
    /// * `within` - The directory's place
    /// * `names` - The objects' names in it, those of no object among them
    fn take(&mut self, within: usize, names: &HashSet<&str>) -> Option<Vec<Option<usize>>> {
        let objects = &mut self.directories[within].objects;
        let mut places = Vec::with_capacity(objects.len());
        let mut left = 0;
        // one pass over them, however many of them go
        objects.retain(|object| {
            let stays = !names.contains(&*object.name);
            places.push(stays.then_some(left));
            left += usize::from(stays);
            stays
        });
        (left < places.len()).then_some(places)
    }

    /// Count again what some directories hold, and every directory those are in, dropping any that hold nothing now
    ///
    /// # Arguments
    ///
    /// * `changed` - The places of the directories objects were taken out of
    fn recount(&mut self, changed: impl Iterator<Item = usize>) {
        let mut places = BTreeSet::new();
        for mut at in changed {
            // one that is there already has every directory it is in there too
            while places.insert(at) && at != ROOT {
                at = self.directories[at].parent;
            }
        }
        // a directory is made after the one it is in, so from the last each is counted after all that are in it
        for at in places.into_iter().rev() {
            let mut inner = std::mem::take(&mut self.directories[at].directories);
            inner.retain(|at| self.directories[*at].count > 0);
            let objects = self.directories[at].objects.iter().map(|object| (1, object.size, object.modified_ms));
            let directories = inner.iter().map(|at| &self.directories[*at]).map(|it| (it.count, it.bytes, it.modified_ms));
            let (count, bytes, modified_ms) = objects.chain(directories).fold((0, 0, 0), |sum: (u64, u64, u64), of| {
                (sum.0 + of.0, sum.1.saturating_add(of.1), sum.2.max(of.2))
            });
            let directory = &mut self.directories[at];
            (directory.count, directory.bytes, directory.modified_ms) = (count, bytes, modified_ms);
            directory.directories = inner;
        }
    }

    /// Count an object in a directory it is under
    ///
    /// # Arguments
    ///
    /// * `at` - The directory's place
    /// * `listed` - The object
    fn count(&mut self, at: usize, listed: &ListedObject) {
        let directory = &mut self.directories[at];
        directory.count += 1;
        // sizes are what a node said, so their sum is never trusted to fit
        directory.bytes = directory.bytes.saturating_add(listed.size);
        directory.modified_ms = directory.modified_ms.max(listed.modified_ms);
    }

    /// The place of a directory in another, which is made if this is the first path through it
    ///
    /// # Arguments
    ///
    /// * `parent` - The place of the directory it is in
    /// * `name` - Its name
    fn within(&mut self, parent: usize, name: &str) -> usize {
        if let Some(at) = self.directories[parent].named.get(name) {
            return *at;
        }
        let at = self.directories.len();
        self.directories.push(Directory { parent, name: name.into(), ..Directory::default() });
        self.directories[parent].named.insert(name.into(), at);
        at
    }

    /// Whether a directory is another, or is in it at any depth
    ///
    /// # Arguments
    ///
    /// * `at` - The directory's place
    /// * `other` - The other's
    fn under(&self, mut at: usize, other: usize) -> bool {
        while at != other {
            if at == ROOT {
                return false;
            }
            at = self.directories[at].parent;
        }
        true
    }

    /// What every path under a directory begins with, its last `/` among it, a root's empty
    ///
    /// # Arguments
    ///
    /// * `at` - The directory's place
    fn prefix(&self, mut at: usize) -> String {
        let mut names = Vec::new();
        while at != ROOT {
            names.push(&*self.directories[at].name);
            at = self.directories[at].parent;
        }
        names.iter().rev().flat_map(|name| [*name, "/"]).collect()
    }
}

/// An entry of a directory, by its place, which no later page moves
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
enum Entry {
    /// A directory, by its place in the tree
    Directory(usize),
    /// An object, by its place in the directory it is in
    Object(usize),
}

/// What the cursor is on, which an action on a bucket's objects is of
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Chosen {
    /// An object
    Object {
        /// Its whole path
        path: String,
        /// Its length in bytes, as it was listed
        size: u64,
    },
    /// A directory
    Directory {
        /// What every path under it begins with, its last `/` among it
        path: String,
        /// How many objects are under it, of those read so far
        objects: u64,
        /// How many bytes those hold
        bytes: u64,
    },
}

/// What a directory's entries are ordered by, each a column they are drawn in
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SortBy {
    /// Their names, by their bytes
    Name,
    /// How many objects are under them
    Objects,
    /// How many bytes they hold
    Size,
    /// When they were last changed, a directory when the latest of its objects was
    Modified,
    /// When they were created
    Created,
    /// Their media types
    ContentType,
}

impl SortBy {
    /// Every column, in the order they are drawn
    const ALL: [SortBy; 6] =
        [SortBy::Name, SortBy::Objects, SortBy::Size, SortBy::Modified, SortBy::Created, SortBy::ContentType];

    /// The column's heading
    fn heading(self) -> &'static str {
        match self {
            SortBy::Name => "name",
            SortBy::Objects => "objects",
            SortBy::Size => "size",
            SortBy::Modified => "modified (UTC)",
            SortBy::Created => "created (UTC)",
            SortBy::ContentType => "content type",
        }
    }

    /// How wide the column is drawn, a name's being whatever the others leave
    fn width(self) -> usize {
        match self {
            SortBy::Name => 0,
            SortBy::Objects | SortBy::Size => 10,
            SortBy::Modified | SortBy::Created => 19,
            SortBy::ContentType => 24,
        }
    }

    /// Whether the column is drawn against its right
    fn right(self) -> bool {
        matches!(self, SortBy::Objects | SortBy::Size)
    }

    /// Whether the most of it goes first when it is chosen, as the largest and the newest are what is looked for
    fn most_first(self) -> bool {
        !matches!(self, SortBy::Name | SortBy::ContentType)
    }
}

/// A bucket's tree, a directory of it on screen
#[derive(Debug, Clone)]
pub struct Browser {
    /// The bucket
    bucket: BucketId,
    /// Its name, its marker's
    name: String,
    /// Its objects read so far
    tree: Tree,
    /// How far its listing has got
    pub state: ListingState,
    /// The key that reads on once the listing is paused, as its keymap writes it
    pub reads_on: Option<String>,
    /// The place of the directory shown
    shown: usize,
    /// That directory's entries in the order they are drawn
    order: Vec<Entry>,
    /// What the entries are ordered by
    sort: SortBy,
    /// Whether the most of it goes first
    descending: bool,
    /// The cursor's place in the order
    cursor: usize,
    /// Whether the cursor was put on its entry, and so stays on it, rather than on whatever is first
    placed: bool,
    /// The place in the order of the first entry drawn
    top: usize,
    /// How many entries the last frame had room for
    height: usize,
    /// The object opened from it, drawn beside it until it is closed, wherever the cursor goes
    pub preview: Option<Preview>,
    /// The entries marked, each with the place of the directory it is in
    marks: HashSet<(usize, Entry)>,
    /// The path a download goes to, while it is being typed
    pub prompt: Option<DownloadPrompt>,
    /// The path of what is to be uploaded, while it is being typed or its files are looked for
    pub upload_prompt: Option<UploadPrompt>,
    /// The files about to be uploaded, while they are previewed
    pub upload_preview: Option<UploadPreview>,
    /// The objects about to be deleted, while they are previewed
    pub delete_preview: Option<DeletePreview>,
    /// The paths an upload or a delete has changed, which a listing begun before it may still say otherwise of
    changed: HashSet<String>,
}

impl Browser {
    /// A tree of a bucket none of whose objects were read yet
    ///
    /// # Arguments
    ///
    /// * `bucket` - The bucket
    /// * `name` - Its name
    #[must_use]
    pub fn new<T: Into<String>>(bucket: BucketId, name: T) -> Self {
        Browser {
            bucket,
            name: name.into(),
            tree: Tree::new(),
            state: ListingState::Reading,
            reads_on: None,
            shown: ROOT,
            order: Vec::new(),
            sort: SortBy::Name,
            descending: false,
            cursor: 0,
            placed: false,
            top: 0,
            height: 0,
            preview: None,
            marks: HashSet::new(),
            prompt: None,
            upload_prompt: None,
            upload_preview: None,
            delete_preview: None,
            changed: HashSet::new(),
        }
    }

    /// The bucket this is of
    #[must_use]
    pub fn bucket(&self) -> BucketId {
        self.bucket
    }

    /// The bucket's name
    #[must_use]
    pub fn name(&self) -> &str {
        &self.name
    }

    /// What every path in the directory shown begins with, its last `/` among it, the bucket's own being empty
    #[must_use]
    pub fn directory(&self) -> String {
        self.tree.prefix(self.shown)
    }

    /// What the entries are ordered by, and whether the most of it goes first
    #[must_use]
    pub fn sorted(&self) -> (SortBy, bool) {
        (self.sort, self.descending)
    }

    /// How many objects are under the directory shown, and how many bytes they hold, of those read so far
    #[must_use]
    pub fn totals(&self) -> (u64, u64) {
        let shown = &self.tree.directories[self.shown];
        (shown.count, shown.bytes)
    }

    /// Add a page of the listing to the tree
    ///
    /// # Arguments
    ///
    /// * `objects` - The page's objects
    pub fn add(&mut self, objects: Vec<ListedObject>) {
        let mut changed = false;
        for object in objects {
            // what an upload or a delete left there is known better than by a listing that may have read it before
            if self.changed.contains(&object.path) {
                continue;
            }
            let at = self.tree.add(object);
            // an object somewhere else changes nothing that is shown
            changed = changed || self.tree.under(at, self.shown);
        }
        // once a page, so an action always finds the entries in the order they are drawn in
        if changed {
            self.settle();
        }
    }

    /// Bring the tree in step with what an upload or a delete changed of its bucket
    ///
    /// However many objects changed, each directory they are in is gone over once.
    ///
    /// # Arguments
    ///
    /// * `changes` - What it did, in the order it did
    pub fn change(&mut self, changes: Vec<Change>) {
        if changes.is_empty() {
            return;
        }
        // what was done last at a path is what is so of it now
        let mut now: HashMap<String, Option<ListedObject>> = HashMap::with_capacity(changes.len());
        for change in changes {
            match change {
                Change::Landed(listed) => now.insert(listed.path.clone(), Some(listed)),
                Change::Gone(path) => now.insert(path, None),
            };
        }
        // one that landed took the place of any that was there, so that goes too
        let mut gone: HashMap<usize, HashSet<&str>> = HashMap::new();
        for path in now.keys() {
            self.changed.insert(path.clone());
            if let Some((within, name)) = self.tree.directory_of(path) {
                gone.entry(within).or_default().insert(name);
            }
        }
        self.take_out(gone);
        // an object that is no more is not left open beside the tree
        if self.preview.as_ref().is_some_and(|preview| matches!(now.get(preview.path()), Some(None))) {
            self.preview = None;
        }
        for listed in now.into_values().flatten() {
            self.tree.add(listed);
        }
        self.settle();
    }

    /// Take objects out of the tree, and their marks with them, what is left keeping its own
    ///
    /// # Arguments
    ///
    /// * `gone` - The names of the objects, by the place of the directory they are in
    fn take_out(&mut self, gone: HashMap<usize, HashSet<&str>>) {
        let taken = gone.into_iter().filter_map(|(within, names)| Some((within, self.tree.take(within, &names)?)));
        let places: HashMap<usize, Vec<Option<usize>>> = taken.collect();
        if places.is_empty() {
            return;
        }
        self.tree.recount(places.keys().copied());
        // an entry names an object by its place, which those before it that went have moved, and a directory that holds
        // nothing any more is no entry
        let tree = &self.tree;
        let moved = |within: usize, entry: Entry| match entry {
            Entry::Directory(at) => (tree.directories[at].count > 0).then_some(entry),
            Entry::Object(at) => match places.get(&within) {
                Some(places) => places[at].map(Entry::Object),
                None => Some(entry),
            },
        };
        let marks = std::mem::take(&mut self.marks);
        let marks = marks.into_iter().filter_map(|(within, entry)| Some((within, moved(within, entry)?)));
        self.marks = marks.collect();
        // the cursor stays on its entry, or goes to the one that took its line
        let shown = self.shown;
        let before = self.order.iter().take(self.cursor).filter(|entry| moved(shown, **entry).is_some()).count();
        self.order = self.order.iter().filter_map(|entry| moved(shown, *entry)).collect();
        self.cursor = before.min(self.order.len().saturating_sub(1));
        // the window goes no further down than the entries that are left
        self.top = self.top.min(self.order.len().saturating_sub(self.height.max(1)));
    }

    /// Which files of an upload are to go where the tree has an object, by their places among them
    ///
    /// # Arguments
    ///
    /// * `upload` - The upload
    pub(super) fn there(&self, upload: &Upload) -> HashSet<usize> {
        let mut named: HashMap<usize, HashSet<&str>> = HashMap::new();
        let mut there = HashSet::new();
        for (place, file) in upload.files.iter().enumerate() {
            let Some((within, name)) = self.tree.directory_of(&file.object) else { continue };
            let names = named.entry(within).or_insert_with(|| {
                self.tree.directories[within].objects.iter().map(|object| &*object.name).collect()
            });
            if names.contains(name) {
                there.insert(place);
            }
        }
        there
    }

    /// Whether an entry goes before another as the entries are ordered now
    ///
    /// # Arguments
    ///
    /// * `a` - The one
    /// * `b` - The other
    fn compare(&self, a: Entry, b: Entry) -> Ordering {
        let shown = &self.tree.directories[self.shown];
        let directory = |at: usize| &self.tree.directories[at];
        // each by what it is ordered by, then the names, which tell apart those that are the same in it
        let (by, names) = match (a, b) {
            // the directories go first, whichever way round the rest is
            (Entry::Directory(_), Entry::Object(_)) => return Ordering::Less,
            (Entry::Object(_), Entry::Directory(_)) => return Ordering::Greater,
            (Entry::Directory(a), Entry::Directory(b)) => {
                let (a, b) = (directory(a), directory(b));
                let by = match self.sort {
                    SortBy::Name => a.name.cmp(&b.name),
                    SortBy::Objects => a.count.cmp(&b.count),
                    SortBy::Size => a.bytes.cmp(&b.bytes),
                    SortBy::Modified => a.modified_ms.cmp(&b.modified_ms),
                    // a directory is never created, and is of no type
                    SortBy::Created | SortBy::ContentType => Ordering::Equal,
                };
                (by, a.name.cmp(&b.name))
            }
            (Entry::Object(a), Entry::Object(b)) => {
                let (a, b) = (&shown.objects[a], &shown.objects[b]);
                let by = match self.sort {
                    SortBy::Name => a.name.cmp(&b.name),
                    // each is one object
                    SortBy::Objects => Ordering::Equal,
                    SortBy::Size => a.size.cmp(&b.size),
                    SortBy::Modified => a.modified_ms.cmp(&b.modified_ms),
                    SortBy::Created => a.created_ms.cmp(&b.created_ms),
                    SortBy::ContentType => a.content_type.cmp(&b.content_type),
                };
                (by, a.name.cmp(&b.name))
            }
        };
        let by = if self.descending { by.reverse() } else { by };
        by.then(names)
    }

    /// Order the entries of the directory shown again, the cursor left on its entry and that entry on its line of the
    /// screen
    fn settle(&mut self) {
        let held = self.order.get(self.cursor).copied().filter(|_| self.placed);
        // those there were are in order but for what has changed, so the new ones go after them: a sort of what is
        // nearly sorted costs little more than looking at it
        let mut order = std::mem::take(&mut self.order);
        let directories = order.iter().filter(|entry| matches!(entry, Entry::Directory(_))).count();
        let objects = order.len() - directories;
        let shown = &self.tree.directories[self.shown];
        order.extend(shown.directories[directories..].iter().map(|at| Entry::Directory(*at)));
        order.extend((objects..shown.objects.len()).map(Entry::Object));
        order.sort_by(|a, b| self.compare(*a, *b));
        self.order = order;
        // an entry taken out of the tree was taken out of the order with it, so one that was held is found
        if let Some(at) = held.and_then(|held| self.order.iter().position(|entry| *entry == held)) {
            self.top = (self.top + at).saturating_sub(self.cursor);
            self.cursor = at;
        }
    }

    /// Show another directory, the cursor on an entry of it or else on its first
    ///
    /// # Arguments
    ///
    /// * `at` - The directory's place
    /// * `on` - The entry to put the cursor on, if there is one to
    fn show(&mut self, at: usize, on: Option<Entry>) {
        self.shown = at;
        self.order.clear();
        self.cursor = 0;
        self.placed = false;
        self.top = 0;
        self.settle();
        if let Some(at) = on.and_then(|on| self.order.iter().position(|entry| *entry == on)) {
            self.cursor = at;
            self.placed = true;
        }
    }

    /// Order the entries by a column
    ///
    /// # Arguments
    ///
    /// * `sort` - The column
    /// * `descending` - Whether the most of it goes first
    pub fn sort(&mut self, sort: SortBy, descending: bool) {
        self.sort = sort;
        self.descending = descending;
        self.settle();
    }

    /// Move the cursor over the entries
    ///
    /// # Arguments
    ///
    /// * `down` - The entries to move down by, or up if negative
    pub fn move_cursor(&mut self, down: isize) {
        self.cursor = self.cursor.saturating_add_signed(down).min(self.order.len().saturating_sub(1));
        self.placed = true;
    }

    /// Move the entries on screen, carrying the cursor along at the edge
    ///
    /// # Arguments
    ///
    /// * `down` - The entries to move down by, or up if negative
    pub fn scroll(&mut self, down: isize) {
        // the furthest down the window goes is the last entry at its foot
        let height = self.height.max(1);
        let furthest = self.order.len().saturating_sub(height);
        self.top = self.top.saturating_add_signed(down).min(furthest);
        // the cursor stays where it is unless its entry went off the screen
        let foot = (self.top + height).min(self.order.len()).saturating_sub(1);
        let cursor = self.cursor.clamp(self.top, foot.max(self.top));
        if cursor != self.cursor {
            self.cursor = cursor;
            self.placed = true;
        }
    }

    /// Do what an action does to the tree, returning whether it does anything to it
    ///
    /// # Arguments
    ///
    /// * `action` - The action to do
    pub fn act(&mut self, action: Action) -> bool {
        match action {
            // an object has no entries: the tab opens it, having the client to read it with
            Action::OpenDirectory => {
                if let Some(Entry::Directory(at)) = self.order.get(self.cursor).copied() {
                    self.show(at, None);
                }
            }
            // the directory left is what the cursor is on in the one it is in
            Action::LeaveDirectory => {
                if self.shown != ROOT {
                    self.show(self.tree.directories[self.shown].parent, Some(Entry::Directory(self.shown)));
                }
            }
            Action::NextSort => {
                let at = SortBy::ALL.iter().position(|sort| *sort == self.sort).unwrap_or(0);
                let next = SortBy::ALL[(at + 1) % SortBy::ALL.len()];
                self.sort(next, next.most_first());
            }
            Action::ReverseSort => self.sort(self.sort, !self.descending),
            // move over the object that is open, or close it, which ends whatever is still being read of it
            Action::PreviewDown | Action::PreviewUp => {
                if let Some(preview) = &mut self.preview {
                    preview.scroll(action == Action::PreviewDown);
                }
            }
            Action::ClosePreview => self.preview = None,
            // mark the entry or not, and go on to the next
            Action::ToggleMark => {
                if let Some(entry) = self.order.get(self.cursor) {
                    let mark = (self.shown, *entry);
                    if !self.marks.remove(&mark) {
                        self.marks.insert(mark);
                    }
                    self.move_cursor(1);
                }
            }
            Action::DropMarks => self.marks.clear(),
            // this action is not of a tree
            _ => return false,
        }
        true
    }

    /// What the cursor is on, if the directory shown has anything in it
    ///
    /// Every action on an object, and on every object of a directory, starts from this.
    #[must_use]
    pub fn under_cursor(&self) -> Option<Chosen> {
        match *self.order.get(self.cursor)? {
            Entry::Directory(at) => {
                let directory = &self.tree.directories[at];
                Some(Chosen::Directory {
                    path: self.tree.prefix(at),
                    objects: directory.count,
                    bytes: directory.bytes,
                })
            }
            Entry::Object(at) => {
                let object = &self.tree.directories[self.shown].objects[at];
                Some(Chosen::Object { path: self.directory() + &object.name, size: object.size })
            }
        }
    }

    /// The marks that are in no other marked directory, each once
    fn outermost(&self) -> impl Iterator<Item = (usize, Entry)> + '_ {
        self.marks.iter().copied().filter(|(directory, _)| {
            // go up from the directory it is in, looking for one that is marked
            let mut at = *directory;
            while at != ROOT {
                let parent = self.tree.directories[at].parent;
                if self.marks.contains(&(parent, Entry::Directory(at))) {
                    return false;
                }
                at = parent;
            }
            true
        })
    }

    /// How many objects are marked, those of a marked directory among them, and how many bytes they hold, if any entry is
    /// marked
    #[must_use]
    pub fn marked(&self) -> Option<(u64, u64)> {
        if self.marks.is_empty() {
            return None;
        }
        Some(self.outermost().fold((0, 0), |(objects, bytes): (u64, u64), (directory, entry)| match entry {
            Entry::Directory(at) => {
                let marked = &self.tree.directories[at];
                (objects + marked.count, bytes.saturating_add(marked.bytes))
            }
            Entry::Object(at) => (objects + 1, bytes.saturating_add(self.tree.directories[directory].objects[at].size)),
        }))
    }

    /// Every object a download or a delete started now is of, each once: those marked, or else what the cursor is on
    ///
    /// They are of the objects read so far, which [`Picked::incomplete`] says if there may be more.
    #[must_use]
    pub fn picked(&self) -> Option<Picked> {
        let mut entries: Vec<(usize, Entry)> = self.outermost().collect();
        if entries.is_empty() {
            entries.push((self.shown, *self.order.get(self.cursor)?));
        }
        // in the order of the tree rather than of a hash
        entries.sort_by_key(|(directory, entry)| match entry {
            Entry::Directory(at) => (*directory, 0, *at),
            Entry::Object(at) => (*directory, 1, *at),
        });
        // an object alone is a file, a directory alone is the target itself, and several entries are put under it from the
        // deepest directory that has them all
        let (base, name, one) = match entries.as_slice() {
            [(directory, Entry::Object(at))] => {
                (*directory, self.tree.directories[*directory].objects[*at].name.to_string(), true)
            }
            [(_, Entry::Directory(at))] => (*at, self.tree.directories[*at].name.to_string(), false),
            _ => {
                let mut base = entries[0].0;
                while !entries.iter().all(|(directory, _)| self.tree.under(*directory, base)) {
                    base = self.tree.directories[base].parent;
                }
                (base, String::new(), false)
            }
        };
        let mut objects = Vec::new();
        let mut within = Vec::new();
        let mut directories = Vec::new();
        for (directory, entry) in entries {
            match entry {
                Entry::Directory(at) => {
                    directories.push(self.tree.prefix(at));
                    within.push(at);
                }
                Entry::Object(at) => {
                    let object = &self.tree.directories[directory].objects[at];
                    let path = self.tree.prefix(directory) + &object.name;
                    objects.push(PickedObject { path, size: object.size });
                }
            }
        }
        directories.sort_unstable();
        let alone = objects.len();
        // every directory under those, without recursion, as a path may be of any depth
        while let Some(at) = within.pop() {
            let directory = &self.tree.directories[at];
            let prefix = self.tree.prefix(at);
            objects.extend(
                directory
                    .objects
                    .iter()
                    .map(|object| PickedObject { path: format!("{prefix}{}", object.name), size: object.size }),
            );
            within.extend(&directory.directories);
        }
        // in the order a preview is read in, a listing having none
        objects[alone..].sort_unstable_by(|a, b| a.path.cmp(&b.path));
        Some(Picked {
            bucket: self.bucket,
            base: self.tree.prefix(base).len(),
            objects,
            alone,
            directories,
            name,
            one,
            incomplete: self.state != ListingState::Done,
        })
    }

    /// What is not known yet of the tree, and why, unless all of it is
    fn incomplete(&self) -> Option<String> {
        let read = counted(self.tree.directories[ROOT].count);
        match self.state {
            ListingState::Done => None,
            ListingState::Reading => Some(format!("incomplete: {read} read so far")),
            ListingState::Paused => {
                let key = self.reads_on.as_deref().unwrap_or("read_more");
                Some(format!("incomplete: paused at {read}, {key} reads on"))
            }
            ListingState::Stopped => Some(format!("incomplete: the listing stopped at {read}")),
        }
    }

    /// An entry's text in a column, and whether it is a marker for text that is not there
    ///
    /// # Arguments
    ///
    /// * `entry` - The entry
    /// * `column` - The column
    fn text(&self, entry: Entry, column: SortBy) -> (String, bool) {
        let named = |name: &str, after: &str| match name.is_empty() {
            true => (format!("(no name){after}"), true),
            false => (format!("{name}{after}"), false),
        };
        let text = match entry {
            Entry::Directory(at) => {
                let directory = &self.tree.directories[at];
                match column {
                    // told from an object of the same name by the `/` its paths go on with
                    SortBy::Name => return named(&directory.name, "/"),
                    SortBy::Objects => directory.count.to_string(),
                    SortBy::Size => human_bytes(directory.bytes),
                    SortBy::Modified => time(directory.modified_ms),
                    SortBy::Created | SortBy::ContentType => String::new(),
                }
            }
            Entry::Object(at) => {
                let object = &self.tree.directories[self.shown].objects[at];
                match column {
                    SortBy::Name => return named(&object.name, ""),
                    SortBy::Objects => String::new(),
                    SortBy::Size => human_bytes(object.size),
                    SortBy::Modified => time(object.modified_ms),
                    SortBy::Created => time(object.created_ms),
                    SortBy::ContentType => object.content_type.to_string(),
                }
            }
        };
        (text, false)
    }

    /// Draw the directory shown: where it is, its columns' headings, the entries there is room for, and the whole path
    /// of the one under the cursor, with the object that is open beside it
    ///
    /// # Arguments
    ///
    /// * `frame` - The frame to draw to
    /// * `area` - The pane to draw in
    /// * `title` - The pane's title
    /// * `progress` - How far the listing has got, drawn under the path where any page of it was read
    /// * `border` - What the pane's border is drawn as
    /// * `theme` - What it is drawn in
    pub fn draw(&mut self, frame: &mut Frame, area: Rect, title: &str, progress: &Progress, border: Role, theme: &Theme) {
        let mut area = area;
        if let Some(preview) = &mut self.preview {
            let [tree, object] = beside(area);
            preview.draw(frame, object, border, theme);
            area = tree;
        }
        // what is about to be uploaded is over the tree, which comes back once it is sent or forgotten
        if let Some(preview) = &mut self.upload_preview {
            preview.draw(frame, area, border, theme);
            return;
        }
        // and so is what is about to be deleted
        if let Some(preview) = &mut self.delete_preview {
            preview.draw(frame, area, border, theme);
            return;
        }
        // where a download goes, or what an upload is of, is typed under the tree
        if self.prompt.is_some() || self.upload_prompt.is_some() {
            let [tree, under] =
                Layout::vertical([Constraint::Fill(1), Constraint::Length(DownloadPrompt::HEIGHT)]).areas(area);
            if let Some(prompt) = &self.prompt {
                prompt.draw(frame, under, theme);
            }
            if let Some(prompt) = &self.upload_prompt {
                prompt.draw(frame, under, theme);
            }
            area = tree;
        }
        let width = usize::from(area.width.saturating_sub(2));
        let progress = progress.line(width);
        // the border takes a line a side, where this is, the headings and the last line one each, and progress one more
        self.height = usize::from(area.height.saturating_sub(5)).saturating_sub(usize::from(progress.is_some()));
        // the window is moved no more than it must be for the cursor to be in it
        let lowest = (self.cursor + 1).saturating_sub(self.height.max(1));
        self.top = self.top.clamp(lowest, self.cursor.max(lowest));
        // the last columns are let go until a name has room
        let mut columns = SortBy::ALL.to_vec();
        let taken = |columns: &[SortBy]| columns.iter().skip(1).map(|column| GAP + column.width()).sum::<usize>();
        while columns.len() > 1 && taken(&columns) + NAME_WIDTH > width {
            columns.pop();
        }
        let name = width.saturating_sub(taken(&columns));
        let width_of = |column: SortBy| if column == SortBy::Name { name } else { column.width() };
        let mut lines = vec![self.place(width, theme)];
        // the headings, the one the entries are ordered by saying which way
        let mut head = Vec::new();
        for (slot, column) in columns.iter().enumerate() {
            let arrow = match (*column == self.sort, self.descending) {
                (false, _) => "",
                (true, false) => " ▲",
                (true, true) => " ▼",
            };
            let text = format!("{}{arrow}", column.heading());
            let wide = width_of(*column);
            head.push(Span::raw(" ".repeat(if slot == 0 { 0 } else { GAP })));
            let style = theme.fg(Role::Header).add_modifier(Modifier::BOLD);
            head.push(Span::styled(pad(cut(&text, false, wide), wide, column.right()), style));
        }
        lines.push(Line::from(head));
        // format the entries on screen and no others
        for (at, entry) in self.order.iter().enumerate().skip(self.top).take(self.height) {
            let mut spans = Vec::new();
            for (slot, column) in columns.iter().enumerate() {
                let wide = width_of(*column);
                let (text, marker) = self.text(*entry, *column);
                // a mark is before the name, so it is seen however narrow the pane is
                let marked = slot == 0 && self.marks.contains(&(self.shown, *entry));
                let text = if marked { format!("{MARK}{text}") } else { text };
                // the cursor is over the whole row, since the row is what an action is of
                let mut style = cell_style(if marker { CellKind::Null } else { CellKind::Text }, at == self.cursor, false, theme);
                if at != self.cursor && !marker && slot == 0 && matches!(entry, Entry::Directory(_)) {
                    style = style.fg(theme.colour(Role::Directory)).add_modifier(Modifier::BOLD);
                }
                if at != self.cursor && marked {
                    style = style.fg(theme.colour(Role::Marked));
                }
                spans.push(Span::styled(" ".repeat(if slot == 0 { 0 } else { GAP }), style));
                spans.push(Span::styled(pad(cut(&text, false, wide), wide, column.right()), style));
            }
            lines.push(Line::from(spans));
        }
        // the whole path is under the entries, since a name may be cut
        let foot = match self.under_cursor() {
            Some(Chosen::Object { path, .. } | Chosen::Directory { path, .. }) => cut_start(&path, width),
            None if self.state == ListingState::Done => "there are no objects here".to_owned(),
            None => String::new(),
        };
        // kept at the foot of the pane, however few entries there are
        lines.resize(self.height + 2, Line::default());
        lines.push(Line::styled(foot, theme.fg(Role::Muted)));
        lines.extend(progress.map(|progress| Line::styled(progress, theme.fg(Role::Muted))));
        let block = Block::default()
            .borders(Borders::ALL)
            .title(title.to_owned())
            .border_style(theme.fg(border));
        frame.render_widget(Paragraph::new(lines).block(block), area);
    }

    /// The line that says which directory is shown, what is under it, and what is not known of it yet
    ///
    /// # Arguments
    ///
    /// * `width` - The width there is for it
    /// * `theme` - What it is drawn in
    fn place(&self, width: usize, theme: &Theme) -> Line<'static> {
        let (objects, bytes) = self.totals();
        let totals = format!("  {}, {}", counted(objects), human_bytes(bytes));
        let incomplete = self.incomplete().map_or_else(String::new, |why| format!("  {why}"));
        // the path gives way to what is said of it, its end being the part that tells it
        // what is marked may be in another directory, so it is always said
        let marked = self.marked().map_or_else(String::new, |(objects, bytes)| {
            format!("  {} marked, {}", counted(objects), human_bytes(bytes))
        });
        let left = width.saturating_sub(totals.width() + marked.width() + incomplete.width());
        let path = cut_start(&format!("{}/{}", self.name, self.directory()), left);
        Line::from(vec![
            Span::styled(path, theme.fg(Role::Text).add_modifier(Modifier::BOLD)),
            Span::styled(totals, theme.fg(Role::Muted)),
            Span::styled(marked, theme.fg(Role::Marked).add_modifier(Modifier::BOLD)),
            Span::styled(incomplete, theme.fg(Role::Warning)),
        ])
    }
}

/// A count of objects as it is drawn
///
/// # Arguments
///
/// * `objects` - How many there are
pub(crate) fn counted(objects: u64) -> String {
    match objects {
        1 => "1 object".to_owned(),
        objects => format!("{objects} objects"),
    }
}

/// A time as it is drawn, in UTC to the second
///
/// # Arguments
///
/// * `ms` - The time, in milliseconds since the Unix epoch
pub(super) fn time(ms: u64) -> String {
    // a time past what the system can hold is no time an object was changed at
    match UNIX_EPOCH.checked_add(Duration::from_millis(ms)) {
        Some(time) => rfc3339(time).replace('T', " ").replace('Z', ""),
        None => String::new(),
    }
}

/// Cut a path to a width from its start, an ellipsis in place of what was left out
///
/// # Arguments
///
/// * `path` - The path
/// * `width` - The width to cut it to
pub(crate) fn cut_start(path: &str, width: usize) -> String {
    // its control characters are drawn as their pictures first, as a name's are
    let path = cut(path, false, usize::MAX);
    if path.width() <= width {
        return path;
    }
    // take characters off its end until there is room for the ellipsis alone
    let mut used = 1;
    let mut from = path.len();
    for (at, next) in path.char_indices().rev() {
        used += next.width().unwrap_or(0);
        if used > width {
            break;
        }
        from = at;
    }
    format!("…{}", &path[from..])
}

#[cfg(test)]
mod tests {
    use super::*;

    /// An object as a listing describes it
    ///
    /// # Arguments
    ///
    /// * `path` - Its path
    /// * `size` - Its length, and when it was last changed
    fn listed(path: &str, size: u64) -> ListedObject {
        ListedObject {
            path: path.to_owned(),
            object: 7,
            content_version: 1,
            size,
            created_ms: 1,
            modified_ms: size,
            content_type: String::new(),
        }
    }

    /// The names of the entries shown, in the order they are drawn
    ///
    /// # Arguments
    ///
    /// * `browser` - The tree
    fn names(browser: &Browser) -> Vec<String> {
        browser.order.iter().map(|entry| browser.text(*entry, SortBy::Name).0).collect()
    }

    /// A tree is what a listing of what is left would have made it, whatever went and landed at once
    #[test]
    fn a_batch_of_changes_leaves_the_tree_a_listing_would() {
        let mut browser = Browser::new(BucketId(1), "Posters");
        let objects = [("a", 1), ("b", 2), ("c", 3), ("d", 4), ("in/x", 50), ("in/y", 60), ("in/deep/z", 70), ("out/w", 9)];
        browser.add(objects.map(|(path, size)| listed(path, size)).into());
        assert_eq!(names(&browser), ["in/", "out/", "a", "b", "c", "d"]);
        // `out/`, `b` and `d` are marked, and the cursor is on `c`
        for (line, marked) in [(1, true), (3, true), (5, true), (4, false)] {
            browser.cursor = line;
            browser.placed = true;
            if marked {
                browser.act(Action::ToggleMark);
            }
        }
        browser.cursor = 4;
        assert_eq!(browser.marked(), Some((3, 15)));
        let gone = |path: &str| Change::Gone(path.to_owned());
        browser.change(vec![
            gone("a"),
            gone("b"),
            gone("in/x"),
            gone("in/deep/z"),
            // gone, then there again
            gone("out/w"),
            Change::Landed(listed("out/w", 5)),
            // there, then gone again
            Change::Landed(listed("e", 100)),
            gone("e"),
            // and what the tree never had
            gone("never/there"),
        ]);
        assert_eq!(names(&browser), ["in/", "out/", "c", "d"]);
        assert_eq!(browser.under_cursor(), Some(Chosen::Object { path: "c".to_owned(), size: 3 }));
        assert_eq!(browser.totals(), (4, 72));
        // the latest change is of what is left
        assert_eq!(browser.tree.directories[ROOT].modified_ms, 60);
        assert_eq!(browser.marked().map(|(objects, _)| objects), Some(1), "`d` alone is marked still");
        // the entry the cursor is on goes, so it is on the one that took its line, and then on the last there is
        browser.change(vec![gone("c")]);
        assert_eq!(browser.under_cursor(), Some(Chosen::Object { path: "d".to_owned(), size: 4 }));
        browser.change(vec![gone("d")]);
        assert!(matches!(browser.under_cursor(), Some(Chosen::Directory { path, .. }) if path == "out/"));
    }

    /// A directory leaves the tree with its last object, though it is the one shown, and comes back with its next
    #[test]
    fn an_emptied_directory_leaves_the_tree() {
        let mut browser = Browser::new(BucketId(1), "Posters");
        browser.add(vec![listed("a/b/c", 1), listed("a/b/d", 2), listed("e", 3)]);
        browser.act(Action::OpenDirectory);
        browser.act(Action::OpenDirectory);
        assert_eq!(browser.directory(), "a/b/");
        browser.change(vec![Change::Gone("a/b/c".to_owned()), Change::Gone("a/b/d".to_owned())]);
        assert_eq!((browser.directory().as_str(), browser.under_cursor()), ("a/b/", None));
        browser.act(Action::LeaveDirectory);
        browser.act(Action::LeaveDirectory);
        assert_eq!(names(&browser), ["e"]);
        browser.change(vec![Change::Landed(listed("a/b/f", 9))]);
        assert_eq!(names(&browser), ["a/", "e"]);
        assert_eq!(browser.totals(), (2, 12));
    }

    /// What is picked from a tree that was not read whole is its own objects, and the directories to list for the rest
    #[test]
    fn a_directory_of_an_incomplete_tree_is_listed_for() {
        let mut browser = Browser::new(BucketId(1), "Posters");
        browser.add(vec![listed("a/b", 1), listed("c", 2)]);
        browser.act(Action::ToggleMark);
        browser.act(Action::ToggleMark);
        let picked = browser.picked().expect("both are marked");
        assert!(picked.pages() && picked.objects.len() == 2);
        let wanted = picked.wanted();
        assert_eq!(wanted.objects, [PickedObject { path: "c".to_owned(), size: 2 }]);
        assert_eq!(wanted.directories, ["a/"]);
        // with every object known there is nothing to list for
        browser.state = ListingState::Done;
        let wanted = browser.picked().expect("both are marked").wanted();
        assert_eq!((wanted.objects.len(), wanted.directories.len()), (2, 0));
        // nor is there for an object alone
        browser.state = ListingState::Paused;
        browser.act(Action::DropMarks);
        assert!(browser.picked().is_some_and(|picked| picked.one && !picked.pages()));
    }
}
