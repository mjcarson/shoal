//! What the cluster is running, as a tab lists it, and stopping one of them
//! ([F176](../../../../docs/src/features/running-operations.md))
//!
//! Every member's scans and split reads, the longest running first, read every other second while the tab is
//! shown. A stop is an operation like any other: previewed, sent by a second key, and refused in a read-only
//! session.
//!
//! # Invariants
//!
//! **The cursor is on an operation and not on a row's number**, since each read moves the rows: the one under it
//! stays under it, and once that has ended the cursor is on whatever took its place.
//!
//! **What is stopped is what was previewed**, whatever the reads since say of it.

use ratatui::{
    Frame,
    layout::Rect,
    text::Line,
    widgets::{Block, Paragraph},
};
use shoal::client::running::{ClusterOp, ClusterRunning, ClusterStop};
use shoal::shared::identity::NodeId;
use shoal::shared::protocol::running::{RunningId, RunningKind, RunningProgress};
use shoaladm::wizard::view::human_bytes;
use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::{Duration, Instant};
use tokio::sync::watch;

use super::grid::{cut, pad};
use super::progress::{count, grouped};
use super::route::folded;
use super::running::time;
use super::stats_view::Shown;
use super::upload::named;
use crate::guard::{self, Access, Refused, Step, WriteKind};
use crate::keymap::Action;
use crate::theme::{Role, Theme};

/// The heads of the columns
const HEADS: [&str; 8] = ["kind", "on", "for", "running", "now", "progress", "read", "members"];

/// The columns drawn against their right, which are the times
const RIGHT: [bool; 8] = [false, false, false, true, false, false, false, false];

/// The most members a row names before it counts them
const NAMED: usize = 2;

/// The keys the tab names, as the keymap writes them
#[derive(Debug, Clone, Default)]
pub struct RunningKeys {
    /// The key that sends it
    pub send: Option<String>,
    /// The key that forgets it
    pub forget: Option<String>,
}

/// An operation to stop, as it is held and shown
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Target {
    /// What names it
    pub id: RunningId,
    /// Whose it is, which another's operation of the same id is told from it by
    principal: Option<String>,
    /// What it is, as a line says it
    pub said: String,
}

/// What the cluster is running, and the operation about to be stopped
#[derive(Debug, Clone)]
pub struct RunningView {
    /// The last list read, and when it was
    list: Option<(ClusterRunning, Instant)>,
    /// Why the last read came to nothing, if it did
    trouble: Option<String>,
    /// The operation under the cursor
    cursor: Option<(RunningId, Option<String>)>,
    /// The row it was on, where the cursor goes once it has ended
    at: usize,
    /// The first row drawn
    top: usize,
    /// How many rows were drawn, which a page moves by
    rows: usize,
    /// The operation previewed, held by the write guard
    held: Option<Target>,
    /// What the last stop came to, and what that is drawn as
    said: Option<(Role, String)>,
    /// What the deployment called each member
    names: BTreeMap<NodeId, String>,
    /// The keys this names
    keys: RunningKeys,
    /// Whether it is shown, held by every copy of the tab
    shown: Arc<Shown>,
}

impl RunningView {
    /// A view with nothing read yet, and what tells its reader whether it is shown
    ///
    /// # Arguments
    ///
    /// * `names` - What the deployment called each member
    /// * `keys` - The keys to name
    pub fn new(names: BTreeMap<NodeId, String>, keys: RunningKeys) -> (Self, watch::Receiver<bool>) {
        let (shown, watching) = Shown::new();
        let view = Self {
            list: None,
            trouble: None,
            cursor: None,
            at: 0,
            top: 0,
            rows: 1,
            held: None,
            said: None,
            names,
            keys,
            shown: Arc::new(shown),
        };
        (view, watching)
    }

    /// Say whether the view is on screen, since it is read only while it is
    ///
    /// # Arguments
    ///
    /// * `shown` - Whether it is
    pub fn show(&self, shown: bool) {
        self.shown.show(shown);
    }

    /// The operations listed
    fn operations(&self) -> &[ClusterOp] {
        self.list.as_ref().map_or(&[], |(list, _)| &list.operations)
    }

    /// Take what a read came to, the last list kept under a read that failed
    ///
    /// # Arguments
    ///
    /// * `answer` - What is running, or why that is not known
    pub fn observe(&mut self, answer: Result<ClusterRunning, String>) {
        match answer {
            Ok(list) => {
                self.list = Some((list, Instant::now()));
                self.trouble = None;
                self.settle();
            }
            Err(why) => self.trouble = Some(why),
        }
    }

    /// Put the cursor on its operation, or on what is where that was once it has ended
    fn settle(&mut self) {
        let place = self.operations().iter().position(|seen| {
            self.cursor.as_ref().is_some_and(|(id, principal)| *id == seen.op.id && *principal == seen.op.principal)
        });
        self.go_to(place.unwrap_or(self.at));
    }

    /// Move the cursor to a row, held to the last
    ///
    /// # Arguments
    ///
    /// * `row` - The row
    fn go_to(&mut self, row: usize) {
        self.at = row.min(self.operations().len().saturating_sub(1));
        self.cursor = self.operations().get(self.at).map(|seen| (seen.op.id, seen.op.principal.clone()));
    }

    /// Move the cursor by some rows
    ///
    /// # Arguments
    ///
    /// * `down` - The rows to move down by, or up if negative
    pub fn scroll(&mut self, down: isize) {
        // the list is under the preview, so it is not moved over
        if self.held.is_none() {
            self.go_to(self.at.saturating_add_signed(down));
        }
    }

    /// Move over the list, returning whether an action is a move
    ///
    /// # Arguments
    ///
    /// * `action` - The action
    pub fn act(&mut self, action: Action) -> bool {
        let page = isize::try_from(self.rows).unwrap_or(isize::MAX);
        match action {
            Action::MoveDown => self.scroll(1),
            Action::MoveUp => self.scroll(-1),
            Action::PageDown => self.scroll(page),
            Action::PageUp => self.scroll(-page),
            Action::GoToStart => self.scroll(isize::MIN),
            Action::GoToEnd => self.scroll(isize::MAX),
            _ => return false,
        }
        true
    }

    /// Whether a stop is previewed
    #[must_use]
    pub fn previewing(&self) -> bool {
        self.held.is_some()
    }

    /// Whether there is an operation under the cursor to stop
    #[must_use]
    pub fn has_target(&self) -> bool {
        self.cursor.is_some()
    }

    /// Forget the stop previewed
    pub fn forget(&mut self) {
        self.held = None;
    }

    /// Preview stopping the operation under the cursor, or say why a read-only session may not
    ///
    /// # Arguments
    ///
    /// * `access` - Whether the session may write
    pub fn ask_stop(&mut self, access: &Access) {
        self.said = None;
        let Some(seen) = self.operations().get(self.at) else { return };
        let target = Target {
            id: seen.op.id,
            principal: seen.op.principal.clone(),
            said: described(seen),
        };
        // one previewed before is replaced, and never sent by this
        self.held = None;
        if let Err(refused) = guard::enter(access, WriteKind::Operation, &mut self.held, target) {
            self.refuse(&refused);
        }
    }

    /// Enter the stop previewed again, handing it back to be sent
    ///
    /// # Arguments
    ///
    /// * `access` - Whether the session may write
    pub fn enter(&mut self, access: &Access) -> Option<Target> {
        let target = self.held.clone()?;
        match guard::enter(access, WriteKind::Operation, &mut self.held, target) {
            Ok(Step::Send(target)) => {
                self.said = Some((Role::Muted, format!("stopping the {}…", target.said)));
                Some(target)
            }
            Ok(Step::Previewed) => None,
            Err(refused) => {
                self.refuse(&refused);
                None
            }
        }
    }

    /// Say that a read-only session refused a stop
    ///
    /// # Arguments
    ///
    /// * `refused` - The refusal
    fn refuse(&mut self, refused: &Refused) {
        self.said = Some((Role::Error, refused.to_string()));
    }

    /// Take what a stop came to
    ///
    /// # Arguments
    ///
    /// * `target` - What was to be stopped
    /// * `outcome` - What came of it, or why it was not sent
    pub fn stopped(&mut self, target: &Target, outcome: Result<ClusterStop, String>) {
        let what = &target.said;
        self.said = Some(match outcome {
            // a member not asked may go on serving a scan, so that is said before anything else is
            Ok(stop) if !stop.unreached.is_empty() => {
                let members = self.members(stop.unreached.iter().map(|(node, _)| *node));
                let found = if stop.found { "stopped" } else { "not found" };
                (Role::Warning, format!("{found} but on {members}, which did not answer and may still run it: the {what}"))
            }
            Ok(stop) if stop.found => (Role::Success, format!("stopped the {what}")),
            Ok(_) => (Role::Warning, format!("nothing to stop, it had ended: the {what}")),
            Err(why) => (Role::Error, format!("the {what} was not stopped: {why}")),
        });
        // it is off the list at once, and back with the next read if it is not gone
        if let Some((list, _)) = &mut self.list {
            list.operations.retain(|seen| seen.op.id != target.id || seen.op.principal != target.principal);
        }
        self.settle();
    }

    /// What some members are called, or how many there are of more than a few
    ///
    /// # Arguments
    ///
    /// * `nodes` - The members
    fn members(&self, nodes: impl ExactSizeIterator<Item = NodeId>) -> String {
        if nodes.len() > NAMED {
            return count(nodes.len() as u64, "member");
        }
        let called = |node: NodeId| match self.names.get(&node) {
            Some(name) => name.clone(),
            // a standalone node has no identity to be called by
            None if node.0.is_nil() => "this node".to_owned(),
            None => node.0.to_string().chars().take(8).collect(),
        };
        nodes.map(called).collect::<Vec<_>>().join(", ")
    }

    /// What each column says of an operation
    ///
    /// # Arguments
    ///
    /// * `seen` - The operation
    /// * `since` - How long ago the list was read, which its times have moved on by
    fn cells(&self, seen: &ClusterOp, since: Duration) -> [String; 8] {
        let op = &seen.op;
        let (now, progress, read) = match op.progress {
            RunningProgress::Pages { answered, reading, rows, bytes, tablets_left, tablets_asked } => {
                let now = match reading {
                    0 => format!("idle {}", time(Duration::from_millis(op.idle_ms) + since)),
                    pages => format!("reading {}", count(u64::from(pages), "page")),
                };
                // an aggregate hands out its answer and no rows, and a listing's rows are objects
                let unit = if op.kind == RunningKind::Listing { "object" } else { "row" };
                let read = format!("{}, {}", count(rows, unit), human_bytes(bytes));
                let done = tablets_asked.saturating_sub(tablets_left);
                let progress = format!("{} of {} tablets", grouped(done.into()), grouped(tablets_asked.into()));
                (now, progress, format!("{}, {read}", count(answered, "page")))
            }
            RunningProgress::Shares { arrived, owed } => {
                ("waiting".to_owned(), format!("{arrived} of {}", count(owed.into(), "share")), String::new())
            }
        };
        [
            op.kind.name().to_owned(),
            op.on.clone(),
            op.principal.clone().unwrap_or_else(|| "anyone".to_owned()),
            time(Duration::from_millis(op.age_ms) + since),
            now,
            progress,
            read,
            self.members(seen.nodes.iter().copied()),
        ]
    }

    /// What is said under the list: the last stop, and whatever the list is missing
    ///
    /// # Arguments
    ///
    /// * `width` - The width its lines are folded to
    /// * `theme` - What it is drawn in
    fn foot(&self, width: usize, theme: &Theme) -> Vec<Line<'static>> {
        let mut lines = Vec::new();
        if let Some((role, said)) = &self.said {
            lines.push(Line::styled(said.clone(), theme.fg(*role)));
        }
        let mut warn = |said: String| lines.push(Line::styled(said, theme.fg(Role::Warning)));
        if let (Some((_, at)), Some(why)) = (&self.list, &self.trouble) {
            warn(format!("as of {} ago, the last read failed: {why}", time(at.elapsed())));
        }
        // a list never read is missing nothing that can be named
        let missing = self.list.as_ref().map(|(list, _)| list);
        for (node, why) in missing.iter().flat_map(|list| &list.unreached) {
            warn(format!("not known of {}: {why}", self.members([*node].into_iter())));
        }
        if let Some(list) = missing.filter(|list| !list.silent_shards.is_empty()) {
            let shards = count(list.silent_shards.len() as u64, "shard");
            warn(format!("{shards} did not answer in time, whose split reads are not listed"));
        }
        if let Some(list) = missing.filter(|list| list.left_out > 0) {
            warn(format!("{} more not listed", grouped(list.left_out)));
        }
        fold(&lines, width)
    }

    /// The lines of a stop previewed
    ///
    /// # Arguments
    ///
    /// * `target` - What is to be stopped
    /// * `theme` - What they are drawn in
    fn preview(&self, target: &Target, theme: &Theme) -> Vec<Line<'static>> {
        let kept = match target.id {
            RunningId::Scan(_) => "its client is told that it was stopped, and its pages are refused for ten minutes, resumed or not",
            RunningId::Read { .. } => "its client is told that it was stopped, with every other read it sent in the same bundle",
        };
        vec![
            Line::from(format!(
                "--- preview: {} stops it, {} forgets ---",
                named(self.keys.send.as_ref(), "send_previewed"),
                named(self.keys.forget.as_ref(), "forget_preview")
            )),
            Line::default(),
            Line::from(format!("stop the {}", target.said)),
            Line::styled(kept, theme.fg(Role::Muted)),
        ]
    }

    /// Draw the list inside a border, or the stop previewed over it
    ///
    /// # Arguments
    ///
    /// * `frame` - The frame to draw to
    /// * `area` - The pane to draw in
    /// * `border` - What its border is drawn as
    /// * `theme` - What it is drawn in
    pub fn draw(&mut self, frame: &mut Frame, area: Rect, border: Role, theme: &Theme) {
        let title = match &self.list {
            Some((list, _)) => format!("Running ({})", list.operations.len()),
            None => "Running".to_owned(),
        };
        let block = Block::bordered().title(title).border_style(theme.fg(border));
        let inner = block.inner(area);
        frame.render_widget(block, area);
        let width = usize::from(inner.width);
        let mut lines = match (&self.held, &self.list, &self.trouble) {
            (Some(target), _, _) => fold(&self.preview(target, theme), width),
            (None, None, None) => vec![Line::styled("reading what is running…", theme.fg(Role::Muted))],
            (None, None, Some(why)) => {
                fold(&[Line::styled(format!("what is running is not known: {why}"), theme.fg(Role::Error))], width)
            }
            (None, Some((list, at)), _) => {
                let (list, since) = (list.clone(), at.elapsed());
                self.table(&list, since, usize::from(inner.height), width, theme)
            }
        };
        if self.held.is_none() {
            lines.extend(self.foot(width, theme));
        }
        frame.render_widget(Paragraph::new(lines).style(theme.fg(Role::Text)), inner);
    }

    /// The lines of the list: its heads, then a row an operation, the cursor's always among them
    ///
    /// # Arguments
    ///
    /// * `list` - The list
    /// * `since` - How long ago it was read
    /// * `height` - The lines there are for it and its foot
    /// * `width` - The width of each
    /// * `theme` - What they are drawn in
    fn table(&mut self, list: &ClusterRunning, since: Duration, height: usize, width: usize, theme: &Theme) -> Vec<Line<'static>> {
        if list.operations.is_empty() {
            return vec![Line::styled("nothing is running", theme.fg(Role::Muted)), Line::default()];
        }
        // the heads, and a blank line between the rows and what is said under them
        self.rows = height.saturating_sub(self.foot(width, theme).len() + 2).max(1);
        self.top = self.top.min(self.at).max((self.at + 1).saturating_sub(self.rows));
        let rows = list.operations.iter().skip(self.top).take(self.rows).map(|seen| self.cells(seen, since));
        let rows: Vec<[String; 8]> = rows.collect();
        // each column is as wide as what is drawn of it
        let mut widths = HEADS.map(|head| head.chars().count());
        for row in &rows {
            for (width, cell) in widths.iter_mut().zip(row) {
                *width = (*width).max(cell.chars().count());
            }
        }
        let line = |cells: &[String; 8]| {
            let cells = cells.iter().zip(widths).zip(RIGHT);
            let cells = cells.map(|((cell, width), right)| pad(cell.clone(), width, right)).collect::<Vec<_>>();
            pad(cut(&cells.join("  "), false, width), width, false)
        };
        let mut lines = vec![Line::styled(line(&HEADS.map(str::to_owned)), theme.fg(Role::Header))];
        for (at, row) in rows.iter().enumerate() {
            let style = if self.top + at == self.at { theme.on(Role::OnCursor, Role::Cursor) } else { theme.fg(Role::Text) };
            lines.push(Line::styled(line(row), style));
        }
        lines.push(Line::default());
        lines
    }
}

/// Lines folded after their words to a width
///
/// # Arguments
///
/// * `lines` - The lines
/// * `width` - The width
fn fold(lines: &[Line<'static>], width: usize) -> Vec<Line<'static>> {
    lines.iter().flat_map(|line| folded(line, width.max(1))).collect()
}

/// What an operation is, as a line says it
///
/// # Arguments
///
/// * `seen` - The operation
fn described(seen: &ClusterOp) -> String {
    let op = &seen.op;
    let whose = op.principal.as_ref().map(|principal| format!(" for {principal}")).unwrap_or_default();
    format!("{} of {}{whose}, running {}", op.kind.name(), op.on, time(Duration::from_millis(op.age_ms)))
}
