//! Where a query goes and where a scan's pages came from: the pane beside a grid's rows, and what an `EXPLAIN` answers
//!
//! A route is read from the topology the client holds, with nothing sent ([`Shoal::route_of`]). It is where the query
//! *would be* sent: no answer names the node that gave it, so none is said to have.
//!
//! [`Shoal::route_of`]: shoal::client::Shoal::route_of

use ratatui::{
    Frame,
    layout::Rect,
    style::{Modifier, Style},
    text::{Line, Span},
    widgets::{Block, Borders, Paragraph},
};
use shoal::client::{QueryPath, TabletPath};
use shoal::shared::identity::NodeId;
use shoal::shared::placement::{TABLET_COUNT, tablet_of};
use shoal::traits::{QuerySupport, ShoalQuerySupport};

use super::grid::{cut};
use super::laid::fold_words;
use super::progress::{BETWEEN, NodeRead, PageLine, Progress, bodies, count, grouped};
use super::running;
use crate::session::Session;
use crate::theme::{Role, Theme};

/// The most keys of one query whose tablets are drawn, the rest counted
const MOST_KEYS: usize = 8;

/// Why a query would be sent nowhere in particular
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Unrouted {
    /// Its node is in no cluster
    Standalone,
    /// The client was told of no topology yet
    Untold,
    /// The client was made to send through its endpoints, whatever the topology says
    Endpoints,
}

/// Where a query would be sent
#[derive(Debug, Clone)]
pub(super) struct Routed {
    /// The query as it is written
    statement: String,
    /// Whether it writes
    writes: bool,
    /// The partitions it names, as their hashes
    keys: Vec<u64>,
    /// What the client's topology says of it, or why it says nothing
    path: Result<QueryPath, Unrouted>,
    /// The one member the session sends everything to, if it is pinned to one
    pinned: Option<String>,
}

impl Routed {
    /// Look a query's route up, sending nothing
    ///
    /// # Arguments
    ///
    /// * `session` - The session it would be sent through, whose level and pin it would be sent by
    /// * `statement` - The query as it is written
    /// * `query` - The query
    pub(super) fn of<S: QuerySupport>(session: &Session<S>, statement: String, query: &S::QueryKinds) -> Self {
        let shoal = session.routed();
        let path = shoal.route_of(query, session.reads.level).ok_or_else(|| match shoal.topology() {
            None => Unrouted::Untold,
            Some(topology) if topology.placement.is_empty() => Unrouted::Standalone,
            Some(_) => Unrouted::Endpoints,
        });
        let pinned = session.pinned_to().map(str::to_owned);
        Routed { statement, writes: query.is_write(), keys: query.route_keys().to_vec(), path, pinned }
    }

    /// The lines that say it
    ///
    /// # Arguments
    ///
    /// * `theme` - What it is drawn in
    pub(super) fn lines(&self, theme: &Theme) -> Vec<Line<'static>> {
        let mut lines = vec![Line::styled(self.statement.clone(), theme.fg(Role::Text)), self.sent(theme)];
        match &self.path {
            Ok(path) => {
                for held in path.tablets.iter().take(MOST_KEYS) {
                    lines.push(Line::default());
                    lines.extend(tablet_lines(held, theme));
                }
            }
            // the tablet is the key's alone, whatever serves it
            Err(_) => lines.extend(self.keys.iter().take(MOST_KEYS).map(|key| heading(tablet_of(*key), None, theme))),
        }
        if let Some(more) = self.keys.len().checked_sub(MOST_KEYS).filter(|more| *more > 0) {
            lines.push(Line::styled(format!("and {} more", count(more as u64, "key")), theme.fg(Role::Muted)));
        }
        if let Ok(path) = &self.path {
            lines.push(Line::default());
            lines.push(Line::styled(format!("by the client's topology {}, nothing was sent", grouped(path.version)), theme.fg(Role::Muted)));
        }
        lines
    }

    /// The line that says which member it would be sent to, and why
    ///
    /// # Arguments
    ///
    /// * `theme` - What it is drawn in
    fn sent(&self, theme: &Theme) -> Line<'static> {
        let to = |member: String, why: &str| {
            Line::from(vec![
                Span::raw("would be sent to "),
                Span::styled(member, theme.fg(Role::Header).add_modifier(Modifier::BOLD)),
                Span::raw(format!(", {why}")),
            ])
        };
        // a pin is over whatever the topology says
        if let Some(pinned) = &self.pinned {
            return to(pinned.clone(), "the member SET NODE names");
        }
        let path = match &self.path {
            Ok(path) => path,
            Err(Unrouted::Standalone) => return Line::raw("would be sent to this node, which is in no cluster"),
            Err(Unrouted::Untold) => return Line::raw("this client has been told of no topology yet"),
            Err(Unrouted::Endpoints) => return Line::raw("would be sent to an endpoint this client was given, which routes it"),
        };
        let Some(target) = path.target else {
            return Line::raw("would be sent to an endpoint this client was given: no member that serves it can be reached");
        };
        let holds = |held: &TabletPath| held.copies.iter().any(|copy| copy.node == target);
        let why = match path.leader_bound {
            true if path.tablets.iter().all(|held| held.leader == Some(target)) => match self.writes {
                true => "which leads its group, as a write needs",
                false => "which leads its group, as a read at QUORUM needs",
            },
            true if path.tablets.len() > 1 => "which leads the most of its keys' groups, and asks the others for the rest",
            true => "which holds a copy: its group's leader cannot be reached",
            false if path.tablets.iter().all(holds) => "which holds a copy, as a read at ONE needs",
            false => "which holds the most of its keys, and asks the others for the rest",
        };
        to(named(path, target), why)
    }
}

/// How a node is written: the address clients reach it at, or its id where none is known
///
/// # Arguments
///
/// * `path` - The path that names it
/// * `node` - The node
fn named(path: &QueryPath, node: NodeId) -> String {
    let copies = path.tablets.iter().flat_map(|held| &held.copies);
    copies.filter(|copy| copy.node == node).find_map(|copy| copy.client.clone()).unwrap_or_else(|| node.to_string())
}

/// The line over a tablet's copies
///
/// # Arguments
///
/// * `tablet` - The tablet
/// * `held` - What serves it, on a cluster
/// * `theme` - What it is drawn in
fn heading(tablet: usize, held: Option<&TabletPath>, theme: &Theme) -> Line<'static> {
    let mut line = Line::styled(format!("tablet {tablet}"), Style::default().add_modifier(Modifier::BOLD));
    line.push_span(Span::styled(format!(" of {}", grouped(TABLET_COUNT as u64)), theme.fg(Role::Muted)));
    if let Some(group) = held.and_then(|held| held.group) {
        line.push_span(Span::styled(format!("{BETWEEN}group {group}"), theme.fg(Role::Muted)));
    }
    line
}

/// The lines that say what serves a tablet: each of its copies, and which of them leads
///
/// # Arguments
///
/// * `held` - What serves it
/// * `theme` - What it is drawn in
fn tablet_lines(held: &TabletPath, theme: &Theme) -> Vec<Line<'static>> {
    let mut lines = vec![heading(usize::from(held.tablet), Some(held), theme)];
    for copy in &held.copies {
        let mut line = Line::raw(format!("  {}", copy.client.clone().unwrap_or_else(|| copy.node.to_string())));
        line.push_span(Span::styled(format!("{BETWEEN}slot {}", copy.slot), theme.fg(Role::Muted)));
        if held.leader == Some(copy.node) {
            let said = if held.hinted { "leader, as a write was told" } else { "leader" };
            line.push_span(Span::styled(format!("{BETWEEN}{said}"), theme.fg(Role::Success)));
        }
        let trouble = theme.fg(Role::Error);
        if !copy.up {
            line.push_span(Span::styled(format!("{BETWEEN}down"), trouble));
        }
        if copy.quarantined {
            line.push_span(Span::styled(format!("{BETWEEN}quarantined"), trouble));
        }
        lines.push(line);
    }
    lines
}

/// The two lines that say what came of a scan from one member
///
/// # Arguments
///
/// * `read` - What came from it
/// * `theme` - What it is drawn in
fn member_lines(read: &NodeRead, theme: &Theme) -> [Line<'static>; 2] {
    let figures = [
        Some(count(read.pages, "page")),
        Some(count(read.rows, "row")),
        bodies(read.bytes),
        Some(count(read.tablets, "tablet")),
        Some(running::took(read.took())),
        Some(format!("slowest {}", running::took(read.slowest))),
    ];
    let figures: Vec<String> = figures.into_iter().flatten().collect();
    [Line::raw(format!("  {}", read.node)), Line::styled(format!("    {}", figures.join(BETWEEN)), theme.fg(Role::Muted))]
}

/// The line that says what one page was
///
/// # Arguments
///
/// * `page` - The page
/// * `node` - The node it came from
/// * `width` - The columns there are for it, past which its tablets are cut
/// * `theme` - What it is drawn in
fn page_line(page: &PageLine, node: &str, width: usize, theme: &Theme) -> Line<'static> {
    let mut line = Line::styled(format!("  #{} ", page.number), theme.fg(Role::Muted));
    // what is most looked for is first, since a narrow pane cuts the rest
    let figures = [Some(running::took(page.took)), Some(count(page.rows, "row")), bodies(page.bytes), Some(node.to_owned())];
    let figures: Vec<String> = figures.into_iter().flatten().collect();
    line.push_span(Span::raw(figures.join(BETWEEN)));
    let tablets = match page.tablets {
        Some((first, last)) if first == last => format!("{BETWEEN}tablet {first}"),
        Some((first, last)) => format!("{BETWEEN}tablets {first} to {last}"),
        None => String::new(),
    };
    // a number cut with nothing said would be read as another
    let room = width.saturating_sub(line.width());
    if room > 0 {
        line.push_span(Span::styled(cut(&tablets, false, room), theme.fg(Role::Muted)));
    }
    line
}

/// A line folded after its words to a width, each part of it in the style it had
///
/// # Arguments
///
/// * `line` - The line
/// * `width` - The width, of one column at least
pub(super) fn folded(line: &Line<'static>, width: usize) -> Vec<Line<'static>> {
    if line.width() <= width {
        return vec![line.clone()];
    }
    let folds = fold_words(&line.to_string(), width, width);
    let part = |(from, to): (usize, usize)| {
        let mut spans = Vec::new();
        let mut begins = 0;
        for span in &line.spans {
            // as much of the span as is on this line
            let (first, last) = (from.max(begins), to.min(begins + span.content.len()));
            if first < last {
                spans.push(Span::styled(span.content[first - begins..last - begins].to_owned(), span.style));
            }
            begins += span.content.len();
        }
        Line::from(spans).style(line.style)
    };
    folds.into_iter().map(part).collect()
}

/// The pane that shows where the row under a grid's cursor is held, and where the grid's pages came from
#[derive(Debug, Clone, Default)]
pub(super) struct RoutePane {
    /// The route of the cursor's row, or why it has none, looked up before each frame
    pub(super) routed: Option<Result<Routed, String>>,
    /// How many lines down it is scrolled
    scroll: usize,
    /// How many lines the last frame had room for
    height: usize,
    /// Where it was drawn last
    pub(super) area: Rect,
}

impl RoutePane {
    /// Scroll the pane, held to its last line as it is drawn
    ///
    /// # Arguments
    ///
    /// * `down` - The lines to scroll down by, or up if negative
    pub(super) fn scroll(&mut self, down: isize) {
        self.scroll = self.scroll.saturating_add_signed(down);
    }

    /// Half a screen of the pane, in lines
    pub(super) fn half(&self) -> usize {
        (self.height / 2).max(1)
    }

    /// Draw the route, then the pages by member, then the latest pages with the newest first
    ///
    /// # Arguments
    ///
    /// * `frame` - The frame to draw to
    /// * `area` - The pane to draw in
    /// * `progress` - The pages the rows came in, if they came in any
    /// * `border` - What the pane's border is drawn as
    /// * `theme` - What it is drawn in
    pub(super) fn draw(&mut self, frame: &mut Frame, area: Rect, progress: &Progress, border: Role, theme: &Theme) {
        self.area = area;
        let width = usize::from(area.width.saturating_sub(2));
        // the border takes a line a side, and how far down it is one more
        self.height = usize::from(area.height.saturating_sub(3));
        let mut head = match &self.routed {
            Some(Ok(routed)) => routed.lines(theme),
            Some(Err(why)) => vec![Line::styled(why.clone(), theme.fg(Role::Muted))],
            None => Vec::new(),
        };
        let bold = Style::default().add_modifier(Modifier::BOLD);
        let nodes = progress.nodes();
        if !nodes.is_empty() {
            head.push(Line::default());
            head.push(Line::styled("pages by member", bold));
            head.extend(nodes.iter().flat_map(|read| member_lines(read, theme)));
            head.push(Line::default());
            let latest = progress.latest().len() as u64;
            let said = match latest == progress.pages {
                true => "every page, the newest first".to_owned(),
                false => format!("the latest {}, the newest first", count(latest, "page")),
            };
            head.push(Line::styled(said, bold));
        }
        // a sentence longer than the pane goes on under itself, since the end of one is why
        let head: Vec<Line<'static>> = head.iter().flat_map(|line| folded(line, width.max(1))).collect();
        let total = head.len() + progress.latest().len();
        self.scroll = self.scroll.min(total.saturating_sub(self.height));
        // a page is only written out if it is on screen
        let past = self.scroll.saturating_sub(head.len());
        let mut lines: Vec<Line<'static>> = head.into_iter().skip(self.scroll).take(self.height).collect();
        let room = self.height - lines.len();
        let pages = progress.latest().iter().rev().skip(past).take(room);
        lines.extend(pages.map(|page| page_line(page, &nodes[page.node].node, width, theme)));
        let last = self.scroll + lines.len();
        let foot = match lines.len() < total {
            true => format!("lines {} to {last} of {total}", self.scroll + 1),
            false => count(total as u64, "line"),
        };
        lines.resize(self.height, Line::default());
        lines.push(Line::styled(foot, theme.fg(Role::Muted)));
        let block = Block::default().borders(Borders::ALL).title("Route").border_style(theme.fg(border));
        frame.render_widget(Paragraph::new(lines).block(block), area);
    }
}

/// What an `EXPLAIN` answers, as text
///
/// # Arguments
///
/// * `session` - The session its query would be sent through
/// * `statement` - The query as it is written
/// * `query` - The query
pub(crate) fn explained<S: QuerySupport>(session: &Session<S>, statement: &str, query: &S::QueryKinds) -> String {
    // a statement of several lines is said in one
    let statement = statement.split_whitespace().collect::<Vec<_>>().join(" ");
    // the text alone is taken of them, so any theme does
    let lines = Routed::of(session, statement, query).lines(&Theme::default());
    lines.iter().map(ToString::to_string).collect::<Vec<_>>().join("\n")
}
