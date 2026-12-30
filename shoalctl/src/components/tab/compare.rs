//! Two results matched row to row by their keys, for two panes to be scrolled together and what differs to be marked
//!
//! # Invariants
//!
//! **A line is not a place.** A place is of a row, as [`Grid`] says, and a line is of the screen. Two results matched have the same
//! lines, and one without a row the other has holds nothing on that line. So a line is turned into a place through a grid's
//! [`Side`], and the two are the same only where a grid has none.
//!
//! **A row is said to be in one result alone only where the other is whole.** One that is still being read, was stopped or let
//! rows go may have it all the same, so there it is said that nobody knows.
//!
//! **A side is of the rows as they were matched.** Whatever changes a row held or the order of them drops it, and the two are
//! matched again before the next frame.

use std::collections::{HashMap, HashSet, VecDeque};
use std::sync::Arc;

use super::grid::{End, Grid, Paging};
use super::progress::grouped;

/// What a row is beside the other result
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) enum Standing {
    /// The other has it, and every column they share is the same
    Same,
    /// The other has it, and these columns of it differ, by their places
    Differs(Vec<usize>),
    /// The other is whole and does not have it
    Alone,
    /// The other does not show it, and may have it: it is not whole
    Unknown,
}

impl Standing {
    /// What marks such a row beside its number, so that no mark is told by its colour alone
    pub(super) fn mark(&self) -> char {
        match self {
            Standing::Same => ' ',
            Standing::Differs(_) => '≠',
            Standing::Alone => '+',
            Standing::Unknown => '?',
        }
    }

    /// Whether such a row is a difference between the two, which one that may be in the other is not known to be
    fn is_difference(&self) -> bool {
        matches!(self, Standing::Differs(_) | Standing::Alone)
    }
}

/// A grid's half of two results matched to each other
#[derive(Debug, Clone)]
pub(super) struct Side {
    /// The number of each row held in the order they are drawn, none where that is the grid's own
    pub(super) order: Option<Vec<u64>>,
    /// The row on each line, counted from the first row held as places are, none where only the other result has one
    lines: Vec<Option<usize>>,
    /// The line of each row, counted as they are
    line_of: Vec<usize>,
    /// What each row held is beside the other result, by its number from the first held
    standings: Vec<Standing>,
    /// The lines with a difference on them, in either result, in order: this one has no row on some
    stops: Arc<[usize]>,
    /// Whether what differs is marked, rather than the two only being scrolled together
    pub(super) marks: bool,
}

impl Side {
    /// A side of a grid
    ///
    /// # Arguments
    ///
    /// * `order` - The number of each row in the order they are drawn, none where that is the grid's own
    /// * `lines` - The place of the row on each line, from none, if one is
    /// * `standings` - What each row is, by its number from the first held
    /// * `stops` - The lines with a difference on them, in either result
    /// * `marks` - Whether what differs is marked
    fn new(order: Option<Vec<u64>>, lines: Vec<Option<usize>>, standings: Vec<Standing>, stops: Arc<[usize]>, marks: bool) -> Self {
        // places go up by one from line to line, so the lines with a row are in the places' order
        let line_of = lines.iter().enumerate().filter_map(|(line, place)| place.map(|_| line)).collect();
        Side { order, lines, line_of, standings, stops, marks }
    }

    /// The nearest line under or over one with a difference on it, in either result, while that is marked
    ///
    /// # Arguments
    ///
    /// * `line` - The line, counted from none
    /// * `down` - Whether to look under it, rather than over it
    pub(super) fn next_stop(&self, line: usize, down: bool) -> Option<usize> {
        // nothing is a difference where nobody asked for them
        let stops = self.marks.then_some(&self.stops)?;
        let at = match down {
            true => stops.partition_point(|stop| *stop <= line),
            // the last of those before it
            false => stops.partition_point(|stop| *stop < line).checked_sub(1)?,
        };
        stops.get(at).copied()
    }

    /// How many lines the two results have
    pub(super) fn height(&self) -> usize {
        self.lines.len()
    }

    /// The place on a line, both counted from none, if the line has a row
    ///
    /// # Arguments
    ///
    /// * `line` - The line
    pub(super) fn place_on(&self, line: usize) -> Option<usize> {
        self.lines.get(line).copied().flatten()
    }

    /// The line of a place, both counted from none, the last there is for a place past the rows
    ///
    /// # Arguments
    ///
    /// * `place` - The place
    pub(super) fn line_of(&self, place: usize) -> usize {
        self.line_of.get(place).or(self.line_of.last()).copied().unwrap_or(0)
    }

    /// What a row is beside the other result, while that is marked
    ///
    /// # Arguments
    ///
    /// * `at` - The row's number, from the first held
    pub(super) fn standing(&self, at: usize) -> Option<&Standing> {
        self.standings.get(at).filter(|_| self.marks)
    }
}

/// Two results matched
#[derive(Debug, Clone)]
pub(super) struct Matched {
    /// The half of the one whose order both are drawn in
    pub(super) leader: Side,
    /// The other's
    pub(super) follower: Side,
    /// What the leader's differences come to, to be said under its rows
    pub(super) leader_said: String,
    /// The same, as it is seen from the follower
    pub(super) follower_said: String,
}

/// Whether every row an answer has is held, so that one it does not show is not in it
///
/// # Arguments
///
/// * `grid` - The answer's grid
/// * `paging` - Whether more rows will come
fn whole(grid: &Grid, paging: &Paging) -> bool {
    grid.dropped == 0 && matches!(paging, Paging::Whole | Paging::Ended(End::Done | End::Limit))
}

/// What tells a grid's rows from one another, by the places of its columns
///
/// # Errors
///
/// Why its rows cannot be told from one another.
///
/// # Arguments
///
/// * `grid` - The grid
pub(super) fn told_by(grid: &Grid) -> Result<Vec<usize>, String> {
    match (grid.is_total(), grid.is_grouped(), grid.key_columns()) {
        // a group is told by its value of each field, and one total is the only row there is
        (true, true, _) => Ok((0..grid.group_keys()).collect()),
        (true, false, _) => Ok(Vec::new()),
        (false, _, Some(key)) => Ok(key.to_vec()),
        (false, _, None) => Err("a result without every field of its rows' key has no rows to match".to_owned()),
    }
}

/// A row's values in the columns of its key
///
/// # Arguments
///
/// * `row` - The row, a value a column
/// * `key` - The places of the key's columns
pub(super) fn key_of<'a>(row: &'a [String], key: &[usize]) -> Vec<&'a str> {
    key.iter().map(|at| row.get(*at).map_or("", String::as_str)).collect()
}

/// The names of some of a grid's columns
///
/// # Arguments
///
/// * `grid` - The grid
/// * `columns` - The columns' places
fn names<'a>(grid: &'a Grid, columns: &[usize]) -> Vec<&'a str> {
    columns.iter().filter_map(|at| Some(grid.columns.get(*at)?.name.as_str())).collect()
}

/// What the rows of two grids are matched by: the places of the key's columns in each
///
/// # Errors
///
/// Why no row of one can be a row of the other.
///
/// # Arguments
///
/// * `one` - A grid
/// * `other` - The other
pub(super) fn comparable(one: &Grid, other: &Grid) -> Result<(Vec<usize>, Vec<usize>), String> {
    // a table's rows are only ever another result's of the same table
    if let (Some(mine), Some(theirs)) = (&one.table, &other.table)
        && mine != theirs
    {
        return Err(format!("rows of {mine} and rows of {theirs} have no key in common"));
    }
    let (keys, others) = (told_by(one)?, told_by(other)?);
    let kinds = |grid: &Grid| (grid.is_total(), grid.is_grouped(), grid.table.is_some());
    if kinds(one) != kinds(other) || names(one, &keys) != names(other, &others) {
        return Err("the two results are of different things, so no row of one is a row of the other".to_owned());
    }
    Ok((keys, others))
}

/// Say what two results' differences come to, as one of them sees it
///
/// # Arguments
///
/// * `here` - What each of its rows is
/// * `there` - What each of the other's is
/// * `unshared` - The columns only one of the two has
fn said(here: &[Standing], there: &[Standing], unshared: &[&str]) -> String {
    let count = |rows: &[Standing], which: fn(&Standing) -> bool| rows.iter().filter(|row| which(row)).count() as u64;
    let alone = |row: &Standing| *row == Standing::Alone;
    let unknown = |row: &Standing| *row == Standing::Unknown;
    let differ = count(here, |row| matches!(row, Standing::Differs(_)));
    let parts = [
        (count(here, alone), "only here"),
        (count(there, alone), "only there"),
        (differ, if differ == 1 { "differs" } else { "differ" }),
        (count(here, unknown), "not loaded there"),
        (count(there, unknown), "not loaded here"),
    ];
    let mut parts: Vec<String> =
        parts.iter().filter(|(rows, _)| *rows > 0).map(|(rows, what)| format!("{} {what}", grouped(*rows))).collect();
    if parts.is_empty() {
        parts.push("no difference".to_owned());
    }
    // what could not be compared is said, or no difference would claim too much
    if !unshared.is_empty() {
        parts.push(format!("{} in one alone", unshared.join(" and ")));
    }
    parts.join(", ")
}

impl Matched {
    /// Match two results' rows by their keys, in the order of one of them
    ///
    /// A row only the follower has goes under the row it is under in the follower's own order, or first where it is under none.
    ///
    /// # Errors
    ///
    /// Why no row of one can be a row of the other.
    ///
    /// # Arguments
    ///
    /// * `leader` - The one whose order both are drawn in, and whether more of its rows will come
    /// * `follower` - The other, and the same of it
    /// * `marks` - Whether what differs is to be marked
    pub(super) fn of(leader: (&Grid, &Paging), follower: (&Grid, &Paging), marks: bool) -> Result<Self, String> {
        let ((ours, our_paging), (theirs, their_paging)) = (leader, follower);
        let (our_key, their_key) = comparable(ours, theirs)?;
        // each column both have, but for the key, which is the same wherever a row is matched
        let shared: Vec<(usize, usize)> = ours
            .columns
            .iter()
            .enumerate()
            .filter(|(at, _)| !our_key.contains(at))
            .filter_map(|(at, column)| Some((at, theirs.columns.iter().position(|other| other.name == column.name)?)))
            .collect();
        let (mine, others): (HashSet<&str>, HashSet<&str>) =
            (ours.columns.iter().map(|it| it.name.as_str()).collect(), theirs.columns.iter().map(|it| it.name.as_str()).collect());
        let columns = ours.columns.iter().chain(&theirs.columns).map(|column| column.name.as_str());
        let unshared: Vec<&str> = columns.filter(|name| mine.contains(name) != others.contains(name)).collect();
        // the leader's rows by their keys, more than one under a key only where an answer repeats it
        let our_order: Vec<u64> = ours.own_order();
        let mut keyed: HashMap<Vec<&str>, VecDeque<usize>> = HashMap::with_capacity(our_order.len());
        for (place, number) in our_order.iter().enumerate() {
            if let Some(row) = ours.row(*number) {
                keyed.entry(key_of(row, &our_key)).or_default().push_back(place);
            }
        }
        // what a row the other does not show is depends on whether it shows all it has
        let missing = |whole: bool| if whole { Standing::Alone } else { Standing::Unknown };
        let mut our_standings = vec![missing(whole(theirs, their_paging)); ours.rows.len()];
        let mut their_standings = vec![missing(whole(ours, our_paging)); theirs.rows.len()];
        let mut mates: Vec<Option<u64>> = vec![None; our_order.len()];
        // the follower's rows the leader lacks, by the leader's row they go under, none for those before any
        let mut under: HashMap<Option<usize>, Vec<u64>> = HashMap::new();
        let mut last = None;
        for number in theirs.own_order() {
            let Some(row) = theirs.row(number) else { continue };
            let Some(place) = keyed.get_mut(&key_of(row, &their_key)).and_then(VecDeque::pop_front) else {
                under.entry(last).or_default().push(number);
                continue;
            };
            last = Some(place);
            mates[place] = Some(number);
            // the two are compared as they arrived, which is what each result is
            let own = our_order[place];
            let Some(held) = ours.row(own) else { continue };
            let differ: Vec<(usize, usize)> =
                shared.iter().copied().filter(|(mine, other)| held.get(*mine) != row.get(*other)).collect();
            let (at, other) = ((own - ours.first()) as usize, (number - theirs.first()) as usize);
            (our_standings[at], their_standings[other]) = match differ.is_empty() {
                true => (Standing::Same, Standing::Same),
                false => {
                    let (mine, others) = differ.into_iter().unzip();
                    (Standing::Differs(mine), Standing::Differs(others))
                }
            };
        }
        // then a line for every row either has, with nothing on it for the one that lacks it
        let (mut lines, mut their_lines, mut order) = (Vec::new(), Vec::new(), Vec::new());
        let mut put = |place: Option<usize>, number: Option<u64>| {
            lines.push(place);
            their_lines.push(number.map(|number| {
                order.push(number);
                order.len() - 1
            }));
        };
        under.remove(&None).into_iter().flatten().for_each(|number| put(None, Some(number)));
        for (place, mate) in mates.iter().enumerate() {
            put(Some(place), *mate);
            under.remove(&Some(place)).into_iter().flatten().for_each(|number| put(None, Some(number)));
        }
        // a line is gone to for a row of either, so both sides know of the rows only one of them has
        let ours_at = |place: usize| our_standings.get(usize::try_from(our_order[place] - ours.first()).ok()?);
        let theirs_at = |place: usize| their_standings.get(usize::try_from(order[place] - theirs.first()).ok()?);
        let stops = lines.iter().zip(&their_lines).enumerate().filter(|(_, (mine, other))| {
            let mut rows = mine.and_then(ours_at).into_iter().chain(other.and_then(theirs_at));
            rows.any(Standing::is_difference)
        });
        let stops: Arc<[usize]> = stops.map(|(line, _)| line).collect();
        let leader_said = said(&our_standings, &their_standings, &unshared);
        let follower_said = said(&their_standings, &our_standings, &unshared);
        Ok(Matched {
            leader: Side::new(None, lines, our_standings, stops.clone(), marks),
            follower: Side::new(Some(order), their_lines, their_standings, stops, marks),
            leader_said,
            follower_said,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use shoal::shared::queries::parser::{FieldInfo, FieldRole};

    /// A grid of a table's rows, whose key is its first column
    ///
    /// # Arguments
    ///
    /// * `columns` - The names of the columns
    /// * `rows` - The rows, each value between spaces
    fn grid(columns: &str, rows: &[&str]) -> Grid {
        let columns: Vec<&str> = columns.split(' ').collect();
        let mut grid = Grid::of_table(&columns, Some(vec![FieldInfo { name: "id", role: Some(FieldRole::Partition) }]));
        grid.push(rows.iter().map(|row| row.split(' ').map(str::to_owned).collect()).collect());
        grid
    }

    /// The keys on each line of both, a dash for a line with none
    ///
    /// # Arguments
    ///
    /// * `one` - The leader
    /// * `other` - The follower
    /// * `matched` - The two matched
    fn drawn(one: &Grid, other: &Grid, matched: &Matched) -> (String, String) {
        let line = |grid: &Grid, side: &Side, line: usize| {
            let Some(place) = side.place_on(line) else { return "-".to_owned() };
            assert_eq!(side.line_of(place), line, "a place and its line are each other's");
            let number = side.order.as_ref().map_or(grid.own_order()[place], |order| order[place]);
            grid.row(number).expect("the row is held")[0].clone()
        };
        assert_eq!(matched.leader.height(), matched.follower.height());
        let lines = 0..matched.leader.height();
        let ours: Vec<_> = lines.clone().map(|at| line(one, &matched.leader, at)).collect();
        let theirs: Vec<_> = lines.map(|at| line(other, &matched.follower, at)).collect();
        (ours.join(" "), theirs.join(" "))
    }

    /// Match two whole answers, marking what differs
    ///
    /// # Arguments
    ///
    /// * `one` - The leader
    /// * `other` - The follower
    fn matched(one: &Grid, other: &Grid) -> Matched {
        Matched::of((one, &Paging::Whole), (other, &Paging::Whole), true).expect("the two have a key in common")
    }

    /// A row only the follower has goes under the row it is under there, and first where it is under none
    #[test]
    fn rows_of_one_alone_go_where_they_were() {
        let one = grid("id at", &["b 1", "c 1", "e 1"]);
        let other = grid("id at", &["a 1", "c 1", "d 1", "b 1", "f 1"]);
        let both = matched(&one, &other);
        assert_eq!(drawn(&one, &other, &both), ("- b - c - e".to_owned(), "a b f c d -".to_owned()));
        // with nothing in common each is a line of its own, and with nothing at all there is none
        let none = grid("id at", &[]);
        assert_eq!(drawn(&none, &one, &matched(&none, &one)), ("- - -".to_owned(), "b c e".to_owned()));
        assert_eq!(matched(&none, &none).leader.height(), 0);
    }

    /// The next difference is the nearest marked line of either result, and none is found where none are marked
    #[test]
    fn a_difference_is_found_from_any_line() {
        // a line each: alone there, the same, alone there, differs, alone here, the same
        let one = grid("id at", &["b 1", "d 1", "e 1", "f 1"]);
        let other = grid("id at", &["a 1", "b 1", "c 1", "d 2", "f 1"]);
        let both = matched(&one, &other);
        let stops = [0, 2, 3, 4];
        for side in [&both.leader, &both.follower] {
            for line in 0..side.height() {
                assert_eq!(side.next_stop(line, true), stops.into_iter().find(|stop| *stop > line), "under {line}");
                assert_eq!(side.next_stop(line, false), stops.into_iter().rev().find(|stop| *stop < line), "over {line}");
            }
        }
        // two that are only scrolled together have none
        let level = Matched::of((&one, &Paging::Whole), (&other, &Paging::Whole), false).expect("the two have a key in common");
        assert_eq!(level.leader.next_stop(0, true), None);
        // and a row the other may still have is not one, where one that differs is
        let read = Matched::of((&one, &Paging::Running), (&other, &Paging::Running), true).expect("the two have a key in common");
        assert_eq!((read.leader.next_stop(0, true), read.leader.next_stop(3, true)), (Some(3), None));
    }

    /// A key an answer repeats is matched as many times as both have it
    #[test]
    fn a_repeated_key_is_matched_once_each() {
        let one = grid("id at", &["a 1", "a 2"]);
        let other = grid("id at", &["a 1", "a 2", "a 3"]);
        let both = matched(&one, &other);
        assert_eq!(drawn(&one, &other, &both), ("a a -".to_owned(), "a a a".to_owned()));
        assert_eq!(both.follower_said, "1 only here");
    }

    /// Values are compared by their columns' names, and a column in one alone is named rather than marked
    #[test]
    fn columns_are_compared_by_name() {
        let one = grid("id score title", &["a 1 x", "b 2 y"]);
        let other = grid("id title year score", &["a x 9 1", "b z 9 3"]);
        let both = matched(&one, &other);
        assert_eq!(both.leader.standing(0), Some(&Standing::Same));
        assert_eq!(both.leader.standing(1), Some(&Standing::Differs(vec![1, 2])));
        assert_eq!(both.follower.standing(1), Some(&Standing::Differs(vec![3, 1])));
        assert_eq!(both.leader_said, "1 differs, year in one alone");
        // two that are the same say so
        assert_eq!(matched(&one, &one).leader_said, "no difference");
    }

    /// Two totals are matched by their groups, or are one row each, and neither is matched with rows
    #[test]
    fn totals_are_matched_by_their_groups() {
        let total = |value: &str| {
            let mut total = Grid::of_aggregate(&["count(*)".to_owned()]);
            total.set_total(vec![value.to_owned()]);
            total
        };
        let both = matched(&total("3"), &total("4"));
        assert_eq!(both.leader.standing(0), Some(&Standing::Differs(vec![0])));
        assert!(comparable(&total("3"), &grid("id at", &["a 1"])).is_err());
        // a group is told by its value, wherever it ranks
        let groups = |rows: &[&str]| {
            let mut groups = Grid::of_groups(&["genre".to_owned(), "count(*)".to_owned()], 1);
            groups.push(rows.iter().map(|row| row.split(' ').map(str::to_owned).collect()).collect());
            groups
        };
        // and one of two fields by both, two of which share the first
        let pairs = |rows: &[&str]| {
            let headings = ["genre", "year", "count(*)"].map(str::to_owned);
            let mut pairs = Grid::of_groups(&headings, 2);
            pairs.push(rows.iter().map(|row| row.split(' ').map(str::to_owned).collect()).collect());
            pairs
        };
        let (one, other) = (pairs(&["drama 1 9", "drama 2 4"]), pairs(&["drama 2 9", "drama 1 9"]));
        let both = matched(&one, &other);
        assert_eq!(both.leader.standing(1), Some(&Standing::Differs(vec![2])));
        assert!(!matches!(both.leader.standing(0), Some(Standing::Differs(_) | Standing::Alone)));
        assert!(comparable(&one, &groups(&["drama 9"])).is_err());
        let (one, other) = (groups(&["drama 9", "crime 4"]), groups(&["crime 12", "drama 9"]));
        let both = matched(&one, &other);
        assert_eq!(drawn(&one, &other, &both), ("drama crime".to_owned(), "drama crime".to_owned()));
        assert_eq!(both.leader.standing(1), Some(&Standing::Differs(vec![1])));
    }
}
