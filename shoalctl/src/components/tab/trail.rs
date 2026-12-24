//! What an aggregate watched came to at each of its past runs, drawn as a sparkline a column

use ratatui::text::{Line, Span};
use std::collections::VecDeque;
use unicode_width::UnicodeWidthStr;

use super::grid::{Column, pad};
use super::progress::BETWEEN;
use crate::theme::{Role, Theme};

/// The most runs a column's values are kept of, its earliest let go
const KEPT: usize = 512;

/// The widest a column's name is drawn before its values
const NAME_WIDTH: usize = 24;

/// How tall a value is drawn, from the least kept to the greatest
const LEVELS: [char; 8] = ['▁', '▂', '▃', '▄', '▅', '▆', '▇', '█'];

/// What each column of an aggregate's total was at each run, oldest first
#[derive(Debug, Clone, Default)]
pub(super) struct Trail {
    /// Each column's values as they arrived, none for a run that failed
    columns: Vec<VecDeque<Option<String>>>,
}

/// A value as a number, unless it is none
///
/// # Arguments
///
/// * `value` - The value
fn number(value: &str) -> Option<f64> {
    value.parse().ok().filter(|number: &f64| number.is_finite())
}

/// How much a whole number changed by between two runs, or nothing where either is no whole number
///
/// # Arguments
///
/// * `before` - The one before
/// * `now` - The one after it
fn change(before: &str, now: &str) -> Option<String> {
    let by = now.parse::<i128>().ok()?.checked_sub(before.parse().ok()?)?;
    Some(if by == 0 { "unchanged".to_owned() } else { format!("{by:+}") })
}

impl Trail {
    /// Add what a run came to
    ///
    /// # Arguments
    ///
    /// * `total` - The total, a value a column, or none for a run that failed
    pub(super) fn add(&mut self, total: Option<&[String]>) {
        // the first run says how many columns there are
        if self.columns.is_empty() {
            self.columns = vec![VecDeque::new(); total.map_or(0, <[String]>::len)];
        }
        for (at, values) in self.columns.iter_mut().enumerate() {
            values.push_back(total.and_then(|total| total.get(at).cloned()));
            if values.len() > KEPT {
                values.pop_front();
            }
        }
    }

    /// Draw each column's values on a line of its own, the newest last
    ///
    /// # Arguments
    ///
    /// * `columns` - The columns
    /// * `width` - The columns of the screen there are for a line
    /// * `theme` - What it is drawn in
    pub(super) fn lines(&self, columns: &[Column], width: usize, theme: &Theme) -> Vec<Line<'static>> {
        let widest = columns.iter().map(|column| column.name.width()).max().unwrap_or(0).min(NAME_WIDTH);
        let drawn = columns.iter().zip(&self.columns).filter_map(|(column, values)| {
            // the least and the greatest are of every run kept, whether or not there is room to draw it
            let numbers = || values.iter().flatten().filter_map(|text| Some((number(text)?, text)));
            let (least, least_text) = numbers().min_by(|one, other| one.0.total_cmp(&other.0))?;
            let (greatest, greatest_text) = numbers().max_by(|one, other| one.0.total_cmp(&other.0))?;
            let mut said = format!("least {least_text}{BETWEEN}greatest {greatest_text}");
            let mut last = values.iter().rev();
            if let (Some(Some(now)), Some(Some(before))) = (last.next(), last.next())
                && let Some(change) = change(before, now)
            {
                said.push_str(&format!("{BETWEEN}{change}"));
            }
            // the values take what room the words leave, the oldest left out first
            let name: String = column.name.chars().take(NAME_WIDTH).collect();
            let room = width.saturating_sub(widest + said.width() + 2);
            let skipped = values.len().saturating_sub(room);
            let bars: String = values
                .iter()
                .skip(skipped)
                .map(|value| match value.as_deref().and_then(number) {
                    // a run that failed, or that had nothing to fold, leaves a gap
                    None => ' ',
                    // values that are all the same are drawn halfway up
                    Some(_) if greatest <= least => LEVELS[3],
                    Some(value) => LEVELS[((value - least) / (greatest - least) * 7.0).round() as usize],
                })
                .collect();
            Some(Line::from(vec![
                Span::styled(pad(name, widest, false), theme.fg(Role::Muted)),
                Span::raw(" "),
                Span::styled(bars, theme.fg(Role::Trail)),
                Span::raw(" "),
                Span::styled(said, theme.fg(Role::Muted)),
            ]))
        });
        drawn.collect()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::components::Grid;

    /// The text of the only line drawn of a count's past values
    ///
    /// # Arguments
    ///
    /// * `values` - The values, none for a run that failed
    /// * `width` - The columns of the screen there are
    fn drawn(values: &[Option<&str>], width: usize) -> String {
        let mut trail = Trail::default();
        values.iter().for_each(|value| trail.add(value.map(|value| vec![value.to_owned()]).as_deref()));
        let grid = Grid::of_aggregate(&["n".to_owned()]);
        let lines = trail.lines(&grid.columns, width, &Theme::default());
        lines.first().map(|line| line.spans.iter().map(|span| span.content.as_ref()).collect()).unwrap_or_default()
    }

    /// Values are drawn from the least to the greatest, and a run that failed or found nothing is a gap
    #[test]
    fn values_are_drawn_between_the_least_and_the_greatest() {
        let said = drawn(&[Some("100"), Some("107"), None, Some("NULL"), Some("103")], 60);
        assert_eq!(said, "n ▁█  ▄ least 100 · greatest 107");
        assert_eq!(drawn(&[Some("5"), Some("5")], 60), "n ▄▄ least 5 · greatest 5 · unchanged");
        assert_eq!(drawn(&[Some("5"), Some("3")], 60), "n █▁ least 3 · greatest 5 · -2");
        // with nothing to draw there is no line
        assert_eq!(drawn(&[Some("NULL")], 60), "");
        assert_eq!(drawn(&[], 60), "");
    }

    /// The oldest are left out where there is no room, and let go past what is kept
    #[test]
    fn the_newest_are_kept_and_drawn() {
        let values: Vec<String> = (0..600).map(|value| value.to_string()).collect();
        let values: Vec<Option<&str>> = values.iter().map(|value| Some(value.as_str())).collect();
        let said = drawn(&values, 40);
        assert!(said.contains("least 88 · greatest 599 · +1"), "{said}");
        assert!(said.width() <= 40 && said.contains('█'), "{said}");
        // a pane with room for the words alone has no bars, and does not fail
        assert!(!drawn(&values, 5).contains('█'));
    }
}
