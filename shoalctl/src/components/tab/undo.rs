//! What a query box held before each edit, so that an edit can be undone and done again
//!
//! Each step is the whole query and its cursor. **It is recorded before the edit**, by whatever makes it, so an edit that
//! records nothing is undone with the one before it.

/// The most steps that are kept, the oldest let go of first
const STEPS: usize = 200;

/// A query as it was, and where the cursor was in it
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct Held {
    /// The query
    pub(super) query: String,
    /// The cursor's place in it, in bytes
    pub(super) cursor: usize,
}

/// The edit recorded last, where one like it would join it
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Last {
    /// A character was typed, which left the cursor here
    Typed(usize),
    /// A query of the history was put in the box
    Recalled,
}

/// The steps that can be undone, and those that were
#[derive(Debug, Clone, Default)]
pub(super) struct Undo {
    /// What the box held before each edit, oldest first
    past: Vec<Held>,
    /// What it held before each undo, oldest first, until it is edited
    future: Vec<Held>,
    /// The edit recorded last, if one could join it
    last: Option<Last>,
}

impl Undo {
    /// Keep what the box holds as a step of its own
    ///
    /// # Arguments
    ///
    /// * `query` - The query before the edit
    /// * `cursor` - The cursor before it
    pub(super) fn record(&mut self, query: &str, cursor: usize) {
        self.last = None;
        // what was undone is not done again over another edit
        self.future.clear();
        if self.past.len() == STEPS {
            self.past.remove(0);
        }
        self.past.push(Held { query: query.to_owned(), cursor });
    }

    /// Keep what the box holds before a character is typed, unless it goes on with the word typed last
    ///
    /// # Arguments
    ///
    /// * `query` - The query before it
    /// * `cursor` - Where it is typed
    /// * `c` - The character
    pub(super) fn record_typed(&mut self, query: &str, cursor: usize, c: char) {
        // a word is a step with the blanks after it
        let begins = !c.is_whitespace() && query[..cursor].ends_with(char::is_whitespace);
        if self.last != Some(Last::Typed(cursor)) || begins {
            self.record(query, cursor);
        }
        self.last = Some(Last::Typed(cursor + c.len_utf8()));
    }

    /// Keep what the box holds before a query of the history takes its place, unless that is one too
    ///
    /// # Arguments
    ///
    /// * `query` - The query before it
    /// * `cursor` - The cursor before it
    pub(super) fn record_recall(&mut self, query: &str, cursor: usize) {
        if self.last != Some(Last::Recalled) {
            self.record(query, cursor);
        }
        self.last = Some(Last::Recalled);
    }

    /// Go back to what the box held before the last edit, if there was one
    ///
    /// # Arguments
    ///
    /// * `now` - What it holds
    pub(super) fn undo(&mut self, now: Held) -> Option<Held> {
        let before = self.past.pop()?;
        self.future.push(now);
        self.last = None;
        Some(before)
    }

    /// Go forward to what the box held before the last undo, if nothing was edited since
    ///
    /// # Arguments
    ///
    /// * `now` - What it holds
    pub(super) fn redo(&mut self, now: Held) -> Option<Held> {
        let after = self.future.pop()?;
        self.past.push(now);
        self.last = None;
        Some(after)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Only so many steps are kept, the newest of them
    #[test]
    fn the_oldest_steps_are_let_go_of() {
        let mut undo = Undo::default();
        for at in 0..STEPS + 5 {
            undo.record(&at.to_string(), 0);
        }
        let mut held = Held { query: "now".to_owned(), cursor: 0 };
        let mut steps = 0;
        while let Some(before) = undo.undo(held.clone()) {
            held = before;
            steps += 1;
        }
        assert_eq!((steps, held.query.as_str()), (STEPS, "5"));
    }
}
