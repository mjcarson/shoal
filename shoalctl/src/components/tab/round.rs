//! Writes of several rows sent together, and what is said of them once every one has been answered

use std::time::Instant;
use uuid::Uuid;

/// Writes sent together, one a row, while any has yet to be answered
#[derive(Debug, Clone)]
pub struct Round {
    /// Which round this is, so an outcome of one no longer waited for is dropped
    id: Uuid,
    /// When it was sent
    since: Instant,
    /// What each write is called, such as `update`
    noun: &'static str,
    /// What was done to a row whose write landed, such as `updated`
    done: &'static str,
    /// How many rows it writes
    rows: usize,
    /// How many of them have landed
    landed: usize,
    /// The last thing that went other than it should have
    trouble: Option<String>,
}

impl Round {
    /// Start waiting for writes just sent
    ///
    /// # Arguments
    ///
    /// * `noun` - What each write is called
    /// * `done` - What was done to a row whose write landed
    /// * `rows` - How many rows are written
    #[must_use]
    pub fn sent(noun: &'static str, done: &'static str, rows: usize) -> Self {
        Round { id: Uuid::new_v4(), since: Instant::now(), noun, done, rows, landed: 0, trouble: None }
    }

    /// Which round this is
    #[must_use]
    pub fn id(&self) -> Uuid {
        self.id
    }

    /// When the writes were sent, and what to say of them while they are waited for
    #[must_use]
    pub fn sending(&self) -> (Instant, String) {
        let s = if self.rows == 1 { "" } else { "s" };
        (self.since, format!("sending {} {}{s}...", self.rows, self.noun))
    }

    /// Take in one row's answer
    ///
    /// # Arguments
    ///
    /// * `landed` - Whether its write did
    /// * `trouble` - What went other than it should have, if anything did
    pub fn answered(&mut self, landed: bool, trouble: Option<String>) {
        self.landed += usize::from(landed);
        // the last is said, since there is a line for one
        if trouble.is_some() {
            self.trouble = trouble;
        }
    }

    /// What to say once every row has been answered, and whether any went other than it should have
    #[must_use]
    pub fn summary(self) -> (String, bool) {
        let Round { done, rows, landed, trouble, .. } = self;
        let s = if rows == 1 { "row" } else { "rows" };
        match trouble {
            None => (format!("{done} {landed} {s}"), false),
            // every one landed, though not every row is shown as it now is
            Some(trouble) if landed == rows => (format!("{done} {rows} {s}; {trouble}"), true),
            Some(trouble) => (format!("{done} {landed} of {rows} {s}; {trouble}"), true),
        }
    }
}
