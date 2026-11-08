//! Waiters on a shared resource, served in the order they came
//!
//! A device's scan takes and their reads waiting for a place were served this way first
//! ([item 355](../../../docs/src/appendix/resolved/scan-pages-served-in-turn.md)): a bucket grants a
//! take only whole, so a page asking a burst starved behind pages taking less. A node's scan budget
//! serves its draws the same way since [F135](../../../docs/src/features/scan-budget-floor.md), so a
//! page whose row fits the budget alone is never starved of its room by smaller pages.
//!
//! # Invariants
//!
//! **A place is left on every way out**: a [`Turn`] leaves its queue when it drops, from the head or
//! from wherever its waiter gave up, so no place a waiter gave up holds the queue.
//!
//! **Whether anyone waits is one atomic load** ([`Turns::is_empty`]), so a resource that asks it on
//! every use pays no lock while nobody waits.

use std::collections::VecDeque;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Mutex, PoisonError};

/// The waiters on one resource, served in the order they came
#[derive(Debug, Default)]
pub struct Turns {
    /// The next ticket, and the tickets waiting, the head's turn first
    state: Mutex<(u64, VecDeque<u64>)>,
    /// How many places are taken, read without the lock
    waiting: AtomicUsize,
}

impl Turns {
    /// Take a place at the back of the queue, left again when the place drops
    pub fn enter(&self) -> Turn<'_> {
        // the ticket and its place together, so the order is the order of entry
        let mut state = self.state.lock().unwrap_or_else(PoisonError::into_inner);
        let ticket = state.0;
        state.0 = state.0.wrapping_add(1);
        state.1.push_back(ticket);
        // counted under the lock, so the count is never below the places taken
        self.waiting.fetch_add(1, Ordering::AcqRel);
        Turn { turns: self, ticket }
    }

    /// Whether no waiter holds a place, read without the lock
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.waiting.load(Ordering::Acquire) == 0
    }

    /// How many waiters hold a place
    #[must_use]
    pub fn waiting(&self) -> usize {
        self.waiting.load(Ordering::Acquire)
    }
}

/// One waiter's place in a queue, left on every way out, so no place a waiter gave up holds the
/// queue
pub struct Turn<'a> {
    /// The queue
    turns: &'a Turns,
    /// Its ticket
    ticket: u64,
}

impl Turn<'_> {
    /// Whether it is this waiter's turn: its ticket at the head
    #[must_use]
    pub fn is_mine(&self) -> bool {
        self.turns.state.lock().unwrap_or_else(PoisonError::into_inner).1.front() == Some(&self.ticket)
    }
}

impl Drop for Turn<'_> {
    /// Leave the queue, from the head or from wherever the waiter gave up
    fn drop(&mut self) {
        let mut state = self.turns.state.lock().unwrap_or_else(PoisonError::into_inner);
        if state.1.front() == Some(&self.ticket) {
            state.1.pop_front();
        } else {
            state.1.retain(|ticket| *ticket != self.ticket);
        }
        // uncounted under the lock, after its place is gone
        self.turns.waiting.fetch_sub(1, Ordering::AcqRel);
    }
}

#[cfg(test)]
mod tests {
    use super::Turns;

    /// Waiters are served in the order they came, a place given up from the middle holds nobody,
    /// and the count says whether anyone waits
    #[test]
    fn turns_are_served_in_the_order_they_came() {
        let turns = Turns::default();
        assert!(turns.is_empty());
        // three places, the first at the head
        let first = turns.enter();
        let second = turns.enter();
        let third = turns.enter();
        assert_eq!(turns.waiting(), 3);
        assert!(first.is_mine() && !second.is_mine() && !third.is_mine());
        // the middle one gives up, and the head's leaving makes the third the head
        drop(second);
        assert!(!third.is_mine());
        drop(first);
        assert!(third.is_mine());
        assert_eq!(turns.waiting(), 1);
        drop(third);
        assert!(turns.is_empty());
    }
}
