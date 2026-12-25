//! The scans a node is reading pages of, which any shard lists and stops
//! ([F176](../../../docs/src/features/running-operations.md))
//!
//! A scan is its client's: a node is asked one page at a time and holds nothing between two. What names
//! it is the id every page carries, so the board keeps an entry a scan, made by its first page here and
//! brought up to date as each page begins and ends. The reads a shard split are not here: the shard
//! holds what each is owed already, and is asked.
//!
//! # Invariants
//!
//! **Only a scan's page touches the board, never a query.** A page takes its lock as it begins and as it
//! ends, and no lock is held across an await.
//!
//! **A stop is a mark, not an event.** It covers a scan's pages in flight and every later one for
//! [`STOPPED_FOR`], whichever connection they come on, so a page sent as the stop arrived, or one of a scan
//! resumed from its token, is refused too. A member the scan had not reached yet is marked as well.
//!
//! **A mark covers what whoever made it may see.** A principal's stop never reaches another's scan, even
//! one of the same id, and is not told that there is one.
//!
//! **The board never refuses a scan for being full.** A scan past [`MAX_SCANS`] runs unlisted and is counted.

use std::collections::HashMap;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::time::{Duration, Instant};

use uuid::Uuid;

use crate::server::scans::PageWatch;
use crate::shared::protocol::running::{RunningId, RunningKind, RunningOp, RunningProgress, StopAnswer};
use crate::shared::protocol::scan::TabletSet;

/// The most scans a node lists at once, about a kilobyte each
pub const MAX_SCANS: usize = 4096;

/// The most stops a node keeps marks of at once
pub const MAX_STOPPED: usize = 4096;

/// How long after its last page a scan is still listed, since nothing says its client is done with it
pub const IDLE_FOR: Duration = Duration::from_secs(60);

/// How long a stopped scan's later pages are refused
pub const STOPPED_FOR: Duration = Duration::from_secs(600);

/// Whose operations somebody may list and stop
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub enum Viewer {
    /// Everyone's: an admin's, or anyone's where nobody is authenticated
    All,
    /// One principal's own
    Only(Arc<str>),
}

impl Viewer {
    /// Whether they may see what runs for a principal
    ///
    /// # Arguments
    ///
    /// * `principal` - Who it runs for, if they authenticated
    #[must_use]
    pub fn sees(&self, principal: Option<&str>) -> bool {
        match self {
            Viewer::All => true,
            Viewer::Only(own) => principal == Some(&**own),
        }
    }
}

/// A page of a scan, as it begins
#[derive(Debug)]
pub struct PageBegun<'a> {
    /// The scan
    pub scan: Uuid,
    /// The page
    pub page: Uuid,
    /// What kind of scan it is of
    pub kind: RunningKind,
    /// The table or bucket it reads, by name
    pub on: &'static str,
    /// Who it is for, if they authenticated
    pub principal: Option<Arc<str>>,
    /// The connection it came on
    pub client: Uuid,
    /// The tablets it asks for
    pub tablets: &'a TabletSet,
    /// Where it is told to stop
    pub watch: Arc<PageWatch>,
}

/// One scan the board lists
#[derive(Debug)]
struct Entry {
    /// What kind of scan it is
    kind: RunningKind,
    /// The table or bucket it reads
    on: &'static str,
    /// The connection its latest page came on
    client: Uuid,
    /// Whether that connection has ended
    gone: bool,
    /// When its first page here began
    began: Instant,
    /// When a page of it last began or ended
    last: Instant,
    /// Its pages being read, and where each is told to stop
    reading: HashMap<Uuid, Arc<PageWatch>>,
    /// Its pages answered
    answered: u64,
    /// The rows they handed out
    rows: u64,
    /// The bytes they handed out
    bytes: u64,
    /// Every tablet its pages asked for here
    asked: TabletSet,
    /// Those no page has finished
    left: TabletSet,
}

/// A stop, for as long as it is kept
#[derive(Debug)]
struct Mark {
    /// Who stopped it, if they authenticated
    by: Option<Arc<str>>,
    /// When it is forgotten
    until: Instant,
}

/// What the board holds, behind its lock
#[derive(Debug, Default)]
struct Held {
    /// Every scan listed, by its id and whom it is for
    scans: HashMap<(Uuid, Option<Arc<str>>), Entry>,
    /// Every scan stopped, by its id and whose it was stopped as
    stopped: HashMap<(Uuid, Viewer), Mark>,
    /// The pages in flight of scans the board had no room for
    unlisted: u64,
}

impl Held {
    /// Forget the scans nothing was read of for a while, and the stops that ran out
    ///
    /// # Arguments
    ///
    /// * `now` - The time
    fn sweep(&mut self, now: Instant) {
        self.scans
            .retain(|_, entry| !entry.reading.is_empty() || now.saturating_duration_since(entry.last) < IDLE_FOR);
        self.stopped.retain(|_, mark| now < mark.until);
    }

    /// The stop covering a scan of a principal's, if there is one
    ///
    /// # Arguments
    ///
    /// * `scan` - The scan
    /// * `principal` - Who it is for
    /// * `now` - The time
    fn mark_of(&self, scan: Uuid, principal: Option<&Arc<str>>, now: Instant) -> Option<&Mark> {
        // nothing stopped is the usual case, and costs no lookup
        if self.stopped.is_empty() {
            return None;
        }
        // stopped by someone who sees everything, or as its own principal's
        let own = principal.and_then(|own| self.stopped.get(&(scan, Viewer::Only(own.clone()))));
        let mark = self.stopped.get(&(scan, Viewer::All)).or(own)?;
        (now < mark.until).then_some(mark)
    }
}

/// Why a stopped scan's page is refused, naming who stopped it
///
/// # Arguments
///
/// * `mark` - The stop
fn said(mark: &Mark) -> String {
    match &mark.by {
        Some(by) => format!("this scan was stopped by {by}"),
        None => "this scan was stopped by another client".to_owned(),
    }
}

/// The scans a node is reading pages of, shared by every shard of it
#[derive(Debug, Default)]
pub struct RunningBoard {
    /// What it holds
    held: Mutex<Held>,
}

impl RunningBoard {
    /// Take what the board holds, whatever a panicking holder left
    fn held(&self) -> MutexGuard<'_, Held> {
        self.held.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Enter a page of a scan that is about to be read
    ///
    /// # Arguments
    ///
    /// * `page` - The page
    /// * `now` - The time
    ///
    /// # Errors
    ///
    /// Why the page is refused, if its scan was stopped.
    pub fn begin(&self, page: PageBegun<'_>, now: Instant) -> Result<(), String> {
        let mut held = self.held();
        if let Some(mark) = held.mark_of(page.scan, page.principal.as_ref(), now) {
            return Err(said(mark));
        }
        let key = (page.scan, page.principal);
        // a full board makes room of what has gone idle, and lists no new scan if there is none
        if held.scans.len() >= MAX_SCANS && !held.scans.contains_key(&key) {
            held.sweep(now);
            if held.scans.len() >= MAX_SCANS {
                held.unlisted += 1;
                return Ok(());
            }
        }
        let entry = held.scans.entry(key).or_insert_with(|| Entry {
            kind: page.kind,
            on: page.on,
            client: page.client,
            gone: false,
            began: now,
            last: now,
            reading: HashMap::new(),
            answered: 0,
            rows: 0,
            bytes: 0,
            asked: TabletSet::new(),
            left: TabletSet::new(),
        });
        // its latest connection is the one it is listed on
        entry.client = page.client;
        entry.gone = false;
        entry.last = now;
        // a tablet asked for the first time is one it has left
        for tablet in page.tablets.iter() {
            if !entry.asked.contains(tablet) {
                entry.asked.insert(tablet);
                entry.left.insert(tablet);
            }
        }
        entry.reading.insert(page.page, page.watch);
        Ok(())
    }

    /// Why a scan's page in flight is refused, if its scan was stopped as it was read
    ///
    /// # Arguments
    ///
    /// * `scan` - The scan
    /// * `principal` - Who it is for, if they authenticated
    /// * `now` - The time
    #[must_use]
    pub fn stopped(&self, scan: Uuid, principal: Option<&Arc<str>>, now: Instant) -> Option<String> {
        self.held().mark_of(scan, principal, now).map(said)
    }

    /// Take out a page that was answered, refused or given up
    ///
    /// # Arguments
    ///
    /// * `scan` - The scan
    /// * `principal` - Who it is for, if they authenticated
    /// * `page` - The page
    /// * `came_to` - The rows and bytes it handed out and the tablets it finished, if it was read
    /// * `now` - The time
    pub fn end(
        &self,
        scan: Uuid,
        principal: Option<Arc<str>>,
        page: Uuid,
        came_to: Option<(u64, u64, &TabletSet)>,
        now: Instant,
    ) {
        let mut held = self.held();
        let key = (scan, principal);
        let listed = held.scans.get_mut(&key).and_then(|entry| {
            entry.reading.remove(&page)?;
            Some(entry)
        });
        let Some(entry) = listed else {
            // a page the board had no room for is counted out of those it does not list
            held.unlisted = held.unlisted.saturating_sub(1);
            return;
        };
        entry.last = now;
        if let Some((rows, bytes, finished)) = came_to {
            entry.answered += 1;
            entry.rows += rows;
            entry.bytes += bytes;
            for tablet in finished.iter() {
                entry.left.remove(tablet);
            }
        }
        // a scan with nothing left here is done here, and one whose connection ended asks no more on it
        if entry.reading.is_empty() && (entry.left.is_empty() || entry.gone) {
            held.scans.remove(&key);
        }
    }

    /// Take a connection's end: its scans are listed no longer than their pages take to stop
    ///
    /// # Arguments
    ///
    /// * `client` - The connection
    pub fn forget_client(&self, client: Uuid) {
        self.held().scans.retain(|_, entry| {
            // a scan that went on another connection since is not this one's
            if entry.client != client {
                return true;
            }
            entry.gone = true;
            !entry.reading.is_empty()
        });
    }

    /// Every scan somebody may see, and how many pages of scans that are not listed are in flight
    ///
    /// # Arguments
    ///
    /// * `viewer` - Who asks
    /// * `now` - The time
    #[must_use]
    pub fn list(&self, viewer: &Viewer, now: Instant) -> (Vec<RunningOp>, u64) {
        let mut held = self.held();
        held.sweep(now);
        let millis = |since: Instant| u64::try_from(now.saturating_duration_since(since).as_millis()).unwrap_or(u64::MAX);
        let count = |set: &TabletSet| u32::try_from(set.len()).unwrap_or(u32::MAX);
        let operations = held
            .scans
            .iter()
            .filter(|((_, principal), _)| viewer.sees(principal.as_deref()))
            .map(|((scan, principal), entry)| RunningOp {
                id: RunningId::Scan(*scan),
                kind: entry.kind,
                on: entry.on.to_owned(),
                principal: principal.as_deref().map(str::to_owned),
                client: entry.client,
                age_ms: millis(entry.began),
                // a scan being read is not idle, however long its page takes
                idle_ms: if entry.reading.is_empty() { millis(entry.last) } else { 0 },
                progress: RunningProgress::Pages {
                    answered: entry.answered,
                    reading: u32::try_from(entry.reading.len()).unwrap_or(u32::MAX),
                    rows: entry.rows,
                    bytes: entry.bytes,
                    tablets_left: count(&entry.left),
                    tablets_asked: count(&entry.asked),
                },
            })
            .collect();
        // whose the unlisted pages are is not known, so only who sees everything is told of them
        let unlisted = if *viewer == Viewer::All { held.unlisted } else { 0 };
        (operations, unlisted)
    }

    /// Stop a scan: its pages in flight told to, and its later ones refused for a while
    ///
    /// # Arguments
    ///
    /// * `scan` - The scan
    /// * `viewer` - Whose scans whoever stops it may stop
    /// * `by` - Who stops it, if they authenticated
    /// * `now` - The time
    pub fn stop(&self, scan: Uuid, viewer: &Viewer, by: Option<Arc<str>>, now: Instant) -> StopAnswer {
        let mut held = self.held();
        held.sweep(now);
        // a full board of stops forgets the one that would run out first
        if held.stopped.len() >= MAX_STOPPED {
            let first = held.stopped.iter().min_by_key(|(_, mark)| mark.until).map(|(key, _)| key.clone());
            if let Some(first) = first {
                held.stopped.remove(&first);
            }
        }
        // the mark goes in first, so a page that ends as it is told to finds why
        held.stopped.insert((scan, viewer.clone()), Mark { by, until: now + STOPPED_FOR });
        let mut answer = StopAnswer::default();
        held.scans.retain(|(id, principal), entry| {
            if *id != scan || !viewer.sees(principal.as_deref()) {
                return true;
            }
            answer.found = true;
            for watch in entry.reading.values() {
                // given up and not unasked: its client still waits, and is told
                watch.abandon();
                answer.ended += 1;
            }
            // it is listed until its pages have stopped
            entry.gone = true;
            !entry.reading.is_empty()
        });
        answer
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A set of tablets
    ///
    /// # Arguments
    ///
    /// * `tablets` - The tablets
    fn set(tablets: &[u16]) -> TabletSet {
        tablets.iter().copied().collect()
    }

    /// A principal
    ///
    /// # Arguments
    ///
    /// * `name` - Its name
    fn named(name: &str) -> Option<Arc<str>> {
        Some(Arc::from(name))
    }

    /// Begin a page of a scan of three tablets, returning it and where it is told to stop
    ///
    /// # Arguments
    ///
    /// * `board` - The board
    /// * `scan` - The scan
    /// * `principal` - Who it is for
    /// * `client` - The connection
    /// * `now` - The time
    fn begin(
        board: &RunningBoard,
        scan: Uuid,
        principal: Option<Arc<str>>,
        client: Uuid,
        now: Instant,
    ) -> Result<(Uuid, Arc<PageWatch>), String> {
        let (page, watch) = (Uuid::now_v7(), Arc::new(PageWatch::default()));
        let begun = PageBegun {
            scan,
            page,
            kind: RunningKind::Scan,
            on: "Film",
            principal,
            client,
            tablets: &set(&[1, 2, 3]),
            watch: watch.clone(),
        };
        board.begin(begun, now).map(|()| (page, watch))
    }

    /// A scan is listed from its first page, with what its pages came to, until it has nothing left
    #[test]
    fn a_scan_is_listed_until_it_is_done() {
        let (board, scan, client, now) = (RunningBoard::default(), Uuid::now_v7(), Uuid::new_v4(), Instant::now());
        let (page, _) = begin(&board, scan, None, client, now).expect("it was not stopped");
        let later = now + Duration::from_secs(2);
        board.end(scan, None, page, Some((10, 100, &set(&[1]))), later);
        // between two pages it is idle, two of its three tablets left
        let (listed, unlisted) = board.list(&Viewer::All, later + Duration::from_secs(1));
        assert_eq!((listed.len(), unlisted), (1, 0));
        assert_eq!((listed[0].id, listed[0].age_ms, listed[0].idle_ms), (RunningId::Scan(scan), 3000, 1000));
        let pages = RunningProgress::Pages {
            answered: 1,
            reading: 0,
            rows: 10,
            bytes: 100,
            tablets_left: 2,
            tablets_asked: 3,
        };
        assert_eq!(listed[0].progress, pages);
        // the page that finishes the rest takes it off
        let (page, _) = begin(&board, scan, None, client, later).expect("it was not stopped");
        board.end(scan, None, page, Some((5, 50, &set(&[2, 3]))), later);
        assert!(board.list(&Viewer::All, later).0.is_empty());
    }

    /// A scan nothing asks for is forgotten after a while, and one with a page in flight never is
    #[test]
    fn an_idle_scan_is_forgotten() {
        let (board, client, now) = (RunningBoard::default(), Uuid::new_v4(), Instant::now());
        let (idle, busy) = (Uuid::now_v7(), Uuid::now_v7());
        let (page, _) = begin(&board, idle, None, client, now).expect("it was not stopped");
        board.end(idle, None, page, None, now);
        begin(&board, busy, None, client, now).expect("it was not stopped");
        assert_eq!(board.list(&Viewer::All, now + IDLE_FOR - Duration::from_millis(1)).0.len(), 2);
        let left = board.list(&Viewer::All, now + IDLE_FOR).0;
        assert_eq!(left.iter().map(|op| op.id).collect::<Vec<_>>(), [RunningId::Scan(busy)]);
    }

    /// A stop tells the pages in flight, and refuses every later one by who made it until it runs out
    #[test]
    fn a_stop_covers_what_is_in_flight_and_what_comes_after() {
        let (board, scan, other, now) = (RunningBoard::default(), Uuid::now_v7(), Uuid::now_v7(), Instant::now());
        let (page, watch) = begin(&board, scan, named("alice"), Uuid::new_v4(), now).expect("it was not stopped");
        let (_, untouched) = begin(&board, other, named("alice"), Uuid::new_v4(), now).expect("it was not stopped");
        let answer = board.stop(scan, &Viewer::All, named("carol"), now);
        assert_eq!(answer, StopAnswer { found: true, ended: 1 });
        // the client still waits for its page, so it is given up and not unasked
        assert!(watch.is_abandoned() && !watch.is_unasked());
        assert!(!untouched.is_abandoned());
        let alice = named("alice");
        let why = board.stopped(scan, alice.as_ref(), now).expect("it was stopped");
        assert!(why.contains("carol"), "{why}");
        board.end(scan, alice.clone(), page, None, now);
        assert_eq!(board.list(&Viewer::All, now).0.len(), 1);
        // on another connection too, for as long as the mark is kept
        let last = now + STOPPED_FOR - Duration::from_millis(1);
        assert!(begin(&board, scan, alice.clone(), Uuid::new_v4(), last).is_err());
        assert!(begin(&board, scan, alice, Uuid::new_v4(), now + STOPPED_FOR).is_ok());
    }

    /// A stop of a scan this node has not heard of finds nothing, and holds when its first page comes
    #[test]
    fn a_stop_comes_before_the_scan() {
        let (board, scan, now) = (RunningBoard::default(), Uuid::now_v7(), Instant::now());
        assert_eq!(board.stop(scan, &Viewer::All, None, now), StopAnswer::default());
        let why = begin(&board, scan, None, Uuid::new_v4(), now).expect_err("it was stopped");
        assert!(why.contains("another client"), "{why}");
    }

    /// A principal lists and stops its own alone, and is told of no other's
    #[test]
    fn a_principal_reaches_its_own_alone() {
        let (board, now) = (RunningBoard::default(), Instant::now());
        let (hers, his) = (Uuid::now_v7(), Uuid::now_v7());
        let (_, watch) = begin(&board, hers, named("alice"), Uuid::new_v4(), now).expect("it was not stopped");
        begin(&board, his, named("bob"), Uuid::new_v4(), now).expect("it was not stopped");
        let bob = Viewer::Only(Arc::from("bob"));
        let listed = board.list(&bob, now).0;
        assert_eq!(listed.iter().map(|op| op.id).collect::<Vec<_>>(), [RunningId::Scan(his)]);
        // another's is as one that is not there, and goes on
        assert_eq!(board.stop(hers, &bob, named("bob"), now), StopAnswer::default());
        assert!(!watch.is_abandoned());
        assert!(begin(&board, hers, named("alice"), Uuid::new_v4(), now).is_ok());
        assert_eq!(board.stop(his, &bob, named("bob"), now), StopAnswer { found: true, ended: 1 });
    }

    /// A connection's end takes its scans off once their pages have stopped, and leaves one that moved
    #[test]
    fn a_connections_end_takes_its_scans() {
        let (board, client, now) = (RunningBoard::default(), Uuid::new_v4(), Instant::now());
        let (idle, busy, moved) = (Uuid::now_v7(), Uuid::now_v7(), Uuid::now_v7());
        let (page, _) = begin(&board, idle, None, client, now).expect("it was not stopped");
        board.end(idle, None, page, None, now);
        let (page, _) = begin(&board, busy, None, client, now).expect("it was not stopped");
        begin(&board, moved, None, client, now).expect("it was not stopped");
        begin(&board, moved, None, Uuid::new_v4(), now).expect("it was not stopped");
        board.forget_client(client);
        assert_eq!(board.list(&Viewer::All, now).0.len(), 2);
        board.end(busy, None, page, None, now);
        let left = board.list(&Viewer::All, now).0;
        assert_eq!(left.iter().map(|op| op.id).collect::<Vec<_>>(), [RunningId::Scan(moved)]);
    }

    /// A full board runs a scan it does not list, says so, and lists it once there is room
    #[test]
    fn a_full_board_refuses_nothing() {
        let (board, client, now) = (RunningBoard::default(), Uuid::new_v4(), Instant::now());
        for _ in 0..MAX_SCANS {
            begin(&board, Uuid::now_v7(), None, client, now).expect("it was not stopped");
        }
        let past = Uuid::now_v7();
        let (page, _) = begin(&board, past, None, Uuid::new_v4(), now).expect("a full board refuses nothing");
        let (listed, unlisted) = board.list(&Viewer::All, now);
        assert_eq!((listed.len(), unlisted), (MAX_SCANS, 1));
        // nobody else is told how much more there is
        assert_eq!(board.list(&Viewer::Only(Arc::from("bob")), now), (Vec::new(), 0));
        board.end(past, None, page, None, now);
        assert_eq!(board.list(&Viewer::All, now).1, 0);
        // and stops are bounded, the oldest forgotten first
        let first = Uuid::now_v7();
        board.stop(first, &Viewer::All, None, now);
        for at in 1..=MAX_STOPPED {
            let at = now + Duration::from_millis(u64::try_from(at).unwrap_or(0));
            board.stop(Uuid::now_v7(), &Viewer::All, None, at);
        }
        assert!(board.stopped(first, None, now).is_none());
    }
}
