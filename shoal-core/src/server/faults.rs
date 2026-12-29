//! Storage faults for a directory a test names: a torn write, a full disk and a lost device
//!
//! The failure model object storage adds to the tablets' ([P7](../../../docs/src/object-storage/contract.md#the-contract))
//! names three faults of a device that its node outlives: a write that tears, a device that
//! fills, and a device that stops answering. A clause no test can violate is not checked, so a
//! test has to be able to cause each of them, for one directory and nothing beside it
//! ([F70](../../../docs/src/features/storage-faults.md)).
//!
//! The faults are decided here and applied in glommio, whose files ask an [`IoHook`] before
//! every open, read, write, sync and metadata operation once one is set. Every byte of a
//! table's intent log, an archive, the shard's WAL, a checkpoint, a snapshot and the control
//! log goes through a glommio file, so they are all reached, handles opened before the fault
//! was armed included. The few small files a start writes through `std::fs` - the storage
//! marker, its lock and the hosting table - ask [`guard`] themselves.
//!
//! Like the crash points, this is off unless armed and behind no feature: until a fault is
//! armed the hook is not even set, and once one has been, an operation outside every armed
//! directory costs one relaxed load and a short scan of the table.

use std::collections::HashMap;
use std::io;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Mutex, MutexGuard, PoisonError};

use glommio::io::{IoHook, IoOp, IoVerdict};

/// What happens to the operations under a directory
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Fault {
    /// The write that takes the bytes written under the directory past this many is torn: its
    /// start reaches the device and is synced, and the process ends as a crash would
    Torn {
        /// How many bytes are written whole before the tear
        after_bytes: u64,
    },
    /// The directory holds this many more bytes than it did when the fault was armed, and a
    /// write that would grow its files past that fails with `ENOSPC`
    Full {
        /// How many bytes the files may grow by
        budget: u64,
    },
    /// Every operation under the directory fails with `EIO`, as a device that stopped answering
    Lost,
}

/// One armed fault and what it has counted
#[derive(Debug)]
struct Armed {
    /// The directory, and everything under it
    dir: PathBuf,
    /// The fault
    fault: Fault,
    /// The bytes written under the directory since it was armed, for a tear
    written: u64,
    /// The bytes the directory's files have grown by since it was armed, for a full disk
    grown: u64,
    /// The size each file has reached, seeded from its size on disk the first time it is written
    sizes: HashMap<PathBuf, u64>,
    /// Whether the tear has happened
    torn: bool,
}

/// Whether any fault has been armed, which is all an operation looks at otherwise
static ARMED: AtomicBool = AtomicBool::new(false);

/// Every armed fault, one a directory
static TABLE: Mutex<Vec<Armed>> = Mutex::new(Vec::new());

/// Whether a tear ends the process, which every caller but this module's own tests wants
static EXIT_ON_TEAR: AtomicBool = AtomicBool::new(true);

/// The hook glommio asks, which decides by the table
struct Faults;

/// The one hook this process sets, on the first fault armed
static HOOK: Faults = Faults;

/// Take the table, whatever a panicking holder left
fn table() -> MutexGuard<'static, Vec<Armed>> {
    TABLE.lock().unwrap_or_else(PoisonError::into_inner)
}

/// The armed fault whose directory holds a path, the deepest when two do
///
/// # Arguments
///
/// * `table` - The armed faults
/// * `path` - The path
fn covering<'a>(table: &'a mut [Armed], path: &Path) -> Option<&'a mut Armed> {
    // by component, so `/a/b` never covers `/a/bc`
    table
        .iter_mut()
        .filter(|armed| path.starts_with(&armed.dir))
        .max_by_key(|armed| armed.dir.components().count())
}

/// The error a lost device answers everything with
fn lost() -> io::Error {
    io::Error::from_raw_os_error(libc::EIO)
}

/// Grow a file under a full fault by what an operation takes past its end, or refuse it with the
/// disk's full error once the budget would be passed
///
/// # Arguments
///
/// * `armed` - The fault armed over the file
/// * `path` - The file
/// * `pos` - Where the operation starts
/// * `len` - How many bytes it takes from there
/// * `budget` - The bytes the directory may still grow by
fn grow(armed: &mut Armed, path: &Path, pos: u64, len: u64, budget: u64) -> IoVerdict {
    let end = pos.saturating_add(len);
    let size = *armed
        .sizes
        .entry(path.to_path_buf())
        .or_insert_with(|| std::fs::metadata(path).map_or(0, |meta| meta.len()));
    // only what lies past the file's end takes space
    let growth = end.saturating_sub(size);
    if armed.grown.saturating_add(growth) > budget {
        return IoVerdict::Fail(io::Error::from_raw_os_error(libc::ENOSPC));
    }
    armed.grown += growth;
    armed.sizes.insert(path.to_path_buf(), size.max(end));
    IoVerdict::Proceed
}

impl IoHook for Faults {
    /// Decide an operation by the fault armed over its path, if any is
    ///
    /// # Arguments
    ///
    /// * `path` - The path of the file or directory
    /// * `op` - What the operation is about to do
    fn check(&self, path: &Path, op: IoOp) -> IoVerdict {
        // nothing armed is nothing to decide
        if !ARMED.load(Ordering::Relaxed) {
            return IoVerdict::Proceed;
        }
        let mut table = table();
        let Some(armed) = covering(&mut table, path) else {
            return IoVerdict::Proceed;
        };
        match (armed.fault, op) {
            // a lost device answers nothing
            (Fault::Lost, _) => IoVerdict::Fail(lost()),
            // a full disk refuses a write that grows a file past the budget, and only that
            (Fault::Full { budget }, IoOp::Write { pos, len }) => grow(armed, path, pos, len as u64, budget),
            // and an allocation ahead of the writes, which grows the file as they would have (F96)
            (Fault::Full { budget }, IoOp::Allocate { pos, len }) => grow(armed, path, pos, len, budget),
            // a tear cuts the one write that crosses its mark, and nothing after it
            (Fault::Torn { after_bytes }, IoOp::Write { len, .. }) if !armed.torn => {
                let after = armed.written.saturating_add(len as u64);
                if after > after_bytes {
                    armed.torn = true;
                    let keep = after_bytes.saturating_sub(armed.written);
                    return IoVerdict::Tear(usize::try_from(keep).unwrap_or(usize::MAX));
                }
                armed.written = after;
                IoVerdict::Proceed
            }
            // anything else under a full or torn directory goes ahead
            _ => IoVerdict::Proceed,
        }
    }

    /// End the process once a torn write's start is on the device
    ///
    /// # Arguments
    ///
    /// * `path` - The file the write was torn in
    /// * `written` - How many of its bytes reached the device
    fn torn(&self, path: &Path, written: usize) {
        tracing::error!(
            msg = "dying at an armed torn write",
            path = %path.display(),
            written
        );
        // exits with 137, the way a kill and a crash point do, with nothing flushed
        if EXIT_ON_TEAR.load(Ordering::Relaxed) {
            std::process::exit(137);
        }
    }
}

/// Arm a fault for a directory and everything under it, replacing one armed there before
///
/// # Arguments
///
/// * `dir` - The directory
/// * `fault` - The fault
pub fn arm(dir: &Path, fault: Fault) {
    // the hook is set on the first fault, and never before, so a process that arms nothing
    // pays nothing for it
    glommio::io::set_io_hook(&HOOK);
    let mut table = table();
    table.retain(|armed| armed.dir != dir);
    table.push(Armed {
        dir: dir.to_path_buf(),
        fault,
        written: 0,
        grown: 0,
        sizes: HashMap::new(),
        torn: false,
    });
    ARMED.store(true, Ordering::Relaxed);
    tracing::warn!(msg = "armed a storage fault", dir = %dir.display(), ?fault);
}

/// Lift the fault armed for a directory, if there is one
///
/// # Arguments
///
/// * `dir` - The directory
pub fn clear(dir: &Path) {
    let mut table = table();
    table.retain(|armed| armed.dir != dir);
    ARMED.store(!table.is_empty(), Ordering::Relaxed);
}

/// Whether any table's sorted inserts are let into a partition not resident without its read: one load while none is
static BLIND_INSERTS_ANY: AtomicBool = AtomicBool::new(false);

/// The tables whose sorted inserts are let into a partition not resident without its read, by table identity
static BLIND_INSERTS: Mutex<Vec<u64>> = Mutex::new(Vec::new());

/// Let a table's sorted inserts into a partition not resident go in without its read, as new rows over an archive
/// not yet read, the layout a build before item 453 made of every such insert and a cluster below wire 26 still
/// makes, or judge them again ([item 453](../../../docs/src/appendix/resolved/key-named-for-every-table.md))
///
/// A test that holds partitions so (`check_disk` over an archive, item 241's layout) arms it for its own table; an
/// insert of another key's row into such a partition joins it unjudged, as it did before item 453.
///
/// # Arguments
///
/// * `table` - The table's identity
/// * `blind` - Whether its inserts go in without the read
pub fn blind_sorted_inserts(table: u64, blind: bool) {
    let mut tables = BLIND_INSERTS.lock().unwrap_or_else(PoisonError::into_inner);
    tables.retain(|held| *held != table);
    if blind {
        tables.push(table);
    }
    BLIND_INSERTS_ANY.store(!tables.is_empty(), Ordering::Relaxed);
}

/// Whether a table's sorted inserts go into a partition not resident without its read: one load while none does
///
/// # Arguments
///
/// * `table` - The table's identity
#[must_use]
pub fn sorted_inserts_blind(table: u64) -> bool {
    BLIND_INSERTS_ANY.load(Ordering::Relaxed)
        && BLIND_INSERTS.lock().unwrap_or_else(PoisonError::into_inner).contains(&table)
}

/// Whether any table's sorted inserts start every partition as new rows over an archive not yet read: one load while
/// none does
static OVER_DISK_ANY: AtomicBool = AtomicBool::new(false);

/// The tables whose sorted inserts start every partition as new rows over an archive not yet read, by table identity
static OVER_DISK: Mutex<Vec<u64>> = Mutex::new(Vec::new());

/// Have a table's sorted inserts start every partition as new rows over an archive not yet read (`check_disk`), even
/// where the archive map rules its key out, as every insert did before O210, or start it whole there again
/// ([O210](../../../docs/src/appendix/optimizations.md#o210-a-sorted-partition-written-fresh-stays-an-overlay-after-its-merge-so-a-scan-reads-its-archive))
///
/// A test of what such a partition asks of storage
/// ([Resolved #80](../../../docs/src/appendix/resolved/never-flushed-partitions.md)) arms it for its own table.
///
/// # Arguments
///
/// * `table` - The table's identity
/// * `over` - Whether its new partitions assume rows on disk
pub fn sorted_partitions_over_disk(table: u64, over: bool) {
    let mut tables = OVER_DISK.lock().unwrap_or_else(PoisonError::into_inner);
    tables.retain(|held| *held != table);
    if over {
        tables.push(table);
    }
    OVER_DISK_ANY.store(!tables.is_empty(), Ordering::Relaxed);
}

/// Whether a table's sorted inserts start every partition as new rows over an archive not yet read: one load while
/// none does
///
/// # Arguments
///
/// * `table` - The table's identity
#[must_use]
pub fn sorted_partitions_start_over_disk(table: u64) -> bool {
    OVER_DISK_ANY.load(Ordering::Relaxed) && OVER_DISK.lock().unwrap_or_else(PoisonError::into_inner).contains(&table)
}

/// Whether this process's peer hellos withhold `CAP_NAMED_BUNDLES_V1`, as a build before item 453 never offers it
static NAMED_BUNDLES_WITHHELD: AtomicBool = AtomicBool::new(false);

/// Withhold `CAP_NAMED_BUNDLES_V1` from every peer hello this process writes, or offer it again, so a test's node
/// stands in for a build before item 453 at every link it negotiates after
/// ([item 453](../../../docs/src/appendix/resolved/key-named-for-every-table.md))
///
/// # Arguments
///
/// * `withheld` - Whether the capability is withheld
pub fn withhold_named_bundles(withheld: bool) {
    NAMED_BUNDLES_WITHHELD.store(withheld, Ordering::Relaxed);
}

/// Whether this process's peer hellos withhold `CAP_NAMED_BUNDLES_V1`: one load while nothing is armed
#[must_use]
pub fn named_bundles_withheld() -> bool {
    NAMED_BUNDLES_WITHHELD.load(Ordering::Relaxed)
}

/// Whether this process's control member sends the leader no status report
static REPORTS_WITHHELD: AtomicBool = AtomicBool::new(false);

/// Withhold every status report this process's control member would send the leader, or send them again, so a
/// test's member joins and is never heard from, as one killed before its first report is
/// ([item 459](../../../docs/src/appendix/resolved/unreported-member-never-judged.md))
///
/// # Arguments
///
/// * `withheld` - Whether the reports are withheld
pub fn withhold_reports(withheld: bool) {
    REPORTS_WITHHELD.store(withheld, Ordering::Relaxed);
}

/// Whether this process's control member withholds its status reports: one load while nothing is armed
#[must_use]
pub fn reports_withheld() -> bool {
    REPORTS_WITHHELD.load(Ordering::Relaxed)
}

/// Read a fault as a test spells it: `torn <bytes>`, `full <bytes>` or `lost`
///
/// # Arguments
///
/// * `spec` - The fault as spelled
///
/// # Errors
///
/// Refuses a fault this module does not know, and a byte count that is not a number.
pub fn parse(spec: &str) -> Result<Fault, String> {
    // the kind, then its byte count where it takes one
    let mut words = spec.split_whitespace();
    let bytes = |word: Option<&str>| -> Result<u64, String> {
        word.ok_or_else(|| format!("{spec:?} names no byte count"))?
            .parse()
            .map_err(|error| format!("{spec:?} has a bad byte count: {error}"))
    };
    match words.next() {
        Some("torn") => Ok(Fault::Torn {
            after_bytes: bytes(words.next())?,
        }),
        Some("full") => Ok(Fault::Full {
            budget: bytes(words.next())?,
        }),
        Some("lost") => Ok(Fault::Lost),
        _ => Err(format!(
            "{spec:?} is not a fault; a fault is torn <bytes>, full <bytes> or lost"
        )),
    }
}

/// Refuse an operation through `std::fs` on a path under a lost directory
///
/// The storage marker, its lock and the hosting table are written without glommio, so they ask
/// here. A full or torn directory lets them through: they are a few hundred bytes, written whole.
///
/// # Arguments
///
/// * `path` - The path about to be opened, read or written
///
/// # Errors
///
/// `EIO` when a lost fault is armed over the path.
pub fn guard(path: &Path) -> io::Result<()> {
    // nothing armed is nothing to refuse
    if !ARMED.load(Ordering::Relaxed) {
        return Ok(());
    }
    match covering(&mut table(), path).map(|armed| armed.fault) {
        Some(Fault::Lost) => Err(lost()),
        _ => Ok(()),
    }
}

/// The free bytes a full fault armed over a path leaves, if one is
///
/// A full fault's directory reports what is left of its budget as its free bytes, so a node
/// sees its disk fill the way a real one would and sheds before it fails, if its reserve says to.
///
/// # Arguments
///
/// * `path` - The path free bytes are asked of
#[must_use]
pub fn free_bytes_under(path: &Path) -> Option<u64> {
    // nothing armed is the filesystem's own answer
    if !ARMED.load(Ordering::Relaxed) {
        return None;
    }
    match covering(&mut table(), path) {
        Some(Armed {
            fault: Fault::Full { budget },
            grown,
            ..
        }) => Some(budget.saturating_sub(*grown)),
        _ => None,
    }
}

/// Whether any path's key has been forced, which is all the object layer looks at otherwise
static PATHS_FORCED: AtomicBool = AtomicBool::new(false);

/// The prefixes whose paths are forced onto one key, and the key each is forced onto
static FORCED_KEYS: Mutex<Vec<(String, u64)>> = Mutex::new(Vec::new());

/// Force every path that starts with a prefix onto one key, as a collision of the path hash would
///
/// Two paths whose hashes collide are two entries of one `ObjectMeta` row, told apart by the whole
/// path ([P14](../../../docs/src/object-storage/contract.md), [S3](../../../docs/src/object-storage/objects.md#path-identity)).
/// A 64 bit hash does not collide on demand, so a test forces one here: every path under the prefix
/// hashes to `key` in this process's object layer, and nothing else does
/// ([F80](../../../docs/src/features/object-wire.md)). Until one is forced the object layer pays
/// one relaxed load a path.
///
/// # Arguments
///
/// * `prefix` - The prefix of the paths to force
/// * `key` - The key they all hash to
pub fn force_path_key(prefix: &str, key: u64) {
    // the prefix and its key, then the flag every path reads first
    let mut forced = FORCED_KEYS.lock().unwrap_or_else(PoisonError::into_inner);
    forced.retain(|(held, _)| held != prefix);
    forced.push((prefix.to_string(), key));
    PATHS_FORCED.store(true, Ordering::Release);
}

/// Stop forcing every prefix [`force_path_key`] forced
pub fn clear_path_keys() {
    // empty the table, then the flag
    FORCED_KEYS
        .lock()
        .unwrap_or_else(PoisonError::into_inner)
        .clear();
    PATHS_FORCED.store(false, Ordering::Release);
}

/// The key an object's `ObjectMeta` row lives under: its path's hash, or the key a test forced
///
/// # Arguments
///
/// * `path` - The object's path
#[must_use]
pub fn path_key(path: &str) -> u64 {
    // nothing forced: the hash, after one load
    if !PATHS_FORCED.load(Ordering::Acquire) {
        return crate::shared::objects::path_key(path);
    }
    // the key forced for the longest prefix of this path, if any
    let forced = FORCED_KEYS.lock().unwrap_or_else(PoisonError::into_inner);
    forced
        .iter()
        .filter(|(prefix, _)| path.starts_with(prefix.as_str()))
        .max_by_key(|(prefix, _)| prefix.len())
        .map_or_else(|| crate::shared::objects::path_key(path), |(_, key)| *key)
}

/// Whether every table's segment merges are held, as a compactor hundreds of jobs behind holds them
static MERGES_HELD: AtomicBool = AtomicBool::new(false);

/// How many of the next segment merges fail before they read anything
static MERGES_TO_FAIL: AtomicU64 = AtomicU64::new(0);

/// Hold every table's segment merges in its compactor's backlog, or let them go
///
/// A held merge stays queued where a backlog would keep it: a cut, an install and an archive
/// pass still run, and the shard hands the compactor segments as ever. What lets a test find the
/// state a node far behind its merges is in, between a segment's hand-off and its merge
/// ([item 260](../../../docs/src/appendix/resolved/checkpoint-in-segment-order.md)). Until one is
/// held a compactor pays one relaxed load a job.
///
/// # Arguments
///
/// * `hold` - Whether to hold them
pub fn hold_merges(hold: bool) {
    MERGES_HELD.store(hold, Ordering::Release);
}

/// Whether a test holds every segment merge
#[must_use]
pub fn merges_held() -> bool {
    MERGES_HELD.load(Ordering::Acquire)
}

/// Whether every table's merges, passes and installs are held from writing fields records
static FIELDS_RECORDS_HELD: AtomicBool = AtomicBool::new(false);

/// Hold every table from writing fields records, or let them write again, so a test reads a table
/// as a build before them wrote it beside one that has them
/// ([F155](../../../docs/src/features/listing-fields-apart.md))
///
/// # Arguments
///
/// * `hold` - Whether to hold them
pub fn hold_fields_records(hold: bool) {
    FIELDS_RECORDS_HELD.store(hold, Ordering::Release);
}

/// Whether a test holds every table from writing fields records
#[must_use]
pub fn fields_records_held() -> bool {
    FIELDS_RECORDS_HELD.load(Ordering::Acquire)
}

/// Fail the next segment merges before they read anything, so each is tried again
///
/// A merge that fails before it writes is set aside and tried again after a backoff, as an
/// unreadable segment's or a corrupt record's is ([Resolved #91](../../../docs/src/appendix/resolved/compaction-retry.md),
/// [Resolved #166](../../../docs/src/appendix/resolved/segment-compaction-corrupt-loop.md)).
///
/// # Arguments
///
/// * `count` - How many merges to fail
pub fn fail_merges(count: u64) {
    MERGES_TO_FAIL.store(count, Ordering::Release);
}

/// Whether the merge about to run is one a test asked to fail, counting it if so
#[must_use]
pub fn fail_this_merge() -> bool {
    // nothing armed: one load
    if MERGES_TO_FAIL.load(Ordering::Acquire) == 0 {
        return false;
    }
    // one of the armed failures taken, unless another merge took the last
    MERGES_TO_FAIL
        .try_update(Ordering::AcqRel, Ordering::Acquire, |left| {
            left.checked_sub(1)
        })
        .is_ok()
}

/// Whether any group's copy is held from standing, so the check costs one load until a test holds
/// one
static ELECTIONS_HELD_ANY: AtomicBool = AtomicBool::new(false);

/// The groups whose copy on this node a test holds from standing for their elections, by id
static ELECTIONS_HELD: Mutex<Vec<u64>> = Mutex::new(Vec::new());

/// Hold a group's copy on this node from standing for its elections, or let it stand again
///
/// The fixture's `ELECT <group> off` sets openraft's switch through the shard, and the shard sets
/// the switch again whenever its own rule for standing changes: a link that comes back, a reserve
/// that lifts, a head start that ends. Each of those reads the hold first, so a copy a test keeps
/// from standing stays kept until the test lets it go (item 142). A transfer of the lead still
/// elects it: openraft's handoff does not ask the switch.
///
/// # Arguments
///
/// * `group` - The group, by its id
/// * `held` - Whether it is held
pub fn hold_elections(group: u64, held: bool) {
    let mut table = ELECTIONS_HELD.lock().unwrap_or_else(PoisonError::into_inner);
    // at most one entry a group, there while it is held
    table.retain(|id| *id != group);
    if held {
        table.push(group);
    }
    ELECTIONS_HELD_ANY.store(!table.is_empty(), Ordering::Release);
}

/// Whether a group's copy on this node is held from standing for its elections
///
/// # Arguments
///
/// * `group` - The group, by its id
#[must_use]
pub fn elections_held(group: u64) -> bool {
    // nothing held: one load
    if !ELECTIONS_HELD_ANY.load(Ordering::Acquire) {
        return false;
    }
    ELECTIONS_HELD
        .lock()
        .unwrap_or_else(PoisonError::into_inner)
        .contains(&group)
}

/// Whether any table's walk reads are held, so the check costs one load until a test holds one
static WALK_READS_HELD_ANY: AtomicBool = AtomicBool::new(false);

/// The walk pages a test holds before their reads, by table identity and class
static WALK_READS_HELD: Mutex<Vec<(u64, crate::shared::protocol::admin::WalkClass)>> = Mutex::new(Vec::new());

/// How many walk pages are waiting in a hold right now
static WALK_READS_WAITING: AtomicU64 = AtomicU64::new(0);

/// Hold the reads of a table's walk pages of one class, or let them go
///
/// A held page is admitted and counted in flight, and its reads wait before they start, so a test
/// can fill a class's count and see what a page of another class is answered
/// ([F116](../../../docs/src/features/scan-admission.md)). Keyed by table, since every test of a
/// binary shares these statics.
///
/// # Arguments
///
/// * `table` - The table, by its identity
/// * `class` - The class of the pages held
/// * `held` - Whether they are held
pub fn hold_walk_reads(table: u64, class: crate::shared::protocol::admin::WalkClass, held: bool) {
    let mut entries = WALK_READS_HELD.lock().unwrap_or_else(PoisonError::into_inner);
    // at most one entry a table and class, there while it is held
    entries.retain(|entry| *entry != (table, class));
    if held {
        entries.push((table, class));
    }
    WALK_READS_HELD_ANY.store(!entries.is_empty(), Ordering::Release);
}

/// Whether a table's walk pages of a class are held before their reads
///
/// # Arguments
///
/// * `table` - The table, by its identity
/// * `class` - The page's class
#[must_use]
pub fn walk_reads_held(table: u64, class: crate::shared::protocol::admin::WalkClass) -> bool {
    // nothing held: one load
    if !WALK_READS_HELD_ANY.load(Ordering::Acquire) {
        return false;
    }
    WALK_READS_HELD
        .lock()
        .unwrap_or_else(PoisonError::into_inner)
        .contains(&(table, class))
}

/// Wait while a page's reads are held, counted as waiting the whole time
///
/// A page its waiter gives up meanwhile leaves the hold, as it leaves any wait of its device's
/// ([item 355](../../../docs/src/appendix/resolved/scan-pages-served-in-turn.md)).
///
/// # Arguments
///
/// * `table` - The table, by its identity
/// * `class` - The page's class
/// * `given_up` - Whether the page's waiter gave it up
pub async fn wait_walk_reads(
    table: u64,
    class: crate::shared::protocol::admin::WalkClass,
    given_up: impl Fn() -> bool,
) {
    // nothing held: no wait and no count
    if !walk_reads_held(table, class) {
        return;
    }
    WALK_READS_WAITING.fetch_add(1, Ordering::AcqRel);
    while walk_reads_held(table, class) && !given_up() {
        glommio::timer::sleep(std::time::Duration::from_millis(1)).await;
    }
    WALK_READS_WAITING.fetch_sub(1, Ordering::AcqRel);
}

/// How many walk pages are waiting in a hold right now, which a test waits on rather than a time
#[must_use]
pub fn walk_reads_waiting() -> u64 {
    WALK_READS_WAITING.load(Ordering::Acquire)
}

/// The time between pages placed from a shard's place queue that a test has every shard take in place of
/// what it measured, in nanoseconds, zero for none
static QUEUE_DRAIN_NANOS: AtomicU64 = AtomicU64::new(0);

/// Have every shard's place queue take this as the time between pages placed from it, or measure its own again
///
/// A queue holds as many pages as it drains in a client's least shed wait, which a test whose pages are held
/// cannot time, so a test sets it here
/// ([O220](../../../docs/src/appendix/optimizations.md#o220-a-page-shed-past-a-shards-place-queue-waits-out-its-clients-shed-wait)).
///
/// # Arguments
///
/// * `every` - The time between placements, or none to measure it again
pub fn set_queue_drain(every: Option<std::time::Duration>) {
    // zero is none, so a zero interval is held as a nanosecond
    let nanos = every.map_or(0, |every| u64::try_from(every.as_nanos()).unwrap_or(u64::MAX).max(1));
    QUEUE_DRAIN_NANOS.store(nanos, Ordering::Release);
}

/// The time between pages placed from a shard's place queue that a test set, if one (O220)
#[must_use]
pub fn queue_drain() -> Option<std::time::Duration> {
    // nothing set: one load
    let nanos = QUEUE_DRAIN_NANOS.load(Ordering::Acquire);
    (nanos > 0).then(|| std::time::Duration::from_nanos(nanos))
}

/// Whether a page of fields alone captures a resident row whole, as every page did before F158
static RESIDENT_WHOLE: AtomicBool = AtomicBool::new(false);

/// Have a page of fields alone capture each resident row whole again, inline bytes and all, or stop
///
/// Since [F158](../../../docs/src/features/bucket-listing-on-the-shard.md) a listing's loaded row of
/// inline objects is captured as its fields, and since
/// [O190](../../../docs/src/appendix/optimizations.md#o190-a-listing-shares-a-recently-read-row-whole-its-inline-bytes-counted-against-its-page)
/// one held as its archive's bytes too; this puts both captures back as they were, a loaded row
/// serialized whole and one held as its archive's bytes shared, so a measurement in process sets the
/// two side by side. Process wide: a test that sets it takes a turn.
///
/// # Arguments
///
/// * `whole` - Whether resident rows are captured whole
pub fn capture_resident_whole(whole: bool) {
    RESIDENT_WHOLE.store(whole, Ordering::Release);
}

/// Whether a page of fields alone captures its resident rows whole, as a test asked
#[must_use]
pub fn resident_whole() -> bool {
    RESIDENT_WHOLE.load(Ordering::Acquire)
}

/// Whether a scan page's waves read nothing on past their own tablet and its walks take no record
/// their page kept, as a test or a measurement asked
/// ([O191](../../../docs/src/appendix/optimizations.md#o191-a-listing-of-inline-objects-reads-its-fields-records-a-few-at-a-time-scattered-by-merge-job))
static READ_ON_HELD: AtomicBool = AtomicBool::new(false);

/// Hold every scan page's reading on, or let it go again
///
/// Held, a wave reads its own tablet's records alone and no walk takes a record its page kept, which
/// is how every page read before O191, so one binary alternates both ways. Process wide: a test that
/// sets it takes a turn.
///
/// # Arguments
///
/// * `held` - Whether reading on is held
pub fn hold_read_on(held: bool) {
    READ_ON_HELD.store(held, Ordering::Release);
}

/// Whether a test or a measurement holds every scan page's reading on
#[must_use]
pub fn read_on_held() -> bool {
    READ_ON_HELD.load(Ordering::Acquire)
}

/// How many draws of a scan's chunks of rows go on before one is shed, plus one; zero for none
static ROW_CHUNK_SHED_IN: AtomicU64 = AtomicU64::new(0);

/// Shed one draw of a scan's chunk of rows from the scan budget, after some go through, or stop
///
/// A chunk of a page answered in rows is drawn from the scan budget before it is made, and a draw
/// that finds no room within its wait sheds; a test sheds one this way to see what the page answers
/// ([item 389](../../../docs/src/appendix/resolved/rows-page-shed-answers-what-it-covered.md)).
/// Process wide: a test that arms it takes a turn.
///
/// # Arguments
///
/// * `after` - How many draws go through before the one shed, or none to stop
pub fn shed_row_chunk(after: Option<u64>) {
    ROW_CHUNK_SHED_IN.store(after.map_or(0, |after| after + 1), Ordering::Release);
}

/// Whether this draw of a scan's chunk of rows is the one a test sheds, counting it if one is armed
#[must_use]
pub fn row_chunk_shed() -> bool {
    // nothing armed: one load
    if ROW_CHUNK_SHED_IN.load(Ordering::Acquire) == 0 {
        return false;
    }
    // count this draw down, shedding the one that reaches the end once
    let mut left = ROW_CHUNK_SHED_IN.load(Ordering::Acquire);
    while left > 0 {
        match ROW_CHUNK_SHED_IN.compare_exchange_weak(left, left - 1, Ordering::AcqRel, Ordering::Acquire) {
            Ok(_) => return left == 1,
            Err(now) => left = now,
        }
    }
    false
}

/// Whether any tablet's walk pages are refused, so the check costs one load until a test refuses one
static WALK_TABLETS_REFUSED_ANY: AtomicBool = AtomicBool::new(false);

/// The tablets whose walk pages a test refuses, by table identity and tablet, with the code each is
/// refused with, how many checks of its copy are let through first, and how many are refused after them,
/// or none for every one
#[allow(clippy::type_complexity)]
static WALK_TABLETS_REFUSED: Mutex<Vec<(u64, u16, crate::shared::protocol::error::ErrorCode, u32, Option<u32>)>> =
    Mutex::new(Vec::new());

/// Refuse every walk page of one tablet of a table by a code, or stop refusing them
///
/// A cluster's copy refuses a page where it stands (`StaleTopology`, `Quarantined`, `Unavailable`),
/// which no standalone node's copy does, so a test refuses one this way to see what a scan's page
/// that refuses a tablet part way answers
/// ([item 387](../../../docs/src/appendix/resolved/reached-never-in-a-refused-tablet.md)). Keyed by
/// table, since every test of a binary shares these statics.
///
/// # Arguments
///
/// * `table` - The table, by its identity
/// * `tablet` - The tablet
/// * `code` - What its pages are refused with, or none to stop refusing them
pub fn refuse_walk_tablet(table: u64, tablet: u16, code: Option<crate::shared::protocol::error::ErrorCode>) {
    refuse_walk_tablet_after(table, tablet, code, 0, None);
}

/// Refuse one tablet's walk pages by a code once some checks of its copy have been let through, or stop
/// refusing them
///
/// What a scan's page that reads a tablet in several walks meets when a later walk is refused, as a copy
/// that moves or is quarantined under the page would refuse it
/// ([item 429](../../../docs/src/appendix/resolved/sub-walks-to-the-pages-bound.md)).
///
/// # Arguments
///
/// * `table` - The table, by its identity
/// * `tablet` - The tablet
/// * `code` - What its pages are refused with, or none to stop refusing them
/// * `through` - How many checks of its copy are let through before the first is refused: a page is
///   checked at its admission and again at its capture, two a walk read
/// * `times` - How many checks are refused after them, or none for every one
pub fn refuse_walk_tablet_after(
    table: u64,
    tablet: u16,
    code: Option<crate::shared::protocol::error::ErrorCode>,
    through: u32,
    times: Option<u32>,
) {
    let mut entries = WALK_TABLETS_REFUSED.lock().unwrap_or_else(PoisonError::into_inner);
    // at most one entry a table and tablet, there while it is refused
    entries.retain(|(held_table, held_tablet, _, _, _)| (*held_table, *held_tablet) != (table, tablet));
    if let Some(code) = code {
        entries.push((table, tablet, code, through, times));
    }
    WALK_TABLETS_REFUSED_ANY.store(!entries.is_empty(), Ordering::Release);
}

/// What a tablet's walk pages are refused with, if a test refuses them
///
/// # Arguments
///
/// * `table` - The table, by its identity
/// * `tablet` - The tablet
#[must_use]
pub fn walk_tablet_refused(table: u64, tablet: u16) -> Option<crate::shared::protocol::error::ErrorCode> {
    // nothing refused: one load
    if !WALK_TABLETS_REFUSED_ANY.load(Ordering::Acquire) {
        return None;
    }
    let mut entries = WALK_TABLETS_REFUSED.lock().unwrap_or_else(PoisonError::into_inner);
    let (_, _, code, through, times) = entries
        .iter_mut()
        .find(|(held_table, held_tablet, _, _, _)| (*held_table, *held_tablet) == (table, tablet))?;
    // a page let through counts down to the first refused, and each refused down to the last
    if *through > 0 {
        *through -= 1;
        return None;
    }
    match times {
        Some(0) => None,
        Some(left) => {
            *left -= 1;
            Some(*code)
        }
        None => Some(*code),
    }
}

/// Whether a test refuses any walk page of a tablet, without counting a check of its copy as
/// [`walk_tablet_refused`] does
///
/// A capture step takes no tablet a test refuses ahead of its walk: its check would use up a count the
/// test made for the checks a walk read makes, and the walk that asks for it later meets the refusal
/// where it would have
/// ([O174](../../../docs/src/appendix/optimizations.md#o174-a-page-takes-one-round-trip-of-its-shards-loop-for-every-tablet-that-holds-anything)).
///
/// # Arguments
///
/// * `table` - The table, by its identity
/// * `tablet` - The tablet
#[must_use]
pub fn walk_tablet_faulted(table: u64, tablet: u16) -> bool {
    // nothing refused: one load
    if !WALK_TABLETS_REFUSED_ANY.load(Ordering::Acquire) {
        return false;
    }
    let entries = WALK_TABLETS_REFUSED.lock().unwrap_or_else(PoisonError::into_inner);
    entries
        .iter()
        .any(|(held_table, held_tablet, _, _, _)| (*held_table, *held_tablet) == (table, tablet))
}

/// Whether any table's partition reads are held, so the check costs one load until a test holds one
static PARTITION_READS_HELD_ANY: AtomicBool = AtomicBool::new(false);

/// The tables whose partition reads a test holds in flight, by identity
static PARTITION_READS_HELD: Mutex<Vec<u64>> = Mutex::new(Vec::new());

/// How many partition reads are waiting in a hold right now
static PARTITION_READS_WAITING: AtomicU64 = AtomicU64::new(0);

/// Hold a table's partition reads in flight, or let them go
///
/// A held read is a get's or a write's read of a partition from its archive, counted in flight
/// on its device and waiting before it reads, so a test can keep a device busy for as long as it
/// likes and see what a scan's reads of it do meanwhile
/// ([F119](../../../docs/src/features/scan-pacing.md)). Keyed by table, since every test of a
/// binary shares these statics.
///
/// # Arguments
///
/// * `table` - The table, by its identity
/// * `held` - Whether its reads are held
pub fn hold_partition_reads(table: u64, held: bool) {
    let mut tables = PARTITION_READS_HELD.lock().unwrap_or_else(PoisonError::into_inner);
    // at most one entry a table, there while it is held
    tables.retain(|entry| *entry != table);
    if held {
        tables.push(table);
    }
    PARTITION_READS_HELD_ANY.store(!tables.is_empty(), Ordering::Release);
}

/// Whether a table's partition reads are held
///
/// # Arguments
///
/// * `table` - The table, by its identity
fn partition_reads_held(table: u64) -> bool {
    PARTITION_READS_HELD
        .lock()
        .unwrap_or_else(PoisonError::into_inner)
        .contains(&table)
}

/// Wait while a table's partition reads are held, counted as waiting the whole time
///
/// # Arguments
///
/// * `table` - The table, by name, its identity read only while something is held
pub async fn wait_partition_reads(table: &str) {
    // nothing held: one load, and no identity hashed
    if !PARTITION_READS_HELD_ANY.load(Ordering::Acquire) {
        return;
    }
    let table = crate::shared::identity::TableId::of(table).0;
    if !partition_reads_held(table) {
        return;
    }
    PARTITION_READS_WAITING.fetch_add(1, Ordering::AcqRel);
    while partition_reads_held(table) {
        glommio::timer::sleep(std::time::Duration::from_millis(1)).await;
    }
    PARTITION_READS_WAITING.fetch_sub(1, Ordering::AcqRel);
}

/// How many partition reads are waiting in a hold right now, which a test waits on rather than a
/// time
#[must_use]
pub fn partition_reads_waiting() -> u64 {
    PARTITION_READS_WAITING.load(Ordering::Acquire)
}

/// Whether any table's partition reads are held once read, so the check costs one load until a test holds one
static READ_LANDINGS_HELD_ANY: AtomicBool = AtomicBool::new(false);

/// The tables whose partition reads a test holds once they have read their records, by identity
static READ_LANDINGS_HELD: Mutex<Vec<u64>> = Mutex::new(Vec::new());

/// How many partition reads are held once read right now
static READ_LANDINGS_WAITING: AtomicU64 = AtomicU64::new(0);

/// Hold a table's partition reads once they have read their records, before they are checked and land, or let
/// them go
///
/// A held read has looked its partition up in the map and read what it named, and lands with that once let go, so
/// a test can have a merge land in the archive and its marking reach the shard between a read and its landing, as a
/// device whose syncs are quick does by itself
/// ([item 506](../../../docs/src/appendix/resolved/tombstones-swept-under-a-read.md)). Keyed by table, since every test of a binary
/// shares these statics.
///
/// # Arguments
///
/// * `table` - The table, by its identity
/// * `held` - Whether its reads are held once read
pub fn hold_read_landings(table: u64, held: bool) {
    let mut tables = READ_LANDINGS_HELD.lock().unwrap_or_else(PoisonError::into_inner);
    // at most one entry a table, there while it is held
    tables.retain(|entry| *entry != table);
    if held {
        tables.push(table);
    }
    READ_LANDINGS_HELD_ANY.store(!tables.is_empty(), Ordering::Release);
}

/// Whether a table's partition reads are held once read
///
/// # Arguments
///
/// * `table` - The table, by its identity
fn read_landings_held(table: u64) -> bool {
    READ_LANDINGS_HELD
        .lock()
        .unwrap_or_else(PoisonError::into_inner)
        .contains(&table)
}

/// Wait while a table's partition reads are held once read, counted as waiting the whole time
///
/// # Arguments
///
/// * `table` - The table, by name, its identity read only while something is held
pub async fn wait_read_landings(table: &str) {
    // nothing held: one load, and no identity hashed
    if !READ_LANDINGS_HELD_ANY.load(Ordering::Acquire) {
        return;
    }
    let table = crate::shared::identity::TableId::of(table).0;
    if !read_landings_held(table) {
        return;
    }
    READ_LANDINGS_WAITING.fetch_add(1, Ordering::AcqRel);
    while read_landings_held(table) {
        glommio::timer::sleep(std::time::Duration::from_millis(1)).await;
    }
    READ_LANDINGS_WAITING.fetch_sub(1, Ordering::AcqRel);
}

/// How many partition reads are held once read right now, which a test waits on rather than a time
#[must_use]
pub fn read_landings_waiting() -> u64 {
    READ_LANDINGS_WAITING.load(Ordering::Acquire)
}

/// Whether any table's archive passes leave their unlinks undone, so a pass costs one load until a
/// test leaves one
static ARCHIVE_UNLINKS_LEFT_ANY: AtomicBool = AtomicBool::new(false);

/// The tables whose archive passes a test told to leave their unlinks undone, by identity
static ARCHIVE_UNLINKS_LEFT: Mutex<Vec<u64>> = Mutex::new(Vec::new());

/// Every archive a pass took out of its map and left on disk because a test asked it to
static ARCHIVES_LEFT: Mutex<Vec<PathBuf>> = Mutex::new(Vec::new());

/// Have a table's archive passes leave their unlinks undone, or do them again
///
/// A pass that removed archives from its map makes that durable, settles the map and returns
/// without unlinking a file, which leaves the disk as a crash between the map's settle and the
/// unlinks would ([item 340](../../../docs/src/appendix/resolved/orphan-archives-swept.md)): files
/// no map names, which only the next start's sweep removes. Keyed by table, since every test of a
/// binary shares these statics.
///
/// # Arguments
///
/// * `table` - The table, by its identity
/// * `left` - Whether its passes leave their unlinks undone
pub fn leave_archive_unlinks(table: u64, left: bool) {
    let mut tables = ARCHIVE_UNLINKS_LEFT.lock().unwrap_or_else(PoisonError::into_inner);
    // at most one entry a table, there while its unlinks are left
    tables.retain(|entry| *entry != table);
    if left {
        tables.push(table);
    }
    ARCHIVE_UNLINKS_LEFT_ANY.store(!tables.is_empty(), Ordering::Release);
}

/// Every archive a pass left on disk because a test asked it to, in the order they were left
#[must_use]
pub fn archives_left() -> Vec<PathBuf> {
    ARCHIVES_LEFT
        .lock()
        .unwrap_or_else(PoisonError::into_inner)
        .clone()
}

/// Whether a pass that removed these archives from its map leaves their unlinks undone,
/// remembering them if it does
///
/// # Arguments
///
/// * `table` - The table, by name, its identity read only while some table's unlinks are left
/// * `paths` - The archives the pass took out of its map
#[must_use]
pub fn leaves_archive_unlinks(table: &str, paths: &[PathBuf]) -> bool {
    // nothing left by any test: one load, and no identity hashed
    if paths.is_empty() || !ARCHIVE_UNLINKS_LEFT_ANY.load(Ordering::Acquire) {
        return false;
    }
    let table = crate::shared::identity::TableId::of(table).0;
    let left = ARCHIVE_UNLINKS_LEFT
        .lock()
        .unwrap_or_else(PoisonError::into_inner)
        .contains(&table);
    // the archives left, for the test to find on disk and to watch go
    if left {
        ARCHIVES_LEFT
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .extend(paths.iter().cloned());
    }
    left
}

/// Whether any table's resolved reads are held, so the check costs one load until a test holds one
static RESOLVED_READS_HELD_ANY: AtomicBool = AtomicBool::new(false);

/// The tables whose resolved reads a test holds, by identity
static RESOLVED_READS_HELD: Mutex<Vec<u64>> = Mutex::new(Vec::new());

/// How many resolved reads are waiting in a hold right now
static RESOLVED_READS_WAITING: AtomicU64 = AtomicU64::new(0);

/// A resolved read counted as waiting until it drops, however its wait ends
struct ResolvedReadWaiting;

impl Drop for ResolvedReadWaiting {
    /// The read waits no longer, let go or dropped with its executor
    fn drop(&mut self) {
        RESOLVED_READS_WAITING.fetch_sub(1, Ordering::AcqRel);
    }
}

/// Hold a table's partition reads between finding a partition's records and reading them
///
/// A held read has looked its partition's chain up in the map and not yet opened an archive, so a
/// test can move or prune the partition under it, as an archive pass does, and see what the read
/// answers once it is let go ([Resolved #343](../../../docs/src/appendix/resolved/moved-partition-read-again.md)).
/// Keyed by table, since every test of a binary shares these statics.
///
/// # Arguments
///
/// * `table` - The table, by its identity
/// * `held` - Whether its resolved reads are held
pub fn hold_resolved_reads(table: u64, held: bool) {
    let mut tables = RESOLVED_READS_HELD
        .lock()
        .unwrap_or_else(PoisonError::into_inner);
    // at most one entry a table, there while it is held
    tables.retain(|entry| *entry != table);
    if held {
        tables.push(table);
    }
    RESOLVED_READS_HELD_ANY.store(!tables.is_empty(), Ordering::Release);
}

/// Whether a table's resolved reads are held
///
/// # Arguments
///
/// * `table` - The table, by its identity
fn resolved_reads_held(table: u64) -> bool {
    RESOLVED_READS_HELD
        .lock()
        .unwrap_or_else(PoisonError::into_inner)
        .contains(&table)
}

/// Wait while a table's resolved reads are held, counted as waiting the whole time
///
/// # Arguments
///
/// * `table` - The table, by name, its identity read only while something is held
pub async fn wait_resolved_reads(table: &str) {
    // nothing held: one load, and no identity hashed
    if !RESOLVED_READS_HELD_ANY.load(Ordering::Acquire) {
        return;
    }
    let table = crate::shared::identity::TableId::of(table).0;
    if !resolved_reads_held(table) {
        return;
    }
    RESOLVED_READS_WAITING.fetch_add(1, Ordering::AcqRel);
    let _waiting = ResolvedReadWaiting;
    while resolved_reads_held(table) {
        glommio::timer::sleep(std::time::Duration::from_millis(1)).await;
    }
}

/// How many resolved reads are waiting in a hold right now, which a test waits on rather than a
/// time
#[must_use]
pub fn resolved_reads_waiting() -> u64 {
    RESOLVED_READS_WAITING.load(Ordering::Acquire)
}

/// Whether any table's page reads are held, so the check costs one load until a test holds one
static PAGE_READS_HELD_ANY: AtomicBool = AtomicBool::new(false);

/// The tables whose scan pages' reads a test holds, by identity
static PAGE_READS_HELD: Mutex<Vec<u64>> = Mutex::new(Vec::new());

/// How many page reads are waiting in a hold right now
static PAGE_READS_WAITING: AtomicU64 = AtomicU64::new(0);

/// A page read counted as waiting until it drops, however its wait ends
struct PageReadWaiting;

impl Drop for PageReadWaiting {
    /// The read waits no longer, let go or dropped with its page
    fn drop(&mut self) {
        PAGE_READS_WAITING.fetch_sub(1, Ordering::AcqRel);
    }
}

/// Hold a table's scan pages' archive reads once each is drawn and paced, before it is read
///
/// A held read is one a page's reader has issued, after its wave was drawn from the page's budget
/// and the read itself paced by its device, so a test can count a page's reads in flight before
/// any is answered, or move a page's records under them
/// ([M23](../../../docs/src/future-work/scans/milestones.md#m23-the-walk-rebuilt-for-load)). Keyed
/// by table, since every test of a binary shares these statics.
///
/// # Arguments
///
/// * `table` - The table, by its identity
/// * `held` - Whether its pages' reads are held
pub fn hold_page_reads(table: u64, held: bool) {
    let mut tables = PAGE_READS_HELD
        .lock()
        .unwrap_or_else(PoisonError::into_inner);
    // at most one entry a table, there while it is held
    tables.retain(|entry| *entry != table);
    if held {
        tables.push(table);
    }
    PAGE_READS_HELD_ANY.store(!tables.is_empty(), Ordering::Release);
}

/// Whether a table's page reads are held
///
/// # Arguments
///
/// * `table` - The table, by its identity
fn page_reads_held(table: u64) -> bool {
    PAGE_READS_HELD
        .lock()
        .unwrap_or_else(PoisonError::into_inner)
        .contains(&table)
}

/// Wait while a table's page reads are held, counted as waiting the whole time
///
/// # Arguments
///
/// * `table` - The table, by name, its identity read only while something is held
pub async fn wait_page_reads(table: &str) {
    // nothing held: one load, and no identity hashed
    if !PAGE_READS_HELD_ANY.load(Ordering::Acquire) {
        return;
    }
    let table = crate::shared::identity::TableId::of(table).0;
    if !page_reads_held(table) {
        return;
    }
    PAGE_READS_WAITING.fetch_add(1, Ordering::AcqRel);
    let _waiting = PageReadWaiting;
    while page_reads_held(table) {
        glommio::timer::sleep(std::time::Duration::from_millis(1)).await;
    }
}

/// How many page reads are waiting in a hold right now, which a test waits on rather than a time
#[must_use]
pub fn page_reads_waiting() -> u64 {
    PAGE_READS_WAITING.load(Ordering::Acquire)
}

/// Whether a test holds every loop's encode steps, so the check costs one load until it does
static ENCODE_STEPS_HELD: AtomicBool = AtomicBool::new(false);

/// How many encode steps a hold lets run before it holds the rest
static ENCODE_STEPS_LEFT: AtomicU64 = AtomicU64::new(0);

/// How many times a loop found an encode step it was held from running
static ENCODE_STEPS_DECLINED: AtomicU64 = AtomicU64::new(0);

/// Hold every shard's encode steps once a count of them has run, or let them go
///
/// A held step waits at the head of its loop's second inbox, which runs nothing behind it, so a
/// test can evict, compact or rewrite a planned partition between a scan page's plan and its
/// encoding, or between two of its pieces, and see what the page hands out once it is let go
/// ([M23](../../../docs/src/future-work/scans/milestones.md#m23-the-walk-rebuilt-for-load)). Process
/// wide, so a test that holds them runs in a binary of its own; a loop held from a step looks
/// again only at its next message.
///
/// # Arguments
///
/// * `run_first` - How many more steps run before the rest are held; none lets every step go
pub fn hold_encode_steps(run_first: Option<u64>) {
    // the count first, so no step slips past a hold being set
    match run_first {
        Some(count) => {
            ENCODE_STEPS_LEFT.store(count, Ordering::Release);
            ENCODE_STEPS_HELD.store(true, Ordering::Release);
        }
        None => ENCODE_STEPS_HELD.store(false, Ordering::Release),
    }
}

/// Whether the encode step at the head of a loop's second inbox may run now: always unless a test
/// holds them, and then only one of those the hold lets run first, a decline counted otherwise
#[must_use]
pub fn encode_step_runs() -> bool {
    // nothing held: one load
    if !ENCODE_STEPS_HELD.load(Ordering::Acquire) {
        return true;
    }
    // one of those the hold lets run first, if any is left
    let mut left = ENCODE_STEPS_LEFT.load(Ordering::Acquire);
    while left > 0 {
        match ENCODE_STEPS_LEFT.compare_exchange_weak(left, left - 1, Ordering::AcqRel, Ordering::Acquire) {
            Ok(_) => return true,
            Err(now) => left = now,
        }
    }
    ENCODE_STEPS_DECLINED.fetch_add(1, Ordering::AcqRel);
    false
}

/// How many times a loop was held from an encode step, which a test waits on rather than a time
#[must_use]
pub fn encode_steps_declined() -> u64 {
    ENCODE_STEPS_DECLINED.load(Ordering::Acquire)
}

/// Whether every object store request records the cpu it ran on, for a test of S13's rule
static SERVED_ON: AtomicBool = AtomicBool::new(false);

/// Have every object store request record the cpu it ran on, which a test of S13's rule reads, or
/// stop: a system call, a lock and an insert a request, which nothing but such a test reads
/// ([O153](../../../docs/src/appendix/optimizations.md#o153-always-on-measuring-logic-behind-a-feature-flag-measured)).
/// Process wide.
///
/// # Arguments
///
/// * `tracked` - Whether requests record their cpu
pub fn track_served_on(tracked: bool) {
    SERVED_ON.store(tracked, Ordering::Release);
}

/// Whether object store requests record the cpu they ran on: one load while nothing asks
#[must_use]
pub fn served_on_tracked() -> bool {
    SERVED_ON.load(Ordering::Relaxed)
}

/// Whether a node started from now on takes its loopback interface for a link its scans' answers
/// are paced on
static LOOPBACK_PACED: AtomicBool = AtomicBool::new(false);

/// Have every node started from now on pace its scans' answers on loopback as on a link of the
/// speed its config names, or a gigabit, or stop: a node in process and its client meet on
/// loopback, which a node otherwise never paces, since it shares no wire
/// ([F147](../../../docs/src/features/scan-link-pace.md)). Read once, as a node reads its links at
/// its start. Process wide.
///
/// # Arguments
///
/// * `paced` - Whether loopback is paced
pub fn pace_loopback(paced: bool) {
    LOOPBACK_PACED.store(paced, Ordering::Release);
}

/// Whether a node starting now paces its scans' answers on loopback
#[must_use]
pub fn loopback_paced() -> bool {
    LOOPBACK_PACED.load(Ordering::Acquire)
}

/// Whether a WAL shares its device's flushes on a filesystem that may not overwrite in place, for
/// a test on the repository's btrfs
static SHARED_WAL_ANYWHERE: AtomicBool = AtomicBool::new(false);

/// Let a WAL in `shared` mode share its device's flushes on any filesystem, or stop: the
/// repository's test directories are on btrfs, where an overwrite is a new allocation that only
/// its own file's sync commits, so a node refuses the mode there
/// ([F138](../../../docs/src/features/wal-segments-written-ahead.md)). Process wide, and never set
/// outside a test.
///
/// # Arguments
///
/// * `allowed` - Whether any filesystem is taken
pub fn share_wal_flushes_anywhere(allowed: bool) {
    SHARED_WAL_ANYWHERE.store(allowed, Ordering::Release);
}

/// Whether a test lets a WAL share its device's flushes on any filesystem
#[must_use]
pub fn wal_flushes_shared_anywhere() -> bool {
    SHARED_WAL_ANYWHERE.load(Ordering::Acquire)
}

/// What a test says one row of every encode step costs, in nanoseconds, none at zero
static ENCODE_ROW_NANOS: AtomicU64 = AtomicU64::new(0);

/// Say what one row of every shard's encode steps costs, so a test knows how many rows a step
/// takes, or let each shard size its steps by what they have shown a row costs again
/// ([item 347](../../../docs/src/appendix/resolved/encode-steps-by-rows.md)). Process wide, so a
/// test that says it runs in a binary of its own.
///
/// # Arguments
///
/// * `cost` - What a row costs, none to go back to what the steps show
pub fn fix_encode_row_cost(cost: Option<std::time::Duration>) {
    // a cost said is at least a nanosecond, so none stays zero
    let nanos = cost.map_or(0, |cost| u64::try_from(cost.as_nanos()).unwrap_or(u64::MAX).max(1));
    ENCODE_ROW_NANOS.store(nanos, Ordering::Release);
}

/// What a test says one row of an encode step costs, in nanoseconds, if it says
#[must_use]
pub fn encode_row_cost() -> Option<u64> {
    // nothing said: one load
    let nanos = ENCODE_ROW_NANOS.load(Ordering::Acquire);
    (nanos > 0).then_some(nanos)
}

/// What a test says one key an ordered page's index step looks at costs, in nanoseconds, none at zero
static INDEX_KEY_NANOS: AtomicU64 = AtomicU64::new(0);

/// Say what one key an ordered page's index step looks at costs, so a test knows how many entries a step takes,
/// or let each index size its pages' steps by what they have shown a key costs again
/// ([item 468](../../../docs/src/appendix/resolved/ordered-index-steps-by-their-cost.md)).
/// Process wide, so a test that says it takes its turn with every other row of its binary.
///
/// # Arguments
///
/// * `cost` - What a key costs, none to go back to what the steps show
pub fn fix_index_key_cost(cost: Option<std::time::Duration>) {
    // a cost said is at least a nanosecond, so none stays zero
    let nanos = cost.map_or(0, |cost| u64::try_from(cost.as_nanos()).unwrap_or(u64::MAX).max(1));
    INDEX_KEY_NANOS.store(nanos, Ordering::Release);
}

/// What a test says one key an ordered page's index step looks at costs, in nanoseconds, if it says
#[must_use]
pub fn index_key_cost() -> Option<u64> {
    // nothing said: one load
    let nanos = INDEX_KEY_NANOS.load(Ordering::Acquire);
    (nanos > 0).then_some(nanos)
}

/// How long a test says an ordered page's range may hold its thread, in nanoseconds; zero for the engine's own
/// `INDEX_STEP_TIME`
static INDEX_RANGE_NANOS: AtomicU64 = AtomicU64::new(0);

/// Say how long an ordered page's range may hold its thread before it stops past its fewest keys, or go back to the
/// engine's own step time, so a test that says what a key costs can have a step take every key it asks for whatever a
/// debug build's keys cost ([item 487](../../../docs/src/appendix/resolved/ordered-index-steps-held-to-their-time.md)). Process wide, so a test
/// that says it takes its turn with every other row of its binary.
///
/// # Arguments
///
/// * `time` - How long a range may hold its thread, none for the engine's own
pub fn hold_index_ranges_to(time: Option<std::time::Duration>) {
    // a time said is at least a nanosecond, so none stays zero
    let nanos = time.map_or(0, |time| u64::try_from(time.as_nanos()).unwrap_or(u64::MAX).max(1));
    INDEX_RANGE_NANOS.store(nanos, Ordering::Release);
}

/// How long a test says an ordered page's range may hold its thread, if it says
#[must_use]
pub fn index_range_time() -> Option<std::time::Duration> {
    // nothing said: one load
    let nanos = INDEX_RANGE_NANOS.load(Ordering::Acquire);
    (nanos > 0).then(|| std::time::Duration::from_nanos(nanos))
}

/// How long a test holds each key an order index's range takes on its thread's own cpu, in nanoseconds, none at zero
static INDEX_KEY_STRETCH_NANOS: AtomicU64 = AtomicU64::new(0);

/// Hold each key every order index's range takes on its thread's own cpu for a time, or stop, so a test sees a range
/// whose keys cost far more than its step was sized for stop at its time
/// ([item 487](../../../docs/src/appendix/resolved/ordered-index-steps-held-to-their-time.md)). Process wide, so a test that stretches keys
/// takes its turn with every other row of its binary.
///
/// # Arguments
///
/// * `stretch` - How long each key is held, none to stop
pub fn stretch_index_keys(stretch: Option<std::time::Duration>) {
    // a stretch said is at least a nanosecond, so none stays zero
    let nanos = stretch.map_or(0, |time| u64::try_from(time.as_nanos()).unwrap_or(u64::MAX).max(1));
    INDEX_KEY_STRETCH_NANOS.store(nanos, Ordering::Release);
}

/// Hold a key a range takes on its thread's cpu as a test asked: nothing, at one load, unless one did
pub fn stretch_index_key() {
    // nothing stretched: one load
    let nanos = INDEX_KEY_STRETCH_NANOS.load(Ordering::Relaxed);
    if nanos > 0 {
        spin_on_cpu(nanos);
    }
}

/// How long a test says an encode step's copy may hold its loop, in nanoseconds; zero for the
/// engine's own `ENCODE_COPY_TIME`
static ENCODE_COPY_NANOS: AtomicU64 = AtomicU64::new(0);

/// Say how long an encode step's copy may hold its loop, as a test's build speed would otherwise
/// decide how many partitions a step takes before its deadline, or none to go back to the engine's
/// ([F137](../../../docs/src/features/encode-steps-together.md))
///
/// # Arguments
///
/// * `time` - How long a step's copy may hold its loop, none for the engine's own
pub fn fix_encode_copy_time(time: Option<std::time::Duration>) {
    // a time said is at least a nanosecond, so none stays zero
    let nanos = time.map_or(0, |time| u64::try_from(time.as_nanos()).unwrap_or(u64::MAX).max(1));
    ENCODE_COPY_NANOS.store(nanos, Ordering::Release);
}

/// How long a test says an encode step's copy may hold its loop, if it says
#[must_use]
pub fn encode_copy_time() -> Option<std::time::Duration> {
    // nothing said: one load
    let nanos = ENCODE_COPY_NANOS.load(Ordering::Acquire);
    (nanos > 0).then(|| std::time::Duration::from_nanos(nanos))
}

/// How long a test says a capture step may hold its loop before it takes no more tablets ahead of their
/// walks, in nanoseconds; zero for the engine's own `AHEAD_TIME`
static AHEAD_NANOS: AtomicU64 = AtomicU64::new(0);

/// Say how long a capture step may hold its loop before it takes no more tablets ahead of their walks,
/// as a test's build speed would otherwise decide how many a step takes, or none to go back to the
/// engine's
/// ([O174](../../../docs/src/appendix/optimizations.md#o174-a-page-takes-one-round-trip-of-its-shards-loop-for-every-tablet-that-holds-anything))
///
/// # Arguments
///
/// * `time` - How long a capture step may take tablets ahead, none for the engine's own
pub fn fix_ahead_time(time: Option<std::time::Duration>) {
    // a time said is at least a nanosecond, so none stays zero
    let nanos = time.map_or(0, |time| u64::try_from(time.as_nanos()).unwrap_or(u64::MAX).max(1));
    AHEAD_NANOS.store(nanos, Ordering::Release);
}

/// How long a test says a capture step may take tablets ahead of their walks, if it says
#[must_use]
pub fn ahead_time() -> Option<std::time::Duration> {
    // nothing said: one load
    let nanos = AHEAD_NANOS.load(Ordering::Acquire);
    (nanos > 0).then(|| std::time::Duration::from_nanos(nanos))
}

/// How a test lengthens a walk page's steps on its loop
/// ([F130](../../../docs/src/features/loop-steps-by-kind.md))
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Stretch {
    /// Spin on the thread's own cpu, as a step's own work would hold its loop
    Spin,
    /// Sleep the thread, off its cpu, as a step a preemption held would
    Sleep,
    /// Map this many bytes of fresh memory and touch every page of it, as a step whose memory the
    /// kernel had to fault in would; the stretch's time is not read
    /// ([item 353](../../../docs/src/appendix/resolved/capture-allocations.md))
    Touch(usize),
}

/// Whether a test lengthens any kind of step, so the check costs one load until it does
static STEPS_STRETCHED: AtomicBool = AtomicBool::new(false);

/// How each kind of step is lengthened, a capture's first, an encode step's second and an ordered page's
/// index step's third ([item 450](../../../docs/src/appendix/resolved/ordered-index-steps-counted.md))
static STEP_STRETCHES: Mutex<[Option<(std::time::Duration, Stretch)>; 3]> = Mutex::new([None, None, None]);

/// Where a kind of step's stretch is kept
///
/// # Arguments
///
/// * `kind` - The kind of step
fn stretch_slot(kind: crate::shared::protocol::stats::StepKind) -> usize {
    match kind {
        crate::shared::protocol::stats::StepKind::Capture => 0,
        crate::shared::protocol::stats::StepKind::Encode => 1,
        crate::shared::protocol::stats::StepKind::Index => 2,
    }
}

/// Lengthen every shard's steps of a kind inside their clock, or stop
///
/// A step spun is held on its thread's own cpu, as one held by its own work is; a step slept is
/// held off its cpu, as one a preemption held is, so a test sees a node's figures tell the two
/// apart ([F130](../../../docs/src/features/loop-steps-by-kind.md)). Process wide, so a test that
/// stretches steps runs in a binary of its own or takes its turn.
///
/// # Arguments
///
/// * `kind` - The kind of step
/// * `stretch` - How long and how, none to stop
pub fn stretch_steps(kind: crate::shared::protocol::stats::StepKind, stretch: Option<(std::time::Duration, Stretch)>) {
    // the stretches first, then whether any is set, so no step reads a flag without its stretch
    let mut stretches = STEP_STRETCHES.lock().unwrap_or_else(PoisonError::into_inner);
    stretches[stretch_slot(kind)] = stretch;
    STEPS_STRETCHED.store(stretches.iter().any(Option::is_some), Ordering::Release);
}

/// Lengthen a step of a kind as a test asked, inside its clock: nothing, at one load, unless one did
///
/// # Arguments
///
/// * `kind` - The kind of step
pub fn stretch_step(kind: crate::shared::protocol::stats::StepKind) {
    // nothing stretched: one load
    if !STEPS_STRETCHED.load(Ordering::Acquire) {
        return;
    }
    let stretch = STEP_STRETCHES.lock().unwrap_or_else(PoisonError::into_inner)[stretch_slot(kind)];
    match stretch {
        // on the thread's own cpu until it has spent the time
        Some((time, Stretch::Spin)) => spin_on_cpu(u64::try_from(time.as_nanos()).unwrap_or(u64::MAX)),
        // off its cpu, as a preemption holds it
        Some((time, Stretch::Sleep)) => std::thread::sleep(time),
        // on its cpu in the kernel, a page fault at a time
        Some((_, Stretch::Touch(bytes))) => touch_fresh_pages(bytes),
        None => (),
    }
}

/// Whether a test lengthens an ordered page's placements of its chunks, so the check costs one load until it does
static CHUNK_PLACES_STRETCHED: AtomicBool = AtomicBool::new(false);

/// How an ordered page's placement of a chunk of its entries is lengthened, if it is
static CHUNK_PLACE_STRETCH: Mutex<Option<(std::time::Duration, Stretch)>> = Mutex::new(None);

/// Lengthen every ordered page's placement of a chunk of its entries, after its draw and before it is serialized,
/// or stop ([item 455](../../../docs/src/appendix/resolved/ordered-chunks-placed-apart.md))
///
/// Beside [`stretch_steps`] of the index's kind, which lengthens the hold that read a step's range, a test sees
/// whether a range's read and a chunk's placement ever share a step. Process wide, as every stretch is.
///
/// # Arguments
///
/// * `stretch` - How long and how, none to stop
pub fn stretch_chunk_places(stretch: Option<(std::time::Duration, Stretch)>) {
    // the stretch first, then whether it is set, so no placement reads the flag without it
    let mut held = CHUNK_PLACE_STRETCH.lock().unwrap_or_else(PoisonError::into_inner);
    *held = stretch;
    CHUNK_PLACES_STRETCHED.store(held.is_some(), Ordering::Release);
}

/// Lengthen a chunk's placement as a test asked: nothing, at one load, unless one did
pub fn stretch_chunk_place() {
    // nothing stretched: one load
    if !CHUNK_PLACES_STRETCHED.load(Ordering::Acquire) {
        return;
    }
    let stretch = *CHUNK_PLACE_STRETCH.lock().unwrap_or_else(PoisonError::into_inner);
    match stretch {
        // on the thread's own cpu until it has spent the time
        Some((time, Stretch::Spin)) => spin_on_cpu(u64::try_from(time.as_nanos()).unwrap_or(u64::MAX)),
        // off its cpu, as a preemption holds it
        Some((time, Stretch::Sleep)) => std::thread::sleep(time),
        // on its cpu in the kernel, a page fault at a time
        Some((_, Stretch::Touch(bytes))) => touch_fresh_pages(bytes),
        None => (),
    }
}

/// How long a test has every check of a get's piece spin on its thread's cpu, zero for not at all
static PIECE_CHECK_NANOS: AtomicU64 = AtomicU64::new(0);

/// How many checks of a get's pieces a test's stretch has lengthened
static PIECE_CHECKS_STRETCHED: AtomicU64 = AtomicU64::new(0);

/// Lengthen every check of a piece a get's load makes, on the thread's own cpu, or stop
/// ([O165](../../../docs/src/appendix/optimizations.md#o165-a-gets-load-of-a-partition-in-pieces-validates-every-piece-in-one-handler-call))
///
/// A piece's check stands for its validation, whatever does it, so a test sees whether a get's load
/// holds its shard for one piece or for all of them. Process wide, so a test that stretches them runs in
/// a binary of its own.
///
/// # Arguments
///
/// * `stretch` - How long each check spins, none to stop
pub fn stretch_piece_checks(stretch: Option<std::time::Duration>) {
    // zero is none, so no check reads a stretch that was never set
    let nanos = stretch.map_or(0, |time| u64::try_from(time.as_nanos()).unwrap_or(u64::MAX));
    PIECE_CHECK_NANOS.store(nanos, Ordering::Release);
}

/// Lengthen a piece's check as a test asked: nothing, at one load, unless one did, and counted when it did
pub fn stretch_piece_check() {
    // nothing stretched: one load
    let nanos = PIECE_CHECK_NANOS.load(Ordering::Acquire);
    if nanos == 0 {
        return;
    }
    // on the thread's own cpu until it has spent the time, as the validation it stands for would
    spin_on_cpu(nanos);
    PIECE_CHECKS_STRETCHED.fetch_add(1, Ordering::AcqRel);
}

/// How many checks of a get's pieces a test's stretch has lengthened since the process began
#[must_use]
pub fn piece_checks_stretched() -> u64 {
    // one load
    PIECE_CHECKS_STRETCHED.load(Ordering::Acquire)
}

/// How long a test has every decode of a merge read's piece spin on its thread's cpu, zero for not at all
static PIECE_DECODE_NANOS: AtomicU64 = AtomicU64::new(0);

/// How many decodes of a merge read's pieces a test's stretch has lengthened
static PIECE_DECODES_STRETCHED: AtomicU64 = AtomicU64::new(0);

/// Lengthen every decode of a piece a get's merge makes, on the thread's own cpu, or stop
/// ([O201](../../../docs/src/appendix/optimizations.md#o201-a-gets-merge-of-a-partition-in-pieces-under-its-resident-rows-deserializes-every-piece-in-one-call))
///
/// A piece's decode stands for its deserialization, whatever does it, so a test sees whether a get's
/// merge of a partition in pieces under its resident rows holds its shard for one piece or for all of
/// them. Process wide, so a test that stretches them runs in a binary of its own.
///
/// # Arguments
///
/// * `stretch` - How long each decode spins, none to stop
pub fn stretch_piece_decodes(stretch: Option<std::time::Duration>) {
    // zero is none, so no decode reads a stretch that was never set
    let nanos = stretch.map_or(0, |time| u64::try_from(time.as_nanos()).unwrap_or(u64::MAX));
    PIECE_DECODE_NANOS.store(nanos, Ordering::Release);
}

/// Lengthen a piece's decode as a test asked: nothing, at one load, unless one did, and counted when it did
pub fn stretch_piece_decode() {
    // nothing stretched: one load
    let nanos = PIECE_DECODE_NANOS.load(Ordering::Acquire);
    if nanos == 0 {
        return;
    }
    // on the thread's own cpu until it has spent the time, as the deserialization it stands for would
    spin_on_cpu(nanos);
    PIECE_DECODES_STRETCHED.fetch_add(1, Ordering::AcqRel);
}

/// How many decodes of a merge read's pieces a test's stretch has lengthened since the process began
#[must_use]
pub fn piece_decodes_stretched() -> u64 {
    // one load
    PIECE_DECODES_STRETCHED.load(Ordering::Acquire)
}

/// The rows a piece of an evicted tree frees that a test set in place of the shard's own, zero for none
static FREE_PIECE_ROWS: AtomicU64 = AtomicU64::new(0);

/// Have every piece of an evicted tree free a test's number of rows, or the shard's own again
/// ([O229](../../../docs/src/appendix/optimizations.md#o229-an-eviction-drops-a-loaded-partitions-whole-tree-in-one-call-on-the-shards-loop))
///
/// A test's partition holds a few thousand rows, where a 64 MiB one holds about 160,000, so it frees them a hundred
/// at a time to be freed in as many pieces as a large one is. Process wide, so a test that sets it runs in a binary
/// of its own.
///
/// # Arguments
///
/// * `rows` - The rows a piece frees, none for the shard's own
pub fn set_free_piece_rows(rows: Option<usize>) {
    FREE_PIECE_ROWS.store(rows.map_or(0, |rows| rows as u64), Ordering::Release);
}

/// The rows a piece of an evicted tree frees that a test set, if it set any: one load
#[must_use]
pub fn free_piece_rows() -> Option<usize> {
    match FREE_PIECE_ROWS.load(Ordering::Acquire) {
        0 => None,
        rows => Some(usize::try_from(rows).unwrap_or(usize::MAX)),
    }
}

/// How long a test has every piece of an evicted tree spin on its thread's cpu, zero for not at all
static FREE_PIECE_NANOS: AtomicU64 = AtomicU64::new(0);

/// How many pieces of evicted trees a test's stretch has lengthened
static FREE_PIECES_STRETCHED: AtomicU64 = AtomicU64::new(0);

/// Lengthen every piece of an evicted tree's freeing, on the thread's own cpu, or stop
/// ([O229](../../../docs/src/appendix/optimizations.md#o229-an-eviction-drops-a-loaded-partitions-whole-tree-in-one-call-on-the-shards-loop))
///
/// A piece's stretch stands for freeing that many rows of a large partition, wherever they are freed, so a test sees
/// whether an eviction holds its shard for one piece or for the whole tree. Process wide, so a test that stretches
/// them runs in a binary of its own.
///
/// # Arguments
///
/// * `stretch` - How long each piece spins, none to stop
pub fn stretch_free_pieces(stretch: Option<std::time::Duration>) {
    // zero is none, so no piece reads a stretch that was never set
    let nanos = stretch.map_or(0, |time| u64::try_from(time.as_nanos()).unwrap_or(u64::MAX));
    FREE_PIECE_NANOS.store(nanos, Ordering::Release);
}

/// Lengthen a piece of an evicted tree's freeing as a test asked: nothing, at one load, unless one did, and counted
/// when it did
pub fn stretch_free_piece() {
    // nothing stretched: one load
    let nanos = FREE_PIECE_NANOS.load(Ordering::Acquire);
    if nanos == 0 {
        return;
    }
    // on the thread's own cpu until it has spent the time, as the frees it stands for would
    spin_on_cpu(nanos);
    FREE_PIECES_STRETCHED.fetch_add(1, Ordering::AcqRel);
}

/// How many pieces of evicted trees a test's stretch has lengthened since the process began
#[must_use]
pub fn free_pieces_stretched() -> u64 {
    // one load
    FREE_PIECES_STRETCHED.load(Ordering::Acquire)
}

/// The parts of a walk page's work off its loop whose polls a test may lengthen
/// ([Resolved #375](../../../docs/src/appendix/resolved/page-hold-was-a-shared-cpu.md))
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PagePoll {
    /// The page's merge, once at each partition it takes
    Merge,
    /// A wave reader, once at each read it issues
    Reader,
    /// A scan page's task, once at each piece of a partition it encodes rows from
    /// ([item 471](../../../docs/src/appendix/known-issues.md#471-a-pages-merge-polls-hold-their-shard-past-100-µs-about-forty-times-a-64-mib-page))
    Task,
    /// The page's merge, once at each cut of a partition inside its records, as it learns where the cut
    /// record ends
    /// ([O223](../../../docs/src/appendix/optimizations.md#o223-a-client-pages-cut-and-its-look-and-a-chunks-rows-and-its-serialize-share-one-poll))
    Cut,
}

/// Whether a test lengthens any page's polls off its loop, so the check costs one load until it does
static PAGE_POLLS_STRETCHED: AtomicBool = AtomicBool::new(false);

/// How each part's polls are lengthened: the merge's first, a reader's second, a task's third and a cut's fourth
static PAGE_POLL_STRETCHES: Mutex<[Option<(std::time::Duration, Stretch)>; 4]> = Mutex::new([None, None, None, None]);

/// Where a part's stretch is kept
///
/// # Arguments
///
/// * `part` - The part
fn page_poll_slot(part: PagePoll) -> usize {
    match part {
        PagePoll::Merge => 0,
        PagePoll::Reader => 1,
        PagePoll::Task => 2,
        PagePoll::Cut => 3,
    }
}

/// Lengthen a poll of every walk page's merge at each partition it takes, of its readers at each
/// read they issue, of a scan page's task at each piece it encodes rows from, or of a merge at each
/// cut of a partition inside its records, inside the poll; or stop
/// ([Resolved #375](../../../docs/src/appendix/resolved/page-hold-was-a-shared-cpu.md),
/// [item 471](../../../docs/src/appendix/known-issues.md#471-a-pages-merge-polls-hold-their-shard-past-100-µs-about-forty-times-a-64-mib-page),
/// [O223](../../../docs/src/appendix/optimizations.md#o223-a-client-pages-cut-and-its-look-and-a-chunks-rows-and-its-serialize-share-one-poll))
///
/// A page's merge and its readers run in their shard's scan or medium queue, apart from its loop's
/// steps, so a test sees their long polls counted by the wall as a step's are. Process wide, as every
/// stretch is.
///
/// # Arguments
///
/// * `part` - Whose polls
/// * `stretch` - How long and how, none to stop
pub fn stretch_page_polls(part: PagePoll, stretch: Option<(std::time::Duration, Stretch)>) {
    // the stretches first, then whether any is set, so no poll reads a flag without its stretch
    let mut stretches = PAGE_POLL_STRETCHES.lock().unwrap_or_else(PoisonError::into_inner);
    stretches[page_poll_slot(part)] = stretch;
    PAGE_POLLS_STRETCHED.store(stretches.iter().any(Option::is_some), Ordering::Release);
}

/// Lengthen a poll of a part of a page's work as a test asked: nothing, at one load, unless one did
///
/// # Arguments
///
/// * `part` - Whose poll it is
pub fn stretch_page_poll(part: PagePoll) {
    // nothing stretched: one load
    if !PAGE_POLLS_STRETCHED.load(Ordering::Acquire) {
        return;
    }
    let stretch = PAGE_POLL_STRETCHES.lock().unwrap_or_else(PoisonError::into_inner)[page_poll_slot(part)];
    match stretch {
        // on the thread's own cpu until it has spent the time
        Some((time, Stretch::Spin)) => spin_on_cpu(u64::try_from(time.as_nanos()).unwrap_or(u64::MAX)),
        // off its cpu, as a preemption holds it
        Some((time, Stretch::Sleep)) => std::thread::sleep(time),
        // on its cpu in the kernel, a page fault at a time
        Some((_, Stretch::Touch(bytes))) => touch_fresh_pages(bytes),
        None => (),
    }
}

/// Whose poll a long poll a test recorded was: a walk page's merge or a scan page's task
/// ([item 471](../../../docs/src/appendix/known-issues.md#471-a-pages-merge-polls-hold-their-shard-past-100-µs-about-forty-times-a-64-mib-page))
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PolledKind {
    /// A walk page's merge, in its shard's scan or medium queue
    Merge,
    /// A scan page's task, in its shard's scan queue
    Task,
}

/// The parts a long poll of a page's merge or task is split into by the wall, each the time from where
/// its work entered the part to where it entered the next or the poll returned
/// ([item 471](../../../docs/src/appendix/known-issues.md#471-a-pages-merge-polls-hold-their-shard-past-100-µs-about-forty-times-a-64-mib-page))
///
/// A poll resumes in the part its last poll returned in, so work a yield cuts is its part's on both
/// sides of the yield. [`PollPart::Rest`] is what a future's work did before it first entered a part.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PollPart {
    /// A merge's heads taken: its resident and archived heads, the map's entries read for them and
    /// the reads planned for the next partitions
    Heads,
    /// A merge's wait for its front partition's read: the readers' answers taken onto their partitions
    Answers,
    /// A merge's fit of a partition into its page, and the cut of one that does not fit whole
    Fit,
    /// A merge's encode of a planned resident partition, in its steps on the loop
    Resident,
    /// A merge's own read of an archived partition's chain, outside its readers
    Read,
    /// A merge's look at one archived record: validated, unless a look kept that it was, and its live
    /// rows counted
    Look,
    /// A merge's copy of a record's live rows, when a tombstone lies among them
    Strip,
    /// A merge's fold of a resident partition, an overlay or a chain's fragments over its base
    Fold,
    /// A merge's hand-out of a partition into its page, and the page's own counts of it
    HandOut,
    /// A task's walk: its answer taken onto the page, and the next walk set up and asked for
    Walk,
    /// A validation of a record no look kept as validated: a task's of a piece, or the validation
    /// inside a merge's look, which is its own part since O225
    Validate,
    /// A task's count of a piece's live rows
    Count,
    /// A task's rows held to the filter and gathered into a chunk
    Rows,
    /// A task's chunk written into the page's answer: drawn, serialized and placed
    Chunk,
    /// A task's release of a walk's partitions and permits once its rows are in the answer
    Release,
    /// What no part named: a future's work before it first entered one
    Rest,
}

/// How many parts a long poll is split into
pub const POLL_PARTS: usize = 16;

impl PollPart {
    /// Every part, in the order a long poll keeps them
    pub const ALL: [PollPart; POLL_PARTS] = [
        PollPart::Heads,
        PollPart::Answers,
        PollPart::Fit,
        PollPart::Resident,
        PollPart::Read,
        PollPart::Look,
        PollPart::Strip,
        PollPart::Fold,
        PollPart::HandOut,
        PollPart::Walk,
        PollPart::Validate,
        PollPart::Count,
        PollPart::Rows,
        PollPart::Chunk,
        PollPart::Release,
        PollPart::Rest,
    ];

    /// Where a long poll keeps this part's time
    #[must_use]
    pub const fn index(self) -> usize {
        // the variants are numbered in the order of ALL
        self as usize
    }

    /// The part's name, as a figure's column says it
    #[must_use]
    pub const fn name(self) -> &'static str {
        match self {
            PollPart::Heads => "heads",
            PollPart::Answers => "answers",
            PollPart::Fit => "fit",
            PollPart::Resident => "resident",
            PollPart::Read => "read",
            PollPart::Look => "look",
            PollPart::Strip => "strip",
            PollPart::Fold => "fold",
            PollPart::HandOut => "hand-out",
            PollPart::Walk => "walk",
            PollPart::Validate => "validate",
            PollPart::Count => "count",
            PollPart::Rows => "rows",
            PollPart::Chunk => "chunk",
            PollPart::Release => "release",
            PollPart::Rest => "rest",
        }
    }
}

/// One poll of a page's merge or task that held its thread past 100 µs by the wall, split into its
/// parts, while a test recorded them
/// ([item 471](../../../docs/src/appendix/known-issues.md#471-a-pages-merge-polls-hold-their-shard-past-100-µs-about-forty-times-a-64-mib-page))
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct LongPoll {
    /// Whose poll it was
    pub kind: PolledKind,
    /// When it began on the monotonic clock, in nanoseconds, so a test can set it beside what its
    /// clients saw on the same clock
    pub began_ns: u64,
    /// How long it held its thread by the wall, in nanoseconds
    pub wall_ns: u64,
    /// Its thread's own cpu in it, never past its wall, in nanoseconds
    pub cpu_ns: u64,
    /// Its wall by part, in nanoseconds, in the order of [`PollPart::ALL`], which sum to its wall
    pub parts: [u64; POLL_PARTS],
    /// The faults its thread took and the times it was switched off its cpu inside it
    pub kernel: crate::shared::protocol::stats::KernelEvents,
}

impl LongPoll {
    /// When it ended on the monotonic clock, in nanoseconds
    #[must_use]
    pub fn ended_ns(&self) -> u64 {
        // its start and its wall, which no poll takes past the clock's range
        self.began_ns.saturating_add(self.wall_ns)
    }

    /// The part that held the most of it, its rest among them
    #[must_use]
    pub fn held_by(&self) -> PollPart {
        // the first of the largest, so a tie names the part marked first
        let mut most = PollPart::Rest;
        let mut held = 0;
        for part in PollPart::ALL {
            if self.parts[part.index()] > held {
                held = self.parts[part.index()];
                most = part;
            }
        }
        most
    }
}

/// The most long polls one recording keeps, so a test that never drains them holds a bounded list:
/// under 40 MiB of them
const LONG_POLLS_KEPT: usize = 200_000;

/// Whether a test records long polls, so a poll and each entry of a part cost one load until one does
static LONG_POLLS_RECORDED: AtomicBool = AtomicBool::new(false);

/// The long polls recorded since the recording began or was last drained
static LONG_POLLS: Mutex<Vec<LongPoll>> = Mutex::new(Vec::new());

/// Record every page's merge and task polls past 100 µs by the wall, split into their parts, or stop;
/// what was recorded before is cleared either way
/// ([item 471](../../../docs/src/appendix/known-issues.md#471-a-pages-merge-polls-hold-their-shard-past-100-µs-about-forty-times-a-64-mib-page))
///
/// Process wide, as every stretch is, so a test that records keeps its binary or a serial lock.
///
/// # Arguments
///
/// * `record` - Whether to record
pub fn record_long_polls(record: bool) {
    // the list cleared before the flag is set, so a recording begins empty
    let mut polls = LONG_POLLS.lock().unwrap_or_else(PoisonError::into_inner);
    polls.clear();
    LONG_POLLS_RECORDED.store(record, Ordering::Release);
}

/// Whether a test records long polls: one load
#[must_use]
pub fn long_polls_recorded() -> bool {
    // one load
    LONG_POLLS_RECORDED.load(Ordering::Acquire)
}

/// Whether a test asked for a page's merge, wave reader and task polls to read their thread's own cpu
/// clock, which a node's polls otherwise never read
/// ([O212](../../../docs/src/appendix/optimizations.md#o212-a-scan-pages-every-poll-reads-its-threads-cpu-clock-by-syscall-twice))
static EXACT_POLL_CPU: AtomicBool = AtomicBool::new(false);

/// Have every page's merge, wave reader and task made from now on read its thread's own cpu clock at
/// both ends of each poll, two system calls a poll, or count each poll's wall as its own cpu again
/// ([O212](../../../docs/src/appendix/optimizations.md#o212-a-scan-pages-every-poll-reads-its-threads-cpu-clock-by-syscall-twice))
///
/// A measurement that judges a part's own cpu apart from what the kernel took from its thread inside
/// its polls asks for it. Process wide, as every stretch is, so a test that asks keeps its binary or a
/// serial lock. A future reads the flag once, as it is made.
///
/// # Arguments
///
/// * `exact` - Whether to read the thread's clock
pub fn exact_poll_cpu(exact: bool) {
    // read by each page's part as it is made
    EXACT_POLL_CPU.store(exact, Ordering::Release);
}

/// Whether a test asked for a page's parts to read their thread's own cpu clock: one load
/// ([O212](../../../docs/src/appendix/optimizations.md#o212-a-scan-pages-every-poll-reads-its-threads-cpu-clock-by-syscall-twice))
#[must_use]
pub fn exact_poll_cpu_asked() -> bool {
    // one load
    EXACT_POLL_CPU.load(Ordering::Acquire)
}

/// Keep one long poll, if a test records them and the recording has room
///
/// # Arguments
///
/// * `poll` - The poll
pub fn keep_long_poll(poll: LongPoll) {
    // a poll that ended as the recording stopped is not kept
    if !long_polls_recorded() {
        return;
    }
    let mut polls = LONG_POLLS.lock().unwrap_or_else(PoisonError::into_inner);
    if polls.len() < LONG_POLLS_KEPT {
        polls.push(poll);
    }
}

/// Take every long poll recorded so far, leaving the recording running and empty
#[must_use]
pub fn long_polls() -> Vec<LongPoll> {
    // the list swapped out under its lock
    std::mem::take(&mut *LONG_POLLS.lock().unwrap_or_else(PoisonError::into_inner))
}

/// Whether a test lengthens any timed part of a capture, so the check costs one load until it does
static CAPTURE_PARTS_STRETCHED: AtomicBool = AtomicBool::new(false);

/// How each timed part of a capture is lengthened: its keys, its plan and its view, in that order
static CAPTURE_PART_STRETCHES: Mutex<[Option<(std::time::Duration, Stretch)>; 3]> = Mutex::new([None, None, None]);

/// Lengthen one timed part of every shard's captures inside its time, or stop
/// ([item 353](../../../docs/src/appendix/resolved/capture-allocations.md))
///
/// A capture's rest has no stretch of its own: [`stretch_steps`] of a capture lengthens it, since
/// that stretch runs inside the step after every part. Process wide, as every stretch is.
///
/// # Arguments
///
/// * `part` - The part: its keys, its plan or its view
/// * `stretch` - How long and how, none to stop
pub fn stretch_capture_part(
    part: crate::shared::protocol::stats::CapturePart,
    stretch: Option<(std::time::Duration, Stretch)>,
) {
    // the stretches first, then whether any is set, so no part reads a flag without its stretch
    let mut stretches = CAPTURE_PART_STRETCHES.lock().unwrap_or_else(PoisonError::into_inner);
    // the rest is lengthened by the step's own stretch, so it has no slot
    if let Some(slot) = stretches.get_mut(part.index()) {
        *slot = stretch;
    }
    CAPTURE_PARTS_STRETCHED.store(stretches.iter().any(Option::is_some), Ordering::Release);
}

/// Lengthen a timed part of a capture as a test asked, inside its time: nothing, at one load,
/// unless one did
///
/// # Arguments
///
/// * `part` - The part
pub fn stretch_capture(part: crate::shared::protocol::stats::CapturePart) {
    // nothing stretched: one load
    if !CAPTURE_PARTS_STRETCHED.load(Ordering::Acquire) {
        return;
    }
    let stretch = CAPTURE_PART_STRETCHES
        .lock()
        .unwrap_or_else(PoisonError::into_inner)
        .get(part.index())
        .copied()
        .flatten();
    match stretch {
        // on the thread's own cpu until it has spent the time
        Some((time, Stretch::Spin)) => spin_on_cpu(u64::try_from(time.as_nanos()).unwrap_or(u64::MAX)),
        // off its cpu, as a preemption holds it
        Some((time, Stretch::Sleep)) => std::thread::sleep(time),
        // on its cpu in the kernel, a page fault at a time
        Some((_, Stretch::Touch(bytes))) => touch_fresh_pages(bytes),
        None => (),
    }
}

/// Map fresh anonymous memory in small pages, write a byte of every page, and unmap it, each write
/// a page fault the kernel serves on the thread's own cpu
///
/// # Arguments
///
/// * `bytes` - How much memory to touch
fn touch_fresh_pages(bytes: usize) {
    // the page a fault is taken for, never a huge one: the mapping is advised against them
    const PAGE: usize = 4096;
    if bytes == 0 {
        return;
    }
    // SAFETY: an anonymous private mapping of a length the call is given, nothing else named
    let map = unsafe {
        libc::mmap(
            std::ptr::null_mut(),
            bytes,
            libc::PROT_READ | libc::PROT_WRITE,
            libc::MAP_PRIVATE | libc::MAP_ANONYMOUS,
            -1,
            0,
        )
    };
    if map == libc::MAP_FAILED {
        return;
    }
    // SAFETY: the range is the mapping just made; a kernel that takes no advice only faults less
    unsafe { libc::madvise(map, bytes, libc::MADV_NOHUGEPAGE) };
    // a byte of every page written, each a fault
    for offset in (0..bytes).step_by(PAGE) {
        // SAFETY: the offset is inside the mapping, which is writable and lives until unmapped
        unsafe { std::ptr::write_volatile(map.cast::<u8>().add(offset), 1) };
    }
    // SAFETY: the mapping made above, unmapped once, with nothing pointing into it after
    unsafe { libc::munmap(map, bytes) };
}

/// Spin on the thread's own cpu until it has spent a time there, by the wall if its clock is unread
///
/// # Arguments
///
/// * `time_ns` - How long to spend on the cpu, in nanoseconds
fn spin_on_cpu(time_ns: u64) {
    // the wall and the thread's own clock as the spin begins
    let began = std::time::Instant::now();
    let cpu = crate::server::step_clock::thread_cpu_ns();
    loop {
        // what the thread has spent on its cpu so far, or the wall if its clock is unread
        let spent = match (cpu, crate::server::step_clock::thread_cpu_ns()) {
            (Some(from), Some(now)) => now.saturating_sub(from),
            _ => u64::try_from(began.elapsed().as_nanos()).unwrap_or(u64::MAX),
        };
        if spent >= time_ns {
            break;
        }
        std::hint::spin_loop();
    }
}

/// What a test says each row a piece copies costs on its thread's own cpu, in nanoseconds, or none
static PIECE_ROW_NANOS: AtomicU64 = AtomicU64::new(0);

/// Make every row an encode step's piece copies cost a time on its thread's own cpu, as rows that
/// cost more than their table's rows have shown would, or stop
/// ([item 350](../../../docs/src/appendix/resolved/encode-copy-deadline.md)). Process wide, so a
/// test that slows them runs in a binary of its own or takes its turn.
///
/// # Arguments
///
/// * `cost` - What each row copied costs, none to stop
pub fn slow_piece_rows(cost: Option<std::time::Duration>) {
    // a cost said is at least a nanosecond, so none stays zero
    let nanos = cost.map_or(0, |cost| u64::try_from(cost.as_nanos()).unwrap_or(u64::MAX).max(1));
    PIECE_ROW_NANOS.store(nanos, Ordering::Release);
}

/// What a test says each row a piece copies costs, read once a piece: one load unless it says
#[must_use]
pub fn piece_row_cost() -> Option<u64> {
    // nothing said: one load
    let nanos = PIECE_ROW_NANOS.load(Ordering::Acquire);
    (nanos > 0).then_some(nanos)
}

/// Spend what a test says one row a piece copies costs, on the thread's own cpu
///
/// # Arguments
///
/// * `nanos` - What [`piece_row_cost`] said
pub fn slow_piece_row(nanos: u64) {
    spin_on_cpu(nanos);
}

/// Whether a test holds every shard's evictions
static EVICTIONS_HELD: AtomicBool = AtomicBool::new(false);

/// Hold every shard's evictions, or let them go
///
/// A shard under memory pressure evicts nothing while held, so a test can load a partition into a
/// node that evicts everything it may and have it stay resident long enough for a scan's page to
/// plan it (M23). Process wide, so a test that holds them runs in a binary of its own.
///
/// # Arguments
///
/// * `held` - Whether evictions are held
pub fn hold_evictions(held: bool) {
    EVICTIONS_HELD.store(held, Ordering::Release);
}

/// Whether a test holds every shard's evictions, one load
#[must_use]
pub fn evictions_held() -> bool {
    EVICTIONS_HELD.load(Ordering::Acquire)
}

/// The node memory a test has every shard check the process against instead of its own, zero
/// for none
static NODE_MEMORY_OVERRIDE: AtomicU64 = AtomicU64::new(0);

/// Have every shard check the process's resident memory against a budget of a test's, or against
/// its own again
///
/// A test sets it under a running node, just above the process as it stands, so whatever the
/// process holds past it is what the test did since (M23). Process wide, so a test that sets it
/// runs in a binary of its own.
///
/// # Arguments
///
/// * `bytes` - The budget, or none for the node's own
pub fn override_node_memory(bytes: Option<usize>) {
    NODE_MEMORY_OVERRIDE.store(bytes.map_or(0, |bytes| bytes as u64), Ordering::Release);
}

/// The node memory a test set in place of the node's own, if any: one load
#[must_use]
pub fn node_memory_override() -> Option<usize> {
    match NODE_MEMORY_OVERRIDE.load(Ordering::Acquire) {
        0 => None,
        bytes => Some(usize::try_from(bytes).unwrap_or(usize::MAX)),
    }
}

/// How many tombstones merges have swept from every table's resident partitions
static TOMBSTONES_SWEPT: AtomicU64 = AtomicU64::new(0);

/// Count the tombstones a merge swept from a table's resident partitions, which a test of an
/// overlay swept under a scan's page waits on (M23)
///
/// # Arguments
///
/// * `swept` - How many it swept
pub fn count_swept(swept: usize) {
    // a flush that swept nothing costs one comparison
    if swept > 0 {
        TOMBSTONES_SWEPT.fetch_add(swept as u64, Ordering::Relaxed);
    }
}

/// How many tombstones merges have swept from resident partitions since the process started
#[must_use]
pub fn tombstones_swept() -> u64 {
    TOMBSTONES_SWEPT.load(Ordering::Relaxed)
}

/// The partitions every evictable marking was handed, the partitions its steps marked, the
/// markings and the steps, process wide (O159)
static MARKINGS: [AtomicU64; 4] = [
    AtomicU64::new(0),
    AtomicU64::new(0),
    AtomicU64::new(0),
    AtomicU64::new(0),
];

/// Count a compacted segment's marking as a shard is handed it, before its first step
///
/// # Arguments
///
/// * `partitions` - How many partitions it names
pub fn count_marking(partitions: usize) {
    MARKINGS[0].fetch_add(partitions as u64, Ordering::Relaxed);
    MARKINGS[2].fetch_add(1, Ordering::Relaxed);
}

/// Count one step of a marking, which a test of the steps a large segment takes waits on (O159)
///
/// # Arguments
///
/// * `partitions` - How many partitions the step marked
pub fn count_marking_step(partitions: usize) {
    MARKINGS[1].fetch_add(partitions as u64, Ordering::Relaxed);
    MARKINGS[3].fetch_add(1, Ordering::Relaxed);
}

/// The partitions markings were handed and their steps marked, and the markings and steps, since
/// the process started
#[must_use]
pub fn markings() -> (u64, u64, u64, u64) {
    (
        MARKINGS[0].load(Ordering::Relaxed),
        MARKINGS[1].load(Ordering::Relaxed),
        MARKINGS[2].load(Ordering::Relaxed),
        MARKINGS[3].load(Ordering::Relaxed),
    )
}

/// Whether a test holds every shard's second inbox, so its steps wait as on a loop never idle
static IDLE_STEPS_HELD: AtomicBool = AtomicBool::new(false);

/// Hold every shard's second inbox, or let it go
///
/// A held inbox runs no step, as a loop whose inbox is never empty and whose forced step is never
/// due would not, so a test can change a copy under a scan's page waiting for its capture and see
/// what the page reports once it is let go ([F117](../../../docs/src/features/scan-class.md)).
///
/// # Arguments
///
/// * `held` - Whether it is held
pub fn hold_idle_steps(held: bool) {
    IDLE_STEPS_HELD.store(held, Ordering::Release);
}

/// Whether every shard's second inbox is held
#[must_use]
pub fn idle_steps_held() -> bool {
    IDLE_STEPS_HELD.load(Ordering::Acquire)
}

/// Whether every shard's second inbox takes its steps as a busy loop's
static IDLE_STEPS_FORCED: AtomicBool = AtomicBool::new(false);

/// Have every shard's second inbox take each of its steps only once a forced step is due, as if a
/// message always waited, or as it would
///
/// A loop whose inbox is never empty takes one step of its second inbox every 10 ms, or fifty of the
/// last step's holds, whatever waits there ([F117](../../../docs/src/features/scan-class.md)). A test
/// that measures what a scan costs beside a busy foreground holds every step to that pace, so how many
/// steps a scan takes is what its time is, and keeps a foreground of its own in flight so the loop
/// wakes to find each one due
/// ([O174](../../../docs/src/appendix/optimizations.md#o174-a-page-takes-one-round-trip-of-its-shards-loop-for-every-tablet-that-holds-anything)).
///
/// # Arguments
///
/// * `forced` - Whether every step is taken as a forced one
pub fn force_idle_steps(forced: bool) {
    IDLE_STEPS_FORCED.store(forced, Ordering::Release);
}

/// Whether every shard's second inbox takes its steps as a busy loop's, read only while a step waits
#[must_use]
pub fn idle_steps_forced() -> bool {
    IDLE_STEPS_FORCED.load(Ordering::Acquire)
}

/// How many scan pages wait for their capture in every shard's second inbox
static CAPTURES_WAITING: AtomicU64 = AtomicU64::new(0);

/// Count a scan page queued for its capture, or one taken from the queue
///
/// A scan's admission is a few a millisecond at most, so one relaxed add each is nothing; a test
/// waits on the count rather than on a time.
///
/// # Arguments
///
/// * `queued` - Whether one was queued, or taken
pub fn count_capture(queued: bool) {
    if queued {
        CAPTURES_WAITING.fetch_add(1, Ordering::Relaxed);
    } else {
        let _ = CAPTURES_WAITING.try_update(Ordering::Relaxed, Ordering::Relaxed, |count| count.checked_sub(1));
    }
}

/// How many scan pages wait for their capture in every shard's second inbox of this process
#[must_use]
pub fn captures_waiting() -> u64 {
    CAPTURES_WAITING.load(Ordering::Relaxed)
}

/// How many of this node's next proposals of a plan's move a test makes stale
static PLAN_MOVES_TO_STALE: AtomicU64 = AtomicU64::new(0);

/// Make this node's next proposals of a plan's move lose to the topology version, as a busy
/// control log makes them lose
///
/// The leader proposes a plan's move against the version its state has applied, and every entry
/// already in the log ahead of the move that moves the version makes it stale: under load, the
/// progress of the moves in flight made every try of the next one lose (item 331). A proposal made
/// stale here is written against the version before the current one, committed, and refused by the
/// state as the race's is.
///
/// # Arguments
///
/// * `count` - How many proposals to make stale
pub fn stale_plan_moves(count: u64) {
    PLAN_MOVES_TO_STALE.store(count, Ordering::Release);
}

/// Whether the plan's move about to be proposed is one a test makes stale, counting it if so
#[must_use]
pub fn stale_this_plan_move() -> bool {
    // nothing armed: one load
    if PLAN_MOVES_TO_STALE.load(Ordering::Acquire) == 0 {
        return false;
    }
    // one of the armed proposals taken, unless another took the last
    PLAN_MOVES_TO_STALE
        .try_update(Ordering::AcqRel, Ordering::Acquire, |left| {
            left.checked_sub(1)
        })
        .is_ok()
}

/// How long, in milliseconds, this node's control links hold every answer they read before it
/// completes its request; zero holds none
static CONTROL_ANSWER_DELAY_MS: AtomicU64 = AtomicU64::new(0);

/// Hold every answer this node's control links read, as a loaded peer's answers come late
///
/// The control group budgets an append or a heartbeat at its heartbeat interval, 50 ms, and an
/// answer later than that was thrown away, so a group whose followers answered late committed
/// nothing (item 358). Held on the asker, after the answer is read, so every answer is held the
/// same whatever its kind or its peer's load.
///
/// # Arguments
///
/// * `ms` - How long to hold each answer, or zero for none
pub fn delay_control_answers(ms: u64) {
    CONTROL_ANSWER_DELAY_MS.store(ms, Ordering::Release);
}

/// How long a control answer read now is held, zero for none: one load
#[must_use]
pub fn control_answer_delay() -> std::time::Duration {
    std::time::Duration::from_millis(CONTROL_ANSWER_DELAY_MS.load(Ordering::Acquire))
}

/// How long, in milliseconds, this node's control leader holds its answer to a forwarded proposal
static PROPOSE_ANSWER_HOLD_MS: AtomicU64 = AtomicU64::new(0);

/// Hold this node's answers to proposals other members forward to it, as a leader whose lease is
/// still being established holds one, for up to its proposal deadline
///
/// A control connection answered its requests strictly in turn, so a forwarded proposal held every
/// vote, ping and report its sender sent after it on the same connection (item 358).
///
/// # Arguments
///
/// * `ms` - How long to hold each answer, or zero for none
pub fn hold_propose_answers(ms: u64) {
    PROPOSE_ANSWER_HOLD_MS.store(ms, Ordering::Release);
}

/// How long an answer to a forwarded proposal is held, zero for none: one load
#[must_use]
pub fn propose_answer_hold() -> std::time::Duration {
    std::time::Duration::from_millis(PROPOSE_ANSWER_HOLD_MS.load(Ordering::Acquire))
}

/// Whether this node's group machines hold every batch openraft hands them to apply
static APPLIES_HELD: AtomicBool = AtomicBool::new(false);

/// Hold every batch this node's group machines are handed to apply, or let them through again
///
/// A held batch waits on openraft's state machine task, before it is posted to the shard loop, so
/// the loop goes on taking appends, votes and `MayLead` asks. Its copies stay matched, as their
/// leaders read them, while what they have applied stays where it was: a member restarted behind
/// with a backlog to apply, as I483's lab run found titan
/// ([Resolved #494](../../../docs/src/appendix/resolved/handback-waits-for-apply.md)).
///
/// # Arguments
///
/// * `held` - Whether applies are held
pub fn hold_applies(held: bool) {
    APPLIES_HELD.store(held, Ordering::Release);
}

/// Whether this node's applies are held: one load
#[must_use]
pub fn applies_held() -> bool {
    APPLIES_HELD.load(Ordering::Acquire)
}

/// How many of this node's next forwards a test sends with a body no node can read
static FORWARDS_TO_CORRUPT: AtomicU64 = AtomicU64::new(0);

/// Send this node's next forwards with their bundle's bytes overwritten, as a peer of another
/// build or a damaged one might send them
///
/// A forward's body is validated where it lands, the process boundary, and one that did not
/// validate ended the receiving shard and with it its node; since
/// [Resolved #362](../../../docs/src/appendix/resolved/unreadable-bundle-ends-its-connection.md) every
/// entry it names is refused to its origin by name instead.
///
/// # Arguments
///
/// * `count` - How many forwards to send unreadable
pub fn corrupt_forwards(count: u64) {
    FORWARDS_TO_CORRUPT.store(count, Ordering::Release);
}

/// Whether the forward about to be framed is one a test sends unreadable, counting it if so
#[must_use]
pub fn corrupt_this_forward() -> bool {
    // nothing armed: one load
    if FORWARDS_TO_CORRUPT.load(Ordering::Acquire) == 0 {
        return false;
    }
    // one of the armed forwards taken, unless another took the last
    FORWARDS_TO_CORRUPT
        .try_update(Ordering::AcqRel, Ordering::Acquire, |left| left.checked_sub(1))
        .is_ok()
}

/// Whether this node's shards hold every map pushed once theirs carries a restore
static MAPS_HELD_PAST_RESTORE: AtomicBool = AtomicBool::new(false);

/// Hold this node's shards' maps once each has one that carries a restore, or let them go
///
/// A held shard keeps the map it has and the newest pushed after it, as a node catching up on
/// the control log after a partition is behind the record it drives from: a shard that led a
/// group whose install it had not seen drove it from loading, and failed it on the install's rows
/// (item 336). A shard let go installs the newest it held at its next tick. Until one is held a
/// map's install pays one load.
///
/// # Arguments
///
/// * `held` - Whether they are held
pub fn hold_maps_past_restore(held: bool) {
    MAPS_HELD_PAST_RESTORE.store(held, Ordering::Release);
}

/// Whether a test holds this node's shards' maps once theirs carries a restore
#[must_use]
pub fn maps_held_past_restore() -> bool {
    MAPS_HELD_PAST_RESTORE.load(Ordering::Acquire)
}

/// Whether any table's writes are shed, so the check costs one load until a test sheds some
static WRITES_SHED_ANY: AtomicBool = AtomicBool::new(false);

/// The tables whose writes a test sheds, by identity, each until when
static WRITES_SHED: Mutex<Vec<(u64, std::time::Instant)>> = Mutex::new(Vec::new());

/// Shed a table's writes on a standalone node for a while, or stop
///
/// A shed write is answered as one past the table's pending bound is, through the same path, so it
/// is counted and warned of by its cause: a bench's preload met a cluster that shed a write for
/// longer than its retries lasted, and nothing on a node said why
/// ([item 357](../../../docs/src/appendix/resolved/preload-sheds-waited-out.md)). Keyed by table,
/// since every test of a binary shares these statics.
///
/// # Arguments
///
/// * `table` - The table, by its identity
/// * `shed_for` - How long from now its writes are shed, or `None` to stop
pub fn shed_writes(table: u64, shed_for: Option<std::time::Duration>) {
    let mut tables = WRITES_SHED.lock().unwrap_or_else(PoisonError::into_inner);
    // at most one entry a table, there while its writes are shed
    tables.retain(|(entry, _)| *entry != table);
    if let Some(shed_for) = shed_for {
        tables.push((table, std::time::Instant::now() + shed_for));
    }
    WRITES_SHED_ANY.store(!tables.is_empty(), Ordering::Release);
}

/// Whether a table's write is to be shed now
///
/// # Arguments
///
/// * `table` - The table's identity, asked for only while some table's writes are shed
#[must_use]
pub fn writes_shed(table: impl FnOnce() -> u64) -> bool {
    // nothing shed: one load, and no identity hashed
    if !WRITES_SHED_ANY.load(Ordering::Acquire) {
        return false;
    }
    let table = table();
    let now = std::time::Instant::now();
    WRITES_SHED
        .lock()
        .unwrap_or_else(PoisonError::into_inner)
        .iter()
        .any(|(entry, until)| *entry == table && now < *until)
}

#[cfg(test)]
mod tests {
    use super::*;
    use glommio::io::{BufferedFile, DmaFile};
    use glommio::LocalExecutor;

    /// A fresh directory
    fn dir() -> tempfile::TempDir {
        tempfile::tempdir().expect("a temp dir")
    }

    /// A window's long polls are kept whole up to their bound, those past it counted, and let go with the window,
    /// each naming its phases and steps as a measurement prints them (O215)
    #[test]
    fn a_windows_long_polls_are_kept_to_their_bound() {
        // a step's call site, as `merge_step` hands one in
        #[track_caller]
        fn here() -> &'static std::panic::Location<'static> {
            std::panic::Location::caller()
        }
        let step = here();
        // a poll ending at a given time, its longest item from a step to its end
        let poll = |ended_mono_ns| LongMergePoll {
            ended_mono_ns,
            tid: 7,
            phases: MergePhase::Read.bit() | MergePhase::Settle.bit(),
            merge: true,
            time: crate::server::step_clock::PollTime {
                wall_ns: 1_500_000,
                cpu_ns: 1_200_000,
            },
            longest: LongestItem {
                ns: 1_100_000,
                from: Some(step),
                to: None,
            },
            used: [900, 300, 12, 0, 0, 1],
        };
        let mut polls = KeptMergePolls::new();
        for ended in 0..5 {
            polls.keep(poll(ended), 3);
        }
        // the first three kept in the order they ended, the other two counted
        let ended: Vec<u64> = polls.kept.iter().map(|kept| kept.ended_mono_ns).collect();
        assert_eq!(ended, vec![0, 1, 2]);
        assert_eq!(polls.dropped, 2);
        // its phases and steps named as a line carries them
        assert_eq!(phase_names(polls.kept[0].phases), vec!["read", "settle"]);
        assert_eq!(
            step_text(polls.kept[0].longest.from, "poll start"),
            format!("{}:{}", step.file(), step.line())
        );
        assert_eq!(step_text(polls.kept[0].longest.to, "poll end"), "poll end");
        // and none kept or counted once the window is let go
        polls.clear();
        assert!(polls.kept.is_empty());
        assert_eq!(polls.dropped, 0);
    }

    /// A timed poll's longest item is the longest wall between two of its marks, named by the steps it ran between,
    /// the poll's own start and end among them (O214)
    #[test]
    fn a_polls_longest_item_names_the_steps_it_ran_between() {
        // a step's call site, as `merge_step` hands one in
        #[track_caller]
        fn here() -> &'static std::panic::Location<'static> {
            std::panic::Location::caller()
        }
        let (first, second, third) = (here(), here(), here());
        // the long item between the second and third marks of a poll
        begin_poll_marks();
        mark_merge_step(first);
        mark_merge_step(second);
        std::thread::sleep(std::time::Duration::from_millis(3));
        mark_merge_step(third);
        let item = end_poll_marks();
        assert!(item.ns >= 3_000_000, "the item was {} ns", item.ns);
        assert_eq!(item.from, Some(second));
        assert_eq!(item.to, Some(third));
        // the long item between the poll's start and its first mark, and between its last and its end
        begin_poll_marks();
        std::thread::sleep(std::time::Duration::from_millis(3));
        mark_merge_step(first);
        let item = end_poll_marks();
        assert_eq!((item.from, item.to), (None, Some(first)));
        begin_poll_marks();
        mark_merge_step(first);
        std::thread::sleep(std::time::Duration::from_millis(3));
        let item = end_poll_marks();
        assert_eq!((item.from, item.to), (Some(first), None));
        // a step outside a timed poll marks nothing, and its end finds no poll
        mark_merge_step(second);
        assert_eq!(end_poll_marks(), LongestItem::default());
        assert_eq!(step_key(Some(first)), Some((first.file(), first.line())));
    }

    /// A group held from standing is held until it is let go, once a group, and the rest never
    /// are (item 142)
    #[test]
    fn a_group_held_from_standing_is_held_until_let_go() {
        // two groups held, one of them twice, and a third never
        hold_elections(0x1001, true);
        hold_elections(0x1002, true);
        hold_elections(0x1001, true);
        assert!(elections_held(0x1001));
        assert!(elections_held(0x1002));
        assert!(!elections_held(0x1003));
        // one let go: once is enough, since a hold is kept once a group
        hold_elections(0x1001, false);
        assert!(!elections_held(0x1001));
        assert!(elections_held(0x1002));
        // and the last: nothing held, which the check reads in one load
        hold_elections(0x1002, false);
        assert!(!elections_held(0x1002));
        assert!(!ELECTIONS_HELD_ANY.load(Ordering::Acquire));
    }

    /// A fault acts under its directory, by component, and nowhere beside it
    #[test]
    fn a_fault_matches_its_directory_and_nothing_beside_it() {
        let root = dir();
        let armed = root.path().join("a");
        arm(&armed, Fault::Lost);
        assert!(guard(&armed.join("deep").join("file")).is_err());
        assert!(guard(&armed).is_err());
        assert!(guard(&root.path().join("ab")).is_ok());
        assert!(guard(root.path()).is_ok());
        // the deepest fault wins where two cover a path
        arm(&armed.join("deep"), Fault::Full { budget: 7 });
        assert!(guard(&armed.join("deep").join("file")).is_ok());
        assert_eq!(free_bytes_under(&armed.join("deep").join("file")), Some(7));
        clear(&armed.join("deep"));
        clear(&armed);
        assert!(guard(&armed.join("deep")).is_ok());
        // and a fault is read as a test spells it
        assert_eq!(parse("torn 4096"), Ok(Fault::Torn { after_bytes: 4096 }));
        assert_eq!(parse("full 1"), Ok(Fault::Full { budget: 1 }));
        assert_eq!(parse("lost"), Ok(Fault::Lost));
        assert!(parse("full").is_err() && parse("melt").is_err());
    }

    /// A full directory counts what its files grow by, not every byte written, and refuses the
    /// write that would pass its budget
    #[test]
    fn full_counts_growth_since_arming() {
        let root = dir();
        let path = root.path().join("file");
        std::fs::write(&path, vec![0u8; 100]).expect("a file");
        arm(root.path(), Fault::Full { budget: 50 });
        LocalExecutor::default().run(async {
            let file = glommio::io::OpenOptions::new()
                .read(true)
                .write(true)
                .buffered_open(&path)
                .await
                .expect("the file opens");
            // rewriting what is there grows nothing
            file.write_at(vec![1u8; 100], 0).await.expect("a rewrite");
            // forty bytes past the end grow the file by forty, which fits
            file.write_at(vec![2u8; 40], 100)
                .await
                .expect("growth within the budget");
            assert_eq!(free_bytes_under(&path), Some(10));
            // and twenty more do not
            let refused = file
                .write_at(vec![3u8; 20], 140)
                .await
                .expect_err("past the budget");
            assert!(format!("{refused}").contains("No space left"), "{refused}");
            file.close().await.expect("the file closes");
        });
        clear(root.path());
    }

    /// A lost directory fails every operation, on a handle opened before it was lost too
    #[test]
    fn lost_fails_every_operation() {
        let root = dir();
        let path = root.path().join("file");
        LocalExecutor::default().run(async {
            let file = BufferedFile::create(&path).await.expect("the file is made");
            file.write_at(vec![1u8; 8], 0)
                .await
                .expect("a write before the loss");
            arm(root.path(), Fault::Lost);
            assert!(file.write_at(vec![2u8; 8], 8).await.is_err(), "a write");
            assert!(file.read_at(0, 8).await.is_err(), "a read");
            assert!(file.fdatasync().await.is_err(), "a sync");
            assert!(BufferedFile::open(&path).await.is_err(), "an open");
            assert!(glommio::io::remove(&path).await.is_err(), "a remove");
            clear(root.path());
            file.close()
                .await
                .expect("the file closes once the device is back");
        });
    }

    /// A torn write keeps its start, synced, fails, and tears nothing after it
    #[test]
    fn torn_cuts_one_write_once() {
        // a tear here fails the write rather than ending the test binary
        EXIT_ON_TEAR.store(false, Ordering::Relaxed);
        let root = dir();
        let path = root.path().join("file");
        LocalExecutor::default().run(async {
            arm(root.path(), Fault::Torn { after_bytes: 30 });
            let file = BufferedFile::create(&path).await.expect("the file is made");
            // twenty bytes whole, then a write of twenty torn after ten
            file.write_at(vec![1u8; 20], 0)
                .await
                .expect("a whole write");
            assert!(
                file.write_at(vec![2u8; 20], 20).await.is_err(),
                "the torn write"
            );
            let on_disk = std::fs::read(&path).expect("the file reads");
            assert_eq!(on_disk.len(), 30);
            assert!(on_disk[20..].iter().all(|byte| *byte == 2));
            // and the next write is whole again
            file.write_at(vec![3u8; 5], 30)
                .await
                .expect("a write after the tear");
            file.close().await.expect("the file closes");
            // a direct write is torn on a block boundary
            let direct = root.path().join("direct");
            let file = DmaFile::create(&direct).await.expect("the file is made");
            let align = file.alignment() as usize;
            arm(
                root.path(),
                Fault::Torn {
                    after_bytes: (align * 2 + 3) as u64,
                },
            );
            let mut buf = file.alloc_dma_buffer(align * 4);
            buf.as_bytes_mut().fill(9);
            assert!(
                file.write_at(buf, 0).await.is_err(),
                "the torn direct write"
            );
            let kept = std::fs::read(&direct).expect("the file reads").len();
            assert_eq!(
                kept,
                align * 2,
                "the tear did not keep whole blocks of {align}"
            );
            file.close().await.expect("the file closes");
        });
        clear(root.path());
    }
}

/// Whether this node's read ring sends a tablet it hosts as a move's learner to that learner's own
/// shard, which no ring does unless a test asks it to
static READ_LEARNERS_HERE: AtomicBool = AtomicBool::new(false);

/// Have this node's read ring send every tablet it hosts as a move's learner to the learner's own
/// shard, so a get at `One` reaches a learner's copy as no route does on its own
/// ([Resolved #393](../../../docs/src/appendix/resolved/learner-copy-get.md))
///
/// Read when a map is installed, so it holds from the next map on.
///
/// # Arguments
///
/// * `on` - Whether it does
pub fn read_learners_here(on: bool) {
    READ_LEARNERS_HERE.store(on, Ordering::Release);
}

/// Whether this node's read ring sends a learner's tablets to its own shard, for a test
#[must_use]
pub fn reads_learners_here() -> bool {
    READ_LEARNERS_HERE.load(Ordering::Acquire)
}

/// Whether every merge and archive pass rewrites a partition in pieces whole, as before O167
static PIECES_REWRITTEN_WHOLE: AtomicBool = AtomicBool::new(false);

/// Have every merge and every archive pass rewrite a partition in pieces whole, as they did before a merge
/// rewrote only the pieces its batch lands in and a pass moved only the pieces in its archives, or let them
/// keep the rest again
/// ([O167](../../../docs/src/appendix/optimizations.md#o167-a-merge-rewrites-every-piece-of-a-large-partition-it-merges-whole))
///
/// So one build measures both sides. Process wide, so a test that sets it runs in a binary of its own or
/// takes a turn.
///
/// # Arguments
///
/// * `whole` - Whether partitions in pieces are rewritten whole
pub fn rewrite_pieces_whole(whole: bool) {
    PIECES_REWRITTEN_WHOLE.store(whole, Ordering::Release);
}

/// Whether a test has every merge and pass rewrite a partition in pieces whole
#[must_use]
pub fn pieces_rewritten_whole() -> bool {
    // one load
    PIECES_REWRITTEN_WHOLE.load(Ordering::Acquire)
}

/// Every merge job this process ran to its end
static MERGES_DONE: AtomicU64 = AtomicU64::new(0);

/// The pieces those merges kept where they lay
static MERGE_PIECES_KEPT: AtomicU64 = AtomicU64::new(0);

/// The pieces they rewrote
static MERGE_PIECES_REWRITTEN: AtomicU64 = AtomicU64::new(0);

/// The record bytes they wrote to archives, whole partitions, pieces and fragments alike
static MERGE_BYTES_WRITTEN: AtomicU64 = AtomicU64::new(0);

/// What this process's merges have done since it began: every table's, every shard's
/// ([O167](../../../docs/src/appendix/optimizations.md#o167-a-merge-rewrites-every-piece-of-a-large-partition-it-merges-whole))
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct MergeCounts {
    /// The merge jobs run to their end
    pub merges: u64,
    /// The pieces of partitions in pieces they kept where they lay
    pub kept: u64,
    /// The pieces of partitions in pieces they rewrote
    pub rewritten: u64,
    /// The record bytes they wrote to archives
    pub bytes: u64,
}

/// Count one merge job run to its end, once its records are durable and its map repointed
///
/// One add a figure, at most once a job, so it costs a merge nothing it would notice.
///
/// # Arguments
///
/// * `kept` - The pieces it kept where they lay
/// * `rewritten` - The pieces it rewrote
/// * `bytes` - The record bytes it wrote
pub fn count_merge(kept: u64, rewritten: u64, bytes: u64) {
    MERGE_PIECES_KEPT.fetch_add(kept, Ordering::Relaxed);
    MERGE_PIECES_REWRITTEN.fetch_add(rewritten, Ordering::Relaxed);
    MERGE_BYTES_WRITTEN.fetch_add(bytes, Ordering::Relaxed);
    // the job last, so a reader that sees it counted sees its figures
    MERGES_DONE.fetch_add(1, Ordering::Release);
}

/// What this process's merges have done since it began, which a test reads either side of what it measures
#[must_use]
pub fn merge_counts() -> MergeCounts {
    // the job first, so the figures read after it hold at least its
    let merges = MERGES_DONE.load(Ordering::Acquire);
    MergeCounts {
        merges,
        kept: MERGE_PIECES_KEPT.load(Ordering::Relaxed),
        rewritten: MERGE_PIECES_REWRITTEN.load(Ordering::Relaxed),
        bytes: MERGE_BYTES_WRITTEN.load(Ordering::Relaxed),
    }
}

/// The phases of a compaction job a poll of it can run in, each a bit of the set a poll is counted under
/// ([O192](../../../docs/src/appendix/optimizations.md#o192-a-segments-merge-holds-its-shards-thread-for-milliseconds-a-poll))
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum MergePhase {
    /// A segment's frames or an intent log's records read and decoded, each intent under its partition
    Read,
    /// The partitions with intents looked up in the map and read from the archives
    Load,
    /// The intents applied to their partitions
    Apply,
    /// The partitions to write gathered and put in key order
    Sort,
    /// The partitions serialized and written as records, and their fields records after them
    Write,
    /// A declared table's order index followed and committed
    Order,
    /// The archive and the map's intent log synced
    Sync,
    /// The map pointed at what the job wrote
    Repoint,
    /// The map's delta flushed or its log begun again
    Settle,
    /// The table and the shard told what the job made durable
    Report,
    /// An archive pass
    Pass,
    /// A cut, an install, a drop, a fault or the compactor's stop
    Other,
}

impl MergePhase {
    /// Every phase, in the order its bit is numbered
    pub const ALL: [MergePhase; 12] = [
        MergePhase::Read,
        MergePhase::Load,
        MergePhase::Apply,
        MergePhase::Sort,
        MergePhase::Write,
        MergePhase::Order,
        MergePhase::Sync,
        MergePhase::Repoint,
        MergePhase::Settle,
        MergePhase::Report,
        MergePhase::Pass,
        MergePhase::Other,
    ];

    /// The phase's bit in a poll's set
    #[must_use]
    pub fn bit(self) -> u16 {
        // its place in `ALL`
        1 << (self as u16)
    }

    /// The phase's name, as a measurement prints it
    #[must_use]
    pub fn name(self) -> &'static str {
        // one word each
        match self {
            MergePhase::Read => "read",
            MergePhase::Load => "load",
            MergePhase::Apply => "apply",
            MergePhase::Sort => "sort",
            MergePhase::Write => "write",
            MergePhase::Order => "order",
            MergePhase::Sync => "sync",
            MergePhase::Repoint => "repoint",
            MergePhase::Settle => "settle",
            MergePhase::Report => "report",
            MergePhase::Pass => "pass",
            MergePhase::Other => "other",
        }
    }
}

/// How many phases a poll can be counted under
const MERGE_PHASES: usize = MergePhase::ALL.len();

/// Whether a test or a measurement holds every merge's steps, so the tree merges as it did before O192
static MERGE_YIELDS_HELD: AtomicBool = AtomicBool::new(false);

/// Hold every merge's steps, or let them go again
///
/// Held, a compactor started after it is spawned into its shard's medium queue, as before O192, and no step of a
/// merge or of its map's commit yields, so one binary measures both sides. A compactor reads it once, as it is
/// spawned, so a side is set before its node starts. Process wide: a test that sets it runs in a binary of its own
/// or takes a turn.
///
/// # Arguments
///
/// * `held` - Whether a merge's steps are held
pub fn hold_merge_yields(held: bool) {
    MERGE_YIELDS_HELD.store(held, Ordering::Release);
}

/// Whether a test or a measurement holds every merge's steps
#[must_use]
pub fn merge_yields_held() -> bool {
    // one load
    MERGE_YIELDS_HELD.load(Ordering::Acquire)
}

/// Whether a test or a measurement holds every archive map's commit to its form before O214
static MAP_COMMIT_STEPS_HELD: AtomicBool = AtomicBool::new(false);

/// Hold every archive map's commit to its form before O214, or let it take its steps again
/// ([O214](../../../docs/src/appendix/optimizations.md#o214-a-map-commit-writes-and-opens-a-large-runs-footer-in-one-poll))
///
/// Held, a stage takes its run's entries out of the delta in one loop, and every run is written with its footer
/// whole, serialized by `rkyv::to_bytes` into a zeroed tail, and read back by `Run::open`, as before O214. A merge's
/// other steps still yield, so one binary measures the map's commit alone. Read at each stage and as each run
/// ends. Process wide: a test that sets it runs in a binary of its own or takes a turn.
///
/// # Arguments
///
/// * `held` - Whether every map's commit is held to its form before O214
pub fn hold_map_commit_steps(held: bool) {
    MAP_COMMIT_STEPS_HELD.store(held, Ordering::Release);
}

/// Whether a test or a measurement holds every archive map's commit to its form before O214
#[must_use]
pub fn map_commit_steps_held() -> bool {
    // one load
    MAP_COMMIT_STEPS_HELD.load(Ordering::Acquire)
}

/// Where a step of a merge was taken, its call site, or none for a timed poll's own start or end (O214)
pub type StepAt = Option<&'static std::panic::Location<'static>>;

/// A timed poll's longest item: its wall and the steps it ran between
/// ([O214](../../../docs/src/appendix/optimizations.md#o214-a-map-commit-writes-and-opens-a-large-runs-footer-in-one-poll))
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct LongestItem {
    /// Its wall, in nanoseconds
    pub ns: u64,
    /// The step it began at, none for the poll's start
    pub from: StepAt,
    /// The step it ended at, none for the poll's end
    pub to: StepAt,
}

/// The marks of the timed poll a thread is in (O214)
#[derive(Debug, Clone, Copy)]
struct PollMarks {
    /// When its current item began, at the poll's start or its last step
    began: std::time::Instant,
    /// The step its current item began at, none for the poll's start
    began_at: StepAt,
    /// Its longest item so far
    longest: LongestItem,
}

thread_local! {
    /// The timed poll this thread is in, if it is in one: its current item and its longest so far
    /// ([O214](../../../docs/src/appendix/optimizations.md#o214-a-map-commit-writes-and-opens-a-large-runs-footer-in-one-poll))
    ///
    /// A thread's own, since a shard polls one job at a time.
    static POLL_MARKS: std::cell::Cell<Option<PollMarks>> = const { std::cell::Cell::new(None) };
}

/// A step's call site as a key: its file and line, none for a poll's own start or end
type StepKey = Option<(&'static str, u32)>;

/// The long-item polls past 1 ms by phase and by the steps their longest item ran between: how many, and the
/// longest item's wall, while polls are timed (O214)
///
/// Touched only by a poll past 1 ms of its own cpu whose longest item passed the goal, so a lock is no cost to the
/// rest.
#[allow(clippy::type_complexity)]
static LONG_ITEMS: std::sync::Mutex<std::collections::BTreeMap<(&'static str, StepKey, StepKey), ItemTally>> =
    std::sync::Mutex::new(std::collections::BTreeMap::new());

/// The long-item polls held between two steps of one phase: how many, the longest item, and what the kernel says
/// their threads used across them (O214)
#[derive(Debug, Clone, Copy, Default)]
struct ItemTally {
    /// The polls
    polls: u64,
    /// The longest item's wall, in nanoseconds
    longest_ns: u64,
    /// Their user time, in microseconds
    user_us: u64,
    /// Their system time, in microseconds
    system_us: u64,
    /// Their minor faults
    minor_faults: u64,
}

/// A step's call site as a key
///
/// # Arguments
///
/// * `at` - The step, none for a poll's own start or end
fn step_key(at: StepAt) -> StepKey {
    // its file and line, which name it in the source
    at.map(|at| (at.file(), at.line()))
}

/// The nanoseconds from one instant to a later one, zero if it is not later
///
/// # Arguments
///
/// * `from` - The earlier instant
/// * `to` - The later one
fn nanos_from(from: std::time::Instant, to: std::time::Instant) -> u64 {
    // a span past u64's nanoseconds cannot be, but say the most rather than wrap
    u64::try_from(to.saturating_duration_since(from).as_nanos()).unwrap_or(u64::MAX)
}

/// Begin marking a timed poll's items, as the poll begins (O214)
pub fn begin_poll_marks() {
    // the first item begins with the poll, at no step
    let marks = PollMarks {
        began: std::time::Instant::now(),
        began_at: None,
        longest: LongestItem::default(),
    };
    let _ = POLL_MARKS.try_with(|cell| cell.set(Some(marks)));
}

/// Mark a step of a merge inside a timed poll: the item before it ends and the next begins (O214)
///
/// A read of the clock through the vDSO and no kernel entry, so marking adds no system call to the poll it marks,
/// which a trace of the thread's time in the kernel would count as the kernel's
/// ([O215](../../../docs/src/appendix/optimizations.md#o215-a-merges-step-sees-its-goals-timer-up-to-a-millisecond-late-on-a-saturated-shard)).
/// Outside a timed poll it marks nothing.
///
/// # Arguments
///
/// * `at` - The step's call site
pub fn mark_merge_step(at: &'static std::panic::Location<'static>) {
    // a thread being torn down, or in no timed poll, marks nothing
    let _ = POLL_MARKS.try_with(|cell| {
        if let Some(mut marks) = cell.get() {
            // the item that ends here against the longest so far
            let now = std::time::Instant::now();
            let ns = nanos_from(marks.began, now);
            if ns > marks.longest.ns {
                marks.longest = LongestItem {
                    ns,
                    from: marks.began_at,
                    to: Some(at),
                };
            }
            // and the next begins here
            marks.began = now;
            marks.began_at = Some(at);
            cell.set(Some(marks));
        }
    });
}

/// End marking a timed poll's items: its longest item, the stretch from its last step to its end among them (O214)
#[must_use]
pub fn end_poll_marks() -> LongestItem {
    // the last item ends with the poll, and the marks with it
    let now = std::time::Instant::now();
    POLL_MARKS
        .try_with(|cell| {
            cell.take().map_or_else(LongestItem::default, |marks| {
                // the last item against the longest of the rest
                let ns = nanos_from(marks.began, now);
                if ns > marks.longest.ns {
                    LongestItem {
                        ns,
                        from: marks.began_at,
                        to: None,
                    }
                } else {
                    marks.longest
                }
            })
        })
        .unwrap_or_default()
}

/// Whether a test or a measurement holds every order index to tiering alone, as its merges ran before O193
static LAZY_MERGES_HELD: AtomicBool = AtomicBool::new(false);

/// Hold every order index's merges to tiering alone, or let its oldest run take in the stretch above it again
/// ([O193](../../../docs/src/appendix/optimizations.md#o193-an-order-indexs-runs-grow-as-the-log-of-its-commits))
///
/// Held, no index's oldest run takes in a stretch, so one binary measures both rules. An index reads it each time it
/// plans a merge, so a side is set before its node starts and kept until it stops. Process wide: a test that sets it
/// runs in a binary of its own or takes a turn.
///
/// # Arguments
///
/// * `held` - Whether every index merges by tiering alone
pub fn hold_lazy_merges(held: bool) {
    LAZY_MERGES_HELD.store(held, Ordering::Release);
}

/// Whether a test or a measurement holds every order index to tiering alone
#[must_use]
pub fn lazy_merges_held() -> bool {
    // one load
    LAZY_MERGES_HELD.load(Ordering::Acquire)
}

/// The share of its oldest run a measurement has a stretch taken in at, in place of `ABSORB_RATIO`, zero for none
static ABSORB_RATIO_SET: AtomicU64 = AtomicU64::new(0);

/// Have every order index take a stretch into its oldest run at another share of it, or at its own again (O193)
///
/// For a measurement of what the share costs in rewrites against the runs it saves; an index reads it each time it
/// plans a merge. Process wide: a test that sets it runs in a binary of its own or takes a turn.
///
/// # Arguments
///
/// * `ratio` - The share, as `ABSORB_RATIO` is one, or none for `ABSORB_RATIO`
pub fn set_absorb_ratio(ratio: Option<u64>) {
    ABSORB_RATIO_SET.store(ratio.unwrap_or(0), Ordering::Release);
}

/// The share of its oldest run a measurement has a stretch taken in at, if one does
#[must_use]
pub fn absorb_ratio() -> Option<u64> {
    // one load, zero for none
    let ratio = ABSORB_RATIO_SET.load(Ordering::Acquire);
    (ratio > 0).then_some(ratio)
}

/// The merge queue's goal a measurement names in place of `steps::MERGE_GOAL`, in microseconds, zero for none
static MERGE_GOAL_US: AtomicU64 = AtomicU64::new(0);

/// Have every shard started after it make its merge queue at another goal, or at its own again
///
/// For a measurement of what the goal costs a saturated shard against what it holds a write behind; a shard reads
/// it once, as it makes its queues. Process wide: a test that sets it runs in a binary of its own or takes a turn.
///
/// # Arguments
///
/// * `goal` - The goal, or none for `steps::MERGE_GOAL`
pub fn set_merge_goal(goal: Option<std::time::Duration>) {
    let micros = goal.map_or(0, |goal| u64::try_from(goal.as_micros()).unwrap_or(u64::MAX).max(1));
    MERGE_GOAL_US.store(micros, Ordering::Release);
}

/// The merge queue's goal a measurement names, if one does
#[must_use]
pub fn merge_goal() -> Option<std::time::Duration> {
    // one load, zero for none
    let micros = MERGE_GOAL_US.load(Ordering::Acquire);
    (micros > 0).then(|| std::time::Duration::from_micros(micros))
}

/// Whether a measurement keeps every Critical queue made after it reading on glommio's main ring (F181)
static CRITICAL_READS_ON_MAIN_RING: AtomicBool = AtomicBool::new(false);

/// Have every shard and object executor started after it leave its Critical queue's reads on their device's ring, or
/// mark them for the latency ring again
///
/// For a measurement of what the latency ring buys a Critical read against the main ring in one build
/// (`levels_timing`'s `main` side); an executor reads it once, as it names its level queues. Process wide: a test that
/// sets it runs in a binary of its own or takes a turn.
///
/// # Arguments
///
/// * `kept` - Whether Critical's reads stay on their device's ring
pub fn keep_critical_reads_on_main_ring(kept: bool) {
    CRITICAL_READS_ON_MAIN_RING.store(kept, Ordering::Release);
}

/// Whether a measurement keeps Critical's reads off the latency ring
#[must_use]
pub fn critical_reads_kept_on_main_ring() -> bool {
    // one load
    CRITICAL_READS_ON_MAIN_RING.load(Ordering::Acquire)
}

/// Whether a measurement times every poll of every compaction job by its wall and its own cpu (O192)
static MERGE_POLLS_TIMED: AtomicBool = AtomicBool::new(false);

/// A merge job's polls: their count, those past 100 µs, 1 ms and 10 ms of their own cpu, and their cpu summed
static MERGE_POLL_COUNTS: [AtomicU64; 5] = [
    AtomicU64::new(0),
    AtomicU64::new(0),
    AtomicU64::new(0),
    AtomicU64::new(0),
    AtomicU64::new(0),
];

/// The longest poll of a merge job by its own cpu and by its wall, in nanoseconds
static MERGE_POLL_LONGEST: [AtomicU64; 2] = [AtomicU64::new(0), AtomicU64::new(0)];

/// A zeroed counter a phase, for the statics below
#[allow(clippy::declare_interior_mutable_const)]
const NO_POLLS: AtomicU64 = AtomicU64::new(0);

/// Every job's polls past 100 µs of their own cpu that ran in each phase, a poll counted under each it ran in
static MERGE_PHASE_PAST_100US: [AtomicU64; MERGE_PHASES] = [NO_POLLS; MERGE_PHASES];

/// Every job's polls past 1 ms of their own cpu that ran in each phase
static MERGE_PHASE_PAST_1MS: [AtomicU64; MERGE_PHASES] = [NO_POLLS; MERGE_PHASES];

/// Every job's polls past 1 ms of their own cpu that ran in that phase alone
static MERGE_PHASE_PAST_1MS_ALONE: [AtomicU64; MERGE_PHASES] = [NO_POLLS; MERGE_PHASES];

/// The longest poll's own cpu that ran in each phase, in nanoseconds
static MERGE_PHASE_LONGEST: [AtomicU64; MERGE_PHASES] = [NO_POLLS; MERGE_PHASES];

/// Every job's polls past 1 ms of their own cpu that ran in each phase whose longest item, the wall between two of
/// a merge's steps less whatever of the poll its thread spent off its cpu, passed the merge queue's goal: a poll one
/// item held on the thread's own clock, never a step that ran on past its goal with every item short
/// ([O214](../../../docs/src/appendix/optimizations.md#o214-a-map-commit-writes-and-opens-a-large-runs-footer-in-one-poll)).
/// The thread's clock counts what the kernel charges it, and a kernel without `CONFIG_IRQ_TIME_ACCOUNTING` charges it
/// the interrupts and softirqs that ran while it was on its cpu, so a stall of the core inside an item counts too:
/// O214's runs found every poll past 1 ms of every phase so, and O215's trace what ran inside them at a node's
/// allocator setting: a huge-page fault's compaction, mimalloc's collection or a map's doubling, interrupts 1 to 2% of
/// their cpu.
static MERGE_PHASE_PAST_1MS_LONG_ITEM: [AtomicU64; MERGE_PHASES] = [NO_POLLS; MERGE_PHASES];

/// The longest item of the polls past 100 µs of their own cpu that ran in each phase, by its wall, in nanoseconds
/// (O214)
static MERGE_PHASE_LONGEST_ITEM: [AtomicU64; MERGE_PHASES] = [NO_POLLS; MERGE_PHASES];

/// The merge jobs run, their walls summed and the longest, the partitions they wrote, and the walls of their
/// read, load, apply, write, sync and map fold phases summed, in nanoseconds
static MERGE_JOBS: [AtomicU64; 10] = [NO_POLLS; 10];

/// Every job's polls past 1 ms of their own cpu by the phases they ran in: their user time and their system time
/// summed in microseconds, as the thread's own `getrusage` says, so a poll held by the kernel (its faults, its
/// submissions) is told from one held by its own loop
static MERGE_PHASE_LONG_USER_US: [AtomicU64; MERGE_PHASES] = [NO_POLLS; MERGE_PHASES];

/// Their system time summed, in microseconds
static MERGE_PHASE_LONG_SYSTEM_US: [AtomicU64; MERGE_PHASES] = [NO_POLLS; MERGE_PHASES];

/// Their minor faults summed, so a poll the kernel held filling pages is told from one it held some other way (O214)
static MERGE_PHASE_LONG_MINOR_FAULTS: [AtomicU64; MERGE_PHASES] = [NO_POLLS; MERGE_PHASES];

/// A merge's polls past 1 ms: their user and system time in microseconds, their minor and major faults, and the
/// times their thread gave its cpu up and had it taken, summed
static MERGE_LONG_KERNEL: [AtomicU64; 6] = [NO_POLLS; 6];

/// What the kernel says the calling thread has used: its user and system time in microseconds, its minor and
/// major faults, and its voluntary and involuntary switches, or none if it would not say
#[must_use]
pub fn thread_usage() -> Option<[u64; 6]> {
    // SAFETY: a zeroed rusage is a valid value of a plain C struct, and only an out parameter
    let mut usage: libc::rusage = unsafe { std::mem::zeroed() };
    // SAFETY: RUSAGE_THREAD names the calling thread, and the pointer is to a rusage that lives across the call
    let read = unsafe { libc::getrusage(libc::RUSAGE_THREAD, &mut usage) };
    if read != 0 {
        return None;
    }
    // each a count that only grows, none negative
    let micros = |time: libc::timeval| {
        u64::try_from(time.tv_sec).unwrap_or(0) * 1_000_000 + u64::try_from(time.tv_usec).unwrap_or(0)
    };
    Some([
        micros(usage.ru_utime),
        micros(usage.ru_stime),
        u64::try_from(usage.ru_minflt).unwrap_or(0),
        u64::try_from(usage.ru_majflt).unwrap_or(0),
        u64::try_from(usage.ru_nvcsw).unwrap_or(0),
        u64::try_from(usage.ru_nivcsw).unwrap_or(0),
    ])
}

/// Count what the kernel says a poll past 1 ms of its own cpu used, its user time against its system time, and keep
/// the poll whole, so a trace of its thread can be joined to it
/// ([O215](../../../docs/src/appendix/optimizations.md#o215-a-merges-step-sees-its-goals-timer-up-to-a-millisecond-late-on-a-saturated-shard))
///
/// # Arguments
///
/// * `phases` - The set of phases it ran in
/// * `time` - Its wall and its own cpu
/// * `used` - What its thread used across it, as `thread_usage` says, each its difference
/// * `merge` - Whether it was a merge's
/// * `longest_item` - Its longest item and the steps it ran between (O214)
/// * `held` - Whether that item held it, as `count_merge_poll` found: past the goal on its cpu (O214)
pub fn count_long_merge_poll(
    phases: u16,
    time: crate::server::step_clock::PollTime,
    used: [u64; 6],
    merge: bool,
    longest_item: LongestItem,
    held: bool,
) {
    // a merge's long polls whole
    if merge {
        for (counter, figure) in MERGE_LONG_KERNEL.iter().zip(used) {
            counter.fetch_add(figure, Ordering::Relaxed);
        }
    }
    // and under each phase they ran in, and under the steps of the item that held it, so a stretch the kernel
    // held is told from one its own loop did
    let held = held.then_some(longest_item);
    let mut items = held.and_then(|_| LONG_ITEMS.lock().ok());
    for phase in MergePhase::ALL {
        if phases & phase.bit() != 0 {
            MERGE_PHASE_LONG_USER_US[phase as usize].fetch_add(used[0], Ordering::Relaxed);
            MERGE_PHASE_LONG_SYSTEM_US[phase as usize].fetch_add(used[1], Ordering::Relaxed);
            MERGE_PHASE_LONG_MINOR_FAULTS[phase as usize].fetch_add(used[2], Ordering::Relaxed);
            if let (Some(items), Some(held)) = (items.as_mut(), held) {
                let tally = items
                    .entry((phase.name(), step_key(held.from), step_key(held.to)))
                    .or_default();
                tally.user_us += used[0];
                tally.system_us += used[1];
                tally.minor_faults += used[2];
            }
        }
    }
    // the tally let go before the poll is kept, so no two locks are held at once
    drop(items);
    // and the poll whole, its end on the monotonic clock a bpftrace's `nsecs` reads and its thread's id, read after
    // its timed interval closed, so a trace of the thread is joined to it (O215)
    // SAFETY: gettid takes nothing and cannot fail
    let tid = unsafe { libc::gettid() };
    let poll = LongMergePoll {
        ended_mono_ns: crate::server::step_clock::monotonic_ns(),
        tid,
        phases,
        merge,
        time,
        longest: longest_item,
        used,
    };
    if let Ok(mut kept) = MERGE_LONG_POLLS.lock() {
        kept.keep(poll, MERGE_LONG_POLLS_KEPT);
    }
}

/// Time every poll of every compaction job, or stop
///
/// Timed, each poll costs two reads of its thread's cpu clock, a system call each, so nothing but a
/// measurement or a test arms it. A compactor reads it as each job starts. Process wide: a test that sets it
/// runs in a binary of its own or takes a turn.
///
/// # Arguments
///
/// * `timed` - Whether every poll is timed
pub fn time_merge_polls(timed: bool) {
    MERGE_POLLS_TIMED.store(timed, Ordering::Release);
}

/// Whether a measurement times every poll of every compaction job
#[must_use]
pub fn merge_polls_timed() -> bool {
    // one load
    MERGE_POLLS_TIMED.load(Ordering::Acquire)
}

/// Raise a maximum to a value if it is larger
///
/// # Arguments
///
/// * `max` - The maximum
/// * `value` - The value
fn raise_to(max: &AtomicU64, value: u64) {
    // a load and, only when it is larger, a swap
    max.fetch_max(value, Ordering::Relaxed);
}

/// Count one poll of a compaction job
///
/// # Arguments
///
/// * `phases` - The set of phases it ran in, each a phase's bit
/// * `time` - Its wall and its own cpu
/// * `longest_item` - Its longest item, the wall between two of its steps, and the steps it ran between (O214)
/// * `merge` - Whether it was a merge's, a segment's or an intent log's, which alone the job counts take
///
/// Returns whether one item held it: a poll past 1 ms of its own cpu whose longest item passed the goal on its
/// cpu (O214).
pub fn count_merge_poll(
    phases: u16,
    time: crate::server::step_clock::PollTime,
    longest_item: LongestItem,
    merge: bool,
) -> bool {
    let cpu = time.cpu_ns;
    let longest_item_ns = longest_item.ns;
    // a merge's polls counted whole, past each bound and at their longest
    if merge {
        MERGE_POLL_COUNTS[0].fetch_add(1, Ordering::Relaxed);
        MERGE_POLL_COUNTS[4].fetch_add(cpu, Ordering::Relaxed);
        for (at, bound) in [(1, 100_000), (2, 1_000_000), (3, 10_000_000)] {
            if cpu > bound {
                MERGE_POLL_COUNTS[at].fetch_add(1, Ordering::Relaxed);
            }
        }
        raise_to(&MERGE_POLL_LONGEST[0], cpu);
        raise_to(&MERGE_POLL_LONGEST[1], time.wall_ns);
    }
    // and every job's long polls under each phase they ran in, a merge's or not
    if cpu <= 100_000 {
        return false;
    }
    let alone = phases.count_ones() == 1;
    // an item past the merge queue's goal, the one a measurement names where it names one, held the poll (O214);
    // an item is timed by its wall, so whatever of the poll's wall its thread spent off its cpu, an involuntary
    // switch's, is taken out of it first, and only an item past the goal on its cpu alone counts
    let goal = merge_goal().unwrap_or(crate::server::steps::MERGE_GOAL);
    let off_cpu = time.wall_ns.saturating_sub(cpu);
    let long_item = longest_item_ns.saturating_sub(off_cpu) > u64::try_from(goal.as_nanos()).unwrap_or(u64::MAX);
    for phase in MergePhase::ALL {
        if phases & phase.bit() == 0 {
            continue;
        }
        let at = phase as usize;
        MERGE_PHASE_PAST_100US[at].fetch_add(1, Ordering::Relaxed);
        if cpu > 1_000_000 {
            MERGE_PHASE_PAST_1MS[at].fetch_add(1, Ordering::Relaxed);
            if alone {
                MERGE_PHASE_PAST_1MS_ALONE[at].fetch_add(1, Ordering::Relaxed);
            }
            if long_item {
                MERGE_PHASE_PAST_1MS_LONG_ITEM[at].fetch_add(1, Ordering::Relaxed);
                // and the steps its longest item ran between, so the item can be found in the source
                if let Ok(mut items) = LONG_ITEMS.lock() {
                    let key = (phase.name(), step_key(longest_item.from), step_key(longest_item.to));
                    let tally = items.entry(key).or_default();
                    tally.polls += 1;
                    tally.longest_ns = tally.longest_ns.max(longest_item_ns);
                }
            }
        }
        raise_to(&MERGE_PHASE_LONGEST[at], cpu);
        raise_to(&MERGE_PHASE_LONGEST_ITEM[at], longest_item_ns);
    }
    cpu > 1_000_000 && long_item
}

/// What one merge job took, from its start to its end, and where its wall went
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct MergeJobTime {
    /// Its wall, in nanoseconds
    pub wall_ns: u64,
    /// The partitions it wrote, whole or as fragments
    pub partitions: u64,
    /// Its read phase's wall
    pub read_ns: u64,
    /// Its load phase's wall
    pub load_ns: u64,
    /// Its apply's wall
    pub apply_ns: u64,
    /// Its writes' wall, the sort among them
    pub write_ns: u64,
    /// Its syncs' wall
    pub sync_ns: u64,
    /// Its map fold's wall
    pub fold_ns: u64,
}

/// Count one merge job run to its end while every poll is timed
///
/// # Arguments
///
/// * `job` - What it took
pub fn count_merge_job(job: MergeJobTime) {
    MERGE_JOBS[0].fetch_add(1, Ordering::Relaxed);
    MERGE_JOBS[1].fetch_add(job.wall_ns, Ordering::Relaxed);
    raise_to(&MERGE_JOBS[2], job.wall_ns);
    for (at, figure) in [
        (3, job.partitions),
        (4, job.read_ns),
        (5, job.load_ns),
        (6, job.apply_ns),
        (7, job.write_ns),
        (8, job.sync_ns),
        (9, job.fold_ns),
    ] {
        MERGE_JOBS[at].fetch_add(figure, Ordering::Relaxed);
    }
}

/// The long polls that ran in one phase
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct PhasePolls {
    /// The phase
    pub name: &'static str,
    /// Polls past 100 µs of their own cpu that ran in it
    pub past_100us: u64,
    /// Polls past 1 ms that ran in it
    pub past_1ms: u64,
    /// Polls past 1 ms that ran in it alone
    pub past_1ms_alone: u64,
    /// The longest poll's own cpu that ran in it, in nanoseconds
    pub longest_ns: u64,
    /// Polls past 1 ms that ran in it whose longest item, the wall between two steps less the poll's time off its
    /// cpu, passed the merge queue's goal: those one item held on the thread's own clock, an item's own work or a
    /// stall of the core inside it (O214, O215)
    pub past_1ms_long_item: u64,
    /// The longest item of its polls past 100 µs, by its wall, in nanoseconds (O214)
    pub longest_item_ns: u64,
    /// The user time of its polls past 1 ms, in microseconds
    pub long_user_us: u64,
    /// Their system time, in microseconds
    pub long_system_us: u64,
    /// Their minor faults (O214)
    pub long_minor_faults: u64,
}

/// Every compaction job's polls since the counts were last reset, as a measurement reads them (O192)
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct MergePolls {
    /// A merge's polls
    pub polls: u64,
    /// Those past 100 µs of their own cpu
    pub past_100us: u64,
    /// Those past 1 ms
    pub past_1ms: u64,
    /// Those past 10 ms
    pub past_10ms: u64,
    /// Their own cpu summed, in nanoseconds
    pub cpu_ns: u64,
    /// The longest's own cpu, in nanoseconds
    pub longest_cpu_ns: u64,
    /// The longest by its wall, in nanoseconds
    pub longest_wall_ns: u64,
    /// Every job's long polls by the phases they ran in, in `MergePhase::ALL`'s order
    pub phases: Vec<PhasePolls>,
    /// The merge jobs run to their end
    pub jobs: u64,
    /// Their walls summed, in nanoseconds
    pub job_wall_ns: u64,
    /// The longest's wall
    pub job_wall_max_ns: u64,
    /// The partitions they wrote
    pub job_partitions: u64,
    /// Their read, load, apply, write, sync and map fold phases' walls summed, in nanoseconds
    pub job_phase_ns: [u64; 6],
    /// A merge's polls past 1 ms: their user and system time in microseconds, their minor and major faults, and
    /// their voluntary and involuntary switches, summed
    pub long_kernel: [u64; 6],
}

/// Every compaction job's polls counted since the last reset, every shard's and every table's
#[must_use]
pub fn merge_polls() -> MergePolls {
    // each counter as it stands
    let load = |counter: &AtomicU64| counter.load(Ordering::Relaxed);
    MergePolls {
        polls: load(&MERGE_POLL_COUNTS[0]),
        past_100us: load(&MERGE_POLL_COUNTS[1]),
        past_1ms: load(&MERGE_POLL_COUNTS[2]),
        past_10ms: load(&MERGE_POLL_COUNTS[3]),
        cpu_ns: load(&MERGE_POLL_COUNTS[4]),
        longest_cpu_ns: load(&MERGE_POLL_LONGEST[0]),
        longest_wall_ns: load(&MERGE_POLL_LONGEST[1]),
        phases: MergePhase::ALL
            .iter()
            .map(|phase| {
                let at = *phase as usize;
                PhasePolls {
                    name: phase.name(),
                    past_100us: load(&MERGE_PHASE_PAST_100US[at]),
                    past_1ms: load(&MERGE_PHASE_PAST_1MS[at]),
                    past_1ms_alone: load(&MERGE_PHASE_PAST_1MS_ALONE[at]),
                    longest_ns: load(&MERGE_PHASE_LONGEST[at]),
                    past_1ms_long_item: load(&MERGE_PHASE_PAST_1MS_LONG_ITEM[at]),
                    longest_item_ns: load(&MERGE_PHASE_LONGEST_ITEM[at]),
                    long_user_us: load(&MERGE_PHASE_LONG_USER_US[at]),
                    long_system_us: load(&MERGE_PHASE_LONG_SYSTEM_US[at]),
                    long_minor_faults: load(&MERGE_PHASE_LONG_MINOR_FAULTS[at]),
                }
            })
            .collect(),
        jobs: load(&MERGE_JOBS[0]),
        job_wall_ns: load(&MERGE_JOBS[1]),
        job_wall_max_ns: load(&MERGE_JOBS[2]),
        job_partitions: load(&MERGE_JOBS[3]),
        job_phase_ns: [
            load(&MERGE_JOBS[4]),
            load(&MERGE_JOBS[5]),
            load(&MERGE_JOBS[6]),
            load(&MERGE_JOBS[7]),
            load(&MERGE_JOBS[8]),
            load(&MERGE_JOBS[9]),
        ],
        long_kernel: [
            load(&MERGE_LONG_KERNEL[0]),
            load(&MERGE_LONG_KERNEL[1]),
            load(&MERGE_LONG_KERNEL[2]),
            load(&MERGE_LONG_KERNEL[3]),
            load(&MERGE_LONG_KERNEL[4]),
            load(&MERGE_LONG_KERNEL[5]),
        ],
    }
}

/// Start every compaction job's poll counts again, maxima among them, so a window reads its own
pub fn reset_merge_polls() {
    // every counter and maximum back to nothing
    for counter in MERGE_POLL_COUNTS
        .iter()
        .chain(MERGE_POLL_LONGEST.iter())
        .chain(MERGE_PHASE_PAST_100US.iter())
        .chain(MERGE_PHASE_PAST_1MS.iter())
        .chain(MERGE_PHASE_PAST_1MS_ALONE.iter())
        .chain(MERGE_PHASE_LONGEST.iter())
        .chain(MERGE_PHASE_PAST_1MS_LONG_ITEM.iter())
        .chain(MERGE_PHASE_LONGEST_ITEM.iter())
        .chain(MERGE_JOBS.iter())
        .chain(MERGE_PHASE_LONG_USER_US.iter())
        .chain(MERGE_PHASE_LONG_SYSTEM_US.iter())
        .chain(MERGE_PHASE_LONG_MINOR_FAULTS.iter())
        .chain(MERGE_LONG_KERNEL.iter())
    {
        counter.store(0, Ordering::Relaxed);
    }
    // and the long items' steps (O214)
    if let Ok(mut items) = LONG_ITEMS.lock() {
        items.clear();
    }
    // and the polls kept whole (O215)
    if let Ok(mut kept) = MERGE_LONG_POLLS.lock() {
        kept.clear();
    }
}

/// Where the long-item polls of one phase were held: the steps their longest item ran between (O214)
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LongItemAt {
    /// The phase
    pub phase: &'static str,
    /// The step the item began at, as `file:line`, or `poll start`
    pub from: String,
    /// The step it ended at, as `file:line`, or `poll end`
    pub to: String,
    /// Polls past 1 ms of their own cpu whose longest item ran between these two and passed the goal
    pub polls: u64,
    /// The longest such item's wall, in nanoseconds
    pub longest_ns: u64,
    /// Their user time, in microseconds, as their threads' `getrusage` says
    pub user_us: u64,
    /// Their system time, in microseconds
    pub system_us: u64,
    /// Their minor faults
    pub minor_faults: u64,
}

/// Every phase's long-item polls past 1 ms by the steps their longest item ran between, since the counts were last
/// reset, most polls first (O214)
#[must_use]
pub fn merge_long_items() -> Vec<LongItemAt> {
    // a step's key as the text a reader finds it by, a poll's own start or end named so
    let named = |at: StepKey, none: &str| at.map_or_else(|| none.to_owned(), |(file, line)| format!("{file}:{line}"));
    let mut found: Vec<LongItemAt> = LONG_ITEMS
        .lock()
        .map(|items| {
            items
                .iter()
                .map(|((phase, from, to), tally)| LongItemAt {
                    phase,
                    from: named(*from, "poll start"),
                    to: named(*to, "poll end"),
                    polls: tally.polls,
                    longest_ns: tally.longest_ns,
                    user_us: tally.user_us,
                    system_us: tally.system_us,
                    minor_faults: tally.minor_faults,
                })
                .collect()
        })
        .unwrap_or_default();
    // the most held first
    found.sort_by(|a, b| b.polls.cmp(&a.polls).then(b.longest_ns.cmp(&a.longest_ns)));
    found
}

/// One poll past 1 ms of its own cpu of a compaction job, kept whole so a trace of its thread's cpu can be joined to it
/// by its thread and its end
/// ([O215](../../../docs/src/appendix/optimizations.md#o215-a-merges-step-sees-its-goals-timer-up-to-a-millisecond-late-on-a-saturated-shard))
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct LongMergePoll {
    /// Its end on the monotonic clock, in nanoseconds, read a few microseconds after its timed interval closed
    pub ended_mono_ns: u64,
    /// Its thread's id, as the kernel names it
    pub tid: i32,
    /// The phases it ran in, each a phase's bit
    pub phases: u16,
    /// Whether it was a merge's
    pub merge: bool,
    /// Its wall and its own cpu
    pub time: crate::server::step_clock::PollTime,
    /// Its longest item and the steps it ran between
    pub longest: LongestItem,
    /// What its thread used across it, as `thread_usage` says, each its difference
    pub used: [u64; 6],
}

/// A window's long merge polls, kept up to a bound and counted past it (O215)
#[derive(Debug)]
struct KeptMergePolls {
    /// The polls kept, in the order they ended
    kept: Vec<LongMergePoll>,
    /// The polls past the bound, counted and not kept
    dropped: u64,
}

impl KeptMergePolls {
    /// No polls kept
    const fn new() -> Self {
        KeptMergePolls {
            kept: Vec::new(),
            dropped: 0,
        }
    }

    /// Keep a poll, or count it if the bound is reached
    ///
    /// # Arguments
    ///
    /// * `poll` - The poll
    /// * `bound` - The most kept
    fn keep(&mut self, poll: LongMergePoll, bound: usize) {
        // kept while there is room, counted after
        if self.kept.len() < bound {
            self.kept.push(poll);
        } else {
            self.dropped += 1;
        }
    }

    /// Let every poll go, and the count past the bound with them
    fn clear(&mut self) {
        // a window begins with none
        self.kept.clear();
        self.dropped = 0;
    }
}

/// The most long polls a window keeps whole; a window of O214's made some hundreds at most, its first run 1,103
const MERGE_LONG_POLLS_KEPT: usize = 4096;

/// Every long poll of a compaction job since the counts were last reset, while polls are timed (O215)
///
/// Touched only by a poll past 1 ms of its own cpu, so a lock is no cost to the rest.
static MERGE_LONG_POLLS: std::sync::Mutex<KeptMergePolls> = std::sync::Mutex::new(KeptMergePolls::new());

/// Every compaction job's polls past 1 ms of their own cpu since the counts were last reset, each whole, in the order
/// they ended, and how many were past the bound and not kept (O215)
#[must_use]
pub fn merge_long_polls() -> (Vec<LongMergePoll>, u64) {
    // a copy, so the lock is held for the copy alone
    MERGE_LONG_POLLS
        .lock()
        .map(|kept| (kept.kept.clone(), kept.dropped))
        .unwrap_or_default()
}

/// A step's call site as the text a reader finds it by, `file:line`, or a name for a poll's own start or end (O215)
///
/// # Arguments
///
/// * `at` - The step, none for a poll's own start or end
/// * `none` - The name for none
#[must_use]
pub fn step_text(at: StepAt, none: &str) -> String {
    // its file and line, as `merge_long_items` names them
    step_key(at).map_or_else(|| none.to_owned(), |(file, line)| format!("{file}:{line}"))
}

/// The names of the phases a set of them holds, in `MergePhase::ALL`'s order (O215)
///
/// # Arguments
///
/// * `phases` - The set, each a phase's bit
#[must_use]
pub fn phase_names(phases: u16) -> Vec<&'static str> {
    // each phase whose bit is in the set
    MergePhase::ALL
        .iter()
        .filter(|phase| phases & phase.bit() != 0)
        .map(|phase| phase.name())
        .collect()
}
