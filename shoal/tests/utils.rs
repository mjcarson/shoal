//! The shared utilities for tests in Shoal
//!
//! Each integration test binary pulls this in with `mod utils;` and uses a different
//! subset of it, and cargo also builds this file as a test target of its own, so
//! anything here looks dead from somewhere.
#![allow(dead_code)]

use rkyv::bytecheck::CheckBytes;
use rkyv::de::Pool;
use rkyv::rancor::Strategy;
use rkyv::validation::archive::ArchiveValidator;
use rkyv::validation::shared::SharedValidator;
use rkyv::validation::Validator;
use rkyv::{Archive, Deserialize};
use shoal::client::{Errors, Shoal};
use shoal::server::conf::{Auth, Conf, DefaultStorageSettings, Networking, Resources, Storage};
use shoal::server::ServerError;
use shoal::shared::grants::{Privileges, EVERY_TABLE};
use shoal::shared::queries::Queries;
use shoal::shared::tls::TlsClientOptions;
use shoal::shared::traits::QuerySupport;
use shoal::storage::fs::conf::{
    ArchiveMapConf, FileSystemLatencyWriterConf, FileSystemTableConf,
    FileSystemThroughputWriterConf,
};
use shoal::ShoalDatabase;
use shoal::ShoalPool;
use std::collections::{BTreeMap, BTreeSet};
use std::time::Duration;
use tempfile::TempDir;

/// Error type for tests
#[derive(Debug)]
pub enum TestError {
    Server(ServerError),
    Client(Errors),
    /// A raw socket a test opened alongside a client failed
    ///
    /// The framing tests talk to the server without going through a client, so they hit
    /// `std::io::Error` directly rather than through either of the two above.
    Io(std::io::Error),
}

impl From<ServerError> for TestError {
    fn from(e: ServerError) -> Self {
        TestError::Server(e)
    }
}

impl From<std::io::Error> for TestError {
    fn from(e: std::io::Error) -> Self {
        TestError::Io(e)
    }
}

impl From<Errors> for TestError {
    fn from(e: Errors) -> Self {
        TestError::Client(e)
    }
}

impl From<shoal::shared::protocol::ProtocolError> for TestError {
    /// A frame a test built by hand that could not be built, as the client would report it
    fn from(e: shoal::shared::protocol::ProtocolError) -> Self {
        TestError::Client(Errors::Protocol(e))
    }
}

/// Create a temp dir for a test on a filesystem that supports direct IO
///
/// `TempDir::new` uses `/tmp`, which is usually tmpfs. Glommio silently disables
/// O_DIRECT on tmpfs, so any test using it exercises a buffered write path where
/// alignment is not enforced and `fdatasync` is meaningless. `CARGO_TARGET_TMPDIR`
/// lives under `target/`, which is on the same real filesystem as the repo.
pub fn test_dir() -> TempDir {
    // build our temp dir under cargo's target dir so we get a real filesystem
    TempDir::new_in(env!("CARGO_TARGET_TMPDIR")).expect("Failed to create temp dir")
}

/// A directory on another device than a test's own, for its archives: under `SHOAL_SECOND_DEVICE_DIR`, or
/// `/dev/shm`'s, none where neither is on another device
///
/// # Arguments
///
/// * `beside` - The test's own directory
pub fn second_device_dir(beside: &TempDir) -> Option<TempDir> {
    // a root named for it, or the host's shared memory, which takes direct reads since Linux 6.6
    let root = std::env::var_os("SHOAL_SECOND_DEVICE_DIR").map_or_else(|| "/dev/shm".into(), std::path::PathBuf::from);
    let dir = TempDir::new_in(&root).ok()?;
    // only another drive than the test's own is any use, since a node paces every volume of one drive as one
    // ([Resolved #549](../../docs/src/appendix/resolved/device-gate-by-drive.md))
    (drive_of(dir.path())? != drive_of(beside.path())?).then_some(dir)
}

/// The device a node keys a path's pace by: the drive sysfs finds under its filesystem, or under the
/// block device an anonymous filesystem's mount names, as btrfs's names one
/// ([Resolved #541](../../docs/src/appendix/resolved/root-media-unread.md)), or the filesystem's own
/// device where neither names one, as tmpfs's ([Resolved #549](../../docs/src/appendix/resolved/device-gate-by-drive.md))
///
/// Returns none for a path that cannot be stat'ed.
///
/// # Arguments
///
/// * `path` - The path
pub fn drive_of(path: &std::path::Path) -> Option<u64> {
    use std::os::unix::fs::MetadataExt;
    // the filesystem's device, then the drive under it, as `Paces` finds it
    let volume = std::fs::metadata(path).ok()?.dev();
    Some(shoal::server::devices::probe::drive_of(volume, path).unwrap_or(volume))
}

/// The same config, its default roots naming the media of the device under them, which a node takes in
/// place of what the kernel says: a rotational device keeps a Bulk scan's pace as it was before levels,
/// and a solid state one gates it by level, whatever disk the test runs on
/// ([F175](../../docs/src/features/latency-levels-at-a-device.md))
///
/// # Arguments
///
/// * `conf` - The config
/// * `media` - The media the roots name
pub fn with_media(mut conf: Conf, media: shoal::shared::pools::Media) -> Conf {
    // both default roots, which every test's table writes under
    let filesystem = &mut conf.storage.default.filesystem;
    filesystem.latency_sensitive.media = Some(media);
    filesystem.throughput_sensitive.media = Some(media);
    conf
}

/// Create a default config for tests
///
/// The archive map is paged at a small delta and cache, so a test that writes a few hundred
/// partitions and restarts reads them back through runs on disk and not only the delta
/// ([F76](../../docs/src/features/paged-archive-map.md)).
pub fn build_config(temp_dir: &TempDir) -> Conf {
    // get a random port to bind to
    // any port: `ShoalPool::start` resolves zero to a real one before its shards bind, and
    // `ready` reports it, so two test binaries can never be handed the same number (item 38)
    let port = 0;
    // build a default test conf
    Conf::default()
        .resources(
            Resources::default()
                .cores(2)
                .memory("100MiB")
                .expect("Failed to set memory to 100MiB"),
        )
        .networking(Networking::default().port(port))
        .storage(
            Storage::default().default_settings(
                DefaultStorageSettings::default().filesystem(
                    FileSystemTableConf::default()
                        .latency_sensitive(
                            FileSystemLatencyWriterConf::default().path(temp_dir.path()),
                        )
                        .throughput_sensitive(
                            FileSystemThroughputWriterConf::default().path(temp_dir.path()),
                        )
                        .map(
                            ArchiveMapConf::default()
                                .delta_entries(256)
                                .page_cache_bytes(256 << 10),
                        ),
                ),
            ),
        )
}

/// Create a config that keeps a shard under constant memory pressure
///
/// Eviction is checked once per shard loop iteration against `resources.memory`, so a
/// one byte limit makes every iteration evict everything the LRU is holding. That is
/// the only way to test that a partition is not marked evictable before its changes
/// have been compacted, since nothing else forces an eviction.
///
/// The intent log is shrunk at the same time so generations advance every few writes
/// instead of every 10 MiB; a partition can then be mutated in one generation and
/// marked by the compaction of an earlier one. And the archive map is flushed every sixteen
/// partitions with no page cache, so every lookup of an archived partition reads its index page
/// through the loader ([F76](../../docs/src/features/paged-archive-map.md)).
///
/// # Arguments
///
/// * `temp_dir` - The temp dir to store this servers data in
pub fn build_pressured_config(temp_dir: &TempDir) -> Conf {
    // start from the default test config
    let mut conf = build_config(temp_dir);
    // evict on every shard loop iteration
    conf.resources.memory = 1;
    // rotate the intent log every 4 KiB so generations advance quickly
    conf.storage
        .default
        .filesystem
        .latency_sensitive
        .intent_log_size = 4 << 10;
    // and page the archive map as hard as it goes: a tiny delta and no cache
    conf.storage.default.filesystem.map = ArchiveMapConf::default()
        .delta_entries(16)
        .page_cache_bytes(0);
    conf
}

/// Create a config that runs every partition on a single shard
///
/// A get naming several partition keys is fanned out to the shards that own those
/// keys, so with more than one shard a multi partition test depends on how the keys
/// happen to hash. Running a single shard makes that deterministic.
///
/// # Arguments
///
/// * `temp_dir` - The temp dir to store this servers data in
pub fn build_single_shard_config(temp_dir: &TempDir) -> Conf {
    // start from the default test config
    let mut conf = build_config(temp_dir);
    // run a single shard so every partition key lands on it
    conf.resources.cores = Some(1);
    conf
}

/// A certificate and key on disk, and the client options that trust them
///
/// The files live inside the caller's temp dir, so they go away with it and nothing expires. That
/// is the reason these are generated rather than committed: a fixture with a hard expiry date
/// fails the suite years from now for a reason nobody will connect to this file.
pub struct TestCertificate {
    /// The PEM file holding the certificate
    pub cert: std::path::PathBuf,
    /// The PEM file holding its key
    pub key: std::path::PathBuf,
    /// The directory both are in, removed when the certificate is dropped
    ///
    /// A directory of its own and never a server's storage root: a root holding files and no
    /// marker is somebody's data, and the server refuses to claim it
    /// ([Resolved #46](../../docs/src/appendix/resolved/unmarked-directory-refused.md)).
    _dir: TempDir,
}

impl TestCertificate {
    /// Generate a self signed certificate for `localhost` inside a temp dir of its own
    pub fn new() -> Self {
        use std::io::Write;

        // a directory of its own, apart from any server's storage
        let temp_dir = test_dir();

        // one throwaway certificate, valid for the name and the address a test connects to
        let issued = rcgen::generate_simple_self_signed(vec![
            "localhost".to_owned(),
            "127.0.0.1".to_owned(),
        ])
        .expect("failed to generate a certificate");
        let cert = temp_dir.path().join("cert.pem");
        let key = temp_dir.path().join("key.pem");
        std::fs::File::create(&cert)
            .expect("failed to create a certificate file")
            .write_all(issued.cert.pem().as_bytes())
            .expect("failed to write a certificate");
        std::fs::File::create(&key)
            .expect("failed to create a key file")
            .write_all(issued.key_pair.serialize_pem().as_bytes())
            .expect("failed to write a key");
        TestCertificate {
            cert,
            key,
            _dir: temp_dir,
        }
    }

    /// The client options that trust this certificate
    ///
    /// The certificate is its own authority, since it is self signed, and the name asked for is
    /// the one it carries rather than the loopback address a test connects to.
    pub fn client_options(&self) -> TlsClientOptions {
        TlsClientOptions::new(&self.cert).server_name("localhost")
    }
}

/// Whether this machine can do kTLS at all
///
/// `setsockopt` does not autoload the kernel's `tls` module, so a machine that has never used it
/// answers `ENOENT`. Tests that need it say so and skip loudly rather than failing, which is the
/// same treatment the `stage-profile` tests get for being outside a default run.
pub fn ktls_available() -> bool {
    shoal::shared::tls::ktls::is_available()
}

/// Skip a test with a message naming what would make it run
///
/// # Arguments
///
/// * `test` - The name of the test being skipped
#[macro_export]
macro_rules! skip_without_ktls {
    ($test:literal) => {
        if !utils::ktls_available() {
            eprintln!(
                "SKIPPING {}: the 'tls' kernel module is not loaded. run 'sudo modprobe tls'",
                $test
            );
            return Ok(());
        }
    };
}

/// Create a config for a server that encrypts every connection
///
/// # Arguments
///
/// * `temp_dir` - The temp dir to store this servers data in
/// * `cert` - The certificate this server proves itself with
pub fn build_tls_config(temp_dir: &TempDir, cert: &TestCertificate) -> Conf {
    // start from the default test config and turn encryption on
    let conf = build_config(temp_dir);
    let port = conf.networking.port;
    conf.networking(Networking::default().port(port).tls(&cert.cert, &cert.key))
}

/// Create a config for a server that encrypts and requires one user to authenticate
///
/// This is the pair the two features are meant to be deployed as, and the one D3 argues for: SCRAM
/// over a plaintext link shows an observer the username and the whole exchange.
///
/// # Arguments
///
/// * `temp_dir` - The temp dir to store this servers data in
/// * `cert` - The certificate this server proves itself with
/// * `username` - The one user this server will accept
/// * `password` - The password that user authenticates with
pub fn build_tls_auth_config(
    temp_dir: &TempDir,
    cert: &TestCertificate,
    username: &str,
    password: &str,
) -> Conf {
    // both sections at once, since neither implies the other; the user may do anything to
    // every table, since what these servers test is the connection and not the grants (F77)
    build_tls_config(temp_dir, cert).auth(
        Auth::default()
            .required(true)
            .user(username, password)
            .grant(username, EVERY_TABLE, Privileges::ALL),
    )
}

/// Create a config for a server that requires one user to authenticate
///
/// The password is named rather than a derived credential, so the config derives it at startup —
/// which is also the path a test wants exercised, since it is the one an operator will use first.
/// The user may do anything to every table: since F77 a principal holds only what it is granted,
/// and what a server built here tests is authentication, which `authorization.rs` holds apart.
///
/// # Arguments
///
/// * `temp_dir` - The temp dir to store this servers data in
/// * `username` - The one user this server will accept
/// * `password` - The password that user authenticates with
pub fn build_auth_config(temp_dir: &TempDir, username: &str, password: &str) -> Conf {
    // start from the default test config, turn authentication on, and grant the user everything
    build_config(temp_dir).auth(
        Auth::default()
            .required(true)
            .user(username, password)
            .grant(username, EVERY_TABLE, Privileges::ALL),
    )
}

/// Bind every bucket named to one local pool of a single copy, as a test's node needs
///
/// A node whose schema declares a bucket refuses to start with the bucket bound to no pool
/// ([F80](../../docs/src/features/object-wire.md)), so every test of a bucketed schema binds its
/// buckets: one pool, `local`, of one copy, at the default inline threshold.
///
/// # Arguments
///
/// * `conf` - The config to bind the buckets in
/// * `buckets` - The buckets' names
#[allow(dead_code)]
pub fn bind_buckets(mut conf: Conf, buckets: &[&str]) -> Conf {
    // one pool of one copy, which an example and a test use
    let local =
        shoal::shared::pools::PoolSpec::new("ssd", shoal::shared::pools::Redundancy::Replicas(1));
    let mut storage = conf.storage.clone().pool("local", local);
    for bucket in buckets {
        storage = storage.bind(*bucket, "local");
    }
    conf.storage = storage;
    conf
}

/// Setup and start a default shoal server/config
pub async fn start<T: ShoalDatabase>(
    temp_dir: &TempDir,
) -> Result<(Shoal<T::ClientType>, ShoalPool<T>), TestError>
where
    // Bounds for ShoalPool impl block
    <<T::ClientType as QuerySupport>::QueryKinds as Archive>::Archived: Deserialize<
        <T::ClientType as QuerySupport>::QueryKinds,
        Strategy<Pool, rkyv::rancor::Error>,
    >,
    for<'a> <Queries<T::ClientType> as Archive>::Archived:
        CheckBytes<Strategy<Validator<ArchiveValidator<'a>, SharedValidator>, rkyv::rancor::Error>>,
    // Bounds for ShoalPool::start
    for<'a> <<T::ClientType as QuerySupport>::QueryKinds as Archive>::Archived:
        CheckBytes<Strategy<Validator<ArchiveValidator<'a>, SharedValidator>, rkyv::rancor::Error>>,
    // Bounds for Shoal::new
    for<'a> <<T::ClientType as QuerySupport>::ResponseKinds as Archive>::Archived:
        CheckBytes<Strategy<Validator<ArchiveValidator<'a>, SharedValidator>, rkyv::rancor::Error>>,
{
    // get a config for this test
    let conf = build_config(&temp_dir);
    // start a server with it
    start_with_conf::<T>(conf).await
}

/// Setup and start a shoal server from an existing config
///
/// # Arguments
///
/// * `conf` - The config to start this server with
pub async fn start_with_conf<T: ShoalDatabase>(
    conf: Conf,
) -> Result<(Shoal<T::ClientType>, ShoalPool<T>), TestError>
where
    // Bounds for ShoalPool impl block
    <<T::ClientType as QuerySupport>::QueryKinds as Archive>::Archived: Deserialize<
        <T::ClientType as QuerySupport>::QueryKinds,
        Strategy<Pool, rkyv::rancor::Error>,
    >,
    for<'a> <Queries<T::ClientType> as Archive>::Archived:
        CheckBytes<Strategy<Validator<ArchiveValidator<'a>, SharedValidator>, rkyv::rancor::Error>>,
    // Bounds for ShoalPool::start
    for<'a> <<T::ClientType as QuerySupport>::QueryKinds as Archive>::Archived:
        CheckBytes<Strategy<Validator<ArchiveValidator<'a>, SharedValidator>, rkyv::rancor::Error>>,
    // Bounds for Shoal::new
    for<'a> <<T::ClientType as QuerySupport>::ResponseKinds as Archive>::Archived:
        CheckBytes<Strategy<Validator<ArchiveValidator<'a>, SharedValidator>, rkyv::rancor::Error>>,
{
    // Start the server
    let mut pool = ShoalPool::<T>::start(conf)?;
    // wait until every shard is answering, rather than for a fixed number of seconds, and let
    // a shard that failed say so here rather than as a refused connection below (item 58)
    let addr = pool.ready(READY_TIMEOUT)?;
    // setup a client
    let client = Shoal::<T::ClientType>::new(&addr.to_string()).await?;
    Ok((client, pool))
}

/// How long a test waits for a server's shards to bind before it gives up
///
/// Generous, because a test binary runs many servers at once and a shard that is merely slow is
/// not the failure this is meant to catch. A shard that failed is reported at once regardless.
pub const READY_TIMEOUT: Duration = Duration::from_secs(30);

/// The env var naming the temp dir a crash test child should use
pub const CRASH_DIR_VAR: &str = "SHOAL_CRASH_TEST_DIR";

/// The line a crash test child prints once its writes have been acknowledged
pub const CRASH_READY_LINE: &str = "SHOAL_CRASH_TEST_READY";

/// Create a config for a crash test child, reusing a fixed dir and port
///
/// # Arguments
///
/// * `path` - The storage path to use
/// * `port` - The port to bind
pub fn build_crash_config(path: &std::path::Path, port: u16) -> Conf {
    // build a default test conf pinned to our callers dir and port
    Conf::default()
        .resources(
            Resources::default()
                .cores(2)
                .memory("100MiB")
                .expect("Failed to set memory to 100MiB"),
        )
        .networking(Networking::default().port(port))
        .storage(
            Storage::default().default_settings(
                DefaultStorageSettings::default().filesystem(
                    FileSystemTableConf::default()
                        .latency_sensitive(FileSystemLatencyWriterConf::default().path(path))
                        .throughput_sensitive(FileSystemThroughputWriterConf::default().path(path)),
                ),
            ),
        )
}

/// A guard that makes a tables archive directory unreadable while it is alive
///
/// This is how a partition read is made to fail on demand. The archives live in their own
/// directory, apart from the intent logs and the archive map, so taking the permissions off
/// it fails the open of an archive without touching the map that says which archive a
/// partition is in - which is exactly the shape of a real IO failure, and the only shape a
/// test can produce without a fault injection hook in the storage engine.
///
/// The permissions are restored when this is dropped, so the temp dir can still be cleaned
/// up if the test panics part way through.
pub struct UnreadableArchives {
    /// The archive directory whose permissions were taken away
    path: std::path::PathBuf,
    /// The permissions to put back
    original: std::fs::Permissions,
}

impl UnreadableArchives {
    /// Take the permissions off a tables archive directory
    ///
    /// Returns `None` when the archives cannot be made unreadable, which is the case when
    /// the tests are running as root - root traverses a directory whatever its mode says,
    /// so there would be no failure to observe.
    ///
    /// # Arguments
    ///
    /// * `temp_dir` - The temp dir this servers data lives in
    /// * `table_name` - The name of the table whose archives to hide
    pub fn new(temp_dir: &TempDir, table_name: &str) -> Option<Self> {
        use std::os::unix::fs::PermissionsExt;
        // build the path to this tables archives
        let path = temp_dir.path().join(table_name).join("archives");
        // remember the permissions we are about to take away
        let original = std::fs::metadata(&path).ok()?.permissions();
        // take every permission off this directory so opening an archive in it fails
        std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o000)).ok()?;
        // check that this actually made the archives unreadable, which it does not for root
        if std::fs::read_dir(&path).is_ok() {
            // put the permissions back, since they are doing nothing
            std::fs::set_permissions(&path, original).ok()?;
            return None;
        }
        Some(UnreadableArchives { path, original })
    }
}

impl Drop for UnreadableArchives {
    /// Put the archive directorys permissions back
    fn drop(&mut self) {
        // restore the permissions so the temp dir can be cleaned up
        let _ = std::fs::set_permissions(&self.path, self.original.clone());
    }
}

/// A guard that moves a tables archive files out of the way while it is alive
///
/// This is a different failure to [`UnreadableArchives`] and has to be made a different way.
/// That guard leaves the archives where they are and refuses the open, which is an IO error.
/// This one leaves the archive directory perfectly readable and takes the files out of it, so
/// the open of a named archive finds nothing - which is what a read holding an archive entry
/// from before a compaction re-pointed it sees, since the compactor deletes an archive once it
/// has rewritten what was still live in it.
///
/// Unlike [`UnreadableArchives`] this works as root, because it changes what is on disk rather
/// than who may look at it.
///
/// The files are moved back when this is dropped, so a test that panics part way through still
/// leaves a temp dir that can be cleaned up.
pub struct MissingArchives {
    /// The archive directory the files were taken out of
    archives: std::path::PathBuf,
    /// The directory the files were moved into
    hidden: std::path::PathBuf,
    /// The file names that were moved, so they can be moved back
    moved: Vec<std::ffi::OsString>,
}

impl MissingArchives {
    /// Move every archive file of a table out of its archive directory
    ///
    /// Only regular files are moved - the archive directory also holds an `intents`
    /// subdirectory, and moving that would break the map rather than the archives.
    ///
    /// # Arguments
    ///
    /// * `temp_dir` - The temp dir this servers data lives in
    /// * `table_name` - The name of the table whose archives to take away
    pub fn new(temp_dir: &TempDir, table_name: &str) -> Self {
        // build the path to this tables archives
        let archives = temp_dir.path().join(table_name).join("archives");
        // build a directory beside it to move the archives into
        let hidden = temp_dir.path().join(table_name).join("archives-hidden");
        // make the directory we are about to move the archives into
        std::fs::create_dir_all(&hidden).expect("Failed to create the hidden archive dir");
        // track every file we move so it can be moved back
        let mut moved = Vec::new();
        // crawl over everything in this tables archive directory
        for entry in std::fs::read_dir(&archives).expect("Failed to read the archive dir") {
            // get this entry
            let entry = entry.expect("Failed to read an archive dir entry");
            // skip anything that is not a regular file, since intents live in here too
            if !entry
                .file_type()
                .expect("Failed to stat an archive")
                .is_file()
            {
                continue;
            }
            // get this archives name
            let name = entry.file_name();
            // move this archive out of the directory a read will look in
            std::fs::rename(entry.path(), hidden.join(&name)).expect("Failed to hide an archive");
            // remember it so it can be moved back
            moved.push(name);
        }
        MissingArchives {
            archives,
            hidden,
            moved,
        }
    }

    /// Move one archive file of a table out of its archive directory, as a device that lost that
    /// file alone would leave it ([Resolved #361](../../docs/src/appendix/resolved/lost-archive-skipped.md))
    ///
    /// # Arguments
    ///
    /// * `temp_dir` - The temp dir this servers data lives in
    /// * `table_name` - The name of the table whose archive to take away
    /// * `file` - The archive's path
    pub fn one(temp_dir: &TempDir, table_name: &str, file: &std::path::Path) -> Self {
        // build the path to this tables archives
        let archives = temp_dir.path().join(table_name).join("archives");
        // build a directory beside it to move the archive into
        let hidden = temp_dir.path().join(table_name).join("archives-hidden");
        std::fs::create_dir_all(&hidden).expect("Failed to create the hidden archive dir");
        // move just this archive out of the directory a read will look in
        let name = file.file_name().expect("an archive has a name").to_owned();
        std::fs::rename(archives.join(&name), hidden.join(&name)).expect("Failed to hide an archive");
        MissingArchives {
            archives,
            hidden,
            moved: vec![name],
        }
    }

    /// Check whether any of the archives that were moved away has come back
    ///
    /// A read that creates the archive it could not find leaves an empty file behind at the
    /// name it looked for, so a name reappearing here is that stray archive.
    pub fn recreated(&self) -> Vec<std::path::PathBuf> {
        // collect every name we moved away that now exists again
        self.moved
            .iter()
            .map(|name| self.archives.join(name))
            .filter(|path| path.exists())
            .collect()
    }
}

impl Drop for MissingArchives {
    /// Put the archive files back
    fn drop(&mut self) {
        // move every archive we took away back to where a read looks for it
        for name in &self.moved {
            // a stray archive created in its place has to go, or the rename fails
            let _ = std::fs::remove_file(self.archives.join(name));
            // move this archive back
            let _ = std::fs::rename(self.hidden.join(name), self.archives.join(name));
        }
        // drop the directory we borrowed, which is empty again now
        let _ = std::fs::remove_dir(&self.hidden);
    }
}

/// The probe's override is process-wide, so the tests of one binary that set it take turns
pub static DEVICE_FACTS: std::sync::Mutex<()> = std::sync::Mutex::new(());

/// Stand a measured filesystem in for the test directories, which are on btrfs, and hold the turn
///
/// Every device test runs under it: the device store refuses btrfs, and every test directory is
/// on one filesystem, which a deployment's devices may not share
/// ([F85](../../docs/src/features/devices-and-pools.md)).
///
/// # Arguments
///
/// * `rotational` - Devices the kernel is to be reported to call rotational
pub fn device_facts(rotational: &[std::path::PathBuf]) -> std::sync::MutexGuard<'static, ()> {
    disk_facts(rotational, None)
}

/// Stand a measured filesystem in for the test directories, devices the kernel calls rotational
/// among them, every disk's write cache reported as a test names it, and hold the turn (F91)
///
/// # Arguments
///
/// * `rotational` - Devices the kernel is to be reported to call rotational
/// * `write_cache` - What every device's write cache is reported to do, or none for what the probe
///   reads of the host's disk
pub fn disk_facts(
    rotational: &[std::path::PathBuf],
    write_cache: Option<&str>,
) -> std::sync::MutexGuard<'static, ()> {
    stand_in(rotational, write_cache, false)
}

/// Stand a measured filesystem in for the test directories, devices the kernel calls rotational
/// among them, and a kernel that names no write cache for any disk, whatever the disk under the
/// test's directory says, and hold the turn
/// ([Resolved #457](../../docs/src/appendix/resolved/test-disk-that-names-no-cache.md))
///
/// # Arguments
///
/// * `rotational` - Devices the kernel is to be reported to call rotational
pub fn disk_facts_naming_no_cache(
    rotational: &[std::path::PathBuf],
) -> std::sync::MutexGuard<'static, ()> {
    stand_in(rotational, None, true)
}

/// Take the turn and stand a measured filesystem in, with the rotational devices and the write
/// cache a test names
///
/// # Arguments
///
/// * `rotational` - Devices the kernel is to be reported to call rotational
/// * `write_cache` - What every device's write cache is reported to do, or none for the kernel's
/// * `write_cache_unknown` - Whether the kernel is reported to name no write cache
fn stand_in(
    rotational: &[std::path::PathBuf],
    write_cache: Option<&str>,
    write_cache_unknown: bool,
) -> std::sync::MutexGuard<'static, ()> {
    // the override is process-wide, so take the turn before setting it
    let held = DEVICE_FACTS
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    // a measured filesystem, the named disks, and their cache as the test says
    shoal::server::devices::probe::set_override(Some(
        shoal::server::devices::probe::ProbeOverride {
            filesystem: Some("xfs".to_string()),
            rotational: rotational.to_vec(),
            shared_filesystem: true,
            write_cache: write_cache.map(ToString::to_string),
            write_cache_unknown,
            every_device_rotational: false,
        },
    ));
    held
}

/// Whether this run stands rotational devices in for every device a test names, as
/// `SHOAL_TEST_ROTATIONAL=1` asks: the suites of M14 to M18 run again on rotational devices
/// ([F91](../../docs/src/features/rotational-devices.md))
pub fn rotational_run() -> bool {
    std::env::var(shoal::server::devices::probe::ROTATIONAL_ENV).is_ok_and(|value| value == "1")
}

/// The cache of read units every node a test starts keeps, in bytes, as `SHOAL_TEST_OBJECT_CACHE`
/// asks with a size a configuration names, `64MiB` say: the object suites run again with every
/// reader's read through a cache ([F102](../../docs/src/features/read-unit-cache.md))
pub fn object_cache_run() -> Option<u64> {
    // read as a node's configuration reads it, so a size it would refuse is refused here too
    let size = std::env::var("SHOAL_TEST_OBJECT_CACHE").ok()?;
    let resources = Resources::default()
        .object_cache(size.as_str())
        .expect("SHOAL_TEST_OBJECT_CACHE names a size");
    Some(resources.object_cache_bytes() as u64)
}

/// The journal directory a test gives a device under a rotational run: beside the device, made
/// once and the same at every restart, so a restart finds the journal its device staged in
///
/// # Arguments
///
/// * `device` - The device's path
pub fn journal_beside(device: &std::path::Path) -> std::path::PathBuf {
    let journal = std::path::PathBuf::from(format!("{}-journal", device.display()));
    std::fs::create_dir_all(&journal).expect("a device's journal directory is made");
    // a device that is a test directory of its own has its journal beside it, outside it, so the
    // journal is removed when the process exits rather than left with its segments written ahead
    let mut made = JOURNALS.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
    if made.is_empty() {
        // SAFETY: registering a function of no arguments that only removes directories
        unsafe {
            libc::atexit(remove_journals);
        }
    }
    if !made.contains(&journal) {
        made.push(journal.clone());
    }
    journal
}

/// The journal directories a rotational run made beside its devices, removed at the process's exit
static JOURNALS: std::sync::Mutex<Vec<std::path::PathBuf>> = std::sync::Mutex::new(Vec::new());

/// Remove every journal directory a rotational run made beside a device
extern "C" fn remove_journals() {
    let made = JOURNALS.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
    for journal in made.iter() {
        let _ = std::fs::remove_dir_all(journal);
    }
}

/// A device as a test names it, given a journal beside it under a rotational run, as every
/// rotational device needs one on an SSD ([F91](../../docs/src/features/rotational-devices.md))
///
/// # Arguments
///
/// * `device` - The device
pub fn for_this_run(device: &shoal::shared::devices::DeviceSpec) -> shoal::shared::devices::DeviceSpec {
    let mut device = device.clone();
    if rotational_run() && device.journal.is_none() {
        device.journal = Some(journal_beside(&device.path));
    }
    device
}

/// The highest online cpu, which no test node's few shards take, for its object executor
pub fn object_cpu() -> usize {
    object_cpus(1)[0]
}

/// The highest online cpus, which no test node's few shards take, for its object executors
///
/// # Arguments
///
/// * `count` - How many
pub fn object_cpus(count: usize) -> Vec<usize> {
    let online = std::thread::available_parallelism().map_or(2, std::num::NonZero::get);
    (0..count).map(|index| online - 1 - index).collect()
}

/// The env var naming the physical cores an in-process timing's shards keep off, in place of those
/// [`place_timing`] finds pinned, as `0-7` or `0,1,2,3`
/// ([item 472](../../docs/src/appendix/resolved/timings-placed-off-pinned-cores.md))
pub const TIMING_EXCLUDE_CORES_VAR: &str = "SHOAL_TEST_EXCLUDE_CORES";

/// A thread of any process on this host that may run on fewer cpus than are online
#[derive(Debug, Clone)]
pub struct PinnedThread {
    /// The process the thread is a part of
    pub pid: i32,
    /// The thread's own id
    pub tid: i32,
    /// The process's name
    pub process: String,
    /// The thread's name
    pub thread: String,
    /// The cpus it may run on
    pub cpus: BTreeSet<usize>,
}

/// The cpus a kernel `Cpus_allowed_list` names, such as `0-1,5`
///
/// # Arguments
///
/// * `list` - The list as `/proc` prints it
pub fn parse_cpu_list(list: &str) -> BTreeSet<usize> {
    // each comma-separated piece is a cpu or an inclusive range of them
    let mut cpus = BTreeSet::new();
    for piece in list.trim().split(',').map(str::trim).filter(|piece| !piece.is_empty()) {
        match piece.split_once('-') {
            Some((first, last)) => {
                cpus.extend(first.parse::<usize>().unwrap()..=last.parse::<usize>().unwrap())
            }
            None => {
                cpus.insert(piece.parse::<usize>().unwrap());
            }
        }
    }
    cpus
}

/// A set of cpus or cores written as runs, such as `0-7,16`
///
/// # Arguments
///
/// * `set` - The cpus or cores
pub fn cpu_runs(set: &BTreeSet<usize>) -> String {
    // each run of consecutive numbers, by its first and last
    let mut runs: Vec<(usize, usize)> = Vec::new();
    for number in set {
        match runs.last_mut() {
            Some((_, last)) if *last + 1 == *number => *last = *number,
            _ => runs.push((*number, *number)),
        }
    }
    // a run of one is its number alone
    runs.iter()
        .map(|(first, last)| if first == last { first.to_string() } else { format!("{first}-{last}") })
        .collect::<Vec<_>>()
        .join(",")
}

/// Each online cpu's physical core, as `resources.exclude_cores` names cores
pub fn cores_of_cpus() -> BTreeMap<usize, usize> {
    // the topology glommio reads, which is what the node filters its cpus by
    shoal::glommio::CpuSet::online()
        .expect("the online cpus")
        .into_iter()
        .map(|location| (location.cpu, location.core))
        .collect()
}

/// The cpus the calling thread may run on: a `taskset` around the run, or the whole host
pub fn own_affinity() -> BTreeSet<usize> {
    // SAFETY: a zeroed `cpu_set_t` is a valid empty set, and `sched_getaffinity` of pid 0 fills in the
    // calling thread's mask, writing at most the size passed
    let mut set: libc::cpu_set_t = unsafe { std::mem::zeroed() };
    let read = unsafe { libc::sched_getaffinity(0, std::mem::size_of::<libc::cpu_set_t>(), &mut set) };
    assert_eq!(read, 0, "the calling thread's affinity: {}", std::io::Error::last_os_error());
    // every cpu the mask names, bounded by what a `cpu_set_t` holds
    (0..libc::CPU_SETSIZE as usize)
        // SAFETY: `CPU_ISSET` reads the bit of a cpu within the set's own size
        .filter(|cpu| unsafe { libc::CPU_ISSET(*cpu, &set) })
        .collect()
}

/// Every user thread on this host that may run on fewer cpus than are online, read from `/proc`
///
/// A kernel thread is skipped: each cpu has its own, pinned to it, and they place nothing. A
/// thread that exits while it is read is skipped too.
pub fn pinned_threads() -> Vec<PinnedThread> {
    // every cpu online, which a thread allowed all of is pinned to none of
    let online: BTreeSet<usize> = cores_of_cpus().into_keys().collect();
    let mut pinned = Vec::new();
    // every process on the host, by its numbered directory
    let Ok(processes) = std::fs::read_dir("/proc") else {
        return pinned;
    };
    for process in processes.flatten() {
        let Some(pid) = process.file_name().to_str().and_then(|name| name.parse::<i32>().ok()) else {
            continue;
        };
        // the process's name, and its threads, either gone if it exited since the listing
        let name = std::fs::read_to_string(process.path().join("comm"))
            .map(|name| name.trim().to_owned())
            .unwrap_or_default();
        let Ok(tasks) = std::fs::read_dir(process.path().join("task")) else {
            continue;
        };
        for task in tasks.flatten() {
            let Some(tid) = task.file_name().to_str().and_then(|name| name.parse::<i32>().ok()) else {
                continue;
            };
            let Ok(status) = std::fs::read_to_string(task.path().join("status")) else {
                continue;
            };
            // the thread's name, whether the kernel runs it, and the cpus it may run on
            let mut thread = String::new();
            let mut kernel = pid == 2;
            let mut cpus = None;
            for line in status.lines() {
                if let Some(value) = line.strip_prefix("Name:") {
                    thread = value.trim().to_owned();
                } else if let Some(value) = line.strip_prefix("Kthread:") {
                    kernel |= value.trim() == "1";
                } else if let Some(value) = line.strip_prefix("PPid:") {
                    // kthreadd's children, on a kernel too old to print `Kthread`
                    kernel |= value.trim() == "2";
                } else if let Some(value) = line.strip_prefix("Cpus_allowed_list:") {
                    cpus = Some(parse_cpu_list(value));
                }
            }
            // a kernel thread places nothing, and a thread allowed every online cpu is pinned to none
            let Some(cpus) = cpus.filter(|_| !kernel) else {
                continue;
            };
            if online.iter().all(|cpu| cpus.contains(cpu)) {
                continue;
            }
            pinned.push(PinnedThread {
                pid,
                tid,
                process: name.clone(),
                thread,
                cpus,
            });
        }
    }
    pinned
}

/// Place an in-process timing's shards on physical cores nothing else pins, and print why
/// ([item 472](../../docs/src/appendix/resolved/timings-placed-off-pinned-cores.md))
///
/// Every executor pins itself to the cpu its node's conf chose from every online cpu, so a `taskset`
/// around a timing places only the test's own threads. On europa a node of one shard and no
/// `exclude_cores` ran on cpu 16, beside the tmdb node's object executor. In order, the shards keep
/// off:
///
/// 1. the cores the conf names already, which a timing's own variable set, kept as they are;
/// 2. else the cores [`TIMING_EXCLUDE_CORES_VAR`] names;
/// 3. else core 0, whose other thread a standalone node otherwise takes, every core another
///    process's thread is pinned to, and every core the calling thread's `taskset` names, where the
///    timing's client runs.
///
/// Call it on an ignored timing's conf alone, never in a builder ordinary tests share: nodes of a
/// suite run at once would each keep off the others' cores until none were left.
///
/// # Arguments
///
/// * `conf` - The timing's conf, whose `resources.exclude_cores` this sets
///
/// # Panics
///
/// Panics, naming the variable, when the cores left hold fewer cpus than the conf's shards.
pub fn place_timing(conf: &mut Conf) {
    if !conf.resources.exclude_cores.is_empty() {
        // a timing's own list wins
        println!(
            "placement: the timing's own list keeps its shards off cores {}",
            cpu_runs(&conf.resources.exclude_cores.iter().copied().collect())
        );
    } else if let Ok(list) = std::env::var(TIMING_EXCLUDE_CORES_VAR) {
        // the run's list, in place of what is found
        let cores = parse_cpu_list(&list);
        println!("placement: {TIMING_EXCLUDE_CORES_VAR} keeps its shards off cores {}", cpu_runs(&cores));
        conf.resources.exclude_cores = cores.into_iter().collect();
    } else {
        // each reason a core is kept off, and the cores it keeps
        let cores = cores_of_cpus();
        let core_of = |cpus: &BTreeSet<usize>| -> BTreeSet<usize> {
            cpus.iter().filter_map(|cpu| cores.get(cpu).copied()).collect()
        };
        let mut reasons: BTreeMap<String, BTreeSet<usize>> = BTreeMap::new();
        // core 0, whose other thread a standalone node takes first
        reasons.insert("core 0, the coordinator cpu's".to_owned(), BTreeSet::from([0]));
        // the calling thread's `taskset`, where the timing's own client runs
        let own = own_affinity();
        if cores.keys().any(|cpu| !own.contains(cpu)) {
            reasons.insert("this process's taskset".to_owned(), core_of(&own));
        }
        // every other process's thread pinned to fewer cpus than are online
        let me = i32::try_from(std::process::id()).unwrap_or(i32::MAX);
        for thread in pinned_threads().into_iter().filter(|thread| thread.pid != me) {
            reasons
                .entry(format!("{} (pid {})", thread.process, thread.pid))
                .or_default()
                .extend(core_of(&thread.cpus));
        }
        let excluded: BTreeSet<usize> = reasons.values().flatten().copied().collect();
        let why = reasons
            .iter()
            .map(|(who, cores)| format!("{} by {who}", cpu_runs(cores)))
            .collect::<Vec<_>>()
            .join("; ");
        println!("placement: its shards keep off cores {}: {why}", cpu_runs(&excluded));
        conf.resources.exclude_cores = excluded.into_iter().collect();
    }
    // the cores left must hold every shard the conf asks for
    let cpus = conf.resources.cpus().expect("a cpuset");
    let wanted = conf.resources.cores.unwrap_or(1);
    assert!(
        !cpus.is_empty() && cpus.len() >= wanted,
        "only {} cpus are left for {wanted} shards past cores {:?}; name the cores to keep off with {TIMING_EXCLUDE_CORES_VAR}",
        cpus.len(),
        conf.resources.exclude_cores
    );
}

/// Print where a timing's shards run, and each other process's thread pinned on their cores
///
/// # Arguments
///
/// * `shard_cpus` - The cpus the node pinned its shards to (`ShoalPool::shard_cpus`)
///
/// Returns the other processes' threads pinned on the shards' cores, none for a placed timing.
pub fn report_placement(shard_cpus: &[usize]) -> Vec<PinnedThread> {
    // the shards' physical cores
    let cores = cores_of_cpus();
    let shard_cores: BTreeSet<usize> = shard_cpus.iter().filter_map(|cpu| cores.get(cpu).copied()).collect();
    println!(
        "placement: its shards run on cpus {} (cores {})",
        cpu_runs(&shard_cpus.iter().copied().collect()),
        cpu_runs(&shard_cores)
    );
    // every other process's thread that may run on one of those cores
    let me = i32::try_from(std::process::id()).unwrap_or(i32::MAX);
    let beside: Vec<PinnedThread> = pinned_threads()
        .into_iter()
        .filter(|thread| thread.pid != me)
        .filter(|thread| {
            thread.cpus.iter().any(|cpu| cores.get(cpu).is_some_and(|core| shard_cores.contains(core)))
        })
        .collect();
    if beside.is_empty() {
        println!("placement: nothing else is pinned on cores {}", cpu_runs(&shard_cores));
    }
    for thread in &beside {
        println!(
            "placement: {} of {} (pid {}) is pinned to cpus {}, on a shard's core",
            thread.thread,
            thread.process,
            thread.pid,
            cpu_runs(&thread.cpus)
        );
    }
    beside
}

/// Give a test node devices and an object executor to own their slices
///
/// # Arguments
///
/// * `conf` - The config to add them to
/// * `devices` - The devices
pub fn with_devices(mut conf: Conf, devices: &[shoal::shared::devices::DeviceSpec]) -> Conf {
    conf.resources = conf.resources.object_cpus(vec![object_cpu()]);
    // and a cache of the units its reads verify, when the run asks every node for one (F102)
    if let Some(bytes) = object_cache_run() {
        conf.resources.object_cache = Some(usize::try_from(bytes).unwrap_or(usize::MAX));
    }
    for device in devices {
        conf.storage = conf.storage.device(for_this_run(device));
    }
    conf
}

/// The names a hand-built query carries of the keys it names: each candidate key whose identity it names, beside
/// that identity, as a query's builder names them
/// ([item 453](../../docs/src/appendix/resolved/key-named-for-every-table.md))
///
/// # Arguments
///
/// * `ids` - The identities the query names
/// * `candidates` - The keys a test may name
pub fn names_among<R: shoal::shared::key_names::KeyNaming>(
    ids: &[u64],
    candidates: &[R::PartitionKey],
) -> shoal::shared::key_names::KeyEncodings {
    // every candidate whose identity the query names, beside it
    shoal::shared::key_names::name_keys::<R>(candidates.iter().filter_map(|key| {
        let id = R::get_partition_key_from_values(key);
        ids.contains(&id).then_some((key, id))
    }))
}

/// The names a hand-built query of one row's key carries, beside its identity (item 453)
///
/// # Arguments
///
/// * `row` - The row whose key the query names
pub fn row_names<R: shoal::shared::key_names::KeyNaming>(row: &R) -> shoal::shared::key_names::KeyEncodings {
    // the row's key's name, beside the identity it hashes to
    let id = row.get_partition_key();
    let mut name = Vec::new();
    row.key_name(id, &mut name);
    shoal::shared::key_names::KeyEncodings::one(id, &name)
}
