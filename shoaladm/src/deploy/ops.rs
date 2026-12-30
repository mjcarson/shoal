//! Bootstrapping a cluster, adding a node to one, and the day-to-day around them
//!
//! Each operation is the matching runbook
//! ([1](../../../docs/src/operations/runbooks.md#1-bootstrap),
//! [2](../../../docs/src/operations/runbooks.md#2-add-a-node)) done by a program: stage every
//! node's files, claim its directory so its id is known, issue it a leaf naming that id, start
//! it under systemd, and wait for what the runbook says to wait for before the next step. Only
//! the admin half is generic over the schema, since the client refuses a schema it was not
//! built for at the hello. Since [F63](../../../docs/src/features/shoaladm.md) the program a
//! node is shipped is decided by [`programs`](super::programs): the inventory's built one, or
//! one built from the schema's project for that host's cpu before any host is touched.

use color_eyre::eyre::{bail, eyre, WrapErr};
use rkyv::Archive;
use shoal::client::Routing;
use shoal::serde_json::Value;
use shoal::shared::auth::Credentials;
use shoal::shared::identity::NodeId;
use shoal::shared::protocol::admin::{AdminKind, AdminOutcome, AdminRequest, AdminResponse};
use shoal::shared::protocol::error::ErrorCode;
use shoal::shared::traits::QuerySupport;
use shoal::Shoal;
use sha2::{Digest, Sha256};
use std::path::Path;
use std::sync::Arc;
use std::time::{Duration, Instant};
use uuid::Uuid;

use super::inventory::{Inventory, Node};
use super::pki::Authority;
use super::programs::{LazyPrograms, Programs, ProjectHint};
use super::remote::{quote, Host, SIGILL_STATUS};
use super::render::{self, Entry, Layout};
use super::state::{ClusterRecord, NodeRecord, State};
use super::unit;
use crate::cluster::{ClusterModel, Follow};

/// How long a started node has to be seen up
pub(super) const UP_TIMEOUT: Duration = Duration::from_secs(180);

/// How long the cluster has to admit default writes after `Initialize`
const READY_TIMEOUT: Duration = Duration::from_secs(180);

/// A shell command that empties and removes every storage root, a mount point included
///
/// `rm -rf` of a directory that is a mount point empties it and then fails to remove it, which
/// stopped `destroy` half way on the lab's loop filesystem. Where the removal fails, what
/// is under the root is deleted instead, and the root is left for its mount
/// ([known issue 157](../../../docs/src/appendix/known-issues.md)).
///
/// # Arguments
///
/// * `roots` - The storage roots
fn remove_roots(roots: &[String]) -> String {
    // each root on its own, so one mount point fails nobody else's removal
    roots
        .iter()
        .map(|root| {
            let root = quote(root);
            format!("{{ sudo -n rm -rf {root} 2>/dev/null || sudo -n find {root} -mindepth 1 -delete; }}")
        })
        .collect::<Vec<_>>()
        .join("; ")
}

/// A shell command that empties every device holding a Shoal device marker, and no other
///
/// A device's path is where its disk is mounted, so it is emptied and never removed; and a
/// directory holding anyone else's files is left alone and named, since a marker is read before
/// a wipe ([F85](../../../docs/src/features/devices-and-pools.md)).
///
/// # Arguments
///
/// * `devices` - The devices' paths
pub fn empty_devices(devices: &[String]) -> String {
    devices
        .iter()
        .map(|device| {
            let marker = quote(&format!("{device}/shoal-device.json"));
            let device = quote(device);
            format!(
                "if sudo -n test -e {marker}; then sudo -n find {device} -mindepth 1 -delete; \
                 elif [ -n \"$(sudo -n ls -A {device} 2>/dev/null)\" ]; then \
                 echo \"kept {device}: it holds files and no Shoal device marker\"; fi"
            )
        })
        .collect::<Vec<_>>()
        .join("; ")
}

/// A shell command that empties every journal directory holding a Shoal journal marker, and no
/// other ([F91](../../../docs/src/features/rotational-devices.md))
///
/// A journal's directory is on an SSD of the node, made by its operator, so it is emptied and
/// never removed, as a device is.
///
/// # Arguments
///
/// * `journals` - The journal directories
pub fn empty_journals(journals: &[String]) -> String {
    journals
        .iter()
        .map(|journal| {
            let marker = quote(&format!("{journal}/shoal-journal.json"));
            let journal = quote(journal);
            format!(
                "if sudo -n test -e {marker}; then sudo -n find {journal} -mindepth 1 -delete; \
                 elif [ -n \"$(sudo -n ls -A {journal} 2>/dev/null)\" ]; then \
                 echo \"kept {journal}: it holds files and no Shoal journal marker\"; fi"
            )
        })
        .collect::<Vec<_>>()
        .join("; ")
}

/// A shell command that turns off the volatile write cache of the disk under each device the
/// kernel calls rotational, keeps it off across a power cycle, and reports what each one's cache
/// does now ([F91](../../../docs/src/features/rotational-devices.md))
///
/// The cache is turned off with `hdparm -W0` and the disk rescanned, since X7 found the kernel goes
/// on flushing until it is: the sysfs `queue/write_cache` knob alone changes only what the kernel
/// believes, never the disk. A udev rule keyed on the disk's serial does the same at every boot.
/// One line a rotational device, `cache\t<path>\t<disk>\t<what its cache does>`, and
/// `nohdparm\t<path>` where the host has no hdparm.
///
/// # Arguments
///
/// * `devices` - The devices' paths, none of them one whose configuration says its cache is on
#[must_use]
pub fn write_cache_off_script(devices: &[String]) -> String {
    devices
        .iter()
        .map(|device| {
            let path = quote(device);
            format!(
                "d={path}; src=$(findmnt -T \"$d\" -no SOURCE | head -n1); src=${{src%%\\[*}}; \
                 disk=$(lsblk -ndo PKNAME \"$src\" 2>/dev/null | head -n1 | tr -d ' '); \
                 [ -n \"$disk\" ] || disk=$(basename \"$(readlink -f \"$src\")\"); \
                 q=/sys/block/$disk/queue; hd=$(command -v hdparm || echo /usr/sbin/hdparm); \
                 if [ -r \"$q/rotational\" ] && [ \"$(cat $q/rotational)\" = 1 ]; then \
                   if [ ! -x \"$hd\" ]; then printf 'nohdparm\\t%s\\n' \"$d\"; else \
                     if [ \"$(cat $q/write_cache)\" != 'write through' ]; then \
                       sudo -n \"$hd\" -W0 /dev/$disk >/dev/null 2>&1; \
                       echo 1 | sudo -n tee /sys/block/$disk/device/rescan >/dev/null 2>&1; sleep 2; \
                     fi; \
                     serial=$(udevadm info --query=property --name=/dev/$disk 2>/dev/null | sed -n 's/^ID_SERIAL=//p'); \
                     if [ -n \"$serial\" ]; then \
                       printf 'ACTION==\"add\", SUBSYSTEM==\"block\", ENV{{DEVTYPE}}==\"disk\", ENV{{ID_SERIAL}}==\"%s\", RUN+=\"/bin/sh -c %s\"\\n' \
                         \"$serial\" \"'$hd -W0 /dev/%k && echo 1 > /sys/block/%k/device/rescan'\" \
                         | sudo -n tee /etc/udev/rules.d/61-shoal-write-cache-$serial.rules >/dev/null; \
                       sudo -n udevadm control --reload >/dev/null 2>&1; \
                     fi; \
                     printf 'cache\\t%s\\t%s\\t%s\\n' \"$d\" \"$disk\" \"$(cat $q/write_cache)\"; \
                   fi; \
                 fi"
            )
        })
        .collect::<Vec<_>>()
        .join("; ")
}

/// Where a host keeps the kernel settings systemd applies at every boot
const SYSCTL_DIR: &str = "/etc/sysctl.d";

/// The kernel's setting for whether a connection idle past its retransmission timeout starts again
/// from a small window, as the file it is read and written through
const SLOW_START_AFTER_IDLE: &str = "/proc/sys/net/ipv4/tcp_slow_start_after_idle";

/// The file one unit's setting for idle connections is kept in, under a directory of kernel
/// settings: `60-<unit>.conf`, and every unit's name starts `shoal-`
/// ([F113](../../../docs/src/features/slow-start-after-idle.md))
///
/// # Arguments
///
/// * `dir` - The host's directory of kernel settings
/// * `unit` - The node's unit
fn slow_start_file(dir: &str, unit: &str) -> String {
    format!("{dir}/60-{}.conf", unit.trim_end_matches(".service"))
}

/// A shell command that sets whether a connection idle past its retransmission timeout starts again
/// from a small window, on a node's host, in a file of the node's unit and at once, and reports the
/// host's value before any Shoal unit set it and its value now
/// ([F113](../../../docs/src/features/slow-start-after-idle.md))
///
/// The host's own value is kept in the file, carried from any Shoal unit's file there already, so
/// the last unit's removal can put it back. One line, `slowstart\t<before>\t<now>`. No glob: a host
/// may log ssh in to zsh, which refuses one that matches nothing.
///
/// # Arguments
///
/// * `unit` - The node's unit
/// * `restart` - Whether an idle connection starts again from a small window, the kernel's 1
#[must_use]
pub fn slow_start_script(unit: &str, restart: bool) -> String {
    slow_start_script_at(SYSCTL_DIR, SLOW_START_AFTER_IDLE, "sudo -n ", unit, restart)
}

/// [`slow_start_script`], its directory, its setting's file and its sudo named, so a test can run it
///
/// # Arguments
///
/// * `dir` - The host's directory of kernel settings
/// * `value` - The setting's file
/// * `sudo` - What every write is run through, with its space
/// * `unit` - The node's unit
/// * `restart` - Whether an idle connection starts again from a small window
fn slow_start_script_at(dir: &str, value: &str, sudo: &str, unit: &str, restart: bool) -> String {
    // the setting's value as the kernel writes it
    let setting = u8::from(restart);
    format!(
        "d={dir}; p={value}; f={file}; \
         before=$(find \"$d\" -maxdepth 1 -name '60-shoal-*.conf' -exec sed -n 's/^# before: //p' {{}} + 2>/dev/null | head -n1); \
         [ -n \"$before\" ] || before=$(cat \"$p\"); \
         printf '# written by shoaladm for {unit}: whether a connection idle past its retransmission timeout starts again from a small window (F113)\\n# before: %s\\nnet.ipv4.tcp_slow_start_after_idle = {setting}\\n' \"$before\" \
           | {sudo}tee \"$f\" >/dev/null && echo {setting} | {sudo}tee \"$p\" >/dev/null && \
         printf 'slowstart\\t%s\\t%s\\n' \"$before\" \"$(cat \"$p\")\"",
        dir = quote(dir),
        value = quote(value),
        file = quote(&slow_start_file(dir, unit)),
        unit = unit.replace('\'', ""),
    )
}

/// A shell command that removes a unit's setting for idle connections from its host and, once no
/// other Shoal unit's file is there, puts back the host's own value its file kept
/// ([F113](../../../docs/src/features/slow-start-after-idle.md))
///
/// Nothing is done for a unit that wrote no file. One line, `slowstart\tback\t<value>`, when the
/// value is put back.
///
/// # Arguments
///
/// * `unit` - The node's unit
#[must_use]
pub fn slow_start_restore_script(unit: &str) -> String {
    slow_start_restore_script_at(SYSCTL_DIR, SLOW_START_AFTER_IDLE, "sudo -n ", unit)
}

/// [`slow_start_restore_script`], its directory, its setting's file and its sudo named, so a test
/// can run it
///
/// # Arguments
///
/// * `dir` - The host's directory of kernel settings
/// * `value` - The setting's file
/// * `sudo` - What every write is run through, with its space
/// * `unit` - The node's unit
fn slow_start_restore_script_at(dir: &str, value: &str, sudo: &str, unit: &str) -> String {
    format!(
        "d={dir}; p={value}; f={file}; \
         if [ -e \"$f\" ]; then \
           before=$(sed -n 's/^# before: //p' \"$f\" | head -n1); {sudo}rm -f \"$f\"; \
           if [ -z \"$(find \"$d\" -maxdepth 1 -name '60-shoal-*.conf' 2>/dev/null)\" ] && [ -n \"$before\" ]; then \
             echo \"$before\" | {sudo}tee \"$p\" >/dev/null && printf 'slowstart\\tback\\t%s\\n' \"$before\"; \
           fi; \
         fi",
        dir = quote(dir),
        value = quote(value),
        file = quote(&slow_start_file(dir, unit)),
    )
}

/// What a host's script for idle connections reported, as steps of the deployment
///
/// # Arguments
///
/// * `node` - The node it ran for
/// * `output` - What the script printed
fn say_slow_start(node: &str, output: &str) {
    for line in output.lines() {
        let mut parts = line.split('\t');
        match (parts.next(), parts.next(), parts.next()) {
            // put back by the last unit's removal
            (Some("slowstart"), Some("back"), Some(value)) => step(
                Some(node),
                &format!("net.ipv4.tcp_slow_start_after_idle put back to {value}, the host's own"),
            ),
            // set, and whether that moved it
            (Some("slowstart"), Some(before), Some(now)) if before != now => step(
                Some(node),
                &format!("net.ipv4.tcp_slow_start_after_idle is {now}, where the host's own is {before}"),
            ),
            (Some("slowstart"), Some(_), Some(now)) => {
                step(Some(node), &format!("net.ipv4.tcp_slow_start_after_idle is {now}"));
            }
            _ => {}
        }
    }
}

/// The lines of a followed record that name a group's failure
///
/// A repair, backup or restore is done when every group is, failed ones included, so the
/// failures are read from the record's own lines
/// ([Resolved #154](../../../docs/src/appendix/resolved/admin-hides-failed-groups.md)).
///
/// # Arguments
///
/// * `lines` - The record as the cluster tab draws it
fn failed_lines(lines: &[String]) -> Vec<&str> {
    // a group's line carries its outcome, which says Failed when it did; a plan's set that
    // failed and then moved under a later step is not a failure of the plan
    // ([Resolved #177](../../../docs/src/appendix/resolved/blocked-plan-retry.md))
    lines
        .iter()
        .enumerate()
        .filter(|(_, line)| line.contains("\"Failed\""))
        .filter(|(at, line)| !moved_later(line, &lines[at + 1..]))
        .map(|(_, line)| line.trim())
        .collect()
}

/// Whether a plan's step line names a set that a later step moved
///
/// # Arguments
///
/// * `line` - The failed step's line
/// * `later` - The lines after it
fn moved_later(line: &str, later: &[String]) -> bool {
    // a plan's step line starts with the set's first tablet
    let key = |line: &str| {
        let mut words = line.split_whitespace();
        match (words.next(), words.next()) {
            (Some("tablet"), Some(tablet)) => Some(tablet.to_string()),
            _ => None,
        }
    };
    let Some(tablet) = key(line) else {
        return false;
    };
    later
        .iter()
        .any(|next| key(next).as_deref() == Some(&tablet) && next.trim_end().ends_with("Moved"))
}

/// How long a plan's record may be unreadable before its follower gives up on it
///
/// Long enough for a member the follower reads through to restart: the plan runs on in the
/// cluster whatever its follower does.
const FOLLOW_GRACE: Duration = Duration::from_secs(300);

/// How long a rebalance plan is followed before the deployment stops waiting on it
const PLAN_TIMEOUT: Duration = Duration::from_secs(1800);

/// How often a wait polls
pub(super) const POLL_INTERVAL: Duration = Duration::from_secs(1);

/// The file the authority's certificate is kept in
const CA_CERT: &str = "ca.pem";

/// The file the authority's key is kept in
const CA_KEY: &str = "ca.key";

/// What a host told the preflight about itself
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Facts {
    /// The user ssh logs in as
    pub login: String,
    /// The user the node runs as: the inventory's `user`, or the login
    pub user: String,
    /// How many cpus it has
    pub cpus: usize,
    /// Whether the node's directory already holds a claimed marker
    pub claimed: bool,
}

/// The admin every node was configured with, carried to a task that dials a member away from
/// its deployment
///
/// A bench's kill or stop event dials the node it started again once it answers, from the
/// event's own task
/// ([Resolved #209, #379](../../../docs/src/appendix/resolved/bench-catch-up-on-the-victim.md)).
#[derive(Clone)]
pub struct AdminLogin {
    /// The admin's principal
    principal: String,
    /// Its password
    password: String,
    /// The deployment's congestion control for objects, as its nodes' ends take (F112)
    object_congestion: Option<String>,
}

impl std::fmt::Debug for AdminLogin {
    /// Name the principal and the congestion control, never the password
    ///
    /// # Arguments
    ///
    /// * `f` - Where it is written
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("AdminLogin")
            .field("principal", &self.principal)
            .field("password", &"<hidden>")
            .field("object_congestion", &self.object_congestion)
            .finish()
    }
}

impl AdminLogin {
    /// Connect to a node as the admin, retrying while it comes up
    ///
    /// # Arguments
    ///
    /// * `addr` - The node's client address
    /// * `deadline` - How long to keep trying while it comes up
    ///
    /// # Errors
    ///
    /// When no connection could be had by the deadline.
    pub async fn connect<S>(&self, addr: &str, deadline: Instant) -> color_eyre::Result<Arc<Shoal<S>>>
    where
        S: QuerySupport + Send + Sync + 'static,
        for<'a> <<S as QuerySupport>::ResponseKinds as Archive>::Archived:
            rkyv::bytecheck::CheckBytes<
                rkyv::rancor::Strategy<
                    rkyv::validation::Validator<
                        rkyv::validation::archive::ArchiveValidator<'a>,
                        rkyv::validation::shared::SharedValidator,
                    >,
                    rkyv::rancor::Error,
                >,
            >,
    {
        // an admin connection, which may reach a node of an older build by its fingerprint (F93)
        let credentials = (self.principal.clone(), self.password.clone());
        let congestion = self.object_congestion.as_deref();
        connect_as(addr, deadline, Routing::default(), credentials, congestion, true).await
    }
}

/// Connect to a node as a principal, saying where the client sends its queries
///
/// # Arguments
///
/// * `addr` - The node's client address
/// * `deadline` - How long to keep trying while it comes up
/// * `routing` - Where the client sends its queries
/// * `credentials` - The principal and its password
/// * `object_congestion` - The deployment's congestion control for objects (F112)
/// * `admin` - Whether the connection carries admin requests alone, so a node of a build this
///   one's schema appends to may be reached under that build's fingerprint
///   ([F93](../../../docs/src/features/operations-and-the-real-cluster.md))
///
/// # Errors
///
/// When no connection could be had by the deadline.
async fn connect_as<S>(
    addr: &str,
    deadline: Instant,
    routing: Routing,
    credentials: (String, String),
    object_congestion: Option<&str>,
    admin: bool,
) -> color_eyre::Result<Arc<Shoal<S>>>
where
    S: QuerySupport + Send + Sync + 'static,
    for<'a> <<S as QuerySupport>::ResponseKinds as Archive>::Archived: rkyv::bytecheck::CheckBytes<
            rkyv::rancor::Strategy<
                rkyv::validation::Validator<
                    rkyv::validation::archive::ArchiveValidator<'a>,
                    rkyv::validation::shared::SharedValidator,
                >,
                rkyv::rancor::Error,
            >,
        >,
{
    let (principal, password) = credentials;
    // the ancestor's fingerprint this connection presents, once a node of that build said so
    let mut presented: Option<u64> = None;
    loop {
        // authenticate as the admin every node was configured with, or one of the users
        let mut builder = Shoal::<S>::builder()
            .endpoint(addr)
            .credentials(Credentials::scram(principal.clone(), password.clone()))
            .routing(routing)
            // the deployment's congestion control for objects, as its nodes' ends take (F112)
            .object_congestion(object_congestion);
        if let Some(ancestor) = presented {
            builder = builder.present_ancestor(ancestor);
        }
        let built = builder.build().await;
        match built {
            Ok(shoal) => return Ok(Arc::new(shoal)),
            // a node still running the build this one replaces refuses this schema's
            // fingerprint, and names its own: an admin connection presents that one, which
            // this schema's lineage holds, and sends admin requests alone (F93)
            Err(shoal::client::Errors::Handshake(shoal::client::ConnectError::Protocol(
                shoal::shared::protocol::ProtocolError::SchemaMismatch { theirs, .. },
            ))) if admin
                && presented.is_none()
                && theirs != S::SCHEMA_FINGERPRINT
                && S::FINGERPRINT_LINEAGE.contains(&theirs) =>
            {
                presented = Some(theirs);
            }
            // a node that is still starting refuses; keep trying until the deadline
            Err(_) if Instant::now() < deadline => tokio::time::sleep(POLL_INTERVAL).await,
            Err(error) => return Err(eyre!("could not connect to {addr}: {error:?}")),
        }
    }
}

/// A deployment: an inventory, the state it keeps, and where its node program comes from
pub struct Deployment {
    /// What to deploy
    pub inventory: Inventory,
    /// What has been deployed
    pub state: State,
    /// The node program, resolved the first time a command needs it
    pub programs: LazyPrograms,
}

/// The name the deployment gave each node it placed, by the node id its claim reported
///
/// A record whose id does not parse names nothing, and the member is named another way.
///
/// # Arguments
///
/// * `record` - The cluster record
#[must_use]
pub fn record_names(record: &ClusterRecord) -> std::collections::BTreeMap<NodeId, String> {
    record
        .nodes
        .iter()
        .filter_map(|(name, node)| {
            Uuid::parse_str(&node.node)
                .ok()
                .map(|id| (NodeId(id), name.clone()))
        })
        .collect()
}

/// Quote every directory for a shell and join them with spaces
///
/// # Arguments
///
/// * `paths` - The directories
pub(super) fn quoted(paths: &[String]) -> String {
    paths.iter().map(|path| quote(path)).collect::<Vec<_>>().join(" ")
}

/// Say what the deployment is doing, on stderr so stdout stays the command's answer
///
/// # Arguments
///
/// * `node` - The node it is about, if one
/// * `message` - What is happening
pub(super) fn step(node: Option<&str>, message: &str) {
    match node {
        Some(node) => eprintln!("[{node}] {message}"),
        None => eprintln!("{message}"),
    }
}

/// How long a deploy step's admin request is asked again while no control leader answers it
///
/// A step runs as members join, are promoted and restart, which is when the control group elects,
/// and a proposal answers `NotLeader` once its few seconds' search for a leader found none: a
/// bootstrap that took that answer as final could not be finished, since its nodes were recorded
/// (item 337).
pub(super) const ELECTION_RIDE: Duration = Duration::from_secs(60);

/// The pause between two tries of a request answered `NotLeader`
pub(super) const ELECTION_PAUSE: Duration = Duration::from_millis(500);

/// How many times a grant the bootstrap makes again is asked when the cluster's version moved under it
const GRANT_TRIES: usize = 10;

/// Ask an admin request until it is answered other than `NotLeader`, or the ride is over
///
/// Every try is the same request under the same operation, so a commit an earlier try did not see
/// is answered as it was the first time; every other answer, a refusal included, is the caller's.
///
/// # Arguments
///
/// * `ride` - How long `NotLeader` is asked again
/// * `pause` - The pause between two tries
/// * `attempt` - One try
pub(super) async fn riding_elections<F, Fut>(
    ride: Duration,
    pause: Duration,
    mut attempt: F,
) -> color_eyre::Result<AdminResponse>
where
    F: FnMut() -> Fut,
    Fut: std::future::Future<Output = color_eyre::Result<AdminResponse>>,
{
    let started = Instant::now();
    loop {
        // one try, whose answer is the caller's unless it found no leader while the ride lasts
        let response = attempt().await?;
        let electing = matches!(&response.outcome, Err(error) if error.code() == ErrorCode::NotLeader);
        if !electing || started.elapsed() >= ride {
            return Ok(response);
        }
        step(None, "the control group has no leader yet; asking again");
        tokio::time::sleep(pause).await;
    }
}

impl Deployment {
    /// Open a deployment from its inventory
    ///
    /// The node program is not looked for yet: a command that ships one resolves it, from the
    /// inventory's `server`, its `project`, or the hint, when it first needs it.
    ///
    /// # Arguments
    ///
    /// * `path` - The inventory file
    /// * `hint` - What the command line said about the project, for an inventory naming neither
    ///
    /// # Errors
    ///
    /// When the inventory is invalid or its state cannot be located.
    pub fn open(path: &Path, hint: ProjectHint) -> color_eyre::Result<Self> {
        // the inventory, validated
        let inventory = Inventory::load(path)?;
        // and where its state lives
        let state = State::locate(&inventory.name)?;
        Ok(Deployment {
            inventory,
            state,
            programs: LazyPrograms::new(hint),
        })
    }

    /// Open a deployment whose program is already known, as a test with a built one does
    ///
    /// # Arguments
    ///
    /// * `path` - The inventory file
    /// * `programs` - Where the node program comes from
    ///
    /// # Errors
    ///
    /// When the inventory is invalid or its state cannot be located.
    pub fn with_programs(path: &Path, programs: Programs) -> color_eyre::Result<Self> {
        let inventory = Inventory::load(path)?;
        let state = State::locate(&inventory.name)?;
        Ok(Deployment {
            inventory,
            state,
            programs: LazyPrograms::known(programs),
        })
    }

    /// Where the node program comes from, resolved now if it was not yet
    ///
    /// # Errors
    ///
    /// When the inventory names no program and the project cannot be read or defines none.
    pub fn programs(&self) -> color_eyre::Result<&Programs> {
        self.programs.get(&self.inventory)
    }

    /// Have every node's program ready before any host is touched
    ///
    /// # Arguments
    ///
    /// * `nodes` - The nodes about to be deployed to
    ///
    /// # Errors
    ///
    /// When the program cannot be resolved, a host probed, or a build made.
    pub fn prepare(&self, nodes: &[Node]) -> color_eyre::Result<()> {
        self.programs()?.prepare(nodes)
    }

    /// The program a node is shipped
    ///
    /// # Arguments
    ///
    /// * `node` - The node's inventory name
    ///
    /// # Errors
    ///
    /// When it has not been prepared.
    pub fn program(&self, node: &str) -> color_eyre::Result<std::path::PathBuf> {
        self.programs()?.program(node)
    }

    /// The file name the node program has on every host
    ///
    /// The name the cluster was deployed with, which its units name and which never changes
    /// afterwards; for a cluster recorded before F63, learned from a host's unit and kept. Before
    /// a cluster exists, the built program's file name or the schema's.
    ///
    /// # Errors
    ///
    /// When nothing names it.
    pub fn server_name(&self) -> color_eyre::Result<String> {
        // what the cluster was deployed with
        let mut record = self.state.record()?;
        if let Some(program) = &record.program {
            return Ok(program.clone());
        }
        // a cluster deployed before the record kept it: its units know, and the answer is kept
        if let Some((name, node)) = record.nodes.iter().next() {
            let host = Host {
                target: node.target.clone(),
            };
            let output = host
                .run(&unit_program_script(&self.inventory.unit_name_of(name)))
                .wrap_err_with(|| format!("reading which program {name} runs"))?;
            let program = unit_program(&output).ok_or_else(|| eyre!("{name}'s unit names no program"))?;
            record.program = Some(program.clone());
            self.state.save(&record)?;
            return Ok(program);
        }
        // nothing deployed yet: a built program named in the inventory, or the schema's
        if let Some(name) = self.inventory.server_name()? {
            return Ok(name);
        }
        self.programs()?
            .server_name()
            .ok_or_else(|| eyre!("the server program names no file"))
    }

    /// Open a deployed cluster to talk to it, without the server program it was deployed with
    ///
    /// Everything that connects as the admin and nothing more - the terminal UI, a loader -
    /// opens a deployment this way, so it runs on a machine that never built the node binary.
    ///
    /// # Arguments
    ///
    /// * `path` - The inventory file
    ///
    /// # Errors
    ///
    /// When the inventory describes no cluster or its state cannot be located.
    pub fn attach(path: &Path) -> color_eyre::Result<Self> {
        // the inventory, judged as a cluster only
        let inventory = Inventory::read(path)?;
        // and where its state lives
        let state = State::locate(&inventory.name)?;
        Ok(Deployment {
            inventory,
            state,
            programs: LazyPrograms::default(),
        })
    }

    /// Where a node's files live on its host: the deployment's remote directory, or a directory
    /// of its own under it when it shares its machine
    ///
    /// # Arguments
    ///
    /// * `node` - The node
    fn layout(node: &Node) -> Layout {
        Layout {
            dir: node.remote_dir.clone(),
        }
    }

    /// Judge the nodes about to be deployed against the machines they land on
    ///
    /// Every machine the inventory places a node on is probed once, by its ssh target: two
    /// targets that answer with one machine id are refused, and nodes that share a machine are
    /// refused if their cpus would overlap on its topology ([`super::machines`]). A machine that
    /// does not answer is judged by the file alone, unless a node about to be deployed is on it.
    ///
    /// # Arguments
    ///
    /// * `deploying` - The nodes about to be deployed
    ///
    /// # Errors
    ///
    /// When a deploying node's machine cannot be probed, or the machines refuse the inventory.
    pub fn check_machines(&self, deploying: &[Node]) -> color_eyre::Result<()> {
        // the targets a node about to be deployed is reached through, which have to answer
        let needed: std::collections::BTreeSet<&str> =
            deploying.iter().map(|node| node.target.as_str()).collect();
        let mut probed = std::collections::BTreeMap::new();
        for target in self.inventory.machines().keys() {
            match crate::cpu::probe(target) {
                Ok(facts) => {
                    probed.insert(target.clone(), facts);
                }
                // a machine nothing is deployed to may be down; it is judged by the file alone
                Err(error) if !needed.contains(target.as_str()) => {
                    step(None, &format!("{target} did not answer its probe ({error}); judging it by the inventory alone"));
                }
                Err(error) => return Err(error.wrap_err(format!("probing {target}"))),
            }
        }
        super::machines::check(&self.inventory, &probed)
    }

    /// The cluster's authority, minted on first use and rebuilt from its key after
    fn authority(&self) -> color_eyre::Result<Authority> {
        // an authority this cluster already has
        if let Some(key) = self.state.read_secret(CA_KEY)? {
            return Authority::from_key(&self.inventory.name, &key);
        }
        // or a new one, with the certificate every node trusts written beside its key
        let authority = Authority::mint(&self.inventory.name)?;
        self.state.write_secret(CA_CERT, &authority.cert_pem())?;
        self.state.write_secret(CA_KEY, &authority.key_pem())?;
        Ok(authority)
    }

    /// The authority's certificate as it was distributed
    fn ca_pem(&self) -> color_eyre::Result<String> {
        self.state
            .read_secret(CA_CERT)?
            .ok_or_else(|| eyre!("{} has no {CA_CERT}", self.state.dir().display()))
    }

    /// Check a host can take a node, and wipe an old one from it if asked
    ///
    /// # Arguments
    ///
    /// * `node` - The node
    /// * `wipe` - Whether an existing directory may be deleted
    ///
    /// # Errors
    ///
    /// When the host cannot be reached, has no passwordless sudo or tls module, or already
    /// holds a claimed directory and `wipe` was not given.
    pub fn preflight(&self, node: &Node, wipe: bool) -> color_eyre::Result<Facts> {
        step(Some(&node.name), "checking the host");
        let host = Host {
            target: node.target.clone(),
        };
        let layout = Self::layout(node);
        // a node is claimed if any of its roots holds a marker, since every root past the
        // primary carries a mirror of it and refuses a node that is not the one it names
        let devices: Vec<String> = node
            .devices
            .iter()
            .map(|device| device.path.to_string_lossy().into_owned())
            .collect();
        // and the journals on other devices they stage in, each once (F91)
        let mut journals: Vec<String> = node
            .devices
            .iter()
            .filter_map(|device| device.journal.as_ref().map(|journal| journal.to_string_lossy().into_owned()))
            .collect();
        journals.sort_unstable();
        journals.dedup();
        let markers = node
            .storage
            .roots()
            .iter()
            .map(|root| format!("test -e {}", quote(&format!("{root}/shoal-meta.json"))))
            .chain(
                devices
                    .iter()
                    .map(|device| format!("test -e {}", quote(&format!("{device}/shoal-device.json")))),
            )
            .chain(
                journals
                    .iter()
                    .map(|journal| format!("test -e {}", quote(&format!("{journal}/shoal-journal.json")))),
            )
            .collect::<Vec<_>>()
            .join(" || ");
        // a device's path is where its disk is mounted, so one that is not there is refused here
        // rather than taken for a new device on the root filesystem (F85); a journal's is on an
        // SSD its operator made it on, and is never created either (F91)
        let missing = devices
            .iter()
            .chain(journals.iter())
            .map(|device| format!("test -d {} || echo missing={device}", quote(device)))
            .collect::<Vec<_>>()
            .join("; ");
        // whether the host has the deployment's congestion control for objects, which a node starts
        // without all the same (F112)
        let congestion = match &self.inventory.object_congestion {
            Some(name) if shoal::shared::sockets::is_congestion_name(name) => format!(
                "if grep -qw {name} /proc/sys/net/ipv4/tcp_available_congestion_control \
                 || modinfo tcp_{name} >/dev/null 2>&1; then echo congestion=yes; else echo congestion=no; fi; "
            ),
            _ => String::new(),
        };
        // one round trip that reports everything as key=value lines
        let script = format!(
            "echo user=$(id -un); echo cpus=$(nproc); \
             if sudo -n true 2>/dev/null; then echo sudo=yes; else echo sudo=no; fi; \
             if {markers}; then echo claimed=yes; else echo claimed=no; fi; \
             if lsmod | grep -qw '^tls' || modinfo tls >/dev/null 2>&1; then echo tls=yes; else echo tls=no; fi; \
             {congestion}\
             if command -v systemctl >/dev/null; then echo systemd=yes; else echo systemd=no; fi; \
             {missing}",
            missing = if missing.is_empty() { "true".to_string() } else { missing },
        );
        let output = host.run(&script)?;
        let facts: std::collections::HashMap<&str, &str> = output
            .lines()
            .filter_map(|line| line.split_once('='))
            .collect();
        let fact = |key: &str| facts.get(key).copied().unwrap_or_default();
        // every requirement is refused by name
        if fact("sudo") != "yes" {
            bail!("{} has no passwordless sudo, which installing a unit needs", node.name);
        }
        if fact("systemd") != "yes" {
            bail!("{} has no systemctl", node.name);
        }
        // a deployment whose peer lanes are plaintext needs no tls module (F103)
        if fact("tls") != "yes" && !self.inventory.plaintext_lanes {
            bail!("{} has no kernel tls module, which the peer lanes need", node.name);
        }
        // a host without the deployment's congestion control for objects starts its node all the
        // same, its object connections under the host's own, which is said here (F112)
        if fact("congestion") == "no" {
            if let Some(name) = &self.inventory.object_congestion {
                step(
                    Some(&node.name),
                    &format!(
                        "has no tcp_{name} module: its object connections keep the host's congestion \
                         control, which restarts a window after an idle"
                    ),
                );
            }
        }
        let absent: Vec<&str> = output
            .lines()
            .filter_map(|line| line.strip_prefix("missing="))
            .collect();
        if !absent.is_empty() {
            bail!(
                "{} has no directory at its devices or journals {absent:?}; a device is a disk \
                 mounted at its path and a journal a directory on an SSD, which deploy never creates",
                node.name
            );
        }
        // a rotational device runs with its disk's write cache off, kept off across a power cycle,
        // unless its configuration says the cache is on (X7, F91)
        let cached: Vec<String> = node
            .devices
            .iter()
            .filter(|device| !device.cache_on_deliberately())
            .map(|device| device.path.to_string_lossy().into_owned())
            .collect();
        if !cached.is_empty() {
            let caches = host.run(&write_cache_off_script(&cached))?;
            for line in caches.lines() {
                let mut parts = line.split('\t');
                match (parts.next(), parts.next(), parts.next(), parts.next()) {
                    (Some("nohdparm"), Some(path), _, _) => {
                        bail!(
                            "{}'s device {path} is on a disk the kernel calls rotational, and the host has \
                             no hdparm to turn its write cache off; install it, or write write_cache: on",
                            node.name
                        );
                    }
                    (Some("cache"), Some(path), Some(disk), Some(state)) if state != "write through" => {
                        bail!(
                            "{}'s device {path} is on {disk}, which the kernel calls rotational, and its write \
                             cache still says {state:?} after hdparm -W0 and a rescan; turn it off, or write \
                             write_cache: on",
                            node.name
                        );
                    }
                    (Some("cache"), Some(path), Some(disk), Some(_)) => step(
                        Some(&node.name),
                        &format!("the write cache of {disk}, under {path}, is off and kept off at boot"),
                    ),
                    _ => {}
                }
            }
        }
        let mut claimed = fact("claimed") == "yes";
        // an old node there is deleted only when the operator said so
        if claimed {
            if !wipe {
                bail!(
                    "{} already holds a claimed node under {}; `destroy` it or pass --wipe",
                    node.name,
                    layout.dir
                );
            }
            step(Some(&node.name), "wiping the node that was there");
            host.run(&format!(
                "sudo -n systemctl disable --now {unit} 2>/dev/null || true; {roots}; sudo -n rm -rf {tls}; {devices}; {journals}",
                unit = quote(&node.unit),
                roots = remove_roots(&node.storage.roots()),
                tls = quote(&layout.tls()),
                devices = if devices.is_empty() { "true".to_string() } else { empty_devices(&devices) },
                journals = if journals.is_empty() { "true".to_string() } else { empty_journals(&journals) },
            ))?;
            claimed = false;
        }
        // the user the node runs as, created if the host lacks it
        let login = fact("user").to_string();
        let user = self.inventory.user.clone().unwrap_or_else(|| login.clone());
        if user != login {
            let created = host.run(&format!(
                "if id -u {user} >/dev/null 2>&1; then echo exists; else \
                 sudo -n useradd --system --no-create-home --shell /usr/sbin/nologin {user} && echo created; fi",
                user = quote(&user),
            ))?;
            if created.trim() == "created" {
                step(Some(&node.name), &format!("created the system user {user}"));
            }
        }
        Ok(Facts {
            login,
            user,
            cpus: fact("cpus").parse().unwrap_or(0),
            claimed,
        })
    }

    /// Put a node's program and configuration on its host
    ///
    /// # Arguments
    ///
    /// * `node` - The node
    /// * `facts` - What its preflight found
    /// * `entry` - Whether it mints the cluster or joins it
    /// * `passwords` - The admin's and every user's passwords
    ///
    /// # Errors
    ///
    /// When a directory, the copy or its digest check fails.
    pub fn stage(
        &self,
        node: &Node,
        facts: &Facts,
        entry: &Entry,
        passwords: &render::Passwords,
    ) -> color_eyre::Result<()> {
        let host = Host {
            target: node.target.clone(),
        };
        let layout = Self::layout(node);
        let server = self.server_name()?;
        // the directories, owned by the user the node runs as
        step(Some(&node.name), &format!("staging {} for {}", layout.dir, facts.user));
        // a storage root outside the remote directory is handed over on its own (F53)
        let roots = quoted(&node.storage.roots());
        // and a device's directory alone, never what is in it: it exists already, since it is
        // where a disk is mounted, and what a node made under it is the node's own (F85)
        // and each journal elsewhere the same way, which the node marks as it marks a device (F91)
        let mut devices: Vec<String> = node
            .devices
            .iter()
            .flat_map(|device| {
                std::iter::once(device.path.to_string_lossy().into_owned())
                    .chain(device.journal.as_ref().map(|journal| journal.to_string_lossy().into_owned()))
            })
            .collect();
        devices.sort_unstable();
        devices.dedup();
        let devices = if devices.is_empty() {
            String::new()
        } else {
            format!("; sudo -n chown {}: {}", quote(&facts.user), quoted(&devices))
        };
        // a node sharing its machine lives under the deployment's remote directory, which every
        // node there shares and runs as one user: that directory alone, never what is in it, is
        // the user's, so a cluster-wide path under it (a bench's backups) can be made by any node
        let shared = if node.colocated {
            format!("; sudo -n chown {}: {}", quote(&facts.user), quote(&self.inventory.remote_dir()))
        } else {
            String::new()
        };
        // the directory a node's leaf and key are written to, private to its user, unless the
        // deployment's peer lanes are plaintext and it is issued none (F103)
        let (tls, private) = if self.inventory.plaintext_lanes {
            (String::new(), String::new())
        } else {
            let tls = quote(&layout.tls());
            (format!(" {tls}"), format!("; sudo -n chmod 700 {tls}"))
        };
        host.run(&format!(
            "set -e; sudo -n mkdir -p {bin} {roots}{tls}; sudo -n chown -R {user}: {dir} {roots}{private}{devices}{shared}",
            bin = quote(&format!("{}/bin", layout.dir)),
            user = quote(&facts.user),
            dir = quote(&layout.dir),
        ))?;
        // the program, copied to the login's own temp dir and checked before it replaces anything,
        // since the node's directory is not the login's to write
        let partial = self.push_binary(&host, &node.name)?;
        install_binary(&host, &partial, &layout.binary(&server), &facts.user)?;
        // the configuration, which holds a credential and so is the node's alone
        let conf = render::render(&self.inventory, node, entry, passwords)?;
        host.write(&layout.conf(), conf.as_bytes(), 0o600, Some(&facts.user))?;
        Ok(())
    }

    /// Copy a node's server program to its host's temp dir and check its digest there
    ///
    /// Nothing the node runs is touched: the copy lands in the login's own temp dir, which
    /// the caller installs from once it has judged the program.
    ///
    /// # Arguments
    ///
    /// * `host` - The host
    /// * `name` - The node's inventory name, which decides which build it gets
    ///
    /// # Errors
    ///
    /// When the copy fails or lands with another digest than the local program's.
    pub(super) fn push_binary(&self, host: &Host, name: &str) -> color_eyre::Result<String> {
        let server = self.server_name()?;
        let program = self.program(name)?;
        // the login's own temp dir, since the node's directory is not the login's to write; a
        // node sharing its machine pushes to a file of its own, so no two pushes there meet
        let colocated = self
            .inventory
            .nodes
            .iter()
            .find(|spec| spec.name == name)
            .is_some_and(|spec| self.inventory.colocated(spec));
        let partial = if colocated {
            format!("/tmp/shoaladm-{}-{name}-{server}.new", self.inventory.name)
        } else {
            format!("/tmp/shoaladm-{}-{server}.new", self.inventory.name)
        };
        host.copy(&program, &partial)?;
        // and the bytes that landed are the bytes we meant to send
        let local = digest(&program)?;
        let remote = host.run(&format!("sha256sum {}", quote(&partial)))?;
        let remote = remote.split_whitespace().next().unwrap_or_default();
        if remote != local {
            bail!(
                "{partial} on {name} has digest {remote}, but {} has {local}",
                program.display()
            );
        }
        Ok(partial)
    }

    /// Claim a node's directory on its host and read back who it is
    ///
    /// # Arguments
    ///
    /// * `node` - The node
    ///
    /// # Errors
    ///
    /// When the program fails, naming a build for another CPU when that is why.
    pub fn claim(&self, node: &Node, facts: &Facts) -> color_eyre::Result<(NodeId, Option<String>)> {
        step(Some(&node.name), "claiming its directory");
        let host = Host {
            target: node.target.clone(),
        };
        let layout = Self::layout(node);
        // run the program's own claim as the user it will serve as, so the files it writes are
        // that user's
        let script = format!(
            "cd {dir} && sudo -n -u {user} {binary} claim --conf {conf}",
            dir = quote(&layout.dir),
            user = quote(&facts.user),
            binary = quote(&layout.binary(&self.server_name()?)),
            conf = quote(&layout.conf()),
        );
        let output = host.output(&script, None)?;
        // an illegal instruction is a build for a newer cpu than this host's
        if output.status == Some(SIGILL_STATUS) {
            bail!(
                "{} died of an illegal instruction on {}: it was built for another cpu. {}",
                self.program(&node.name)?.display(),
                node.name,
                cpu_advice(&self.inventory)
            );
        }
        if output.status != Some(0) {
            bail!(
                "claim failed on {} with status {:?}: {}",
                node.name,
                output.status,
                output.stderr.trim()
            );
        }
        // its last line is the report
        let line = output
            .stdout
            .lines()
            .last()
            .ok_or_else(|| eyre!("claim on {} printed nothing", node.name))?;
        let report: Value = serde_json::from_str(line)
            .wrap_err_with(|| format!("claim on {} printed {line:?}", node.name))?;
        let id = report["node"]
            .as_str()
            .and_then(|id| id.parse::<Uuid>().ok())
            .ok_or_else(|| eyre!("claim on {} named no node: {line}", node.name))?;
        let cluster = report["cluster"].as_str().map(str::to_string);
        Ok((NodeId(id), cluster))
    }

    /// Issue a node its leaf and put it, its key and the authority on its host
    ///
    /// # Arguments
    ///
    /// * `node` - The node
    /// * `facts` - What its preflight found
    /// * `id` - The id its claim printed
    ///
    /// # Errors
    ///
    /// When the leaf cannot be issued or written.
    pub fn provision_tls(&self, node: &Node, facts: &Facts, id: NodeId) -> color_eyre::Result<()> {
        // a deployment whose peer lanes are plaintext issues no leaf and mints no authority (F103)
        if self.inventory.plaintext_lanes {
            step(Some(&node.name), "its peer lanes are plaintext: no leaf issued");
            return Ok(());
        }
        step(Some(&node.name), &format!("issuing a leaf for shoal-node://{id}"));
        let host = Host {
            target: node.target.clone(),
        };
        let layout = Self::layout(node);
        // a leaf naming the node, the host and the address peers dial
        let leaf = self
            .authority()?
            .issue(&id.to_string(), &node.name, node.address)?;
        let owner = Some(facts.user.as_str());
        host.write(&layout.cert(), leaf.cert.as_bytes(), 0o644, owner)?;
        host.write(&layout.key(), leaf.key.as_bytes(), 0o600, owner)?;
        host.write(&layout.ca(), self.ca_pem()?.as_bytes(), 0o644, owner)?;
        Ok(())
    }

    /// Install a node's unit and start it
    ///
    /// # Arguments
    ///
    /// * `node` - The node
    /// * `facts` - What its preflight found
    ///
    /// # Errors
    ///
    /// When the unit cannot be written or started.
    pub fn start_unit(&self, node: &Node, facts: &Facts) -> color_eyre::Result<()> {
        step(Some(&node.name), &format!("starting {}", node.unit));
        let host = Host {
            target: node.target.clone(),
        };
        let unit_name = node.unit.clone();
        // whether an idle connection starts again from a small window, on the host, before the node
        // starts; a deployment that leaves it the host's takes back what this unit set before (F113)
        let script = match self.inventory.slow_start_after_idle {
            Some(restart) => slow_start_script(&unit_name, restart),
            None => slow_start_restore_script(&unit_name),
        };
        say_slow_start(&node.name, &host.run(&script)?);
        // the unit, written as root where systemd reads it
        let text = unit::render(&self.inventory, node, &self.server_name()?, &facts.user);
        host.write(
            &format!("/etc/systemd/system/{unit_name}"),
            text.as_bytes(),
            0o644,
            Some("root"),
        )?;
        // and started, and enabled for the next boot
        host.run(&format!(
            "set -e; sudo -n systemctl daemon-reload; sudo -n systemctl enable --now {}",
            quote(&unit_name)
        ))?;
        Ok(())
    }

    /// Run a systemctl verb on some nodes, or on every node deployed
    ///
    /// # Arguments
    ///
    /// * `verb` - `start`, `stop`, `restart` or `is-active`
    /// * `only` - The node to act on, or none for every node the state records
    ///
    /// # Errors
    ///
    /// When a node is not deployed or the verb fails on it.
    pub fn systemctl(&self, verb: &str, only: Option<&str>) -> color_eyre::Result<()> {
        let record = self.state.record()?;
        for (name, node) in &record.nodes {
            // skip every node but the one asked for
            if only.is_some_and(|only| only != name) {
                continue;
            }
            let host = Host {
                target: node.target.clone(),
            };
            let output = host.output(
                &format!("sudo -n systemctl {verb} {}", quote(&self.inventory.unit_name_of(name))),
                None,
            )?;
            // is-active answers on stdout with a non-zero status for an inactive unit
            let answer = output.stdout.trim();
            if verb == "is-active" {
                println!("{name}: {}", if answer.is_empty() { "unknown" } else { answer });
            } else if output.status != Some(0) {
                bail!("systemctl {verb} failed on {name}: {}", output.stderr.trim());
            } else {
                step(Some(name), &format!("{verb} done"));
            }
        }
        // a name that matched nothing is a typo
        if let Some(only) = only {
            if !record.nodes.contains_key(only) {
                bail!("no node named {only:?} has been deployed");
            }
        }
        Ok(())
    }

    /// Print a node's journal
    ///
    /// # Arguments
    ///
    /// * `name` - The node
    /// * `lines` - How many lines from the end
    ///
    /// # Errors
    ///
    /// When the node is not deployed or its journal cannot be read.
    pub fn logs(&self, name: &str, lines: usize) -> color_eyre::Result<()> {
        let record = self.state.record()?;
        let node = record
            .nodes
            .get(name)
            .ok_or_else(|| eyre!("no node named {name:?} has been deployed"))?;
        let host = Host {
            target: node.target.clone(),
        };
        let output = host.run(&format!(
            "sudo -n journalctl --no-pager -u {} -n {lines}",
            quote(&self.inventory.unit_name_of(name))
        ))?;
        print!("{output}");
        Ok(())
    }

    /// Stop and delete every node of the inventory and forget the cluster
    ///
    /// Every host the inventory lists is visited, deployed or not, so a run that died halfway
    /// leaves nothing behind.
    ///
    /// # Errors
    ///
    /// When a host cannot be reached.
    pub fn destroy(&self) -> color_eyre::Result<()> {
        for spec in &self.inventory.nodes {
            // its own unit and directory, which differ from the cluster's when it shares its machine
            let layout = Layout {
                dir: self.inventory.node_remote_dir(spec),
            };
            let unit_name = self.inventory.node_unit_name(spec);
            // the directories this node's data was given, which need no address to resolve
            let (storage, _) = self.inventory.resolve_storage(spec);
            let roots = storage.roots();
            let devices: Vec<String> = self
                .inventory
                .resolve_devices(spec)
                .iter()
                .map(|device| device.path.to_string_lossy().into_owned())
                .collect();
            // and the journals its devices staged in, emptied as a device is (F91); a disk's write
            // cache is left off, and its udev rule in place, since nothing here turned it on
            let mut journals: Vec<String> = self
                .inventory
                .resolve_devices(spec)
                .iter()
                .filter_map(|device| device.journal.as_ref().map(|journal| journal.to_string_lossy().into_owned()))
                .collect();
            journals.sort_unstable();
            journals.dedup();
            step(
                Some(&spec.name),
                &format!("removing {unit_name}, {} and {}", layout.dir, roots.join(", ")),
            );
            let host = Host {
                target: spec.target().to_string(),
            };
            // and its host's setting for idle connections, put back once no other unit keeps it,
            // whatever the inventory names now (F113)
            let said = host.run(&format!(
                "sudo -n systemctl disable --now {unit} 2>/dev/null || true; \
                 sudo -n rm -f /etc/systemd/system/{unit}; sudo -n systemctl daemon-reload; \
                 sudo -n systemctl reset-failed {unit} 2>/dev/null || true; sudo -n rm -rf {dir}; {roots}; {devices}; {journals}; \
                 {slow_start}",
                unit = quote(&unit_name),
                dir = quote(&layout.dir),
                roots = remove_roots(&roots),
                devices = if devices.is_empty() { "true".to_string() } else { empty_devices(&devices) },
                journals = if journals.is_empty() { "true".to_string() } else { empty_journals(&journals) },
                slow_start = slow_start_restore_script(&unit_name),
            ))?;
            // a device holding anyone else's files was left, and the operator is told
            for line in said.lines().filter(|line| line.starts_with("kept ")) {
                step(Some(&spec.name), line);
            }
            say_slow_start(&spec.name, &said);
        }
        // the remote directory nodes sharing a machine lived under, and what a bench made in it
        for (target, specs) in self.inventory.machines() {
            if specs.len() < 2 {
                continue;
            }
            let host = Host { target: target.clone() };
            step(None, &format!("removing {} from {target}", self.inventory.remote_dir()));
            host.run(&format!("sudo -n rm -rf {}", quote(&self.inventory.remote_dir())))?;
        }
        // and the local state, authority and all
        step(None, &format!("deleting {}", self.state.dir().display()));
        self.state.delete()
    }

    /// Connect to a node as the cluster's admin
    ///
    /// The client routes its queries by topology, as every client does by default
    /// ([F74](../../../docs/src/features/client-routing.md)); [`Deployment::connect_with`] says
    /// otherwise.
    ///
    /// # Arguments
    ///
    /// * `addr` - The node's client address
    /// * `deadline` - How long to keep trying while it comes up
    ///
    /// # Errors
    ///
    /// When no connection could be had by the deadline.
    pub async fn connect<S>(&self, addr: &str, deadline: Instant) -> color_eyre::Result<Arc<Shoal<S>>>
    where
        S: QuerySupport + Send + Sync + 'static,
        for<'a> <<S as QuerySupport>::ResponseKinds as Archive>::Archived:
            rkyv::bytecheck::CheckBytes<
                rkyv::rancor::Strategy<
                    rkyv::validation::Validator<
                        rkyv::validation::archive::ArchiveValidator<'a>,
                        rkyv::validation::shared::SharedValidator,
                    >,
                    rkyv::rancor::Error,
                >,
            >,
    {
        self.connect_with(addr, deadline, Routing::default()).await
    }

    /// The principal every connection this command opens authenticates as, and its password
    ///
    /// The admin, unless `SHOAL_DEPLOY_USER` names one of the inventory's users, which is how an
    /// operator sees the cluster as that user sees it
    /// ([F77](../../../docs/src/features/authorization.md)).
    ///
    /// # Errors
    ///
    /// When the variable names nobody the inventory lists, or a password cannot be read.
    pub fn principal(&self) -> color_eyre::Result<(String, String)> {
        match std::env::var(super::state::USER_ENV) {
            // one of the inventory's users, with the password minted for it
            Ok(user) if !user.is_empty() && user != self.inventory.admin => {
                if !self.inventory.users.contains(&user) {
                    bail!(
                        "{} names {user}, which is not one of the inventory's users {:?}",
                        super::state::USER_ENV,
                        self.inventory.users
                    );
                }
                let password = self.state.user_password(&user)?;
                Ok((user, password))
            }
            // the admin every node was configured with
            _ => Ok((self.inventory.admin.clone(), self.state.password()?)),
        }
    }

    /// The passwords every node's users are derived from: the admin's and each user's
    ///
    /// # Errors
    ///
    /// When a password cannot be read or minted.
    pub fn passwords(&self) -> color_eyre::Result<render::Passwords> {
        let mut passwords = render::Passwords::admin_only(&self.state.password()?);
        for user in &self.inventory.users {
            passwords
                .users
                .insert(user.clone(), self.state.user_password(user)?);
        }
        Ok(passwords)
    }

    /// Connect to a node as the principal this command connects as, saying where the client
    /// sends its queries
    ///
    /// The admin, or the user `SHOAL_DEPLOY_USER` names ([`Deployment::principal`]).
    /// [`Routing::Endpoints`] is a client that sends every bundle through the node it names,
    /// which a caller driving one member on purpose wants
    /// ([F74](../../../docs/src/features/client-routing.md)).
    ///
    /// # Arguments
    ///
    /// * `addr` - The node's client address
    /// * `deadline` - How long to keep trying while it comes up
    /// * `routing` - Where the client sends its queries
    ///
    /// # Errors
    ///
    /// When no connection could be had by the deadline.
    pub async fn connect_with<S>(
        &self,
        addr: &str,
        deadline: Instant,
        routing: Routing,
    ) -> color_eyre::Result<Arc<Shoal<S>>>
    where
        S: QuerySupport + Send + Sync + 'static,
        for<'a> <<S as QuerySupport>::ResponseKinds as Archive>::Archived:
            rkyv::bytecheck::CheckBytes<
                rkyv::rancor::Strategy<
                    rkyv::validation::Validator<
                        rkyv::validation::archive::ArchiveValidator<'a>,
                        rkyv::validation::shared::SharedValidator,
                    >,
                    rkyv::rancor::Error,
                >,
            >,
    {
        let credentials = self.principal()?;
        let congestion = self.inventory.object_congestion.as_deref();
        connect_as(addr, deadline, routing, credentials, congestion, false).await
    }

    /// Connect to a node as the cluster's admin, whoever this command connects as
    ///
    /// What the deployment's own steps use - a bootstrap's initialization, an upgrade's checks
    /// and activation, a rebuild's moves - so a command run as a user that may not do them does
    /// not stop the deployment part way ([F77](../../../docs/src/features/authorization.md)).
    ///
    /// # Arguments
    ///
    /// * `addr` - The node's client address
    /// * `deadline` - How long to keep trying while it comes up
    ///
    /// # Errors
    ///
    /// When no connection could be had by the deadline.
    pub async fn connect_as_admin<S>(
        &self,
        addr: &str,
        deadline: Instant,
    ) -> color_eyre::Result<Arc<Shoal<S>>>
    where
        S: QuerySupport + Send + Sync + 'static,
        for<'a> <<S as QuerySupport>::ResponseKinds as Archive>::Archived:
            rkyv::bytecheck::CheckBytes<
                rkyv::rancor::Strategy<
                    rkyv::validation::Validator<
                        rkyv::validation::archive::ArchiveValidator<'a>,
                        rkyv::validation::shared::SharedValidator,
                    >,
                    rkyv::rancor::Error,
                >,
            >,
    {
        // the admin's login, which a task away from the deployment dials with too
        self.admin_login()?.connect(addr, deadline).await
    }

    /// The admin every node was configured with, as a login a task of its own can dial with
    ///
    /// # Errors
    ///
    /// When the admin's password cannot be read.
    pub fn admin_login(&self) -> color_eyre::Result<AdminLogin> {
        Ok(AdminLogin {
            principal: self.inventory.admin.clone(),
            password: self.state.password()?,
            object_congestion: self.inventory.object_congestion.clone(),
        })
    }

    /// Bootstrap a new cluster from the inventory's bootstrap set
    ///
    /// # Arguments
    ///
    /// * `wipe` - Whether an old node found on a host may be deleted
    ///
    /// # Errors
    ///
    /// When the cluster was already deployed, or any step fails.
    pub async fn bootstrap<S>(&self, wipe: bool) -> color_eyre::Result<()>
    where
        S: QuerySupport + Send + Sync + 'static,
        for<'a> <<S as QuerySupport>::ResponseKinds as Archive>::Archived:
            rkyv::bytecheck::CheckBytes<
                rkyv::rancor::Strategy<
                    rkyv::validation::Validator<
                        rkyv::validation::archive::ArchiveValidator<'a>,
                        rkyv::validation::shared::SharedValidator,
                    >,
                    rkyv::rancor::Error,
                >,
            >,
    {
        // a cluster is bootstrapped once; a second bootstrap would mint a second cluster
        let mut record = self.state.record()?;
        if record.initialized || !record.nodes.is_empty() {
            bail!(
                "{} was already deployed from {}; `destroy` it first, or `add` to it",
                self.inventory.name,
                self.state.dir().display()
            );
        }
        self.state.create()?;
        let passwords = self.passwords()?;
        let nodes = self.inventory.bootstrap_nodes()?;
        let first = &nodes[0];
        // the machines they land on, judged before anything is built or written: nodes sharing
        // one keep apart on its cpus, and no machine hides behind two targets
        self.check_machines(&nodes)?;
        // every node's program is ready before any host is touched: a build that fails
        // changes nothing anywhere
        self.prepare(&nodes)?;
        record.schema = self.programs()?.schema_record();
        // the name every unit will run the program by, and the kind of its peer lanes, both kept
        // for the cluster's life (F103)
        record.program = Some(self.server_name()?);
        record.plaintext_lanes = self.inventory.plaintext_lanes;
        self.state.save(&record)?;
        // every host is checked before anything is written to any of them
        let mut facts = Vec::with_capacity(nodes.len());
        for node in &nodes {
            facts.push(self.preflight(node, wipe)?);
        }
        // the first node mints the cluster and the rest join through it
        let seeds = vec![first.control_addr(&self.inventory.ports)];
        let mut ids = Vec::with_capacity(nodes.len());
        for (index, (node, facts)) in nodes.iter().zip(&facts).enumerate() {
            let entry = if index == 0 {
                Entry::Bootstrap
            } else {
                Entry::Join(seeds.clone())
            };
            self.stage(node, facts, &entry, &passwords)?;
            // its id first, then the leaf that names it
            let (id, cluster) = self.claim(node, facts)?;
            if index == 0 {
                record.cluster = cluster;
            }
            self.provision_tls(node, facts, id)?;
            record.nodes.insert(
                node.name.clone(),
                NodeRecord {
                    node: id.to_string(),
                    address: node.address.to_string(),
                    target: node.target.clone(),
                },
            );
            self.state.save(&record)?;
            ids.push(id);
        }
        // the first node alone, until it leads a control group of one
        self.start_unit(first, &facts[0])?;
        let shoal = self
            .connect_as_admin::<S>(&first.client_addr(&self.inventory.ports), Instant::now() + UP_TIMEOUT)
            .await?;
        wait_for_members(&shoal, &ids[..1], 1).await?;
        // then every other node, which joins through it and is promoted to voter
        for (node, facts) in nodes.iter().zip(&facts).skip(1) {
            self.start_unit(node, facts)?;
        }
        let voters = (self.inventory.control_voters as usize).min(nodes.len());
        wait_for_members(&shoal, &ids, voters).await?;
        // place every tablet over them, once, in the inventory's order
        self.initialize(&shoal, &mut record, &ids).await?;
        // and wait for what the runbook says to wait for before opening it to clients
        wait_for_writes(&shoal).await?;
        step(
            None,
            &format!(
                "{} is up: {} node{} at factor {}; admin {} with the password in {}",
                self.inventory.name,
                nodes.len(),
                if nodes.len() == 1 { "" } else { "s" },
                self.inventory.replication_factor,
                self.inventory.admin,
                self.state.dir().join("admin.password").display()
            ),
        );
        Ok(())
    }

    /// Make the cluster run this program: bootstrap it if it does not exist, upgrade it if it does
    ///
    /// The one command a project needs ([F63](../../../docs/src/features/shoaladm.md)): a
    /// cluster nothing was recorded for is bootstrapped from the inventory's bootstrap set, and
    /// one that was is given the program one node at a time, the leader last, as `upgrade`
    /// does, skipping every node already on it.
    ///
    /// # Arguments
    ///
    /// * `wipe` - Whether an old node found on a host may be deleted, when bootstrapping
    ///
    /// # Errors
    ///
    /// As `bootstrap` or `upgrade`.
    pub async fn deploy<S>(&self, wipe: bool) -> color_eyre::Result<()>
    where
        S: QuerySupport + Send + Sync + 'static,
        for<'a> <<S as QuerySupport>::ResponseKinds as Archive>::Archived:
            rkyv::bytecheck::CheckBytes<
                rkyv::rancor::Strategy<
                    rkyv::validation::Validator<
                        rkyv::validation::archive::ArchiveValidator<'a>,
                        rkyv::validation::shared::SharedValidator,
                    >,
                    rkyv::rancor::Error,
                >,
            >,
    {
        // what the state says decides which of the two this is
        let record = self.state.record()?;
        if record.initialized || !record.nodes.is_empty() {
            step(
                None,
                &format!("{} is deployed: replacing its program one node at a time", self.inventory.name),
            );
            self.upgrade::<S>(&[], false, false, false).await
        } else {
            step(None, &format!("{} is not deployed yet: bootstrapping it", self.inventory.name));
            self.bootstrap::<S>(wipe).await
        }
    }

    /// Send `Initialize` for the bootstrap set, once
    ///
    /// # Arguments
    ///
    /// * `shoal` - The admin client
    /// * `record` - The cluster record, which keeps the operation id
    /// * `ids` - The nodes, in placement order
    async fn initialize<S>(
        &self,
        shoal: &Arc<Shoal<S>>,
        record: &mut ClusterRecord,
        ids: &[NodeId],
    ) -> color_eyre::Result<()>
    where
        S: QuerySupport + Send + Sync + 'static,
    {
        // the operation id is decided and kept before it is sent, so a resend repeats it
        let op = *record.initialize_op.get_or_insert_with(Uuid::new_v4);
        self.state.save(record)?;
        step(None, &format!("initializing over {} nodes as {op}", ids.len()));
        // asked again while the control group elects, as it may while its members are promoted
        let response = riding_elections(ELECTION_RIDE, ELECTION_PAUSE, move || async move {
            // the version the try is judged against, as the member serves it now
            let model = crate::cluster::poll(shoal).await.map_err(|error| eyre!(error))?;
            shoal
                .admin(&AdminRequest {
                    op,
                    expected_version: model.version,
                    kind: AdminKind::Initialize {
                        nodes: ids.to_vec(),
                    },
                })
                .await
                .map_err(|error| eyre!("initialize: {error:?}"))
        })
        .await?;
        match response.outcome {
            Ok(AdminOutcome::Applied { .. } | AdminOutcome::Repeated { .. }) => {}
            Ok(other) => return Err(eyre!("initialize answered {other:?}")),
            Err(error) => return Err(eyre!("initialize was refused: {} ({:?})", error.msg, error.code())),
        }
        record.initialized = true;
        // its grants of what it holds out are owed from no wire at all until they are made, so a bootstrap that
        // fails before then is mended by the next activation (Resolved #419, #530)
        record.seeded_through = Some(0);
        self.state.save(record)?;
        // every member of a fresh cluster runs this build, so the wire it speaks is activated at
        // once: a conditional write - every object operation's commit - is refused below wire 7
        // until it is ([F68](../../docs/src/features/conditional-writes.md),
        // [F80](../../docs/src/features/object-wire.md))
        let model = crate::cluster::poll(shoal).await.map_err(|error| eyre!(error))?;
        if model.activated_wire < u64::from(shoal::shared::protocol::PROTOCOL_VERSION) {
            self.activate(shoal, model.version, shoal::shared::protocol::PROTOCOL_VERSION)
                .await?;
        }
        // the bootstrap committed its grants without `scan`, `critical` and `standard`, which a cluster takes
        // only once each one's wire version is activated, so the inventory's grants of them are made now that
        // they are ([Resolved #404](../../docs/src/appendix/resolved/seeded-scan-grants.md),
        // [F173](../../docs/src/features/latency-levels-on-the-wire.md), Resolved #537)
        self.grant_seeded_scans(shoal, 0, shoal::shared::protocol::PROTOCOL_VERSION).await?;
        // made, so an activation grants on from here (Resolved #530)
        record.seeded_through = Some(shoal::shared::protocol::PROTOCOL_VERSION);
        self.state.save(record)
    }

    /// Grant the inventory's grants of `scan`, `critical` and `standard` that an activation made grantable, which
    /// its bootstrap committed without them
    ///
    /// A bootstrap commits a node's seeded grants below every activation, and so holds `scan`, `critical` and
    /// `standard` out of them ([Resolved #404](../../docs/src/appendix/resolved/seeded-scan-grants.md),
    /// [F173](../../docs/src/features/latency-levels-on-the-wire.md),
    /// [Resolved #537](../../docs/src/appendix/resolved/standard-scans-granted.md)). What is gated between the wire they were
    /// last made at and the wire activated now is granted where the inventory writes it, and nothing else of the
    /// grant; ~~each such grant is made whole on every activation~~, which undid a revoke made since, on the next
    /// `upgrade --activate` ([Resolved #530](../../docs/src/appendix/resolved/seeded-grants-on-crossing.md)).
    /// Nothing gated between the two grants nothing.
    ///
    /// # Arguments
    ///
    /// * `shoal` - The admin client
    /// * `from` - The wire version the grants are owed from ([`grants_from`]), 0 for a bootstrap's
    /// * `to` - The wire version the cluster has activated now
    ///
    /// # Errors
    ///
    /// A grant the cluster refused, or never answered while it elected.
    pub(super) async fn grant_seeded_scans<S>(&self, shoal: &Arc<Shoal<S>>, from: u8, to: u8) -> color_eyre::Result<()>
    where
        S: QuerySupport + Send + Sync + 'static,
    {
        // what the activation made grantable, of which nothing means no grant to make
        let crossed = crossed_privileges(from, to);
        if crossed.is_empty() {
            return Ok(());
        }
        // the grants that name any of it, each granted only what of it they write
        let (_, held) = self.inventory.grants.held_out(crossed);
        for (principal, on, name, written) in held {
            let privileges = written.without(written.without(crossed));
            let op = Uuid::new_v4();
            step(None, &format!("granting {principal} {privileges} on the {} {name}, as the inventory writes it", on.noun()));
            // a version moved under the try is asked again at the new one, a few times at most
            let mut tries = 0;
            loop {
                tries += 1;
                // asked again while the control group elects, the version read again each try,
                // since a grant is judged against the version it names
                let response = riding_elections(ELECTION_RIDE, ELECTION_PAUSE, || {
                    let (principal, name) = (principal.clone(), name.clone());
                    async move {
                        let version = crate::cluster::poll(shoal).await.map_err(|error| eyre!(error))?.version;
                        shoal
                            .admin(&AdminRequest {
                                op,
                                expected_version: version,
                                kind: AdminKind::Grant {
                                    principal,
                                    on,
                                    name,
                                    privileges,
                                },
                            })
                            .await
                            .map_err(|error| eyre!("grant: {error:?}"))
                    }
                })
                .await?;
                match response.outcome {
                    Ok(AdminOutcome::Applied { .. } | AdminOutcome::Repeated { .. }) => break,
                    Err(error) if error.code() == ErrorCode::StaleVersion && tries < GRANT_TRIES => {
                        tokio::time::sleep(ELECTION_PAUSE).await;
                    }
                    Ok(other) => return Err(eyre!("granting {principal} {privileges} on {name} answered {other:?}")),
                    Err(error) => {
                        return Err(eyre!(
                            "granting {principal} {privileges} on {name} was refused: {} ({:?})",
                            error.msg,
                            error.code()
                        ))
                    }
                }
            }
        }
        Ok(())
    }

    /// Add a node of the inventory to the deployed cluster
    ///
    /// # Arguments
    ///
    /// * `name` - The node
    /// * `wipe` - Whether an old node found on its host may be deleted
    /// * `rebalance` - Whether to move a share of the cluster's data onto it afterwards
    ///
    /// # Errors
    ///
    /// When the cluster is not deployed, the node already is, or any step fails.
    pub async fn add<S>(&self, name: &str, wipe: bool, rebalance: bool) -> color_eyre::Result<()>
    where
        S: QuerySupport + Send + Sync + 'static,
        for<'a> <<S as QuerySupport>::ResponseKinds as Archive>::Archived:
            rkyv::bytecheck::CheckBytes<
                rkyv::rancor::Strategy<
                    rkyv::validation::Validator<
                        rkyv::validation::archive::ArchiveValidator<'a>,
                        rkyv::validation::shared::SharedValidator,
                    >,
                    rkyv::rancor::Error,
                >,
            >,
    {
        // a node joins a cluster that exists and that it is not already in
        let mut record = self.state.record()?;
        if !record.initialized {
            bail!("{} has not been bootstrapped from {}", self.inventory.name, self.state.dir().display());
        }
        // and with the kind of peer lanes it was bootstrapped with (F103)
        record.judge_lanes(&self.inventory)?;
        if record.nodes.contains_key(name) {
            bail!("{name} is already deployed in {}", self.inventory.name);
        }
        let node = self.inventory.node(name)?;
        let passwords = self.passwords()?;
        // any node already deployed answers for the cluster
        let shoal = self.any_member_as_admin::<S>(&record).await?;
        // it joins through every member the cluster committed, not only the first
        let seeds = control_addresses(&shoal).await?;
        if seeds.is_empty() {
            bail!("the cluster names no member to join through");
        }
        // the machine it lands on, judged against every node already there
        self.check_machines(std::slice::from_ref(&node))?;
        // its program, built for its cpu if it has to be, before its host is touched
        self.prepare(std::slice::from_ref(&node))?;
        let facts = self.preflight(&node, wipe)?;
        self.stage(&node, &facts, &Entry::Join(seeds), &passwords)?;
        let (id, _) = self.claim(&node, &facts)?;
        self.provision_tls(&node, &facts, id)?;
        record.nodes.insert(
            node.name.clone(),
            NodeRecord {
                node: id.to_string(),
                address: node.address.to_string(),
                target: node.target.clone(),
            },
        );
        self.state.save(&record)?;
        self.start_unit(&node, &facts)?;
        // wait until the cluster sees it up, beside every node it already had
        let mut ids = record
            .nodes
            .values()
            .map(|node| node.node.parse::<Uuid>().map(NodeId))
            .collect::<Result<Vec<_>, _>>()?;
        ids.sort();
        let voters = (self.inventory.control_voters as usize).min(ids.len());
        wait_for_members(&shoal, &ids, voters).await?;
        step(Some(name), "joined");
        // a joined node holds nothing until something is moved onto it
        if rebalance {
            self.rebalance(&shoal).await?;
        } else {
            step(
                Some(name),
                "holds no data yet; run `shoaladm rebalance` to move a share onto it",
            );
        }
        Ok(())
    }

    /// Ask the cluster to rebalance and follow the plan until it is done
    ///
    /// # Arguments
    ///
    /// * `shoal` - The admin client
    ///
    /// # Errors
    ///
    /// When the request is refused or the plan does not finish in time.
    pub async fn rebalance<S>(&self, shoal: &Arc<Shoal<S>>) -> color_eyre::Result<()>
    where
        S: QuerySupport + Send + Sync + 'static,
        for<'a> <<S as QuerySupport>::ResponseKinds as Archive>::Archived:
            rkyv::bytecheck::CheckBytes<
                rkyv::rancor::Strategy<
                    rkyv::validation::Validator<
                        rkyv::validation::archive::ArchiveValidator<'a>,
                        rkyv::validation::shared::SharedValidator,
                    >,
                    rkyv::rancor::Error,
                >,
            >,
    {
        let op = Uuid::new_v4();
        step(None, &format!("rebalancing as {op}"));
        let model = crate::cluster::poll(shoal).await.map_err(|error| eyre!(error))?;
        let response = shoal
            .admin(&AdminRequest {
                op,
                expected_version: model.version,
                kind: AdminKind::Rebalance,
            })
            .await
            .map_err(|error| eyre!("rebalance: {error:?}"))?;
        if let Err(error) = response.outcome {
            bail!("rebalance was refused: {} ({:?})", error.msg, error.code());
        }
        self.follow_plan(shoal, op, "rebalance").await
    }

    /// Follow a plan's record the way the cluster tab does, printing it as it changes
    ///
    /// # Arguments
    ///
    /// * `shoal` - The admin client
    /// * `op` - The plan
    /// * `what` - What the plan is, for the message when it runs out of time
    ///
    /// # Errors
    ///
    /// When the record cannot be read or the plan does not finish in time.
    pub async fn follow_plan<S>(
        &self,
        shoal: &Arc<Shoal<S>>,
        op: Uuid,
        what: &str,
    ) -> color_eyre::Result<()>
    where
        S: QuerySupport + Send + Sync + 'static,
        for<'a> <<S as QuerySupport>::ResponseKinds as Archive>::Archived:
            rkyv::bytecheck::CheckBytes<
                rkyv::rancor::Strategy<
                    rkyv::validation::Validator<
                        rkyv::validation::archive::ArchiveValidator<'a>,
                        rkyv::validation::shared::SharedValidator,
                    >,
                    rkyv::rancor::Error,
                >,
            >,
    {
        // follow the plan's record the way the cluster tab does
        let deadline = Instant::now() + PLAN_TIMEOUT;
        let mut last = Vec::new();
        let mut leader = None;
        // when the record stopped being readable, if it has
        let mut failing_since: Option<Instant> = None;
        loop {
            // a plan runs on in the cluster without its follower, so a member restarting under
            // the follow is waited for while the client reconnects, never taken as the plan's end
            let (lines, done) = match crate::cluster::follow_once(shoal, op, Follow::Plan).await
            {
                Ok(found) => {
                    failing_since = None;
                    found
                }
                Err(error) => {
                    // the first failure of a run of them is said once
                    let since = match failing_since {
                        Some(since) => since,
                        None => {
                            step(
                                None,
                                &format!("the {what}'s record could not be read ({error}); trying again"),
                            );
                            *failing_since.insert(Instant::now())
                        }
                    };
                    if since.elapsed() > FOLLOW_GRACE {
                        bail!(
                            "the {what} {op}'s record could not be read for {FOLLOW_GRACE:?}: {error}; \
                             the plan runs on, and `admin \"status {op}\"` follows it"
                        );
                    }
                    tokio::time::sleep(POLL_INTERVAL).await;
                    continue;
                }
            };
            if lines != last {
                for line in &lines {
                    step(None, line);
                }
                last = lines;
                // and its pace, when a step moved and the cluster answers the figures
                // ([F52](../../../docs/src/features/cluster-stats.md))
                if let Some(line) = self.plan_pace(shoal, op, &mut leader).await {
                    step(None, &line);
                }
            }
            if done {
                return Ok(());
            }
            if Instant::now() > deadline {
                bail!("the {what} {op} was not done after {PLAN_TIMEOUT:?}; `status` follows it");
            }
            tokio::time::sleep(POLL_INTERVAL).await;
        }
    }

    /// Send one operation the cluster tab's command line takes, and follow its record until done
    ///
    /// The same parser and records as the tab's query bar, without its preview: what is typed is
    /// sent, which is what a script needs. `status <op>` reads the record of an operation sent
    /// earlier and follows it the same way.
    ///
    /// # Arguments
    ///
    /// * `shoal` - The admin client
    /// * `line` - The operation as the tab takes it, like `repair movie verify`
    /// * `timeout` - How long to follow the record before giving up on it
    ///
    /// # Errors
    ///
    /// When the line does not parse, the request is refused, or the record is not done in time.
    pub async fn admin<S>(
        &self,
        shoal: &Arc<Shoal<S>>,
        line: &str,
        timeout: Duration,
    ) -> color_eyre::Result<()>
    where
        S: QuerySupport + Send + Sync + 'static,
        for<'a> <<S as QuerySupport>::ResponseKinds as Archive>::Archived:
            rkyv::bytecheck::CheckBytes<
                rkyv::rancor::Strategy<
                    rkyv::validation::Validator<
                        rkyv::validation::archive::ArchiveValidator<'a>,
                        rkyv::validation::shared::SharedValidator,
                    >,
                    rkyv::rancor::Error,
                >,
            >,
    {
        // the tab's own parser, so the two cannot disagree about what a line means
        let action = crate::cluster::ClusterAction::parse(line).map_err(|error| eyre!(error))?;
        // a status names an existing operation: find which kind of record answers by its id
        let (op, follow) = if let crate::cluster::ClusterAction::Status { op } = action {
            let mut found = None;
            for follow in [Follow::Plan, Follow::Repair, Follow::Backup, Follow::Restore, Follow::Move] {
                if crate::cluster::follow_once(shoal, op, follow).await.is_ok() {
                    found = Some(follow);
                    break;
                }
            }
            let follow = found.ok_or_else(|| eyre!("no record of {op} on this member"))?;
            (op, follow)
        } else {
            // a new operation, written against the topology version as the member serves it
            let op = Uuid::new_v4();
            let model = crate::cluster::poll(shoal).await.map_err(|error| eyre!(error))?;
            // a node that cannot decode a kind closes the connection, so a read or a mutation is
            // sent only to a node that says it answers it (F77, F93)
            let (name, read) = action.needs();
            let advertised = if read {
                // the reads every cluster build answers are not listed
                model.answers(name)
                    || matches!(
                        name,
                        "members" | "readiness" | "replication" | "plans" | "backups" | "recoveries"
                    )
            } else {
                model.takes(name)
            };
            if !advertised {
                bail!("the node reached does not answer {name}; it runs a build that does not know it");
            }
            let (kind, follow) = action.request();
            step(None, &format!("sending {line:?} as {op}"));
            let response = shoal
                .admin(&AdminRequest {
                    op,
                    expected_version: action.expected_version(model.version),
                    kind: kind.clone(),
                })
                .await
                .map_err(|error| eyre!("{line}: {error:?}"))?;
            match response.outcome {
                // a read a person reads is its answer, printed where a script reads it (F77, F85,
                // F93)
                Ok(AdminOutcome::Read(value)) if crate::cluster::actions::render_read(&kind, &value).is_some() => {
                    for line in crate::cluster::actions::render_read(&kind, &value).unwrap_or_default() {
                        println!("{line}");
                    }
                    return Ok(());
                }
                Ok(outcome) => step(None, &format!("accepted: {outcome:?}")),
                Err(error) => {
                    return Err(eyre!("{line} was refused: {} ({:?})", error.msg, error.code()))
                }
            }
            let followed = action.followed(op);
            // a removal or a decommission asked again for a member already on its way out
            // retries that member's open plan rather than recording one, so that plan is the
            // one followed ([Resolved #177](../../../docs/src/appendix/resolved/blocked-plan-retry.md))
            let retried = if follow == Follow::Plan
                && crate::cluster::follow_once(shoal, followed, follow)
                    .await
                    .is_err()
            {
                let kind = line.split_whitespace().next().unwrap_or_default();
                let model = crate::cluster::poll(shoal).await.map_err(|error| eyre!(error))?;
                let open: Vec<Uuid> = model
                    .plans
                    .iter()
                    .filter(|plan| plan.kind == kind && !plan.phase.eq_ignore_ascii_case("done"))
                    .filter_map(|plan| plan.op.parse().ok())
                    .collect();
                match open.as_slice() {
                    [plan] => {
                        step(None, &format!("{kind} was asked again: retrying its plan {plan}"));
                        Some(*plan)
                    }
                    _ => None,
                }
            } else {
                None
            };
            (retried.unwrap_or(followed), follow)
        };
        // follow the record, printing it whenever it changes, until it is done
        let deadline = Instant::now() + timeout;
        let mut last = Vec::new();
        loop {
            let (lines, done) = crate::cluster::follow_once(shoal, op, follow)
                .await
                .map_err(|error| eyre!(error))?;
            if lines != last {
                for line in &lines {
                    step(None, line);
                }
                last = lines;
            }
            if done {
                // done is every group finished, which includes a group that failed: say so, and
                // fail the command, so a script never reads a failed restore as a restored one
                // ([Resolved #154](../../../docs/src/appendix/resolved/admin-hides-failed-groups.md))
                let failed = failed_lines(&last);
                if !failed.is_empty() {
                    bail!("{op} finished with {} failed: {}", failed.len(), failed.join("; "));
                }
                return Ok(());
            }
            if Instant::now() > deadline {
                bail!("{op} was not done after {timeout:?}; `admin \"status {op}\"` follows it");
            }
            tokio::time::sleep(POLL_INTERVAL).await;
        }
    }

    /// A plan's progress as one line, from the leader's figures, if the cluster answers them
    ///
    /// # Arguments
    ///
    /// * `shoal` - The admin client
    /// * `op` - The plan
    /// * `leader` - The leader's client from an earlier call, by its address
    async fn plan_pace<S>(
        &self,
        shoal: &Arc<Shoal<S>>,
        op: Uuid,
        leader: &mut Option<(String, Arc<Shoal<S>>)>,
    ) -> Option<String>
    where
        S: QuerySupport + Send + Sync + 'static,
        for<'a> <<S as QuerySupport>::ResponseKinds as Archive>::Archived:
            rkyv::bytecheck::CheckBytes<
                rkyv::rancor::Strategy<
                    rkyv::validation::Validator<
                        rkyv::validation::archive::ArchiveValidator<'a>,
                        rkyv::validation::shared::SharedValidator,
                    >,
                    rkyv::rancor::Error,
                >,
            >,
    {
        // only a node that says it answers the figures is asked for them
        let model = crate::cluster::poll(shoal).await.ok()?;
        if !model.answers("stats") {
            return None;
        }
        let dial = |addr: String| async move {
            self.connect::<S>(&addr, Instant::now())
                .await
                .map_err(|error| error.to_string())
        };
        let figures = crate::cluster::stats::leader_stats(shoal, None, leader, dial)
            .await
            .ok()?;
        figures
            .view
            .plans
            .iter()
            .find(|plan| plan.op == op)
            .map(crate::cluster::stats::plan_line)
    }

    /// Chart every member's figures and every plan's progress full screen, or print them, as
    /// the leader holds them
    ///
    /// The full screen view is drawn only when stdout is a terminal and neither lines nor json
    /// were asked for, so a pipe or a script always gets lines
    /// ([F64](../../../docs/src/features/stats-tui.md)). Either way a member is named by the
    /// hostname its figures carry, else by the name this deployment gave it, else by its id.
    ///
    /// # Arguments
    ///
    /// * `table` - The table to narrow the figures to, if one
    /// * `watch` - Read again every so many seconds, if given; the full screen view's interval
    /// * `json` - Print the answer as json rather than as lines
    /// * `basic` - Print lines rather than drawing the full screen view
    ///
    /// # Errors
    ///
    /// When no node answers, or the cluster does not answer the figures.
    pub async fn stats<S>(
        &self,
        table: Option<&str>,
        watch: Option<u64>,
        json: bool,
        basic: bool,
    ) -> color_eyre::Result<()>
    where
        S: QuerySupport + Send + Sync + 'static,
        for<'a> <<S as QuerySupport>::ResponseKinds as Archive>::Archived:
            rkyv::bytecheck::CheckBytes<
                rkyv::rancor::Strategy<
                    rkyv::validation::Validator<
                        rkyv::validation::archive::ArchiveValidator<'a>,
                        rkyv::validation::shared::SharedValidator,
                    >,
                    rkyv::rancor::Error,
                >,
            >,
    {
        let record = self.state.record()?;
        if record.nodes.is_empty() {
            bail!("{} has not been deployed", self.inventory.name);
        }
        // any member answers, and names the leader if it is not the one
        let shoal = self.any_member::<S>(&record).await?;
        let model = crate::cluster::poll(&shoal).await.map_err(|error| eyre!(error))?;
        if !model.answers("stats") {
            bail!(
                "the node reached does not answer the Stats read; it runs a build from before F52"
            );
        }
        // the name each deployed node was given, for a member whose figures carry no hostname
        let names = record_names(&record);
        // the poller reconnects to the leader as whoever this command connects as
        let (principal, password) = self.principal()?;
        let mut poller = crate::cluster::stats::tui::Poller::new(
            shoal,
            table.map(str::to_string),
            names,
            principal,
            password,
        );
        // a terminal that asked for neither lines nor json gets the full screen view
        if !json && !basic && std::io::IsTerminal::is_terminal(&std::io::stdout()) {
            let every = Duration::from_secs(watch.unwrap_or(2).max(1));
            return crate::cluster::stats::tui::run(poller, self.inventory.name.clone(), every)
                .await;
        }
        loop {
            // the leader's answer, or the reached node's own with why
            let figures = poller.poll().await.map_err(|error| eyre!(error))?;
            // a watch redraws from the top of the screen
            if watch.is_some() && !json {
                print!("\x1b[2J\x1b[H");
            }
            if json {
                println!("{}", shoal::serde_json::to_string_pretty(&figures.view)?);
            } else {
                for line in figures.render_lines() {
                    println!("{line}");
                }
            }
            let Some(every) = watch else {
                return Ok(());
            };
            tokio::time::sleep(Duration::from_secs(every.max(1))).await;
        }
    }

    /// Connect to the first deployed node that answers
    ///
    /// # Arguments
    ///
    /// * `record` - The cluster record
    ///
    /// # Errors
    ///
    /// When no deployed node answers.
    pub async fn any_member<S>(&self, record: &ClusterRecord) -> color_eyre::Result<Arc<Shoal<S>>>
    where
        S: QuerySupport + Send + Sync + 'static,
        for<'a> <<S as QuerySupport>::ResponseKinds as Archive>::Archived:
            rkyv::bytecheck::CheckBytes<
                rkyv::rancor::Strategy<
                    rkyv::validation::Validator<
                        rkyv::validation::archive::ArchiveValidator<'a>,
                        rkyv::validation::shared::SharedValidator,
                    >,
                    rkyv::rancor::Error,
                >,
            >,
    {
        self.any_member_as(record, false).await
    }

    /// Connect to whichever deployed node answers first, as the cluster's admin whoever this
    /// command connects as, for the deployment's own steps
    ///
    /// # Arguments
    ///
    /// * `record` - The cluster record
    ///
    /// # Errors
    ///
    /// When no deployed node answers.
    pub async fn any_member_as_admin<S>(
        &self,
        record: &ClusterRecord,
    ) -> color_eyre::Result<Arc<Shoal<S>>>
    where
        S: QuerySupport + Send + Sync + 'static,
        for<'a> <<S as QuerySupport>::ResponseKinds as Archive>::Archived:
            rkyv::bytecheck::CheckBytes<
                rkyv::rancor::Strategy<
                    rkyv::validation::Validator<
                        rkyv::validation::archive::ArchiveValidator<'a>,
                        rkyv::validation::shared::SharedValidator,
                    >,
                    rkyv::rancor::Error,
                >,
            >,
    {
        self.any_member_as(record, true).await
    }

    /// Connect to every deployed node but one as the cluster's admin, keeping those that answer
    ///
    /// What an upgrade's wait judges a restarted node against: every other member's copies
    /// ([Resolved #483](../../../docs/src/appendix/resolved/upgrade-judged-against-the-others.md)).
    /// A node that does not answer within `wait` is left out, not an error.
    ///
    /// # Arguments
    ///
    /// * `record` - The cluster record
    /// * `name` - The node to leave out, by its inventory name
    /// * `wait` - How long to keep trying each node
    ///
    /// # Errors
    ///
    /// When a recorded address is not an address.
    pub async fn others_as_admin<S>(
        &self,
        record: &ClusterRecord,
        name: &str,
        wait: Duration,
    ) -> color_eyre::Result<Vec<Arc<Shoal<S>>>>
    where
        S: QuerySupport + Send + Sync + 'static,
        for<'a> <<S as QuerySupport>::ResponseKinds as Archive>::Archived:
            rkyv::bytecheck::CheckBytes<
                rkyv::rancor::Strategy<
                    rkyv::validation::Validator<
                        rkyv::validation::archive::ArchiveValidator<'a>,
                        rkyv::validation::shared::SharedValidator,
                    >,
                    rkyv::rancor::Error,
                >,
            >,
    {
        let mut others = Vec::with_capacity(record.nodes.len().saturating_sub(1));
        for (other, node) in &record.nodes {
            // the node itself is the one judged, never one judged against
            if other == name {
                continue;
            }
            // each other node's client address, tried until its short deadline
            let address: std::net::IpAddr = node.address.parse()?;
            let addr = super::inventory::socket(address, self.inventory.ports.client);
            // one that does not answer is left out of every poll
            if let Ok(shoal) = self.connect_as_admin::<S>(&addr, Instant::now() + wait).await {
                others.push(shoal);
            }
        }
        Ok(others)
    }

    /// Connect to whichever deployed node answers first
    ///
    /// # Arguments
    ///
    /// * `record` - The cluster record
    /// * `admin` - Whether to connect as the admin rather than as this command's principal
    ///
    /// # Errors
    ///
    /// When no deployed node answers.
    async fn any_member_as<S>(
        &self,
        record: &ClusterRecord,
        admin: bool,
    ) -> color_eyre::Result<Arc<Shoal<S>>>
    where
        S: QuerySupport + Send + Sync + 'static,
        for<'a> <<S as QuerySupport>::ResponseKinds as Archive>::Archived:
            rkyv::bytecheck::CheckBytes<
                rkyv::rancor::Strategy<
                    rkyv::validation::Validator<
                        rkyv::validation::archive::ArchiveValidator<'a>,
                        rkyv::validation::shared::SharedValidator,
                    >,
                    rkyv::rancor::Error,
                >,
            >,
    {
        let mut errors = Vec::new();
        for (name, node) in &record.nodes {
            // each deployed node's client address, tried once
            let address: std::net::IpAddr = node.address.parse()?;
            let addr = super::inventory::socket(address, self.inventory.ports.client);
            let connected = if admin {
                self.connect_as_admin::<S>(&addr, Instant::now()).await
            } else {
                self.connect::<S>(&addr, Instant::now()).await
            };
            match connected {
                Ok(shoal) => return Ok(shoal),
                Err(error) => errors.push(format!("{name}: {error}")),
            }
        }
        Err(eyre!("no deployed node answered: {}", errors.join("; ")))
    }

    /// Print what the cluster looks like, and whether every unit is running
    ///
    /// # Errors
    ///
    /// When no node answers.
    pub async fn status<S>(&self) -> color_eyre::Result<()>
    where
        S: QuerySupport + Send + Sync + 'static,
        for<'a> <<S as QuerySupport>::ResponseKinds as Archive>::Archived:
            rkyv::bytecheck::CheckBytes<
                rkyv::rancor::Strategy<
                    rkyv::validation::Validator<
                        rkyv::validation::archive::ArchiveValidator<'a>,
                        rkyv::validation::shared::SharedValidator,
                    >,
                    rkyv::rancor::Error,
                >,
            >,
    {
        let record = self.state.record()?;
        if record.nodes.is_empty() {
            bail!("{} has not been deployed", self.inventory.name);
        }
        // which name is which id, so the model's rows can be read
        for (name, node) in &record.nodes {
            println!("{name}: {} at {}", node.node, node.address);
        }
        // the units, as systemd sees them
        self.systemctl("is-active", None)?;
        // and the cluster, as a member sees it
        let shoal = self.any_member::<S>(&record).await?;
        let model = crate::cluster::poll(&shoal).await.map_err(|error| eyre!(error))?;
        for line in model.render_lines() {
            println!("{line}");
        }
        Ok(())
    }
}

/// The script that prints the program a unit's `ExecStart` runs
///
/// # Arguments
///
/// * `unit` - The unit's name
#[must_use]
pub fn unit_program_script(unit: &str) -> String {
    format!(
        "systemctl cat {} | sed -n 's/^ExecStart=\\([^ ]*\\) .*/\\1/p'",
        quote(unit)
    )
}

/// The program's file name out of what [`unit_program_script`] printed
///
/// # Arguments
///
/// * `output` - What the script printed
#[must_use]
pub fn unit_program(output: &str) -> Option<String> {
    output
        .trim()
        .lines()
        .next()
        .and_then(|line| line.rsplit('/').next())
        .filter(|program| !program.is_empty())
        .map(str::to_string)
}

/// What to do about a program built for another cpu, depending on how the inventory gets it
///
/// # Arguments
///
/// * `inventory` - The inventory
#[must_use]
pub fn cpu_advice(inventory: &Inventory) -> String {
    if inventory.server.is_some() {
        "build it with RUSTFLAGS=\"-C target-cpu=<the oldest host's cpu>\" rather than native, \
         or drop `server` from the inventory and let it be built for each host"
            .to_string()
    } else {
        "the host was probed for its cpu and the program built for what it said; set \
         `target_cpu` on that node in the inventory to an older cpu"
            .to_string()
    }
}

/// Install a program pushed by `push_binary` over a node's program and delete the push
///
/// The program is installed beside its target and renamed over it, so a node running the
/// old one keeps its inode and a crash leaves one whole program or the other.
///
/// # Arguments
///
/// * `host` - The host
/// * `partial` - Where `push_binary` left the program
/// * `binary` - The node's program
/// * `user` - The user the node runs as, who owns it
///
/// # Errors
///
/// When the install or the rename fails.
pub(super) fn install_binary(
    host: &Host,
    partial: &str,
    binary: &str,
    user: &str,
) -> color_eyre::Result<()> {
    // beside the target first, then over it in one rename
    host.run(&format!(
        "set -e; sudo -n install -o {user} -g {user} -m 755 {partial} {binary}.new; \
         sudo -n mv -f {binary}.new {binary}; rm -f {partial}",
        user = quote(user),
        partial = quote(partial),
        binary = quote(binary),
    ))?;
    Ok(())
}

/// The sha256 of a local file as hex, which is what `sha256sum` prints
///
/// # Arguments
///
/// * `path` - The file
pub fn digest(path: &Path) -> color_eyre::Result<String> {
    // read it whole: a server program is tens of megabytes
    let bytes = std::fs::read(path).wrap_err_with(|| format!("failed to read {}", path.display()))?;
    let hash = Sha256::digest(&bytes);
    Ok(hash.iter().map(|byte| format!("{byte:02x}")).collect())
}

/// Whether every one of these nodes is an up member and the control group has its voters
///
/// # Arguments
///
/// * `model` - The cluster as a member sees it
/// * `ids` - The nodes that have to be up
/// * `voters` - How many voters the control group has to have
#[must_use]
pub fn members_ready(model: &ClusterModel, ids: &[NodeId], voters: usize) -> bool {
    // every node named is a member and up
    let up = ids.iter().all(|id| {
        let id = id.to_string();
        model
            .members
            .iter()
            .any(|member| member.node == id && member.health.eq_ignore_ascii_case("up"))
    });
    up && model.voters >= voters
}

/// Wait until every one of these nodes is up and the control group has its voters
///
/// # Arguments
///
/// * `shoal` - The admin client
/// * `ids` - The nodes that have to be up
/// * `voters` - How many voters the control group has to have
pub async fn wait_for_members<S>(
    shoal: &Arc<Shoal<S>>,
    ids: &[NodeId],
    voters: usize,
) -> color_eyre::Result<()>
where
    S: QuerySupport + Send + Sync + 'static,
{
    step(None, &format!("waiting for {} member{} up and {voters} voter{}", ids.len(),
        if ids.len() == 1 { "" } else { "s" }, if voters == 1 { "" } else { "s" }));
    let deadline = Instant::now() + UP_TIMEOUT;
    let mut last;
    loop {
        // a poll that fails is a node still settling, not a failure yet
        match crate::cluster::poll(shoal).await {
            Ok(model) if members_ready(&model, ids, voters) => return Ok(()),
            Ok(model) => {
                last = format!(
                    "{} up of {} members, {} voters",
                    model.members.iter().filter(|m| m.health.eq_ignore_ascii_case("up")).count(),
                    model.members.len(),
                    model.voters
                );
            }
            Err(error) => last = error,
        }
        if Instant::now() > deadline {
            bail!("the members were not up after {UP_TIMEOUT:?}: {last}; `logs <node>` says why");
        }
        tokio::time::sleep(POLL_INTERVAL).await;
    }
}

/// Wait until the cluster admits a default write
///
/// # Arguments
///
/// * `shoal` - The admin client
pub async fn wait_for_writes<S>(shoal: &Arc<Shoal<S>>) -> color_eyre::Result<()>
where
    S: QuerySupport + Send + Sync + 'static,
{
    step(None, "waiting for default writes to be admitted");
    let deadline = Instant::now() + READY_TIMEOUT;
    let mut last;
    loop {
        match crate::cluster::poll(shoal).await {
            Ok(model) if model.default_writes == "admitted" => return Ok(()),
            Ok(model) => last = model.default_writes,
            Err(error) => last = error,
        }
        if Instant::now() > deadline {
            bail!("default writes were not admitted after {READY_TIMEOUT:?}: {last}");
        }
        tokio::time::sleep(POLL_INTERVAL).await;
    }
}

/// The control address of every placeable member, as the cluster committed it
///
/// # Arguments
///
/// * `shoal` - The admin client
pub(super) async fn control_addresses<S>(shoal: &Arc<Shoal<S>>) -> color_eyre::Result<Vec<String>>
where
    S: QuerySupport + Send + Sync + 'static,
{
    // the raw frame, since the model keeps only the client address
    let response = shoal
        .admin(&AdminRequest {
            op: Uuid::new_v4(),
            expected_version: 0,
            kind: AdminKind::Members,
        })
        .await
        .map_err(|error| eyre!("members: {error:?}"))?;
    let frame = match response.outcome {
        Ok(AdminOutcome::Read(frame)) => frame,
        Ok(other) => return Err(eyre!("members answered {other:?}")),
        Err(error) => return Err(eyre!("members was refused: {} ({:?})", error.msg, error.code())),
    };
    Ok(seed_addresses(&frame))
}

/// The control addresses of the members a joiner may join through, out of a `Members` frame
///
/// # Arguments
///
/// * `frame` - The frame
#[must_use]
pub fn seed_addresses(frame: &Value) -> Vec<String> {
    frame["members"]
        .as_array()
        .into_iter()
        .flatten()
        // a member leaving or removed is not one to join through
        .filter(|member| member["phase"].as_str().unwrap_or("member") == "member")
        .filter_map(|member| member["record"]["control"].as_str().map(str::to_string))
        .collect()
}

/// The privileges an activation from one wire version to another makes grantable, which a bootstrap held out of the
/// inventory's grants: each whose wire version it crosses, none where it crosses none
/// ([Resolved #530](../../docs/src/appendix/resolved/seeded-grants-on-crossing.md))
///
/// # Arguments
///
/// * `from` - The wire version the cluster had activated before
/// * `to` - The wire version it has activated now
#[must_use]
pub fn crossed_privileges(from: u8, to: u8) -> shoal::shared::grants::Privileges {
    // held out before, and no longer held out now
    shoal::shared::grants::Privileges::held_below(from).without(shoal::shared::grants::Privileges::held_below(to))
}

/// The wire version an activation's grants of what a bootstrap held out are judged from: the one they were last made
/// at, or the one active before the activation where that is lower or no record says
/// ([Resolved #419](../../docs/src/appendix/resolved/scan-regrant-on-activate.md),
/// [Resolved #530](../../docs/src/appendix/resolved/seeded-grants-on-crossing.md))
///
/// # Arguments
///
/// * `seeded_through` - The wire they were last made at, as the cluster record keeps it, 0 for a bootstrap that has
///   not made them yet, and none in a record written before item 530
/// * `activated_before` - The wire active before the activation
#[must_use]
pub fn grants_from(seeded_through: Option<u8>, activated_before: u8) -> u8 {
    // the lower of the two, so nothing owed is skipped
    seeded_through.map_or(activated_before, |seeded| seeded.min(activated_before))
}

#[cfg(test)]
mod tests {


    /// An activation grants the inventory's `scan`, `critical` and `standard` only where it crosses each one's wire
    /// version, so a revoke made since is never undone by an activation that crosses none of them
    /// ([Resolved #530](../../docs/src/appendix/resolved/seeded-grants-on-crossing.md))
    #[test]
    fn an_activation_grants_only_what_it_crosses() {
        use shoal::shared::grants::Privileges;
        use shoal::shared::protocol::{LEVELS_WIRE_VERSION, SCAN_WIRE_VERSION, STANDARD_GRANT_WIRE_VERSION};
        // a bootstrap's grants, and an activation across both versions
        assert_eq!(super::crossed_privileges(0, LEVELS_WIRE_VERSION), Privileges::SCAN.union(Privileges::CRITICAL));
        assert_eq!(
            super::crossed_privileges(SCAN_WIRE_VERSION - 1, LEVELS_WIRE_VERSION),
            Privileges::SCAN.union(Privileges::CRITICAL)
        );
        // one across the levels' version alone
        assert_eq!(super::crossed_privileges(SCAN_WIRE_VERSION, LEVELS_WIRE_VERSION), Privileges::CRITICAL);
        // one across the scans' version alone
        assert_eq!(super::crossed_privileges(SCAN_WIRE_VERSION - 1, SCAN_WIRE_VERSION), Privileges::SCAN);
        // one across the standard grant's version alone, and a bootstrap's across all three (Resolved #537)
        assert_eq!(super::crossed_privileges(LEVELS_WIRE_VERSION, STANDARD_GRANT_WIRE_VERSION), Privileges::STANDARD);
        assert_eq!(
            super::crossed_privileges(0, STANDARD_GRANT_WIRE_VERSION),
            Privileges::SCAN.union(Privileges::CRITICAL).union(Privileges::STANDARD)
        );
        // and an activation past every one, or none at all, grants nothing
        let newest = STANDARD_GRANT_WIRE_VERSION;
        assert_eq!(super::crossed_privileges(newest, newest + 1), Privileges::NONE);
        assert_eq!(super::crossed_privileges(LEVELS_WIRE_VERSION, LEVELS_WIRE_VERSION), Privileges::NONE);
        // a bootstrap whose grants never finished is owed them all at the next activation, one whose grants were made
        // is owed nothing until a version past them, and a record from before keeps the wire it found active
        let owed = |seeded, before| super::crossed_privileges(super::grants_from(seeded, before), LEVELS_WIRE_VERSION);
        assert_eq!(owed(Some(0), LEVELS_WIRE_VERSION), Privileges::SCAN.union(Privileges::CRITICAL));
        assert_eq!(owed(Some(LEVELS_WIRE_VERSION), LEVELS_WIRE_VERSION), Privileges::NONE);
        assert_eq!(owed(None, LEVELS_WIRE_VERSION), Privileges::NONE);
        assert_eq!(owed(None, SCAN_WIRE_VERSION), Privileges::CRITICAL);
    }

    /// An admin login carried to an event's task names its principal and never prints its password
    /// ([Resolved #209, #379](../../../docs/src/appendix/resolved/bench-catch-up-on-the-victim.md))
    #[test]
    fn an_admin_login_never_prints_its_password() {
        // a login as a deployment hands one to a bench's event
        let login = super::AdminLogin {
            principal: "admin".to_string(),
            password: "a-secret-of-the-state-dir".to_string(),
            object_congestion: Some("bbr".to_string()),
        };
        let printed = format!("{login:?}");
        // the principal and the congestion control are there, the password is not
        assert!(printed.contains("admin"), "{printed}");
        assert!(printed.contains("bbr"), "{printed}");
        assert!(!printed.contains("a-secret-of-the-state-dir"), "{printed}");
    }

    /// A deploy step asks its request again while the control group has no leader, and takes any
    /// other answer as it is (item 337)
    #[tokio::test]
    async fn a_deploy_step_rides_out_a_control_election() {
        use shoal::shared::protocol::admin::{AdminError, AdminOutcome, AdminResponse};
        use shoal::shared::protocol::error::ErrorCode;
        use std::future::ready;
        use std::time::Duration;
        // an answer from a node, with its outcome
        let node = super::NodeId::mint();
        let answer = |outcome| AdminResponse {
            node,
            topology_version: 3,
            outcome,
        };
        let no_leader = || Err(AdminError::new(ErrorCode::NotLeader, "no control leader could be reached"));
        // two answers that found no leader, then the commit
        let mut tries = 0;
        let response = super::riding_elections(Duration::from_secs(5), Duration::from_millis(1), || {
            tries += 1;
            let outcome = if tries < 3 { no_leader() } else { Ok(AdminOutcome::Applied { version: 4 }) };
            ready(Ok(answer(outcome)))
        })
        .await
        .expect("answered");
        assert_eq!(tries, 3);
        assert!(matches!(response.outcome, Ok(AdminOutcome::Applied { version: 4 })));
        // any other refusal is the caller's at once
        let mut tries = 0;
        let response = super::riding_elections(Duration::from_secs(5), Duration::from_millis(1), || {
            tries += 1;
            ready(Ok(answer(Err(AdminError::new(ErrorCode::StaleVersion, "the version moved")))))
        })
        .await
        .expect("answered");
        assert_eq!(tries, 1);
        assert!(matches!(response.outcome, Err(error) if error.code() == ErrorCode::StaleVersion));
        // and past the ride, no leader is the answer
        let mut tries = 0;
        let response = super::riding_elections(Duration::ZERO, Duration::from_millis(1), || {
            tries += 1;
            ready(Ok(answer(no_leader())))
        })
        .await
        .expect("answered");
        assert_eq!(tries, 1);
        assert!(matches!(response.outcome, Err(error) if error.code() == ErrorCode::NotLeader));
    }

    /// The script that turns a disk's write cache off parses as shell, turns it off with hdparm
    /// and a rescan rather than the sysfs knob alone, and keeps it off by a udev rule (F91)
    ///
    /// Never run here: on a host whose checkout is on a disk it would turn that disk's cache off.
    #[test]
    fn a_disks_write_cache_is_turned_off_by_hdparm_and_kept_off() {
        let script = super::write_cache_off_script(&["/hdd/pool".to_string(), "/tmp/a b".to_string()]);
        // it parses
        let parsed = std::process::Command::new("sh")
            .arg("-n")
            .arg("-c")
            .arg(&script)
            .output()
            .expect("sh");
        assert!(parsed.status.success(), "{}", String::from_utf8_lossy(&parsed.stderr));
        // the disk's own cache off, the kernel told by a rescan, and a rule for every boot
        assert!(script.contains("-W0 /dev/$disk"), "{script}");
        assert!(script.contains("/device/rescan"), "{script}");
        assert!(script.contains("/etc/udev/rules.d/61-shoal-write-cache-"), "{script}");
        assert!(!script.contains("> /sys/block/$disk/queue/write_cache"), "the sysfs knob alone lies: {script}");
        // and it acts only where the kernel calls the disk rotational
        assert!(script.contains("\"$(cat $q/rotational)\" = 1"), "{script}");
    }

    /// A unit's setting for idle connections is kept in a file of its own and applied, carries the
    /// host's value from before any Shoal unit set it, and is put back once the last unit's file is
    /// removed, run for real against a directory of its own under sh and the zsh a host may log in
    /// with; the host's own script writes through sudo where systemd reads it at boot (F113)
    #[test]
    fn idle_connections_keep_their_window_until_the_last_unit_is_removed() {
        use super::{slow_start_restore_script, slow_start_restore_script_at, slow_start_script, slow_start_script_at};
        // the host's script names the files the kernel and systemd read, through sudo
        let script = slow_start_script("shoal-lab.service", false);
        assert!(script.contains("f=/etc/sysctl.d/60-shoal-lab.conf;"), "{script}");
        assert!(script.contains("p=/proc/sys/net/ipv4/tcp_slow_start_after_idle;"), "{script}");
        assert!(script.contains("| sudo -n tee \"$f\""), "{script}");
        assert!(slow_start_restore_script("shoal-lab.service").contains("sudo -n rm -f \"$f\""));
        for shell in ["sh", "zsh"] {
            // a shell this host lacks is skipped by name
            if std::process::Command::new(shell).arg("-c").arg("true").output().is_err() {
                eprintln!("no {shell}: skipped");
                continue;
            }
            // a directory of settings and the setting's file, the host's own value 1
            let root = tempfile::tempdir().expect("a temp dir");
            let dir = root.path().join("sysctl.d");
            std::fs::create_dir(&dir).expect("the settings' dir");
            let value = root.path().join("tcp_slow_start_after_idle");
            std::fs::write(&value, "1\n").expect("the setting");
            let (dir, value) = (dir.to_str().expect("utf-8"), value.to_str().expect("utf-8"));
            let run = |script: String| -> String {
                let output = std::process::Command::new(shell).arg("-c").arg(&script).output().expect("a shell");
                assert!(output.status.success(), "{shell}: {script}: {}", String::from_utf8_lossy(&output.stderr));
                String::from_utf8(output.stdout).expect("utf-8")
            };
            let read = || std::fs::read_to_string(value).expect("the setting").trim().to_string();
            // two units turn it off: the first finds the host's 1, and the second carries it
            assert_eq!(run(slow_start_script_at(dir, value, "", "shoal-a.service", false)), "slowstart\t1\t0\n", "{shell}");
            assert_eq!(run(slow_start_script_at(dir, value, "", "shoal-b-n1.service", false)), "slowstart\t1\t0\n", "{shell}");
            let kept = std::fs::read_to_string(format!("{dir}/60-shoal-b-n1.conf")).expect("b's file");
            assert!(kept.contains("\n# before: 1\nnet.ipv4.tcp_slow_start_after_idle = 0\n"), "{shell}: {kept}");
            // a unit deployed again keeps the host's own, never its own last value
            assert_eq!(run(slow_start_script_at(dir, value, "", "shoal-a.service", false)), "slowstart\t1\t0\n", "{shell}");
            // the first removed leaves the second's setting in force
            assert_eq!(run(slow_start_restore_script_at(dir, value, "", "shoal-a.service")), "", "{shell}");
            assert_eq!(read(), "0", "{shell}");
            // and the last puts the host's own back
            assert_eq!(run(slow_start_restore_script_at(dir, value, "", "shoal-b-n1.service")), "slowstart\tback\t1\n", "{shell}");
            assert_eq!(read(), "1", "{shell}");
            // a unit that wrote nothing has nothing to put back, and nothing is left
            assert_eq!(run(slow_start_restore_script_at(dir, value, "", "shoal-c.service")), "", "{shell}");
            assert_eq!(std::fs::read_dir(dir).expect("the settings' dir").count(), 0, "{shell}");
            // and one set on leaves the window to restart, its file saying so
            assert_eq!(run(slow_start_script_at(dir, value, "", "shoal-a.service", true)), "slowstart\t1\t1\n", "{shell}");
            assert_eq!(run(slow_start_restore_script_at(dir, value, "", "shoal-a.service")), "slowstart\tback\t1\n", "{shell}");
        }
    }

    /// The name a pre-F63 cluster's units run is read off `ExecStart`, through the sed the
    /// script really runs
    #[test]
    fn a_units_program_is_read_off_its_exec_start() {
        use std::io::Write;
        // the script, run against a unit as `systemctl cat` prints one, stands in for ssh
        let unit = "# /etc/systemd/system/shoal-lab.service\n[Service]\nUser=shoal\nExecStart=/opt/shoal-deploy/lab/bin/shoal-node serve --conf /opt/shoal-deploy/lab/shoal.yml\nRestart=on-failure\n";
        let script = super::unit_program_script("shoal-lab.service")
            .replace("systemctl cat shoal-lab.service", "cat");
        let mut child = std::process::Command::new("sh")
            .arg("-c")
            .arg(&script)
            .stdin(std::process::Stdio::piped())
            .stdout(std::process::Stdio::piped())
            .spawn()
            .expect("sh");
        child
            .stdin
            .take()
            .expect("a piped stdin")
            .write_all(unit.as_bytes())
            .expect("written");
        let output = child.wait_with_output().expect("sh ran");
        let printed = String::from_utf8_lossy(&output.stdout).into_owned();
        assert_eq!(printed.trim(), "/opt/shoal-deploy/lab/bin/shoal-node");
        assert_eq!(super::unit_program(&printed).as_deref(), Some("shoal-node"));
        // a unit that names nothing is nothing
        assert_eq!(super::unit_program("\n"), None);
    }

    /// A storage root that cannot itself be removed is emptied, and the command still succeeds (item 157)
    ///
    /// A root that is a mount point empties under `rm -rf` and then fails its own removal, which
    /// stopped `destroy` half way. A root whose parent is read-only fails the same way, so
    /// it stands in for the mount point here.
    #[test]
    fn a_root_that_cannot_be_removed_is_emptied() {
        let temp = tempfile::tempdir().expect("a temp dir");
        let plain = temp.path().join("plain");
        let pinned = temp.path().join("parent").join("pinned");
        let missing = temp.path().join("missing");
        for root in [&plain, &pinned] {
            std::fs::create_dir_all(root.join("wal")).expect("a root");
            std::fs::write(root.join("wal").join("1.wal"), b"x").expect("a file");
        }
        // the pinned root's parent cannot lose an entry, as a mount point's cannot
        let parent = temp.path().join("parent");
        let mut perms = std::fs::metadata(&parent).expect("meta").permissions();
        std::os::unix::fs::PermissionsExt::set_mode(&mut perms, 0o555);
        std::fs::set_permissions(&parent, perms).expect("read only");
        let roots: Vec<String> = [&plain, &pinned, &missing]
            .iter()
            .map(|root| root.display().to_string())
            .collect();
        // the command as it runs on a host, without the sudo a test cannot use
        let command = super::remove_roots(&roots).replace("sudo -n ", "");
        let status = std::process::Command::new("sh")
            .arg("-c")
            .arg(format!("{command}"))
            .status()
            .expect("a shell");
        // put the parent back so the temp dir can be cleaned up
        let mut perms = std::fs::metadata(&parent).expect("meta").permissions();
        std::os::unix::fs::PermissionsExt::set_mode(&mut perms, 0o755);
        std::fs::set_permissions(&parent, perms).expect("writable");
        assert!(status.success(), "{command}");
        assert!(!plain.exists(), "a plain root was not removed");
        assert!(pinned.exists(), "the pinned root itself stays for its mount");
        assert_eq!(std::fs::read_dir(&pinned).expect("the root").count(), 0, "the pinned root was not emptied");
    }

    /// A followed record's failed groups are read out of it, so the command fails with them (item 154)
    ///
    /// On the lab a restore whose group failed was reported "done" and the command succeeded; a
    /// read of the dataset afterwards found 66,191 movies missing
    /// ([Resolved #154](../../../docs/src/appendix/resolved/admin-hides-failed-groups.md)).
    #[test]
    fn a_followed_records_failed_groups_are_read_out() {
        let lines = vec![
            "following 1: done".to_string(),
            "  17 Done {\"Restored\":{\"records\":3}}".to_string(),
            "  15 Done {\"Failed\":{\"reason\":\"a peer reset the connection\"}}".to_string(),
        ];
        assert_eq!(
            super::failed_lines(&lines),
            vec!["15 Done {\"Failed\":{\"reason\":\"a peer reset the connection\"}}"]
        );
        // a record with no failure has none, whatever else it says
        assert!(super::failed_lines(&lines[..2]).is_empty());
        // a plan's set that failed and then moved is not a failure; one that never moved is
        // ([Resolved #177](../../../docs/src/appendix/resolved/blocked-plan-retry.md))
        let plan = vec![
            "  tablet 1 a -> b {\"Failed\":{\"reason\":\"did not catch up\"}}".to_string(),
            "  tablet 2 a -> b {\"Failed\":{\"reason\":\"did not catch up\"}}".to_string(),
            "  tablet 1 a -> b Moved".to_string(),
        ];
        assert_eq!(
            super::failed_lines(&plan),
            vec!["tablet 2 a -> b {\"Failed\":{\"reason\":\"did not catch up\"}}"]
        );
    }
    use super::*;
    use crate::cluster::model::MemberRow;

    /// A member row that is up or not
    ///
    /// # Arguments
    ///
    /// * `node` - The node
    /// * `health` - Its health
    fn row(node: NodeId, health: &str) -> MemberRow {
        MemberRow {
            node: node.to_string(),
            role: "voter".to_string(),
            health: health.to_string(),
            phase: "member".to_string(),
            incarnation: 1,
            grace_remaining_ms: None,
            weight: 1,
            free_bytes: None,
            roots: Vec::new(),
            devices: Vec::new(),
            held_bytes: None,
            wire_max: 5,
            schema_id: 0,
            schema_lineage: Vec::new(),
            client: String::new(),
            host: None,
            rack: None,
            zone: None,
        }
    }

    /// The members are ready only when every node named is up and the voters are there
    #[test]
    fn members_are_ready_when_every_node_is_up_and_voting() {
        let (a, b) = (NodeId::mint(), NodeId::mint());
        let mut model = ClusterModel {
            members: vec![row(a, "up"), row(b, "joining")],
            voters: 1,
            ..ClusterModel::default()
        };
        // one up node of a one voter group is enough for the bootstrapper alone
        assert!(members_ready(&model, &[a], 1));
        // a joining node is not up
        assert!(!members_ready(&model, &[a, b], 1));
        // an up node without its voter is not ready either
        model.members[1].health = "up".to_string();
        assert!(!members_ready(&model, &[a, b], 2));
        model.voters = 2;
        assert!(members_ready(&model, &[a, b], 2));
        // a node the cluster has never heard of is not up
        assert!(!members_ready(&model, &[a, b, NodeId::mint()], 2));
    }

    /// A joiner joins through every placeable member's committed control address
    #[test]
    fn seeds_are_the_placeable_members_control_addresses() {
        let frame = shoal::serde_json::json!({"members": [
            {"phase": "member", "record": {"control": "10.0.0.1:12002"}},
            {"record": {"control": "10.0.0.2:12002"}},
            {"phase": "leaving", "record": {"control": "10.0.0.3:12002"}},
            {"phase": "member", "record": {}},
        ]});
        assert_eq!(seed_addresses(&frame), vec!["10.0.0.1:12002", "10.0.0.2:12002"]);
    }

    /// The deployment names each node it placed by the id its claim reported, and a record
    /// whose id does not parse names nothing
    #[test]
    fn record_names_are_keyed_by_the_claimed_ids() {
        use super::{record_names, ClusterRecord, NodeRecord};
        use shoal::shared::identity::NodeId;
        // two nodes with ids, and one whose id was never read
        let id = "aaaaaaaa-1111-1111-1111-111111111111";
        let mut record = ClusterRecord::default();
        let node = |node: &str| NodeRecord {
            node: node.to_string(),
            address: "10.0.0.1".to_string(),
            target: "host".to_string(),
        };
        record.nodes.insert("hyperion".to_string(), node(id));
        record.nodes.insert("titan".to_string(), node("not an id"));
        let names = record_names(&record);
        assert_eq!(names.len(), 1);
        let key = NodeId(uuid::Uuid::parse_str(id).unwrap());
        assert_eq!(names.get(&key).map(String::as_str), Some("hyperion"));
    }
}
