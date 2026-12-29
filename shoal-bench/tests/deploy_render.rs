//! What `shoaladm` writes is a configuration the engine starts from
//!
//! shoaladm links the client half alone, so the `shoal.yml` it renders is a mirror of `Conf`
//! rather than a `Conf` ([F51](../../docs/src/features/cluster-deployment.md)). This is the test
//! that keeps the mirror honest: a bootstrap file and a join file rendered by the deployment are
//! parsed by the engine's own loader and validated by its own cluster check, the node program's
//! `claim` is run on the bootstrap file, a leaf is issued for the id it printed, and the node is
//! started from exactly those files and initialized through the admin credential they carry -
//! everything `bootstrap` does on a host, without the ssh.

use shoal::server::conf::IoWorkerCpus;
use shoal::shared::identity::NodeId;
use shoal::shared::protocol::admin::{AdminKind, AdminOutcome, AdminRequest};
use shoal::Conf;
use shoal_bench::workloads::schema::{Bench, BenchClient};
use shoaladm::deploy::inventory::{Inventory, IoWorkerCpus as InventoryIoWorkers, IoWorkerPolicy};
use shoaladm::deploy::pki::Authority;
use shoaladm::deploy::render::{self, Entry, Layout};
use std::sync::Arc;
use std::time::{Duration, Instant};

/// The client port this test's node listens on, under the ephemeral range
const CLIENT_PORT: u16 = 23110;

/// The client port the plaintext node listens on, clear of the first node's three
const PLAINTEXT_PORT: u16 = 23120;

/// The admin password the files are rendered with
const PASSWORD: &str = "deploy-render-test";

/// The passwords the files are rendered with: the admin's, and the inventory's one user's
fn passwords() -> render::Passwords {
    let mut passwords = render::Passwords::admin_only(PASSWORD);
    passwords
        .users
        .insert("reader".to_string(), "reader-password".to_string());
    passwords
}

/// Build an inventory whose remote directory is a local one
///
/// # Arguments
///
/// * `dir` - The directory standing in for the remote one
fn inventory(dir: &std::path::Path) -> Inventory {
    inventory_at(dir, CLIENT_PORT, "")
}

/// Build an inventory whose remote directory is a local one, its nodes listening from a client
/// port, with deployment-wide keys of its own
///
/// # Arguments
///
/// * `dir` - The directory standing in for the remote one
/// * `client` - The client port, the peer and control ports after it
/// * `extra` - Lines of the inventory's own, each ending in a newline
fn inventory_at(dir: &std::path::Path, client: u16, extra: &str) -> Inventory {
    // this test binary stands in for the server program, which the inventory only checks is an executable file
    let server = std::env::current_exe().expect("the test binary");
    let yaml = format!(
        "name: render\nserver: {server}\nremote_dir: {dir}\nreplication_factor: 1\ncontrol_voters: 1\nretire_after: 15s\nauto_remove_after: 2m\nfailover: 1500ms\n{extra}\
         replication: {{retained_entries: 5000, retained_bytes: 32MiB, snapshot_timeout: 10m}}\n\
         ports: {{client: {client}, peer: {peer}, control: {control}}}\n\
         resources: {{cores: 1, memory: 512Mi, control_core_shared: true}}\n\
         nodes:\n  - {{name: a, address: 127.0.0.1}}\n  - {{name: b, address: 127.0.0.2}}\n\
         bootstrap: [a]\n\
         users: [reader]\n\
         grants: {{reader: {{tables: {{Item: [read], '*': read}}}}}}\n",
        server = server.display(),
        dir = dir.display(),
        peer = client + 1,
        control = client + 2,
    );
    let inventory: Inventory = serde_yaml::from_str(&yaml).expect("an inventory");
    inventory.validate().expect("a valid inventory");
    inventory
}

/// Load a rendered file the way the node program does, and run the engine's cluster check
///
/// # Arguments
///
/// * `path` - The rendered file
fn load(path: &std::path::Path) -> Conf {
    // the engine's own loader, which refuses unknown keys in every section rendered
    let conf = Conf::from_file(path.to_str().expect("a utf-8 path")).expect("a Conf");
    // and its own cluster validation, which loads the tls files as a start would
    let cluster = conf.cluster.as_ref().expect("a cluster block");
    cluster
        .validate(&conf.networking.interface, conf.networking.max_frame_bytes)
        .expect("a valid cluster block");
    conf
}

/// A rendered bootstrap file claims, starts and initializes; a rendered join file validates
#[test]
fn a_rendered_node_claims_starts_and_initializes() {
    // a directory under target/, since the storage path has to take direct io
    let root = tempfile::tempdir_in(env!("CARGO_TARGET_TMPDIR")).expect("a temp dir");
    let inventory = inventory(root.path());
    let layout = Layout {
        dir: inventory.remote_dir(),
    };
    std::fs::create_dir_all(layout.tls()).expect("a tls dir");
    let a = inventory.node("a").expect("node a");
    let b = inventory.node("b").expect("node b");
    // the bootstrap file, written where the deployment writes it
    let conf_path = std::path::PathBuf::from(layout.conf());
    let first = render::render(&inventory, &a, &Entry::Bootstrap, &passwords()).expect("a file");
    std::fs::write(&conf_path, first).expect("the file");
    // claim it before any certificate exists, as a deployment does
    let raw = Conf::from_file(conf_path.to_str().unwrap()).expect("a Conf");
    let claimed = shoal::server::node::claim(&raw).expect("a claim");
    assert!(claimed.cluster.is_some(), "a bootstrap claim mints the cluster");
    // a second claim of the same directory is the same node
    assert_eq!(shoal::server::node::claim(&raw).expect("a claim"), claimed);
    // issue the leaf naming it, and the files the engine will load
    let authority = Authority::mint(&inventory.name).expect("an authority");
    let leaf = authority
        .issue(&claimed.node.to_string(), &a.name, a.address)
        .expect("a leaf");
    std::fs::write(layout.cert(), &leaf.cert).unwrap();
    std::fs::write(layout.key(), &leaf.key).unwrap();
    std::fs::write(layout.ca(), authority.cert_pem()).unwrap();
    // the engine accepts the file whole, tls included
    let conf = load(&conf_path);
    assert!(conf.auth.required);
    // the inventory's user is accepted beside the admin, and its grants reach the section the
    // bootstrap seeds the cluster's grants from (F77)
    let store = conf.auth.store().expect("a credential store");
    assert!(store.lookup("reader").1, "the inventory's user was not rendered");
    assert_eq!(
        conf.auth.grants.on_table("reader", "Item"),
        shoal::shared::grants::Privileges::READ
    );
    assert_eq!(
        conf.auth.grants.on_table("reader", "Event"),
        shoal::shared::grants::Privileges::READ
    );
    // the one move setting an inventory can name reaches the engine
    assert_eq!(
        conf.cluster.as_ref().unwrap().migration.retire_after.duration(),
        Duration::from_secs(15)
    );
    // and the grace a down member is removed after, which the bootstrapper commits (F93)
    assert_eq!(
        conf.cluster
            .as_ref()
            .unwrap()
            .auto_remove_after
            .as_ref()
            .map(|grace| grace.duration()),
        Some(std::time::Duration::from_secs(120))
    );
    // the failover base the inventory names reaches the cluster block the engine reads
    assert_eq!(
        conf.cluster.as_ref().unwrap().primary_failover_after.duration(),
        std::time::Duration::from_millis(1500)
    );
    // and the retention and snapshot deadline it names reach the replication block
    let replication = &conf.cluster.as_ref().unwrap().replication;
    assert_eq!(replication.retained_entries, 5_000);
    assert_eq!(replication.retained_bytes, 32 * 1024 * 1024);
    assert_eq!(replication.snapshot_timeout.duration(), Duration::from_secs(600));
    // a join file for the second node validates too, against the same authority
    let second = render::render(
        &inventory,
        &b,
        &Entry::Join(vec![a.control_addr(&inventory.ports)]),
        &passwords(),
    )
    .expect("a file");
    let join_path = root.path().join("join.yml");
    std::fs::write(&join_path, second).unwrap();
    let join = load(&join_path);
    let cluster = join.cluster.as_ref().unwrap();
    assert!(!cluster.bootstrap);
    assert_eq!(cluster.seeds, vec![format!("127.0.0.1:{}", CLIENT_PORT + 2)]);
    // the node starts from the file as the node the claim named
    let mut pool = shoal::ShoalPool::<Bench>::start(conf).expect("a started node");
    pool.ready(Duration::from_secs(60)).expect("a ready node");
    assert_eq!(pool.identity().node, claimed.node);
    // and the admin credential the file carries is one the deployment can initialize with
    let runtime = tokio::runtime::Runtime::new().expect("a runtime");
    runtime.block_on(initialize(claimed.node, CLIENT_PORT));
    pool.exit().expect("a clean exit");
}

/// A deployment whose peer lanes are plaintext renders no `cluster.tls`, and its node claims,
/// starts and initializes with no certificate anywhere ([F103](../../docs/src/features/plaintext-peer-lanes.md))
#[test]
fn a_rendered_plaintext_node_starts_without_certificates() {
    // a directory under target/, since the storage path has to take direct io
    let root = tempfile::tempdir_in(env!("CARGO_TARGET_TMPDIR")).expect("a temp dir");
    let inventory = inventory_at(root.path(), PLAINTEXT_PORT, "plaintext_lanes: true\n");
    let layout = Layout {
        dir: inventory.remote_dir(),
    };
    std::fs::create_dir_all(&layout.dir).expect("the node's dir");
    let a = inventory.node("a").expect("node a");
    // the bootstrap file names no tls section
    let conf_path = std::path::PathBuf::from(layout.conf());
    let first = render::render(&inventory, &a, &Entry::Bootstrap, &passwords()).expect("a file");
    let parsed: serde_yaml::Value = serde_yaml::from_str(&first).expect("yaml");
    assert!(parsed["cluster"].get("tls").is_none(), "{first}");
    std::fs::write(&conf_path, first).expect("the file");
    // claimed, then loaded and validated as a start would, with no certificate anywhere
    let raw = Conf::from_file(conf_path.to_str().unwrap()).expect("a Conf");
    let claimed = shoal::server::node::claim(&raw).expect("a claim");
    let conf = load(&conf_path);
    assert!(conf.cluster.as_ref().unwrap().tls.is_none());
    // and the node starts from the file and initializes, as a node of mutual TLS does
    let mut pool = shoal::ShoalPool::<Bench>::start(conf).expect("a started node");
    pool.ready(Duration::from_secs(60)).expect("a ready node");
    assert_eq!(pool.identity().node, claimed.node);
    let runtime = tokio::runtime::Runtime::new().expect("a runtime");
    runtime.block_on(initialize(claimed.node, PLAINTEXT_PORT));
    pool.exit().expect("a clean exit");
}

/// A deployment's congestion control for objects reaches the engine as the inventory named it, in
/// the client's section and the transport's: each host's own unless named, null too, and a name as
/// named, read by the loader a node starts with (F112, F113)
#[test]
fn a_rendered_object_congestion_reaches_the_engine() {
    // a directory under target/, beside the other rows' roots
    let root = tempfile::tempdir_in(env!("CARGO_TARGET_TMPDIR")).expect("a temp dir");
    for (at, (extra, named)) in [
        ("plaintext_lanes: true\n", None),
        ("plaintext_lanes: true\nobject_congestion: null\n", None),
        ("plaintext_lanes: true\nobject_congestion: reno\n", Some("reno")),
    ]
    .into_iter()
    .enumerate()
    {
        // the plaintext lanes need no certificate, which this row has no use for
        let inventory = inventory_at(&root.path().join(format!("case-{at}")), CLIENT_PORT, extra);
        let layout = Layout {
            dir: inventory.remote_dir(),
        };
        std::fs::create_dir_all(&layout.dir).expect("the node's dir");
        let a = inventory.node("a").expect("node a");
        let conf_path = std::path::PathBuf::from(layout.conf());
        let file = render::render(&inventory, &a, &Entry::Bootstrap, &passwords()).expect("a file");
        std::fs::write(&conf_path, file).expect("the file");
        // both sections as the inventory named them, through the engine's own loader
        let conf = load(&conf_path);
        assert_eq!(conf.networking.object_congestion.as_deref(), named, "{extra}");
        let cluster = conf.cluster.as_ref().expect("a cluster block");
        assert_eq!(cluster.transport.object_congestion.as_deref(), named, "{extra}");
    }
}

/// A deployment's scan and level settings reach the engine as the inventory named them, read by the
/// loader a node starts with, and a key the engine does not read is refused there by name (F116, F119,
/// [F175](../../docs/src/features/latency-levels-at-a-device.md))
#[test]
fn a_rendered_scans_section_reaches_the_engine() {
    // a directory under target/, beside the other rows' roots
    let root = tempfile::tempdir_in(env!("CARGO_TARGET_TMPDIR")).expect("a temp dir");
    // the plaintext lanes need no certificate, which this row has no use for
    let extra = "plaintext_lanes: true\nscans: {pages_in_flight: 4}\nlevels: {bulk: {hold: 2ms, disk: {ceiling: 32MiB, trickle: 1MiB}}}\n";
    let inventory = inventory_at(&root.path().join("named"), CLIENT_PORT, extra);
    let layout = Layout {
        dir: inventory.remote_dir(),
    };
    std::fs::create_dir_all(&layout.dir).expect("the node's dir");
    let a = inventory.node("a").expect("node a");
    let conf_path = std::path::PathBuf::from(layout.conf());
    let file = render::render(&inventory, &a, &Entry::Bootstrap, &passwords()).expect("a file");
    std::fs::write(&conf_path, file).expect("the file");
    // the pages and the Bulk pace as named, and the rest the engine's own (F175)
    let conf = load(&conf_path);
    assert_eq!(conf.levels.bulk.disk.ceiling, 32 << 20);
    assert_eq!(conf.levels.bulk.disk.trickle, 1 << 20);
    assert_eq!(conf.levels.bulk.hold.0, std::time::Duration::from_millis(2));
    assert_eq!(conf.scans.pages_in_flight, 4);
    assert!(conf.scans.enabled);
    // a key the engine does not read is the start's refusal, not a setting quietly dropped
    let inventory = inventory_at(
        &root.path().join("typo"),
        CLIENT_PORT,
        "plaintext_lanes: true\nscans: {cieling: 32MiB}\n",
    );
    let layout = Layout {
        dir: inventory.remote_dir(),
    };
    std::fs::create_dir_all(&layout.dir).expect("the node's dir");
    let a = inventory.node("a").expect("node a");
    let conf_path = std::path::PathBuf::from(layout.conf());
    let file = render::render(&inventory, &a, &Entry::Bootstrap, &passwords()).expect("a file");
    std::fs::write(&conf_path, file).expect("the file");
    let refused = Conf::from_file(conf_path.to_str().expect("a utf-8 path"))
        .expect_err("a misspelt scan setting was accepted");
    assert!(format!("{refused:?}").contains("cieling"), "{refused:?}");
}

/// A deployment's io_uring worker cpus reach the engine as the inventory named them, a policy's
/// word and a list alike, and the engine's own default where none is named (F139)
#[test]
fn a_rendered_io_worker_setting_reaches_the_engine() {
    // a directory under target/, beside the other rows' roots
    let root = tempfile::tempdir_in(env!("CARGO_TARGET_TMPDIR")).expect("a temp dir");
    for (name, setting, engine) in [
        ("none", None, IoWorkerCpus::default()),
        (
            "control",
            Some(InventoryIoWorkers::Policy(IoWorkerPolicy::Control)),
            IoWorkerCpus::Control,
        ),
        (
            "spare",
            Some(InventoryIoWorkers::Policy(IoWorkerPolicy::Spare)),
            IoWorkerCpus::Spare,
        ),
        (
            "named",
            Some(InventoryIoWorkers::Cpus(vec![1, 7])),
            IoWorkerCpus::Cpus(vec![1, 7]),
        ),
    ] {
        // the plaintext lanes need no certificate, which this row has no use for
        let mut inventory = inventory_at(
            &root.path().join(name),
            CLIENT_PORT,
            "plaintext_lanes: true\n",
        );
        inventory.resources.io_worker_cpus = setting;
        let layout = Layout {
            dir: inventory.remote_dir(),
        };
        std::fs::create_dir_all(&layout.dir).expect("the node's dir");
        let a = inventory.node("a").expect("node a");
        let conf_path = std::path::PathBuf::from(layout.conf());
        let file = render::render(&inventory, &a, &Entry::Bootstrap, &passwords()).expect("a file");
        std::fs::write(&conf_path, file).expect("the file");
        // the engine's loader reads what the inventory named
        let conf = load(&conf_path);
        assert_eq!(conf.resources.io_worker_cpus, engine, "{name}");
    }
}

/// Connect as the rendered admin, wait for the node, initialize it and wait for writes
///
/// # Arguments
///
/// * `node` - The node the claim named
/// * `client` - The node's client port
async fn initialize(node: NodeId, client: u16) {
    // the credential the rendered file derived from the password
    let options = shoal::client::ClientOptions::new().credentials(
        shoal::shared::auth::Credentials::scram("admin".to_string(), PASSWORD.to_string()),
    );
    let shoal = Arc::new(
        shoal::Shoal::<BenchClient>::with_options(format!("127.0.0.1:{client}"), options)
            .await
            .expect("an admin connection"),
    );
    // the member up and voting, as the deployment waits for it
    let deadline = Instant::now() + Duration::from_secs(60);
    let model = loop {
        let model = shoaladm::cluster::poll(&shoal).await.expect("a poll");
        if shoaladm::deploy::ops::members_ready(&model, &[node], 1) {
            break model;
        }
        assert!(Instant::now() < deadline, "the node never came up: {model:?}");
        tokio::time::sleep(Duration::from_millis(200)).await;
    };
    // an initialize the rendered admin is allowed to send
    let response = shoal
        .admin(&AdminRequest {
            op: uuid::Uuid::new_v4(),
            expected_version: model.version,
            kind: AdminKind::Initialize { nodes: vec![node] },
        })
        .await
        .expect("an admin answer");
    assert!(
        matches!(response.outcome, Ok(AdminOutcome::Applied { .. })),
        "{:?}",
        response.outcome
    );
    // and default writes admitted afterwards
    loop {
        let model = shoaladm::cluster::poll(&shoal).await.expect("a poll");
        if model.default_writes == "admitted" {
            break;
        }
        assert!(
            Instant::now() < deadline,
            "writes were never admitted: {}",
            model.default_writes
        );
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
}

/// A group splitting a node's logs from its archives renders the roots the engine claims
///
/// The deployment creates, wipes and destroys the roots `Node::storage` names, and preflight
/// looks for a marker in each, so they have to be exactly the roots the engine locks and marks
/// ([F53](../../docs/src/features/inventory-wizard.md)).
#[test]
fn a_group_split_renders_the_roots_the_engine_claims() {
    // a directory under target/, since the storage paths have to take direct io
    let root = tempfile::tempdir_in(env!("CARGO_TARGET_TMPDIR")).expect("a temp dir");
    // the remote directory beside the roots and the device, since destroy deletes it whole and a
    // device inside it is refused (F85)
    let base = inventory(&root.path().join("deploy"));
    // the same deployment with a group whose nodes keep logs and archives apart
    let fast = root.path().join("fast");
    let bulk = root.path().join("bulk");
    let pool = root.path().join("pool");
    let mut inventory = base.clone();
    inventory.groups.insert(
        "split".to_string(),
        shoaladm::deploy::inventory::GroupSpec {
            resources: None,
            storage: Some(shoaladm::deploy::inventory::StorageSpec {
                latency: Some(fast.display().to_string()),
                throughput: Some(format!("{}/", bulk.display())),
                // the kernel's word on each root's device, as an inventory that names no media leaves it
                ..Default::default()
            }),
            // the WAL commit delay belongs to the device, so a group sets it (O61)
            wal_commit_delay: Some("3ms".to_string()),
            // and so does a share of the leads, which is what the machine can commit (F58)
            lead_weight: Some(2),
            // and the host its nodes stand on, as blades of one chassis share one (F81), with the
            // rack and zone the chassis stands in (F83)
            failure_domains: Some(
                shoal::shared::domains::FailureDomains::host("chassis-1")
                    .rack("rack-4")
                    .zone("hall-a"),
            ),
            // and the cpu its program is built for (F63)
            target_cpu: None,
            // and the device its pool's chunks are kept on, a disk of its own (F85)
            devices: Some(vec![shoal::shared::devices::DeviceSpec::new(&pool, "ssd").slices(2)]),
        },
    );
    // a node with a device names the cpu its object executor runs on
    inventory.resources.object_cpus = vec![1];
    // and the deployment serves its strong reads inside their leaders' leases, beside the
    // retention its replication block already names (F100)
    inventory.replication.get_or_insert_with(Default::default).lease_reads = Some(true);
    // and writes its WALs into segments written ahead, every shard on a device sharing a flush (F138)
    inventory.replication.get_or_insert_with(Default::default).wal_mode = Some("shared".to_string());
    inventory.nodes[0].group = Some("split".to_string());
    inventory.validate().expect("a valid inventory");
    let a = inventory.node("a").expect("node a");
    // the rendered file, loaded by the engine's own loader
    let layout = Layout {
        dir: inventory.remote_dir(),
    };
    std::fs::create_dir_all(&layout.dir).expect("a remote dir");
    let conf_path = std::path::PathBuf::from(layout.conf());
    let file = render::render(&inventory, &a, &Entry::Bootstrap, &passwords()).expect("a file");
    std::fs::write(&conf_path, file).expect("the file");
    let conf = Conf::from_file(conf_path.to_str().unwrap()).expect("a Conf");
    // the engine's roots are the deployment's, in the same order
    let roots: Vec<String> = conf
        .storage
        .roots()
        .iter()
        .map(|path| path.display().to_string())
        .collect();
    assert_eq!(roots, a.storage.roots());
    assert_eq!(roots, vec![fast.display().to_string(), bulk.display().to_string()]);
    // and the group's WAL commit delay reached the engine as the duration it named
    let cluster = conf.cluster.as_ref().expect("a cluster block");
    assert_eq!(
        cluster.replication.wal_commit_delay.duration(),
        std::time::Duration::from_millis(3)
    );
    // the group's lead weight reached the engine too
    assert_eq!(cluster.lead_weight, Some(2));
    // and the deployment's lease reads (F100)
    assert!(cluster.replication.lease_reads);
    // and its WAL mode, read by the engine's own name for it (F138)
    assert_eq!(cluster.replication.wal_mode, shoal::server::wal::WalMode::Shared);
    // and its host, rack and zone, which the engine validated with the rest of the block (F81,
    // F83)
    assert_eq!(
        cluster.failure_domains,
        shoal::shared::domains::FailureDomains::host("chassis-1")
            .rack("rack-4")
            .zone("hall-a")
    );
    // and its device and object cpu, which the engine read past its refusal of an unknown key (F85)
    assert_eq!(
        conf.storage.devices,
        vec![shoal::shared::devices::DeviceSpec::new(&pool, "ssd").slices(2)]
    );
    assert_eq!(conf.resources.object_cpus, vec![1]);
    // a node of no group renders none, which the engine reads as its default of zero
    let b = inventory.node("b").expect("node b");
    assert_eq!(b.wal_commit_delay, None);
    assert_eq!(b.lead_weight, None);
    // and stands on the host its name names, in no rack or zone
    assert_eq!(
        b.failure_domains,
        shoal::shared::domains::FailureDomains::host("b")
    );
    // and a delay past the engine's 10ms is refused before anything is rendered
    let mut slow = inventory.clone();
    slow.groups.get_mut("split").expect("the group").wal_commit_delay = Some("20ms".to_string());
    let refused = slow.validate().expect_err("20ms is refused");
    assert!(refused.to_string().contains("at most 10ms"), "{refused}");
    // a claim marks every root, the primary and its mirrors, which is what preflight finds on
    // a node that was claimed and never started; the first start is held to all of them
    // (Resolved #46). A device is a disk mounted where it is named, so it is there before the
    // claim, and read as XFS since the repository's directories are on btrfs (F85)
    std::fs::create_dir_all(&pool).expect("the device's directory");
    shoal::server::devices::probe::set_override(Some(shoal::server::devices::probe::ProbeOverride {
        filesystem: Some("xfs".to_string()),
        ..Default::default()
    }));
    shoal::server::node::claim(&conf).expect("a claim");
    for root in a.storage.roots() {
        assert!(
            std::path::Path::new(&root).join("shoal-meta.json").is_file(),
            "{root} holds no marker after a claim"
        );
    }
    // and the device its own, with a marker a slice
    assert!(pool.join("shoal-device.json").is_file(), "the device holds no marker after a claim");
    for slice in ["slice-0", "slice-1"] {
        assert!(pool.join(slice).join("shoal-slice.json").is_file(), "{slice} holds no marker");
    }
}
