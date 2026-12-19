//! The systemd unit a deployed node runs as
//!
//! A system unit rather than a process held by an ssh session: it outlives the deployment,
//! comes back after a reboot, logs to the journal, and is stopped with the SIGTERM the node
//! program's `serve` answers by exiting its pool cleanly.

use super::inventory::{Inventory, Node};
use super::render::Layout;

/// How long a node's allocator waits after a page of its memory empties before it hands the page
/// back to the kernel, in milliseconds: mimalloc's `purge_delay`, read from the node's environment
/// as it starts ([item 353](../../../docs/src/appendix/resolved/capture-allocations.md))
///
/// A purge is an `madvise` that waits for every other cpu to flush its TLB, run inside whichever of
/// a shard's steps frees or allocates next: at mimalloc's 10 ms, about half of a scan's captures past
/// 100 µs on the lab's Zen1 hosts (2026-11-02). Ten times rarer here, and still under one of a
/// node's 250 ms memory checks, so memory an eviction frees leaves the resident set by the next check,
/// which judges the node's budget on it
/// ([Resolved #149](../../../docs/src/appendix/resolved/node-memory-budget.md)). Never purging, which
/// the lab ran to find this, would leave a node past its budget unable to evict its way back.
pub const ALLOCATOR_PURGE_DELAY_MS: u32 = 100;

/// How many of a thread's slow-path allocations a node's allocator makes between two collections of
/// that thread's whole heap: mimalloc's `generic_collect`, read from the node's environment as it
/// starts ([O194](../../../docs/src/appendix/optimizations.md))
///
/// mimalloc runs `mi_heap_collect` from its slow path every 10,000 such allocations by default, and
/// the collection visits every page the thread's heap holds, inside whichever of a shard's polls
/// allocated: on a loaded shard in process on europa some thirty a second, about 600 µs each and up to
/// 3.8 ms (2026-11-20). mimalloc clamps the option to 1,000,000, a hundred times rarer, which left
/// a shard 21 or 22 collections in a run of a minute. A thread still frees a page it emptied itself as
/// it empties; what waits longer is a block another thread freed, until the next collection or an
/// allocation that scans its size's queue, measured on each node's resident set and evictions beside
/// the lab's cell before every node took it.
pub const ALLOCATOR_GENERIC_COLLECT: u32 = 1_000_000;

/// How much of a thread's time its allocator may spend handing freed pages back to the kernel in one
/// go, in microseconds: the purge budget of Shoal's fork of mimalloc, `MIMALLOC_PURGE_BUDGET`, read
/// from the node's environment as it starts
/// ([O219](../../../docs/src/appendix/optimizations.md#o219-a-threads-purge-spends-from-a-budget))
///
/// mimalloc returns every expired range of a due segment at once, inside whichever of a shard's
/// steps frees or allocates next: on the lab's cell 9 to 58 runs of returns past 500 µs a shard's
/// side-round, the longest 1.2 to 5.7 ms. Spent from a budget renewed at a quarter of the thread's
/// time, a return is one piece of at most 2 MiB and what the budget could not pay stays owed, paid a
/// piece a poll by a shard that finds its node past its memory before it evicts
/// (`memory::pay_owed`). The lab's fifth cell (2026-12-19) left no burst past 500 µs, the longest a
/// single return of 0.14 to 0.42 ms, at up to 5.5% more resident at 6 GiB and 2.5 to 10% more
/// evictions under pressure on the Zen1 hosts, the clients unmoved.
pub const ALLOCATOR_PURGE_BUDGET_US: u32 = 50;

/// Render a node's unit file
///
/// # Arguments
///
/// * `inventory` - The deployment
/// * `node` - The node it runs
/// * `server` - The file name the program has on every host
/// * `user` - The user the node runs as on its host
#[must_use]
pub fn render(inventory: &Inventory, node: &Node, server: &str, user: &str) -> String {
    // where the program and its configuration are on the host, the node's own directory when
    // it shares its machine
    let layout = Layout {
        dir: node.remote_dir.clone(),
    };
    let binary = layout.binary(server);
    // the peer lanes hand their keys to the kernel, which needs its tls module (F14, F50), unless
    // the deployment's lanes are plaintext (F103)
    let modprobe = if inventory.plaintext_lanes {
        ""
    } else {
        "# the peer lanes hand their keys to the kernel, which needs the tls module (F14, F50)\n\
         ExecStartPre=+/sbin/modprobe tls\n"
    };
    // an object connection asks for the deployment's congestion control, which a node not running
    // as root may take only once its module is loaded and its host allows it: both are tried, and a
    // host without it starts the node all the same, its object connections the host's (F112)
    let congestion = match &inventory.object_congestion {
        Some(name) if shoal::shared::sockets::is_congestion_name(name) => format!(
            "# object connections run under {name}, which the node takes once it is loaded and allowed (F112)\n\
             ExecStartPre=-+/sbin/modprobe tcp_{name}\n\
             ExecStartPre=-+/bin/sh -c 'f=/proc/sys/net/ipv4/tcp_allowed_congestion_control; \
             grep -qw {name} $$f || echo \"$$(cat $$f) {name}\" > $$f'\n"
        ),
        _ => String::new(),
    };
    // its allocator purges freed memory rarely enough to stay off a shard's steps, often enough for
    // its memory checks (item 353), a piece at a time from a budget of its thread's time (O219), and
    // walks a thread's whole heap at mimalloc's rarest (O194)
    let allocator = format!(
        "# the allocator hands freed pages back {ALLOCATOR_PURGE_DELAY_MS} ms after they empty, not mimalloc's 10, off a shard's steps (item 353)\n\
         Environment=MIMALLOC_PURGE_DELAY={ALLOCATOR_PURGE_DELAY_MS}\n\
         # a piece at a time, from {ALLOCATOR_PURGE_BUDGET_US} microseconds of a thread's time renewed at a quarter of it, not a due segment whole (O219)\n\
         Environment=MIMALLOC_PURGE_BUDGET={ALLOCATOR_PURGE_BUDGET_US}\n\
         # and collects a thread's whole heap every {ALLOCATOR_GENERIC_COLLECT} slow allocations, not mimalloc's 10,000, off a shard's polls (O194)\n\
         Environment=MIMALLOC_GENERIC_COLLECT={ALLOCATOR_GENERIC_COLLECT}\n"
    );
    // a node sharing its machine is named, since the machine runs one unit for each
    let described = if node.colocated {
        format!("Shoal node {} of the {} cluster", node.name, inventory.name)
    } else {
        format!("Shoal node of the {} cluster", inventory.name)
    };
    format!(
        "# written by shoaladm; rewritten on every deploy
[Unit]
Description={described}
After=network-online.target
Wants=network-online.target

[Service]
Type=simple
User={user}
WorkingDirectory={dir}
{allocator}{modprobe}{congestion}ExecStart={binary} serve --conf {conf}
Restart=on-failure
RestartSec=5
KillSignal=SIGTERM
TimeoutStopSec=60
LimitMEMLOCK=infinity
LimitNOFILE=1048576

[Install]
WantedBy=multi-user.target
",
        dir = layout.dir,
        conf = layout.conf(),
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The unit runs the deployed program as the ssh user and loads the tls module first
    #[test]
    fn the_unit_runs_the_deployed_program() {
        // a one node inventory
        let server = std::env::current_exe().expect("the test binary");
        let name = server.file_name().unwrap().to_str().unwrap().to_string();
        let inventory: Inventory = serde_yaml::from_str(&format!(
            "server: {}\nname: lab\nreplication_factor: 1\nnodes:\n  - {{name: a, address: 10.0.0.1}}\n",
            server.display()
        ))
        .unwrap();
        let unit = render(&inventory, &inventory.node("a").unwrap(), &name, "ops");
        assert!(unit.contains("User=ops\n"));
        assert!(unit.contains(&format!(
            "ExecStart=/opt/shoal-deploy/lab/bin/{name} serve --conf /opt/shoal-deploy/lab/shoal.yml\n"
        )));
        assert!(unit.contains("ExecStartPre=+/sbin/modprobe tls\n"));
        // and no congestion control, since its object connections keep the host's unless named
        // (F112, F113)
        assert!(!unit.contains("tcp_"), "{unit}");
        assert!(unit.contains("KillSignal=SIGTERM\n"));
        assert!(unit.contains("Description=Shoal node of the lab cluster\n"), "{unit}");
    }

    /// A node sharing its machine runs from a directory of its own and says which node it is
    #[test]
    fn a_unit_sharing_its_machine_runs_from_its_own_directory() {
        // two nodes reached through one target
        let server = std::env::current_exe().expect("the test binary");
        let name = server.file_name().unwrap().to_str().unwrap().to_string();
        let inventory: Inventory = serde_yaml::from_str(&format!(
            "server: {}\nname: loop\nreplication_factor: 1\nresources: {{cores: 2}}\nnodes:\n  \
             - {{name: a, address: 127.0.0.11, ssh: europa, resources: {{cores: 2, control_core: 1}}}}\n  \
             - {{name: b, address: 127.0.0.12, ssh: europa, resources: {{cores: 2, control_core: 2}}}}\n",
            server.display()
        ))
        .unwrap();
        let unit = render(&inventory, &inventory.node("b").unwrap(), &name, "ops");
        assert!(unit.contains(&format!(
            "ExecStart=/opt/shoal-deploy/loop/b/bin/{name} serve --conf /opt/shoal-deploy/loop/b/shoal.yml\n"
        )), "{unit}");
        assert!(unit.contains("WorkingDirectory=/opt/shoal-deploy/loop/b\n"), "{unit}");
        assert!(unit.contains("Description=Shoal node b of the loop cluster\n"), "{unit}");
    }

    /// A node whose deployment's peer lanes are plaintext loads no kernel tls module before it
    /// starts, where every other does (F103)
    #[test]
    fn a_plaintext_unit_loads_no_tls_module() {
        // one node, its lanes plaintext
        let server = std::env::current_exe().expect("the test binary");
        let name = server.file_name().unwrap().to_str().unwrap().to_string();
        let inventory: Inventory = serde_yaml::from_str(&format!(
            "server: {}\nname: lab\nreplication_factor: 1\nplaintext_lanes: true\nnodes:\n  - {{name: a, address: 10.0.0.1}}\n",
            server.display()
        ))
        .unwrap();
        let unit = render(&inventory, &inventory.node("a").unwrap(), &name, "ops");
        assert!(!unit.contains("modprobe tls"), "{unit}");
        // and it still runs the node the same way
        assert!(unit.contains(&format!(
            "ExecStart=/opt/shoal-deploy/lab/bin/{name} serve --conf /opt/shoal-deploy/lab/shoal.yml\n"
        )), "{unit}");
    }

    /// The units of a node alone, one whose deployment's lanes are plaintext, and one sharing its
    /// machine, each rendered for the test binary as its program
    fn units_alone_plaintext_and_colocated() -> [String; 3] {
        // the test binary stands in for the node program
        let server = std::env::current_exe().expect("the test binary");
        let name = server.file_name().unwrap().to_str().unwrap().to_string();
        // one node's unit from a deployment's extra keys and its nodes
        let unit = |extra: &str, nodes: &str, node: &str| {
            let inventory: Inventory = serde_yaml::from_str(&format!(
                "server: {}\nname: lab\nreplication_factor: 1\n{extra}nodes:\n{nodes}",
                server.display()
            ))
            .unwrap();
            render(&inventory, &inventory.node(node).unwrap(), &name, "ops")
        };
        // a node alone, plaintext, and one sharing its machine
        let alone = unit("", "  - {name: a, address: 10.0.0.1}\n", "a");
        let plaintext = unit("plaintext_lanes: true\n", "  - {name: a, address: 10.0.0.1}\n", "a");
        let colocated = unit(
            "resources: {cores: 2}\n",
            "  - {name: a, address: 127.0.0.11, ssh: europa, resources: {cores: 2, control_core: 1}}\n  \
             - {name: b, address: 127.0.0.12, ssh: europa, resources: {cores: 2, control_core: 2}}\n",
            "b",
        );
        [alone, plaintext, colocated]
    }

    /// Assert a unit sets one variable of its environment exactly once, to the value given, in the
    /// service the node runs as and before the node starts
    ///
    /// # Arguments
    ///
    /// * `unit` - The rendered unit
    /// * `variable` - The variable's name
    /// * `value` - The value the unit must give it
    fn assert_set_once_before_start(unit: &str, variable: &str, value: &str) {
        // once, at the value given
        let line = format!("Environment={variable}={value}\n");
        assert_eq!(unit.matches(&line).count(), 1, "{unit}");
        assert_eq!(unit.matches(&format!("Environment={variable}=")).count(), 1, "{unit}");
        // in the service the node runs as, before it starts
        let service = unit.find("[Service]").expect("a service section");
        let set = unit.find(&line).expect("the variable");
        let started = unit.find("ExecStart=").expect("a start");
        assert!(service < set && set < started, "{unit}");
    }

    /// Every node's allocator hands freed pages back to the kernel 100 ms after they empty rather than
    /// mimalloc's 10 ms, whatever else its deployment names, colocated or alone
    /// ([item 353](../../../docs/src/appendix/resolved/capture-allocations.md))
    #[test]
    fn every_unit_runs_its_allocator_at_a_longer_purge_delay() {
        // a node alone, plaintext, and one sharing its machine
        for unit in units_alone_plaintext_and_colocated() {
            // once, in the service the node runs as, before it starts
            assert_set_once_before_start(&unit, "MIMALLOC_PURGE_DELAY", "100");
        }
    }

    /// Every node's allocator collects its heap once every 1,000,000 of its slow allocations,
    /// mimalloc's ceiling, rather than every 10,000, whatever else its deployment names, colocated or
    /// alone ([O194](../../../docs/src/appendix/optimizations.md))
    #[test]
    fn every_unit_collects_its_allocators_heap_at_its_ceiling() {
        // a node alone, plaintext, and one sharing its machine
        for unit in units_alone_plaintext_and_colocated() {
            // once, in the service the node runs as, before it starts
            assert_set_once_before_start(&unit, "MIMALLOC_GENERIC_COLLECT", "1000000");
        }
    }

    /// Every node's allocator spends its purges from a budget of 50 µs of a thread's time, renewed at
    /// a quarter of it, rather than returning a due segment whole in one step, whatever else its
    /// deployment names, colocated or alone
    /// ([O219](../../../docs/src/appendix/optimizations.md#o219-a-threads-purge-spends-from-a-budget))
    #[test]
    fn every_unit_spends_its_allocators_purges_from_a_budget() {
        // a node alone, plaintext, and one sharing its machine
        for unit in units_alone_plaintext_and_colocated() {
            // once, in the service the node runs as, before it starts
            assert_set_once_before_start(&unit, "MIMALLOC_PURGE_BUDGET", "50");
            // and at mimalloc's own share, which no unit names
            assert!(!unit.contains("MIMALLOC_PURGE_BUDGET_SHARE"), "{unit}");
        }
    }

    /// A node whose deployment leaves its object connections the host's congestion control loads
    /// and allows none, and one that names another loads and allows that one (F112)
    #[test]
    fn a_unit_loads_the_congestion_control_its_deployment_names() {
        // one node, its congestion control null and named
        let server = std::env::current_exe().expect("the test binary");
        let name = server.file_name().unwrap().to_str().unwrap().to_string();
        let unit = |extra: &str| {
            let inventory: Inventory = serde_yaml::from_str(&format!(
                "server: {}\nname: lab\nreplication_factor: 1\n{extra}nodes:\n  - {{name: a, address: 10.0.0.1}}\n",
                server.display()
            ))
            .unwrap();
            render(&inventory, &inventory.node("a").unwrap(), &name, "ops")
        };
        let hosts = unit("object_congestion: null\n");
        assert!(!hosts.contains("tcp_"), "{hosts}");
        let named = unit("object_congestion: htcp\n");
        assert!(named.contains("ExecStartPre=-+/sbin/modprobe tcp_htcp\n"), "{named}");
        assert!(named.contains("grep -qw htcp $$f"), "{named}");
        assert!(!named.contains("bbr"), "{named}");
        // and BBR, which a deployment may still name, the same way
        let bbr = unit("object_congestion: bbr\n");
        assert!(bbr.contains("ExecStartPre=-+/sbin/modprobe tcp_bbr\n"), "{bbr}");
        assert!(bbr.contains(
            "ExecStartPre=-+/bin/sh -c 'f=/proc/sys/net/ipv4/tcp_allowed_congestion_control; \
             grep -qw bbr $$f || echo \"$$(cat $$f) bbr\" > $$f'\n"
        ), "{bbr}");
    }
}
