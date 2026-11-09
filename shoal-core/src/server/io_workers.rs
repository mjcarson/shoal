//! Where a node's shards' io_uring workers and blocking threads run
//! ([F139](../../../../docs/src/features/io-workers-off-the-shards.md))
//!
//! A ring's io-wq worker runs what the kernel cannot complete inline, every WAL batch's `fdatasync`
//! among it, and takes its executor's cpu unless told otherwise. A shard's workers therefore ran on
//! the shard's own cpu and preempted its loop for as long as they ran
//! ([O147](../../../../docs/src/appendix/optimizations.md#o147-each-shards-io_uring-workers-run-on-the-shards-own-cpu)).
//! Every shard's glommio blocking thread, where its renames and removes run, was on the first
//! shard's cpu, since a pool's blocking placement defaults to the first cpu of its own
//! ([O170](../../../../docs/src/appendix/optimizations.md#o170-every-shards-blocking-thread-runs-on-the-first-shards-cpu)).
//!
//! `resources.io_worker_cpus` names where both go, and this module resolves it once, at the node's
//! start, against the cpus its executors took. A set never holds a shard's cpu: Linux leaves a
//! worker on its executor's own cpu when the set includes that cpu, so a set naming one would
//! leave that shard's workers where they were without a word. The kernel takes an offline cpu
//! without a word too, so every cpu is judged here, and the set is proved on a probe ring before
//! any executor starts.

use std::collections::BTreeSet;

use glommio::{CpuLocation, CpuSet, LocalExecutorBuilder, Placement};
use tracing::instrument;

use crate::server::conf::{Conf, IoWorkerCpus};
use crate::server::control::cores::ControlPlacement;
use crate::server::errors::ShoalError;
use crate::server::objects::cpus::ObjectCpu;
use crate::server::ServerError;

/// The registered I/O memory the probe ring's executor takes, glommio's least
const PROBE_IO_MEMORY: usize = 64 << 10;

/// The depth of the probe executor's rings, which submit nothing
const PROBE_RING_DEPTH: usize = 8;

/// Where a node's shards' io_uring workers and blocking threads run, as its start resolved it
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum IoWorkers {
    /// Each shard's on its own cpu, and every blocking thread where glommio puts it
    Own,
    /// Every shard's on these cpus
    On {
        /// The cpus, ascending, none of them a shard's
        cpus: Vec<usize>,
        /// What the setting asked for and what it came to, for the start's note
        from: &'static str,
    },
}

impl IoWorkers {
    /// The cpus the shards' workers run on, or none when each runs on its shard's own
    #[must_use]
    pub fn cpus(&self) -> Option<&[usize]> {
        match self {
            IoWorkers::Own => None,
            IoWorkers::On { cpus, .. } => Some(cpus),
        }
    }
}

/// Refuse a cpu `resources.io_worker_cpus` names
///
/// # Arguments
///
/// * `cpu` - The cpu
/// * `why` - Why the shards' workers may not run on it
fn refuse(cpu: usize, why: impl Into<String>) -> ServerError {
    ServerError::Shoal(ShoalError::IoWorkerCpuRefused {
        cpu,
        why: why.into(),
    })
}

/// The cpus the node keeps from its shards: the control core's, or cpu 0's on a standalone node
///
/// A cluster node's control thread keeps its whole physical core unless `control_core_shared`,
/// and then its own cpu alone. A standalone node keeps cpu 0 from its shards, and its sibling only
/// where no shard took it. A shard's cpu is never among them.
///
/// # Arguments
///
/// * `topology` - Every online cpu
/// * `control` - Where the control thread runs, on a cluster node
/// * `shards` - The cpus the shards run on
fn control_cpus(
    topology: &[CpuLocation],
    control: Option<&ControlPlacement>,
    shards: &BTreeSet<usize>,
) -> Vec<usize> {
    // the cpus the node holds back for its coordination, whatever a shard took of them
    let held: Vec<usize> = match control {
        Some(control) if control.shared => vec![control.cpu],
        Some(control) => control.siblings.clone(),
        None => match topology.iter().find(|location| location.cpu == 0) {
            // cpu 0's whole physical core
            Some(zero) => topology
                .iter()
                .filter(|other| other.core == zero.core && other.package == zero.package)
                .map(|other| other.cpu)
                .collect(),
            None => Vec::new(),
        },
    };
    // never a shard's, and in order
    let mut held: Vec<usize> = held
        .into_iter()
        .filter(|cpu| !shards.contains(cpu))
        .collect();
    held.sort_unstable();
    held.dedup();
    held
}

/// The online cpus no executor of the node runs on, off its excluded cores and cpu 0
///
/// # Arguments
///
/// * `topology` - Every online cpu
/// * `control` - Where the control thread runs, on a cluster node
/// * `shards` - The cpus the shards run on
/// * `objects` - The cpus the object executors run on
/// * `exclude_cores` - The physical cores the configuration keeps the node off
fn spare_cpus(
    topology: &[CpuLocation],
    control: Option<&ControlPlacement>,
    shards: &BTreeSet<usize>,
    objects: &[usize],
    exclude_cores: &[usize],
) -> Vec<usize> {
    // every online cpu that is no executor's and on no excluded core
    let mut spare: Vec<usize> = topology
        .iter()
        .filter(|location| location.cpu != 0)
        .filter(|location| !exclude_cores.contains(&location.core))
        .filter(|location| control.is_none_or(|control| control.cpu != location.cpu))
        .filter(|location| !shards.contains(&location.cpu))
        .filter(|location| !objects.contains(&location.cpu))
        .map(|location| location.cpu)
        .collect();
    spare.sort_unstable();
    spare.dedup();
    spare
}

/// Choose where a node's shards' io_uring workers run, from its setting and the cpus it took
///
/// Pure, so every layout is judged by tests without the machine having it.
///
/// # Arguments
///
/// * `setting` - What `resources.io_worker_cpus` names
/// * `topology` - Every online cpu
/// * `control` - Where the control thread runs, on a cluster node
/// * `shards` - The cpus the shards run on
/// * `objects` - The cpus the object executors run on
/// * `exclude_cores` - The physical cores the configuration keeps the node off
///
/// # Errors
///
/// An empty list, or a cpu named twice, not online or a shard's; or a policy that leaves no cpu.
pub fn choose(
    setting: &IoWorkerCpus,
    topology: &[CpuLocation],
    control: Option<&ControlPlacement>,
    shards: &[usize],
    objects: &[usize],
    exclude_cores: &[usize],
) -> Result<IoWorkers, ServerError> {
    let shards: BTreeSet<usize> = shards.iter().copied().collect();
    // the policy's cpus, or the named ones judged one at a time
    let (cpus, from) = match setting {
        IoWorkerCpus::Own => return Ok(IoWorkers::Own),
        IoWorkerCpus::Control => (control_cpus(topology, control, &shards), "the control core"),
        IoWorkerCpus::Spare => {
            let spare = spare_cpus(topology, control, &shards, objects, exclude_cores);
            if spare.is_empty() {
                // every cpu is an executor's, so the control core is what is left to them
                (
                    control_cpus(topology, control, &shards),
                    "spare, and no cpu is spare: the control core",
                )
            } else {
                (spare, "the spare cpus")
            }
        }
        IoWorkerCpus::Cpus(named) => {
            if named.is_empty() {
                return Err(ServerError::Shoal(ShoalError::InvalidConfig(
                    "resources.io_worker_cpus names no cpu; `own` leaves each shard's io_uring workers on its own cpu"
                        .to_string(),
                )));
            }
            for (index, cpu) in named.iter().copied().enumerate() {
                if named[..index].contains(&cpu) {
                    return Err(refuse(cpu, "it is named twice"));
                }
                if !topology.iter().any(|location| location.cpu == cpu) {
                    return Err(refuse(cpu, "it is not online"));
                }
                if shards.contains(&cpu) {
                    return Err(refuse(
                        cpu,
                        "a shard runs on it, and Linux leaves a worker on its own executor's cpu when the set holds it",
                    ));
                }
            }
            let mut cpus = named.clone();
            cpus.sort_unstable();
            (cpus, "the cpus named")
        }
    };
    // a policy with nothing left to it is refused, never taken as the shards' own cpus
    if cpus.is_empty() {
        return Err(ServerError::Shoal(ShoalError::InvalidConfig(format!(
            "resources.io_worker_cpus is {from}, which leaves no cpu a shard does not run on; name the cpus, or `own`"
        ))));
    }
    Ok(IoWorkers::On { cpus, from })
}

/// Prove the kernel places io_uring workers on these cpus, on a thread of its own
///
/// The probe executor's rings submit nothing, and its thread exits once it is dropped, so the
/// registration it makes leaves no worker and no other thread's io-wq placed.
///
/// # Arguments
///
/// * `cpus` - The cpus the shards' workers are to run on
///
/// # Errors
///
/// The kernel's refusal, as its error says it: a kernel before 5.14, or a cpu the node's cgroup
/// does not allow.
fn probe(cpus: &[usize]) -> Result<(), String> {
    // the cpus as a glommio set, every one already judged online
    let set = CpuSet::online()
        .map_err(|error| error.to_string())?
        .filter(|location| cpus.contains(&location.cpu));
    // an executor made and dropped on a thread that does nothing else
    let handle = std::thread::Builder::new()
        .name("shoal-io-probe".to_string())
        .spawn(move || {
            LocalExecutorBuilder::new(Placement::Unbound)
                .io_memory(PROBE_IO_MEMORY)
                .ring_depth(PROBE_RING_DEPTH)
                .io_worker_cpus(set)
                .make()
                .map(drop)
                .map_err(|error| error.to_string())
        })
        .map_err(|error| error.to_string())?;
    handle
        .join()
        .map_err(|_| "the probe's thread panicked".to_string())?
}

/// Resolve and prove where a node's shards' io_uring workers and blocking threads run
///
/// # Arguments
///
/// * `conf` - The node's configuration
/// * `control` - Where its control thread runs, on a cluster node
/// * `shards` - The cpus its shards run on
/// * `objects` - Where its object executors run
///
/// # Errors
///
/// A setting [`choose`] refuses, or a set the kernel would not place workers on.
#[instrument(name = "io_workers::resolve", skip_all, err(Debug))]
pub fn resolve(
    conf: &Conf,
    control: Option<&ControlPlacement>,
    shards: &CpuSet,
    objects: &[ObjectCpu],
) -> Result<IoWorkers, ServerError> {
    // a node that leaves them where glommio puts them reads nothing
    if conf.resources.io_worker_cpus.is_own() {
        return Ok(IoWorkers::Own);
    }
    // the machine and what the node's executors took of it
    let topology: Vec<CpuLocation> = CpuSet::online()?.into_iter().collect();
    let shard_cpus: Vec<usize> = shards.iter().map(|location| location.cpu).collect();
    let object_cpus: Vec<usize> = objects.iter().map(|object| object.cpu).collect();
    let chosen = choose(
        &conf.resources.io_worker_cpus,
        &topology,
        control,
        &shard_cpus,
        &object_cpus,
        &conf.resources.exclude_cores,
    )?;
    // proved before any executor starts, so a refusal names itself rather than a shard that died
    if let IoWorkers::On { cpus, from } = &chosen {
        probe(cpus).map_err(|error| {
            ServerError::Shoal(ShoalError::IoWorkerCpusUnplaced {
                cpus: cpus.clone(),
                error,
            })
        })?;
        // said once, so a node's log says where its shards' syncs run
        tracing::event!(
            tracing::Level::INFO,
            cpus = ?cpus,
            from = *from,
            msg = "every shard's io_uring workers and blocking thread run off its cpu"
        );
    }
    Ok(chosen)
}

#[cfg(test)]
mod tests {
    use super::{choose, probe, IoWorkers};
    use crate::server::conf::IoWorkerCpus;
    use crate::server::control::cores::ControlPlacement;
    use crate::server::errors::ShoalError;
    use crate::server::ServerError;
    use glommio::CpuLocation;

    /// A machine of cores of two threads each, its siblings adjacent as the lab's Zen1 hosts' are
    ///
    /// # Arguments
    ///
    /// * `cpus` - How many cpus it has
    fn adjacent(cpus: usize) -> Vec<CpuLocation> {
        (0..cpus)
            .map(|cpu| CpuLocation {
                core: cpu / 2,
                package: 0,
                numa_node: 0,
                cpu,
            })
            .collect()
    }

    /// A machine whose cpu `n` and `n + half` are one core's, as europa's are
    ///
    /// # Arguments
    ///
    /// * `cpus` - How many cpus it has
    fn split(cpus: usize) -> Vec<CpuLocation> {
        (0..cpus)
            .map(|cpu| CpuLocation {
                core: cpu % (cpus / 2),
                package: 0,
                numa_node: 0,
                cpu,
            })
            .collect()
    }

    /// A control thread on cpu 0 of a topology, its core kept whole unless shared
    ///
    /// # Arguments
    ///
    /// * `topology` - The machine
    /// * `shared` - Whether a shard may share its core
    fn control(topology: &[CpuLocation], shared: bool) -> ControlPlacement {
        let siblings = topology
            .iter()
            .filter(|location| location.core == topology[0].core)
            .map(|location| location.cpu)
            .collect();
        ControlPlacement {
            cpu: 0,
            core: topology[0].core,
            siblings,
            shared,
            allowed: topology.iter().map(|location| location.cpu).collect(),
        }
    }

    /// What a choice that places the workers chose
    ///
    /// # Arguments
    ///
    /// * `chosen` - The choice
    fn cpus(chosen: Result<IoWorkers, ServerError>) -> Vec<usize> {
        match chosen.expect("a choice") {
            IoWorkers::On { cpus, .. } => cpus,
            IoWorkers::Own => panic!("the workers were left on their shards"),
        }
    }

    /// The setting is read in each of its four forms, and anything else is refused by what it takes
    #[test]
    fn io_worker_cpus_parse_in_every_form() {
        /// The resources block the setting is read in
        #[derive(serde::Deserialize)]
        struct Holder {
            /// The setting
            #[serde(default)]
            io_worker_cpus: IoWorkerCpus,
        }
        // each word, a list, and nothing at all
        let read =
            |yaml: &str| serde_yaml::from_str::<Holder>(yaml).map(|holder| holder.io_worker_cpus);
        assert_eq!(read("io_worker_cpus: own\n").unwrap(), IoWorkerCpus::Own);
        assert_eq!(
            read("io_worker_cpus: control\n").unwrap(),
            IoWorkerCpus::Control
        );
        assert_eq!(
            read("io_worker_cpus: spare\n").unwrap(),
            IoWorkerCpus::Spare
        );
        assert_eq!(
            read("io_worker_cpus: [0, 1]\n").unwrap(),
            IoWorkerCpus::Cpus(vec![0, 1])
        );
        assert_eq!(read("{}\n").unwrap(), IoWorkerCpus::Own);
        // a word it does not take, and a shape it does not take, each say what it takes
        let word = read("io_worker_cpus: sibling\n").unwrap_err().to_string();
        assert!(
            word.contains("own, control, spare or a list of cpus, not sibling"),
            "{word}"
        );
        let shape = read("io_worker_cpus: {cpu: 1}\n").unwrap_err().to_string();
        assert!(
            shape.contains("own, control, spare or a list of cpus"),
            "{shape}"
        );
        // and each is written back as it was read
        for setting in [
            IoWorkerCpus::Own,
            IoWorkerCpus::Control,
            IoWorkerCpus::Spare,
            IoWorkerCpus::Cpus(vec![7]),
        ] {
            let yaml = serde_yaml::to_string(&setting).unwrap();
            assert_eq!(
                serde_yaml::from_str::<IoWorkerCpus>(&yaml).unwrap(),
                setting
            );
        }
    }

    /// `own` leaves every shard's workers on its own cpu, whatever the machine
    #[test]
    fn own_leaves_the_workers_on_their_shards() {
        let topology = adjacent(8);
        let chosen = choose(
            &IoWorkerCpus::Own,
            &topology,
            None,
            &[2, 3, 4, 5, 6],
            &[],
            &[],
        );
        assert_eq!(chosen.unwrap(), IoWorkers::Own);
    }

    /// `control` is the control core's whole core on a cluster node, its own cpu alone when shared,
    /// and cpu 0 with any sibling no shard took on a standalone node
    #[test]
    fn control_is_the_cpus_the_node_keeps_from_its_shards() {
        // the Zen1 side cluster: control on 0, its sibling 1 kept, shards on 2 to 6
        let zen1 = adjacent(8);
        let kept = control(&zen1, false);
        let chosen = choose(
            &IoWorkerCpus::Control,
            &zen1,
            Some(&kept),
            &[2, 3, 4, 5, 6],
            &[],
            &[],
        );
        assert_eq!(cpus(chosen), vec![0, 1]);
        // and the tmdb layout, an object executor on the sibling, is the same core
        let chosen = choose(
            &IoWorkerCpus::Control,
            &zen1,
            Some(&kept),
            &[2, 3, 4, 5, 6],
            &[1, 7],
            &[],
        );
        assert_eq!(cpus(chosen), vec![0, 1]);
        // europa: control on 0, its sibling 16
        let europa = split(32);
        let chosen = choose(
            &IoWorkerCpus::Control,
            &europa,
            Some(&control(&europa, false)),
            &[1, 2, 3, 4, 5, 6],
            &[],
            &[],
        );
        assert_eq!(cpus(chosen), vec![0, 16]);
        // a shared core keeps the control cpu alone, its sibling a shard's
        let chosen = choose(
            &IoWorkerCpus::Control,
            &zen1,
            Some(&control(&zen1, true)),
            &[1, 2, 3, 4, 5, 6, 7],
            &[],
            &[],
        );
        assert_eq!(cpus(chosen), vec![0]);
        // standalone: cpu 0, and its sibling only where no shard took it
        let chosen = choose(
            &IoWorkerCpus::Control,
            &zen1,
            None,
            &[1, 2, 3, 4, 5, 6, 7],
            &[],
            &[],
        );
        assert_eq!(cpus(chosen), vec![0]);
        let chosen = choose(&IoWorkerCpus::Control, &zen1, None, &[2, 4], &[], &[]);
        assert_eq!(cpus(chosen), vec![0, 1]);
    }

    /// `spare` is every online cpu no executor takes, off the excluded cores and cpu 0, and the
    /// control core where none is left
    #[test]
    fn spare_is_the_cpus_no_executor_takes() {
        // the Zen1 side cluster: 1, the kept sibling, and 7
        let zen1 = adjacent(8);
        let kept = control(&zen1, false);
        let chosen = choose(
            &IoWorkerCpus::Spare,
            &zen1,
            Some(&kept),
            &[2, 3, 4, 5, 6],
            &[],
            &[],
        );
        assert_eq!(cpus(chosen), vec![1, 7]);
        // the tmdb layout leaves none, so the control core
        let chosen = choose(
            &IoWorkerCpus::Spare,
            &zen1,
            Some(&kept),
            &[2, 3, 4, 5, 6],
            &[1, 7],
            &[],
        );
        match chosen.unwrap() {
            IoWorkers::On { cpus, from } => {
                assert_eq!(cpus, vec![0, 1]);
                assert!(from.contains("no cpu is spare"), "{from}");
            }
            IoWorkers::Own => panic!("the workers were left on their shards"),
        }
        // an excluded core is never spare: the scratch benchmark conf's [0, 3] on a Zen1 host
        let chosen = choose(&IoWorkerCpus::Spare, &zen1, None, &[2, 4], &[], &[0, 3]);
        assert_eq!(cpus(chosen), vec![3, 5]);
        // europa's side cluster: every cpu but the control's and the shards'
        let europa = split(32);
        let chosen = choose(
            &IoWorkerCpus::Spare,
            &europa,
            Some(&control(&europa, false)),
            &[1, 2, 3, 4, 5, 6],
            &[],
            &[],
        );
        let expected: Vec<usize> = (7..32).collect();
        assert_eq!(cpus(chosen), expected);
    }

    /// A list is the cpus named, and a cpu named twice, not online or a shard's is refused by name
    #[test]
    fn a_named_cpu_is_refused_by_name() {
        let zen1 = adjacent(8);
        let kept = control(&zen1, false);
        let shards = [2, 3, 4, 5, 6];
        // the named cpus, in order, whether or not another executor runs there
        let chosen = choose(
            &IoWorkerCpus::Cpus(vec![7, 1]),
            &zen1,
            Some(&kept),
            &shards,
            &[1],
            &[],
        );
        assert_eq!(cpus(chosen), vec![1, 7]);
        // each refusal names its cpu and its reason
        let refused = |named: Vec<usize>| match choose(
            &IoWorkerCpus::Cpus(named),
            &zen1,
            Some(&kept),
            &shards,
            &[],
            &[],
        ) {
            Err(ServerError::Shoal(ShoalError::IoWorkerCpuRefused { cpu, why })) => (cpu, why),
            other => panic!("not refused by name: {other:?}"),
        };
        let (cpu, why) = refused(vec![1, 1]);
        assert_eq!(cpu, 1);
        assert!(why.contains("twice"), "{why}");
        let (cpu, why) = refused(vec![9]);
        assert_eq!(cpu, 9);
        assert!(why.contains("not online"), "{why}");
        let (cpu, why) = refused(vec![1, 4]);
        assert_eq!(cpu, 4);
        assert!(why.contains("a shard runs on it"), "{why}");
        // and an empty list says what leaves them home
        match choose(
            &IoWorkerCpus::Cpus(Vec::new()),
            &zen1,
            Some(&kept),
            &shards,
            &[],
            &[],
        ) {
            Err(ServerError::Shoal(ShoalError::InvalidConfig(why))) => {
                assert!(why.contains("own"), "{why}")
            }
            other => panic!("an empty list was not refused: {other:?}"),
        }
    }

    /// A policy that leaves no cpu a shard does not run on is refused, never taken as `own`
    #[test]
    fn a_policy_with_no_cpu_left_is_refused() {
        // a shared control core whose control cpu is a shard's too, on a machine of one core
        let tiny = adjacent(2);
        let mut shared = control(&tiny, true);
        shared.cpu = 1;
        match choose(&IoWorkerCpus::Control, &tiny, Some(&shared), &[1], &[], &[]) {
            Err(ServerError::Shoal(ShoalError::InvalidConfig(why))) => {
                assert!(why.contains("leaves no cpu"), "{why}");
            }
            other => panic!("a set of no cpu was taken: {other:?}"),
        }
    }

    /// The probe proves a set this kernel places workers on, and leaves the calling thread's own
    /// io-wq unplaced
    #[test]
    fn the_probe_places_workers_on_an_online_cpu() {
        // the highest online cpu, which any kernel since 5.14 places workers on
        let online: Vec<usize> = glommio::CpuSet::online()
            .unwrap()
            .into_iter()
            .map(|location| location.cpu)
            .collect();
        let cpu = *online.iter().max().unwrap();
        probe(&[cpu]).expect("the kernel places workers on an online cpu");
    }
}
