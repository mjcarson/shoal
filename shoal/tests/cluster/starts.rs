//! What a cluster's start records about its initialization
//!
//! Under a workspace run's load a start's initialization was refused for want of a control
//! leader, both voters reachable, and the refusal alone could not say whether the voters stood
//! and split, granted votes answered too late to count, or followed a leader that committed
//! nothing (item 432). A start that is refused, or slow, takes every node's control metrics with
//! it: into its failure, and into the file `SHOAL_FIXTURE_STARTS` names, one JSON line a start,
//! so a loop counts the near misses of the rounds that pass.

use std::io::Write as _;
use std::time::Duration;

/// How long a start's initialization may take before every node's control metrics are kept with
/// its record
///
/// A quiet host initializes in well under a second; one that took this long met what item 432's
/// failures met, short of their fifteen seconds.
pub const SLOW_INITIALIZATION: Duration = Duration::from_secs(2);

/// Milliseconds since the epoch, the clock every node's control metrics are stamped with
#[must_use]
pub fn now_ms() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |since| u64::try_from(since.as_millis()).unwrap_or(u64::MAX))
}

/// The test the current thread runs, by the last segment of the harness's name for its thread
#[must_use]
pub fn current_test() -> String {
    // the harness names each test's thread after its path
    let thread = std::thread::current();
    let path = thread.name().unwrap_or("unnamed");
    path.rsplit("::").next().unwrap_or(path).to_string()
}

/// Append one start's record to the file `SHOAL_FIXTURE_STARTS` names, if it names one
///
/// Best effort: a record that cannot be written is no failure of the start.
///
/// # Arguments
///
/// * `started_ms` - When the initialization was sent, in milliseconds since the epoch
/// * `elapsed` - How long it took to be answered
/// * `reply` - What the asked node answered
/// * `metrics` - Every node's control metrics, if the start was slow or refused
pub fn record_start(
    started_ms: u64,
    elapsed: Duration,
    reply: &serde_json::Value,
    metrics: Option<&serde_json::Value>,
) {
    // no file named, no record
    let Some(path) = std::env::var_os("SHOAL_FIXTURE_STARTS").filter(|path| !path.is_empty()) else {
        return;
    };
    // one line a start, the test it served first
    let line = serde_json::json!({
        "test": current_test(),
        "at_ms": started_ms,
        "elapsed_ms": u64::try_from(elapsed.as_millis()).unwrap_or(u64::MAX),
        "applied": reply["ok"]["version"].is_u64(),
        "tries": reply["ok"]["tries"],
        "error": reply["error"],
        "metrics": metrics,
    });
    // appended in one write, so the lines of starts on other threads never interleave
    let mut bytes = line.to_string().into_bytes();
    bytes.push(b'\n');
    if let Ok(mut file) = std::fs::OpenOptions::new().create(true).append(true).open(path) {
        let _ = file.write_all(&bytes);
    }
}

/// A node id's first eight characters, enough to tell a cluster's members apart
///
/// # Arguments
///
/// * `id` - The id, as JSON
fn short(id: &serde_json::Value) -> String {
    id.as_str()
        .map_or_else(|| "none".to_string(), |id| id.chars().take(8).collect())
}

/// A moment in milliseconds since the epoch, as an offset from another
///
/// # Arguments
///
/// * `at_ms` - The moment
/// * `from_ms` - What it is measured from
fn offset(at_ms: &serde_json::Value, from_ms: u64) -> String {
    match at_ms.as_u64() {
        // the sign either way, so a moment before the start reads as one
        Some(at) if at >= from_ms => format!("+{}ms", at - from_ms),
        Some(at) => format!("-{}ms", from_ms - at),
        None => "?".to_string(),
    }
}

/// A member's standing at one moment, on one line
///
/// # Arguments
///
/// * `standing` - The standing, as `CONTROL_METRICS` names it
fn standing(standing: &serde_json::Value) -> String {
    format!(
        "{} term {} vote {}/{}{} leader {} log {} committed {}/{} voters [{}]{}",
        standing["state"].as_str().unwrap_or("?"),
        standing["term"],
        standing["vote_term"],
        short(&standing["vote_node"]),
        if standing["vote_committed"] == true { " (committed)" } else { "" },
        short(&standing["leader"]),
        standing["last_log_index"],
        standing["committed"],
        standing["cluster_committed"],
        standing["voters"]
            .as_array()
            .into_iter()
            .flatten()
            .map(short)
            .collect::<Vec<_>>()
            .join(" "),
        if standing["joint"] == true { " joint" } else { "" },
    )
}

/// How the requests of each kind were answered, on one line
///
/// # Arguments
///
/// * `times` - The answer times by kind
/// * `from_ms` - What a slowest answer's moment is measured from
fn answers(times: &serde_json::Value, from_ms: u64) -> String {
    times
        .as_object()
        .into_iter()
        .flatten()
        .map(|(kind, times)| {
            format!(
                "{kind} {} ({} late, slowest {} ms at {})",
                times["count"],
                times["late"],
                times["slowest_us"].as_u64().unwrap_or(0) / 1000,
                offset(&times["slowest_at_ms"], from_ms),
            )
        })
        .collect::<Vec<_>>()
        .join(", ")
}

/// Every node's control metrics, a few lines a node, its times measured from the start
///
/// # Arguments
///
/// * `metrics` - What [`super::Cluster::control_metrics`] gathered
/// * `from_ms` - When the initialization was sent, in milliseconds since the epoch
#[must_use]
pub fn describe(metrics: &serde_json::Value, from_ms: u64) -> String {
    let mut out = String::new();
    for node in metrics.as_array().into_iter().flatten() {
        // which node, and where its control thread ran
        out.push_str(&format!(
            "node {} (control core {}, shared {}): ",
            node["index"], node["control_core"], node["shared"]
        ));
        let view = &node["metrics"];
        // a node that did not answer says why
        if view.is_null() {
            out.push_str(&format!("no metrics: {}\n", node["error"]));
            continue;
        }
        // where it stands now, and on a leader what each follower matched and when a quorum
        // last acknowledged it
        let matched = view["matched"]
            .as_object()
            .into_iter()
            .flatten()
            .map(|(peer, index)| format!("{}:{index}", short(&serde_json::json!(peer))))
            .collect::<Vec<_>>();
        let leading = if matched.is_empty() {
            String::new()
        } else {
            format!(
                " matched [{}] quorum acked {} ms ago",
                matched.join(" "),
                view["millis_since_quorum_ack"]
            )
        };
        out.push_str(&format!(
            "{} {} applied {}{leading}\n",
            short(&view["node"]),
            standing(&view["now"]),
            view["applied"],
        ));
        // how it answered, how it was answered, and how long its votes took to save
        out.push_str(&format!("  answered: {}\n", answers(&view["answered"], from_ms)));
        out.push_str(&format!("  asked: {}\n", answers(&view["asked"], from_ms)));
        out.push_str(&format!(
            "  vote saves: {} ({} late, slowest {} ms at {})\n",
            view["vote_saves"]["count"],
            view["vote_saves"]["late"],
            view["vote_saves"]["slowest_us"].as_u64().unwrap_or(0) / 1000,
            offset(&view["vote_saves"]["slowest_at_ms"], from_ms),
        ));
        // and every change of standing it kept
        out.push_str(&format!(
            "  transitions ({} older dropped):\n",
            view["dropped_transitions"]
        ));
        for transition in view["transitions"].as_array().into_iter().flatten() {
            out.push_str(&format!(
                "    {} {}\n",
                offset(&transition["at_ms"], from_ms),
                standing(transition)
            ));
        }
    }
    out
}
