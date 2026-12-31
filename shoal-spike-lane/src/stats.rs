//! A writer's latencies, kept in an `hdrhistogram` and summarised in microseconds
//!
//! X8's `shoal-spike-small/src/stats.rs` (which copied X10's), cut to what x24-writer reports: a
//! set of latencies a figure, filled by each worker and merged at its end, and its percentiles.
//! x24-run compares runs by their intervals across rounds, as X8 did, in its own report.

use std::time::Duration;

use hdrhistogram::Histogram;
use serde::Serialize;

/// The shortest latency a set keeps apart, in nanoseconds: anything quicker is counted here
const LOWEST_NS: u64 = 1_000;

/// The longest latency a set keeps apart, in nanoseconds: a minute, far past any answer waited for
const HIGHEST_NS: u64 = 60_000_000_000;

/// A figure's latencies, in nanoseconds
#[derive(Debug, Clone)]
pub struct Samples(pub Histogram<u64>);

impl Default for Samples {
    /// An empty set of latencies, from a microsecond to a minute at three significant digits
    fn default() -> Self {
        Samples(Histogram::new_with_bounds(LOWEST_NS, HIGHEST_NS, 3).expect("the bounds are valid"))
    }
}

impl Samples {
    /// Add one latency
    ///
    /// # Arguments
    ///
    /// * `took` - The latency
    pub fn push(&mut self, took: Duration) {
        self.push_ns(u64::try_from(took.as_nanos()).unwrap_or(u64::MAX));
    }

    /// Add one latency given in nanoseconds
    ///
    /// # Arguments
    ///
    /// * `nanos` - The latency
    pub fn push_ns(&mut self, nanos: u64) {
        // clamped into the histogram's range, so a sub-microsecond or a minute long answer is
        // counted at the edge rather than lost
        let nanos = nanos.clamp(LOWEST_NS, HIGHEST_NS);
        self.0.record(nanos).expect("the value was clamped into range");
    }

    /// Add every latency of another set
    ///
    /// # Arguments
    ///
    /// * `other` - The other set
    pub fn extend(&mut self, other: &Samples) {
        self.0.add(&other.0).expect("both sets share their bounds");
    }

    /// How many latencies were added
    #[must_use]
    pub fn len(&self) -> u64 {
        self.0.len()
    }

    /// Whether nothing was added
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.0.is_empty()
    }

    /// The percentiles of these latencies, in microseconds
    #[must_use]
    pub fn summary(&self) -> Summary {
        // an empty set reads as zeros rather than as the histogram's edge
        if self.0.is_empty() {
            return Summary::default();
        }
        // each read at its quantile and turned from nanoseconds to microseconds
        let at = |q: f64| self.0.value_at_quantile(q) as f64 / 1e3;
        Summary {
            n: self.0.len(),
            p50: at(0.5),
            p99: at(0.99),
            p999: at(0.999),
            max: self.0.max() as f64 / 1e3,
            mean: self.0.mean() / 1e3,
        }
    }
}

/// The percentiles of one figure's latencies, in microseconds
#[derive(Debug, Clone, Copy, Default, Serialize)]
pub struct Summary {
    /// How many samples
    pub n: u64,
    /// The median
    pub p50: f64,
    /// The 99th percentile
    pub p99: f64,
    /// The 99.9th percentile
    pub p999: f64,
    /// The slowest
    pub max: f64,
    /// The mean
    pub mean: f64,
}

impl Summary {
    /// The summary as one line: its median, tail and count
    #[must_use]
    pub fn show(&self) -> String {
        // nothing counted reads as such rather than as zeros
        if self.n == 0 {
            return "none counted".to_string();
        }
        format!(
            "p50 {} µs, p99 {} µs, p99.9 {} µs, max {} µs (n {})",
            fmt(self.p50),
            fmt(self.p99),
            fmt(self.p999),
            fmt(self.max),
            self.n
        )
    }
}

/// A figure with as many significant digits as a line needs
///
/// # Arguments
///
/// * `value` - The figure
#[must_use]
pub fn fmt(value: f64) -> String {
    // fewer decimals the larger the figure
    let size = value.abs();
    if size == 0.0 {
        "0".to_string()
    } else if size >= 1000.0 {
        format!("{value:.0}")
    } else if size >= 100.0 {
        format!("{value:.1}")
    } else if size >= 1.0 {
        format!("{value:.2}")
    } else {
        format!("{value:.3}")
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A summary reads its percentiles in microseconds, and an empty set reads as none
    #[test]
    fn a_summary_is_in_microseconds() {
        // a hundred latencies of one to a hundred milliseconds
        let mut samples = Samples::default();
        for ms in 1..=100 {
            samples.push(Duration::from_millis(ms));
        }
        let summary = samples.summary();
        assert_eq!(summary.n, 100);
        // three significant digits, so within a part in a thousand
        assert!((summary.p50 - 50_000.0).abs() < 100.0, "{summary:?}");
        assert!((summary.max - 100_000.0).abs() < 100.0, "{summary:?}");
        // merged sets count both, and a latency past the edges is kept at the edge
        let mut more = Samples::default();
        more.push_ns(1);
        more.push_ns(u64::MAX);
        samples.extend(&more);
        assert_eq!(samples.len(), 102);
        assert_eq!(Samples::default().summary().show(), "none counted");
    }
}
