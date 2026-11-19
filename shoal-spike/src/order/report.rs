//! X21's simulation run and printed: every draw's tablet loads, measured on every shape, as markdown
//!
//! A draw is a count of values, a skew, a spread, a way of placing buckets and a seed; its tablet loads do
//! not depend on the shape, so each is computed once and measured on every shape. Draws are dealt to
//! threads by an atomic index and kept by their position, so the tables are the same however many threads
//! run them.

use std::fmt::Write as _;
use std::sync::atomic::{AtomicUsize, Ordering};

use super::model::{tablet_loads, Buckets, Imbalance, Shape, Skew};

/// The shapes the simulation measures: the lab's three hosts, and larger
pub const SHAPES: [Shape; 3] = [
    Shape {
        name: "lab 3 × 6",
        nodes: 3,
        shards: 6,
        copies: 3,
    },
    Shape {
        name: "12 × 6",
        nodes: 12,
        shards: 6,
        copies: 3,
    },
    Shape {
        name: "50 × 24",
        nodes: 50,
        shards: 24,
        copies: 3,
    },
];

/// The counts of placement values a table holds
pub const VALUES: [usize; 3] = [1_000, 100_000, 1_000_000];

/// The skews, uniform and Zipf at X21's three exponents
pub const SKEWS: [Skew; 4] = [Skew::Uniform, Skew::Zipf(0.9), Skew::Zipf(1.1), Skew::Zipf(1.3)];

/// The spreads, every power of two to one bucket a tablet
pub const SPREADS: [usize; 13] = [1, 2, 4, 8, 16, 32, 64, 128, 256, 512, 1024, 2048, 4096];

/// The ways a value's buckets are placed
pub const BUCKETS: [Buckets; 3] = [Buckets::Hashed, Buckets::Spaced, Buckets::TimeOrdered];

/// The count of values rule 3 is judged at
const JUDGED_VALUES: usize = 100_000;

/// The skew rule 3 is judged at
const JUDGED_SKEW: Skew = Skew::Zipf(1.1);

/// The factor past the mean at which rule 3 calls a group past its commit rate
const RULE_H: f64 = 2.0;

/// One group's commit rate on the lab, X10's small rows at depth 32: context only, bound by its depth
const GROUP_RATE: f64 = 4_900.0;

/// What a run is told
#[derive(Debug, Clone)]
pub struct Options {
    /// The threads the draws are dealt to
    pub threads: usize,
    /// The draws of which values are hot, each a seed
    pub seeds: u64,
    /// One shape by name, or every shape
    pub only: Option<String>,
}

/// One draw, before it is measured
#[derive(Debug, Clone, Copy)]
struct Draw {
    /// The placement values
    values: usize,
    /// Their skew
    skew: Skew,
    /// The buckets a value is spread over
    spread: usize,
    /// Where its buckets fall
    buckets: Buckets,
    /// The draw's seed
    seed: u64,
}

/// Every draw's imbalance on every shape, by the draw's position and then the shape's
struct Results {
    /// The draws, in the order they were made
    draws: Vec<Draw>,
    /// Each draw's imbalance on each shape measured, in the shapes' order
    measured: Vec<Vec<Imbalance>>,
}

impl Results {
    /// Every seed's imbalance of one configuration on one shape
    ///
    /// # Arguments
    ///
    /// * `shape` - The shape's position among those measured
    /// * `values` - The placement values
    /// * `skew` - Their skew
    /// * `spread` - The spread
    /// * `buckets` - Where buckets fall
    fn seeds(&self, shape: usize, values: usize, skew: Skew, spread: usize, buckets: Buckets) -> Vec<Imbalance> {
        // every draw of this configuration, whichever seed
        self.draws
            .iter()
            .zip(&self.measured)
            .filter(|(draw, _)| {
                draw.values == values && draw.skew == skew && draw.spread == spread && draw.buckets == buckets
            })
            .map(|(_, measured)| measured[shape])
            .collect()
    }
}

/// The median and the worst of a figure over every seed
///
/// # Arguments
///
/// * `figures` - One figure a seed
fn median_worst(mut figures: Vec<f64>) -> (f64, f64) {
    // sorted, the middle (the lower of two) and the last
    figures.sort_by(f64::total_cmp);
    let median = figures[(figures.len() - 1) / 2];
    let worst = figures[figures.len() - 1];
    (median, worst)
}

/// The smallest spread whose median and worst seeds hold H at or under the rule's factor
///
/// # Arguments
///
/// * `results` - Every draw measured
/// * `shape` - The shape's position among those measured
/// * `values` - The placement values
/// * `skew` - Their skew
/// * `buckets` - Where buckets fall
fn smallest_spread(results: &Results, shape: usize, values: usize, skew: Skew, buckets: Buckets) -> (String, String) {
    // the first spread each holds the rule at, if any
    let mut median_at = None;
    let mut worst_at = None;
    for spread in SPREADS {
        let groups = results.seeds(shape, values, skew, spread, buckets).iter().map(|imb| imb.group).collect();
        let (median, worst) = median_worst(groups);
        if median_at.is_none() && median <= RULE_H {
            median_at = Some(spread);
        }
        if worst_at.is_none() && worst <= RULE_H {
            worst_at = Some(spread);
        }
    }
    // a spread, or none of those tried
    let say = |at: Option<usize>| at.map_or_else(|| "none to 4096".to_string(), |spread| spread.to_string());
    (say(median_at), say(worst_at))
}

/// Run every draw on `threads` threads
///
/// # Arguments
///
/// * `draws` - The draws
/// * `shapes` - The shapes each draw is measured on
/// * `threads` - The threads to deal them to
fn run(draws: Vec<Draw>, shapes: &[Shape], threads: usize) -> Results {
    // each value count's weights for each skew, computed once
    let mut weights = Vec::new();
    for values in VALUES {
        for skew in SKEWS {
            weights.push(((values, skew), skew.weights(values)));
        }
    }
    let weights_of = |values: usize, skew: Skew| -> &Vec<f64> {
        &weights
            .iter()
            .find(|((count, of), _)| *count == values && *of == skew)
            .expect("every configuration's weights are computed")
            .1
    };
    // the draws dealt by an atomic index, the largest first so the threads finish together
    let mut order: Vec<usize> = (0..draws.len()).collect();
    order.sort_by_key(|at| std::cmp::Reverse(draws[*at].values * draws[*at].spread));
    let next = AtomicUsize::new(0);
    let mut measured: Vec<Option<Vec<Imbalance>>> = vec![None; draws.len()];
    let finished: Vec<Vec<(usize, Vec<Imbalance>)>> = std::thread::scope(|scope| {
        let handles: Vec<_> = (0..threads.max(1))
            .map(|_| {
                let (draws, order, next) = (&draws, &order, &next);
                let weights_of = &weights_of;
                scope.spawn(move || {
                    let mut done = Vec::new();
                    loop {
                        // the next draw no thread has taken
                        let at = next.fetch_add(1, Ordering::Relaxed);
                        let Some(&index) = order.get(at) else {
                            break;
                        };
                        let draw = draws[index];
                        let loads = tablet_loads(weights_of(draw.values, draw.skew), draw.seed, draw.spread, draw.buckets);
                        // measured on every shape from the same loads
                        done.push((index, shapes.iter().map(|shape| shape.measure(&loads)).collect()));
                    }
                    done
                })
            })
            .collect();
        handles.into_iter().map(|handle| handle.join().expect("a draw's thread panicked")).collect()
    });
    // each draw's figures kept at its own position
    for (index, figures) in finished.into_iter().flatten() {
        measured[index] = Some(figures);
    }
    Results {
        draws,
        measured: measured.into_iter().map(|figures| figures.expect("every draw is measured")).collect(),
    }
}

/// Run the simulation and print its tables as markdown
///
/// # Arguments
///
/// * `options` - What the run is told
#[must_use]
pub fn simulate(options: &Options) -> String {
    // the shapes measured, one by name or all
    let shapes: Vec<Shape> = SHAPES
        .iter()
        .copied()
        .filter(|shape| options.only.as_deref().is_none_or(|only| shape.name.starts_with(only)))
        .collect();
    assert!(!shapes.is_empty(), "--only names no shape: {:?}", options.only);
    // every draw
    let mut draws = Vec::new();
    for values in VALUES {
        for skew in SKEWS {
            for spread in SPREADS {
                for buckets in BUCKETS {
                    for seed in 0..options.seeds {
                        draws.push(Draw {
                            values,
                            skew,
                            spread,
                            buckets,
                            seed,
                        });
                    }
                }
            }
        }
    }
    let results = run(draws, &shapes, options.threads);
    let mut out = String::new();
    header(&mut out, options, &shapes);
    spread_one(&mut out, &results, &shapes);
    by_spread(&mut out, &results, &shapes);
    smallest(&mut out, &results, &shapes);
    verdict(&mut out, &results, &shapes);
    out
}

/// The page's head: what was simulated and how
///
/// # Arguments
///
/// * `out` - The page
/// * `options` - What the run was told
/// * `shapes` - The shapes measured
fn header(out: &mut String, options: &Options, shapes: &[Shape]) {
    // what the page is and how it was made
    let _ = writeln!(out, "# X21 placement values over tablets, simulated\n");
    let _ = writeln!(
        out,
        "Seeded: {} draws of which values are hot a configuration, the same tables on every run whatever the \
         threads. Each value's writes are split evenly over its buckets (the exact expectation, not a sample); a \
         bucket's tablet is the top twelve bits of a hash of the value and the bucket (`hashed`, W8's), the value's \
         tablet and every `4096 / spread`-th after it (`spaced`), or, for writes in time order, the one bucket a \
         value's current encoding hashes to (`time-ordered`). Tablets are dealt to nodes, shards and groups by the \
         product's `owner_of`, one group a primary node and shard, led by its primary at equal weights, its copies the \
         next nodes round.\n",
        options.seeds
    );
    let _ = writeln!(
        out,
        "H is the hottest group's share of the writes over the mean group's: where the same table placed by its \
         whole key holds every group at a rate, a declared order's hottest group is at H times it. 1 / H is the \
         share of the whole-key table's write rate the declared order carries before its hottest group reaches the \
         rate every whole-key group reaches together. Medians over the seeds, the worst seed in brackets.\n"
    );
    // the shapes, with the context figure the rule does not use
    let _ = writeln!(out, "| Shape | Nodes | Shards a node | Groups | Copies | Whole-key rate at {GROUP_RATE} a group |");
    let _ = writeln!(out, "| --- | ---: | ---: | ---: | ---: | ---: |");
    for shape in shapes {
        let _ = writeln!(
            out,
            "| {} | {} | {} | {} | {} | {:.0} |",
            shape.name,
            shape.nodes,
            shape.shards,
            shape.groups(),
            shape.copies,
            shape.groups() as f64 * GROUP_RATE
        );
    }
    let _ = writeln!(
        out,
        "\nThe rate a group is X10's 4,900 small rows a second at depth 32 on the lab, bound by that depth rather \
         than a group's capacity: context for 1 / H, never a rule.\n"
    );
}

/// The table at spread one, every shape, count and skew
///
/// # Arguments
///
/// * `out` - The page
/// * `results` - Every draw measured
/// * `shapes` - The shapes measured
fn spread_one(out: &mut String, results: &Results, shapes: &[Shape]) {
    let _ = writeln!(out, "## At spread one\n");
    let _ = writeln!(
        out,
        "| Shape | Values | Skew | Hottest value | Tablet | Group H | Leader | Member | 1 / H |"
    );
    let _ = writeln!(out, "| --- | ---: | --- | ---: | ---: | ---: | ---: | ---: | ---: |");
    for (at, shape) in shapes.iter().enumerate() {
        for values in VALUES {
            for skew in SKEWS {
                // every seed of this configuration at spread one, buckets hashed (one bucket either way)
                let seeds = results.seeds(at, values, skew, 1, Buckets::Hashed);
                let (tablet, _) = median_worst(seeds.iter().map(|imb| imb.tablet).collect());
                let (group, group_worst) = median_worst(seeds.iter().map(|imb| imb.group).collect());
                let (leader, leader_worst) = median_worst(seeds.iter().map(|imb| imb.leader).collect());
                let (member, member_worst) = median_worst(seeds.iter().map(|imb| imb.member).collect());
                let hottest = skew.weights(values)[0];
                let _ = writeln!(
                    out,
                    "| {} | {} | {} | {:.2}% | {:.1} | {:.2} [{:.2}] | {:.2} [{:.2}] | {:.2} [{:.2}] | {:.2} |",
                    shape.name,
                    values,
                    skew.name(),
                    hottest * 100.0,
                    tablet,
                    group,
                    group_worst,
                    leader,
                    leader_worst,
                    member,
                    member_worst,
                    1.0 / group
                );
            }
        }
    }
    let _ = writeln!(out);
}

/// H by spread at the judged count of values, every skew and way of placing buckets
///
/// # Arguments
///
/// * `out` - The page
/// * `results` - Every draw measured
/// * `shapes` - The shapes measured
fn by_spread(out: &mut String, results: &Results, shapes: &[Shape]) {
    let _ = writeln!(out, "## H by spread, {JUDGED_VALUES} values\n");
    for (at, shape) in shapes.iter().enumerate() {
        let _ = writeln!(out, "### {}\n", shape.name);
        // a column a spread
        let _ = write!(out, "| Skew | Buckets |");
        for spread in SPREADS {
            let _ = write!(out, " {spread} |");
        }
        let _ = write!(out, "\n| --- | --- |");
        for _ in SPREADS {
            let _ = write!(out, " ---: |");
        }
        let _ = writeln!(out);
        for skew in SKEWS {
            for buckets in BUCKETS {
                let _ = write!(out, "| {} | {} |", skew.name(), buckets.name());
                for spread in SPREADS {
                    let seeds = results.seeds(at, JUDGED_VALUES, skew, spread, buckets);
                    let (group, _) = median_worst(seeds.iter().map(|imb| imb.group).collect());
                    let _ = write!(out, " {group:.2} |");
                }
                let _ = writeln!(out);
            }
        }
        // the bound no placement of the hottest value's buckets beats
        let hottest = JUDGED_SKEW.weights(JUDGED_VALUES)[0];
        let _ = write!(out, "| {} | bound `G · p / N` |", JUDGED_SKEW.name());
        for spread in SPREADS {
            let _ = write!(out, " {:.2} |", shape.groups() as f64 * hottest / spread as f64);
        }
        let _ = writeln!(out, "\n");
    }
}

/// The smallest spread holding H at or under the rule's factor, every shape, count and skew
///
/// # Arguments
///
/// * `out` - The page
/// * `results` - Every draw measured
/// * `shapes` - The shapes measured
fn smallest(out: &mut String, results: &Results, shapes: &[Shape]) {
    let _ = writeln!(out, "## The smallest spread with H at most {RULE_H}\n");
    let _ = writeln!(
        out,
        "The median seed's, then the worst seed's; `none to 4096` where no spread tried holds it. Writes in time \
         order are left out: they hold H at spread one's whatever the spread.\n"
    );
    let _ = writeln!(out, "| Shape | Values | Skew | Hashed | Hashed, worst | Spaced | Spaced, worst |");
    let _ = writeln!(out, "| --- | ---: | --- | ---: | ---: | ---: | ---: |");
    for (at, shape) in shapes.iter().enumerate() {
        for values in VALUES {
            for skew in SKEWS {
                let (hashed, hashed_worst) = smallest_spread(results, at, values, skew, Buckets::Hashed);
                let (spaced, spaced_worst) = smallest_spread(results, at, values, skew, Buckets::Spaced);
                let _ = writeln!(
                    out,
                    "| {} | {} | {} | {} | {} | {} | {} |",
                    shape.name,
                    values,
                    skew.name(),
                    hashed,
                    hashed_worst,
                    spaced,
                    spaced_worst
                );
            }
        }
    }
    let _ = writeln!(out);
}

/// Rule 3's verdict, at the judged count and skew on the lab's shape and the largest
///
/// # Arguments
///
/// * `out` - The page
/// * `results` - Every draw measured
/// * `shapes` - The shapes measured
fn verdict(out: &mut String, results: &Results, shapes: &[Shape]) {
    let _ = writeln!(out, "## Rule 3\n");
    let _ = writeln!(
        out,
        "A group is past its commit rate at spread one when H passes {RULE_H} at {} over {JUDGED_VALUES} values, \
         on the lab's shape and on 50 × 24.\n",
        JUDGED_SKEW.name()
    );
    for (at, shape) in shapes.iter().enumerate() {
        // only the shapes the rule names
        if !(shape.name.starts_with("lab") || shape.name.starts_with("50")) {
            continue;
        }
        let seeds = results.seeds(at, JUDGED_VALUES, JUDGED_SKEW, 1, Buckets::Hashed);
        let (group, worst) = median_worst(seeds.iter().map(|imb| imb.group).collect());
        let (hashed, hashed_worst) = smallest_spread(results, at, JUDGED_VALUES, JUDGED_SKEW, Buckets::Hashed);
        let _ = writeln!(
            out,
            "- **{}**: H {group:.2} [{worst:.2}] at spread one, so the rule is {}; H at most {RULE_H} from spread \
             {hashed} hashed ({hashed_worst} for the worst seed).",
            shape.name,
            if group > RULE_H { "met" } else { "not met" }
        );
    }
}

#[cfg(test)]
mod tests {
    use super::{median_worst, simulate, Options};

    /// The median is the middle seed's, the lower of two, and the worst the largest
    #[test]
    fn the_median_and_worst_are_read_from_sorted_seeds() {
        assert_eq!(median_worst(vec![3.0, 1.0, 2.0, 4.0]), (2.0, 4.0));
        assert_eq!(median_worst(vec![5.0]), (5.0, 5.0));
    }

    /// The tables do not depend on how many threads ran the draws
    #[test]
    #[ignore = "runs the whole lab shape's simulation twice, a minute or more in a debug build"]
    fn the_tables_are_the_same_whatever_the_threads() {
        let one = simulate(&Options {
            threads: 1,
            seeds: 2,
            only: Some("lab".to_string()),
        });
        let four = simulate(&Options {
            threads: 4,
            seeds: 2,
            only: Some("lab".to_string()),
        });
        assert_eq!(one, four);
    }
}
