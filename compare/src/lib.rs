//! Shared harness for the comparison benches: the loops they time and the tables they print.
//!
//! A bench is a list of tables. Each table is one workload, run the same way by gateline and by
//! the crates it is compared with. All numbers are ns/op, lower is better, and the last column
//! compares each row with gateline's.
//!
//! Words after `--` filter tables by name:
//!
//! ```sh
//! cargo bench -p gateline-compare --bench semaphores -- "1 thread"
//! ```
//!
//! The `ROUNDS`, `OPS`, and `WORKERS` env vars set the rounds per row, the operations per
//! round, and the runtime's threads.

use std::{
    future::Future,
    sync::OnceLock,
    time::Instant,
};

use tokio::runtime::Runtime;

/// A number from the environment, or `default`.
fn setting(name: &str, default: u64) -> u64 {
    std::env::var(name)
        .ok()
        .and_then(|value| value.parse().ok())
        .unwrap_or(default)
}

/// Rounds per row. The median is reported.
pub fn rounds() -> usize {
    static ROUNDS: OnceLock<usize> = OnceLock::new();
    *ROUNDS.get_or_init(|| setting("ROUNDS", 7) as usize)
}

/// Operations per task (or per caller) in one round.
pub fn ops() -> u64 {
    static OPS: OnceLock<u64> = OnceLock::new();
    *OPS.get_or_init(|| setting("OPS", 20_000))
}

/// The runtime's worker threads.
pub fn workers() -> usize {
    static WORKERS: OnceLock<usize> = OnceLock::new();
    *WORKERS.get_or_init(|| setting("WORKERS", 4) as usize)
}

/// A multi-thread tokio runtime with [`workers`] threads.
pub fn runtime() -> Runtime {
    tokio::runtime::Builder::new_multi_thread()
        .worker_threads(workers())
        .enable_time()
        .build()
        .expect("a runtime")
}

/// Spawn `tasks` tasks, each built by `task` from its index and each doing [`ops`] operations,
/// and wait for all of them. Returns ns/op: wall time divided by the total operations of all
/// tasks.
pub async fn tasks<F>(tasks: u64, task: impl Fn(u64) -> F) -> f64
where
    F: Future<Output = ()> + Send + 'static,
{
    let began = Instant::now();
    let handles: Vec<_> = (0..tasks).map(|n| tokio::spawn(task(n))).collect();
    for handle in handles {
        handle.await.expect("a task panicked");
    }
    began.elapsed().as_nanos() as f64 / (tasks * ops()) as f64
}

/// Time `calls` sequential operations made by `caller`, which is passed the count. Returns
/// ns/op.
pub async fn alone<F: Future<Output = ()>>(calls: u64, caller: impl FnOnce(u64) -> F) -> f64 {
    let began = Instant::now();
    caller(calls).await;
    began.elapsed().as_nanos() as f64 / calls as f64
}

/// The result of one round of one row.
#[derive(Clone, Copy)]
pub struct Measure {
    /// ns/op.
    pub ns: f64,
    /// A second metric, for tables that name one in [`Table::also`]: lookups per query, for
    /// example.
    pub also: f64,
}

impl From<f64> for Measure {
    fn from(ns: f64) -> Measure {
        Measure { ns, also: 0.0 }
    }
}

/// One round of one row: runs the workload once and returns the measurement.
pub type Round = Box<dyn Fn() -> Measure>;

/// A round from a closure that returns ns/op or a [`Measure`].
pub fn round<M: Into<Measure>>(run: impl Fn() -> M + 'static) -> Round {
    Box::new(move || run().into())
}

/// What kind of row it is.
#[derive(Clone, Copy, PartialEq, Eq)]
pub enum Side {
    /// The baseline: the same workload with nothing under test. Overhead is measured from it.
    Floor,
    /// gateline's row. Exactly one per table.
    Gateline,
    /// A crate gateline is compared with.
    Other,
}

/// One row of a table.
pub struct Row {
    name: &'static str,
    side: Side,
    round: Round,
}

/// The baseline row: the same workload with nothing under test. Every other row's overhead is
/// measured from it.
pub fn floor<M: Into<Measure>>(name: &'static str, run: impl Fn() -> M + 'static) -> Row {
    Row {
        name,
        side: Side::Floor,
        round: round(run),
    }
}

/// gateline's row.
pub fn gateline<M: Into<Measure>>(name: &'static str, run: impl Fn() -> M + 'static) -> Row {
    Row {
        name,
        side: Side::Gateline,
        round: round(run),
    }
}

/// A row for a crate gateline is compared with.
pub fn other<M: Into<Measure>>(name: &'static str, run: impl Fn() -> M + 'static) -> Row {
    Row {
        name,
        side: Side::Other,
        round: round(run),
    }
}

/// One workload and every implementation that runs it.
pub struct Table {
    /// The name the command line filters by.
    pub name: &'static str,
    /// One line describing the workload.
    pub about: &'static str,
    /// The header of the rows' second metric, if they have one; see [`Measure::also`].
    pub also: Option<&'static str>,
    /// At most one baseline, exactly one gateline row, and the rows it is compared with.
    pub rows: Vec<Row>,
}

/// One stack of layers built two ways: entirely from another crate's layers, and with
/// gateline's layer swapped in for the ones it replaces.
pub struct Pair {
    /// The layer this stack adds to the one before it.
    pub name: &'static str,
    /// The stack built from the other crate's layers.
    pub theirs: Round,
    /// The same stack with gateline's layer swapped in.
    pub ours: Round,
}

/// Stacks that grow by one layer per row, each built both ways.
pub struct Stacks {
    /// The name the command line filters by.
    pub name: &'static str,
    /// One line describing the workload.
    pub about: &'static str,
    /// The baseline: the bare service with no layers. Overhead is measured from it.
    pub floor: Round,
    /// The two column headers: the other crate, then gateline.
    pub columns: (&'static str, &'static str),
    /// One line saying which layers gateline replaces.
    pub swap: &'static str,
    /// The stacks, each one layer more than the one before.
    pub pairs: Vec<Pair>,
}

/// All rounds of one row: ns/op, sorted, and each round's second metric, also sorted.
struct Sample {
    ns: Vec<f64>,
    also: Vec<f64>,
}

impl Sample {
    fn median(&self) -> f64 {
        self.ns[self.ns.len() / 2]
    }

    fn least(&self) -> f64 {
        self.ns[0]
    }

    fn most(&self) -> f64 {
        self.ns[self.ns.len() - 1]
    }

    /// The median of the second metric.
    fn also(&self) -> f64 {
        self.also[self.also.len() / 2]
    }

    /// Whether the two samples' ranges overlap. If so, neither is clearly faster.
    fn overlaps(&self, other: &Sample) -> bool {
        self.least() <= other.most() && other.least() <= self.most()
    }
}

/// Run every row [`rounds`] times, interleaving the rows so machine drift hits each one
/// equally.
fn sample(rounds_of: &[&Round]) -> Vec<Sample> {
    let mut samples: Vec<Vec<Measure>> = rounds_of.iter().map(|_| Vec::new()).collect();
    for _ in 0..rounds() {
        for (row, round) in rounds_of.iter().enumerate() {
            samples[row].push(round());
        }
    }
    samples
        .into_iter()
        .map(|rounds| {
            let mut ns: Vec<f64> = rounds.iter().map(|measure| measure.ns).collect();
            let mut also: Vec<f64> = rounds.iter().map(|measure| measure.also).collect();
            ns.sort_by(f64::total_cmp);
            also.sort_by(f64::total_cmp);
            Sample { ns, also }
        })
        .collect()
}

/// `theirs` vs `ours`, both as ns of overhead over the same baseline. About the same if
/// their ranges overlap (`level`) or they are within 5%, which would print as 1.0x.
fn verdict(ours: f64, theirs: f64, level: bool) -> String {
    if level || ours <= 0.0 || theirs <= 0.0 || (theirs / ours).max(ours / theirs) < 1.05 {
        return String::from("about the same");
    }
    if theirs >= ours {
        format!("{:.1}x slower", theirs / ours)
    } else {
        format!("{:.1}x faster", ours / theirs)
    }
}

impl Table {
    fn run(&self) {
        let rounds: Vec<&Round> = self.rows.iter().map(|row| &row.round).collect();
        let samples = sample(&rounds);
        let floor = self
            .rows
            .iter()
            .position(|row| row.side == Side::Floor)
            .map(|at| &samples[at]);
        let ours = self
            .rows
            .iter()
            .position(|row| row.side == Side::Gateline)
            .map(|at| &samples[at])
            .expect("a table has gateline's row");
        let over = |sample: &Sample| sample.median() - floor.map_or(0.0, Sample::median);

        println!("== {} ==", self.name);
        println!("   {}", self.about);
        println!();
        let overhead = if floor.is_some() { "overhead" } else { "" };
        let also = self.also.map(|what| format!("  {what:>18}"));
        println!(
            "   {:<44} {:>8}  {:>15}  {:>8}{}   vs gateline",
            "",
            "ns/op",
            "min - max",
            overhead,
            also.as_deref().unwrap_or("")
        );
        for (row, sample) in self.rows.iter().zip(&samples) {
            let mark = if row.side == Side::Gateline { ">" } else { " " };
            let range = format!("{:.1} - {:.1}", sample.least(), sample.most());
            let (added, against) = match row.side {
                Side::Floor => (String::new(), String::new()),
                Side::Gateline => (format!("{:.1}", over(sample)), String::new()),
                Side::Other => (
                    format!("{:.1}", over(sample)),
                    verdict(over(ours), over(sample), sample.overlaps(ours)),
                ),
            };
            let added = if floor.is_some() {
                added
            } else {
                String::new()
            };
            let also = match (self.also, row.side) {
                (None, _) => String::new(),
                (Some(_), Side::Floor) => format!("  {:>18}", ""),
                (Some(_), _) => format!("  {:>18.1}", sample.also()),
            };
            println!(
                " {mark} {:<44} {:>8.1}  {:>15}  {:>8}{}   {}",
                row.name,
                sample.median(),
                range,
                added,
                also,
                against
            );
        }
        println!();
    }
}

impl Stacks {
    fn run(&self) {
        let mut rounds: Vec<&Round> = vec![&self.floor];
        for pair in &self.pairs {
            rounds.push(&pair.theirs);
            rounds.push(&pair.ours);
        }
        let samples = sample(&rounds);
        let floor = samples[0].median();

        println!("== {} ==", self.name);
        println!("   {}", self.about);
        println!("   {}", self.swap);
        println!(
            "   Overhead vs the bare service ({floor:.1} ns/op): the whole stack, and the layer \
             that row adds."
        );
        println!();
        println!(
            "   {:<44} {:>26}  {:>26}   vs gateline",
            "", self.columns.0, self.columns.1
        );
        println!(
            "   {:<44} {:>12} {:>13}  {:>12} {:>13}",
            "stack", "total", "this layer", "total", "this layer"
        );
        let (mut before_theirs, mut before_ours) = (0.0, 0.0);
        for (at, pair) in self.pairs.iter().enumerate() {
            let (theirs, ours) = (&samples[1 + 2 * at], &samples[2 + 2 * at]);
            let (adds_theirs, adds_ours) = (theirs.median() - floor, ours.median() - floor);
            println!(
                "   {:<44} {:>12.1} {:>+13.1}  {:>12.1} {:>+13.1}   {}",
                pair.name,
                adds_theirs,
                adds_theirs - before_theirs,
                adds_ours,
                adds_ours - before_ours,
                verdict(adds_ours, adds_theirs, theirs.overlaps(ours)),
            );
            (before_theirs, before_ours) = (adds_theirs, adds_ours);
        }
        println!();
    }
}

/// What a bench prints: a table of rows or a table of stacks.
pub enum Comparison {
    /// One workload: gateline's row and the rows it is compared with.
    Table(Table),
    /// Stacks of layers, each built both ways.
    Stacks(Stacks),
}

impl Comparison {
    fn name(&self) -> &'static str {
        match self {
            Comparison::Table(table) => table.name,
            Comparison::Stacks(stacks) => stacks.name,
        }
    }
}

/// Run the comparisons the command line selects (all of them by default) and print each as it
/// finishes. `--list` prints their names and runs nothing.
pub fn run(title: &str, comparisons: Vec<Comparison>) {
    let args: Vec<String> = std::env::args().skip(1).collect();
    if args.iter().any(|arg| arg == "--list") {
        for comparison in &comparisons {
            println!("{}", comparison.name());
        }
        return;
    }
    // Cargo passes `--bench` too. Tables are filtered by plain words, not flags.
    let words: Vec<&String> = args.iter().filter(|arg| !arg.starts_with('-')).collect();
    println!("{title}");
    println!(
        "ns/op, median of {} rounds, lower is better. {} runtime threads, {} ops per caller \
         per round.",
        rounds(),
        workers(),
        ops()
    );
    println!();
    let mut ran = 0;
    for comparison in &comparisons {
        let name = comparison.name();
        if !words.is_empty() && !words.iter().any(|word| name.contains(word.as_str())) {
            continue;
        }
        ran += 1;
        match comparison {
            Comparison::Table(table) => table.run(),
            Comparison::Stacks(stacks) => stacks.run(),
        }
    }
    if ran == 0 {
        println!("No table matches. Available tables:");
        for comparison in &comparisons {
            println!("  {}", comparison.name());
        }
    }
}
