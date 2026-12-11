//! What the comparison benches share: the loops they time and the tables they print.
//!
//! A bench is a list of tables. Each table is one workload, run the same way by gateline and by
//! what it is compared with. Every number is nanoseconds for one operation, so lower is better,
//! and the last column says how each row stands against gateline's.
//!
//! Words after `--` pick tables by a part of their name:
//!
//! ```sh
//! cargo bench -p gateline-compare --bench semaphores -- "one thread"
//! ```
//!
//! `ROUNDS`, `OPS` and `WORKERS` in the environment change how long a run takes and how many
//! runtime threads it uses.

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

/// How many times each row of a table is run. The median is reported.
pub fn rounds() -> usize {
    static ROUNDS: OnceLock<usize> = OnceLock::new();
    *ROUNDS.get_or_init(|| setting("ROUNDS", 7) as usize)
}

/// Operations for each task, or for the one caller, in a round.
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

/// Spawn `tasks` tasks, each made by `task` from its number and each doing [`ops`] operations,
/// and wait for all of them. Returns nanoseconds for one operation: the wall time over every
/// operation of every task.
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

/// Time `calls` operations made one after another by `caller`, which is handed the count and
/// makes them. Returns nanoseconds for one operation.
pub async fn alone<F: Future<Output = ()>>(calls: u64, caller: impl FnOnce(u64) -> F) -> f64 {
    let began = Instant::now();
    caller(calls).await;
    began.elapsed().as_nanos() as f64 / calls as f64
}

/// What one round of one row measured.
#[derive(Clone, Copy)]
pub struct Measure {
    /// Nanoseconds for one operation.
    pub ns: f64,
    /// A second number, for a table that names one in [`Table::also`]: how many lookups a
    /// query answered, say.
    pub also: f64,
}

impl From<f64> for Measure {
    fn from(ns: f64) -> Measure {
        Measure { ns, also: 0.0 }
    }
}

/// One round of one row: runs the workload once and says what it measured.
pub type Round = Box<dyn Fn() -> Measure>;

/// A round from a closure that returns nanoseconds for one operation, or a [`Measure`].
pub fn round<M: Into<Measure>>(run: impl Fn() -> M + 'static) -> Round {
    Box::new(move || run().into())
}

/// Whose row it is.
#[derive(Clone, Copy, PartialEq, Eq)]
pub enum Side {
    /// The workload with nothing in it: what every other row is over.
    Floor,
    /// gateline's row. A table has one.
    Gateline,
    /// What gateline is compared with.
    Other,
}

/// One row of a table.
pub struct Row {
    name: &'static str,
    side: Side,
    round: Round,
}

/// The workload with nothing in it. What the other rows add is counted from here.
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

/// A row gateline is compared with.
pub fn other<M: Into<Measure>>(name: &'static str, run: impl Fn() -> M + 'static) -> Row {
    Row {
        name,
        side: Side::Other,
        round: round(run),
    }
}

/// One workload, and everything that runs it.
pub struct Table {
    /// What a word on the command line picks the table by.
    pub name: &'static str,
    /// What an operation is, in a line.
    pub about: &'static str,
    /// What the rows' second number is, if they have one; see [`Measure::also`].
    pub also: Option<&'static str>,
    /// At most one floor, exactly one gateline row, and what it is compared with.
    pub rows: Vec<Row>,
}

/// A stack of layers built two ways: with another crate's layers throughout, and with
/// gateline's layer standing in for the ones it replaces.
pub struct Pair {
    /// The stack, outermost layer first.
    pub name: &'static str,
    /// The stack as the other crate builds it.
    pub theirs: Round,
    /// The same stack with gateline's layer in it.
    pub ours: Round,
}

/// Stacks that grow by a layer a line, each built both ways.
pub struct Stacks {
    /// What a word on the command line picks the table by.
    pub name: &'static str,
    /// What an operation is, in a line.
    pub about: &'static str,
    /// The service with no layers: what a stack's cost is counted over.
    pub floor: Round,
    /// What the two columns are.
    pub columns: (&'static str, &'static str),
    /// The stacks, each one layer more than the one before.
    pub pairs: Vec<Pair>,
}

/// The rounds of one row: nanoseconds for one operation, sorted, and the second number of
/// each, sorted too.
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

    /// The median of the rounds' second numbers.
    fn also(&self) -> f64 {
        self.also[self.also.len() / 2]
    }

    /// Do the two samples' ranges overlap? Then neither is clearly the faster.
    fn overlaps(&self, other: &Sample) -> bool {
        self.least() <= other.most() && other.least() <= self.most()
    }
}

/// Run every row [`rounds`] times, going round the rows in turn so that each sees the same
/// drift of the machine.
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

/// How `theirs` stands against `ours`, both in nanoseconds and both over the same floor.
/// About the same if their rounds overlap, which is `level`, or if they are within a
/// twentieth of each other, which would read as 1.0x of something.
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
        let adds = if floor.is_some() { "it adds" } else { "" };
        let also = self.also.map(|what| format!("  {what:>18}"));
        println!(
            "   {:<44} {:>8}  {:>15}  {:>8}{}   against gateline",
            "",
            "ns/op",
            "least to most",
            adds,
            also.as_deref().unwrap_or("")
        );
        for (row, sample) in self.rows.iter().zip(&samples) {
            let mark = if row.side == Side::Gateline { ">" } else { " " };
            let range = format!("{:.1} to {:.1}", sample.least(), sample.most());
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
        println!(
            "   What a stack adds to the service alone, which is {floor:.1} ns, and what its \
             last layer added."
        );
        println!();
        println!(
            "   {:<44} {:>26}  {:>26}   against gateline",
            "", self.columns.0, self.columns.1
        );
        println!(
            "   {:<44} {:>12} {:>13}  {:>12} {:>13}",
            "the stack, outermost layer first", "adds", "last layer", "adds", "last layer"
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

/// What a bench prints: tables of rows, and tables of stacks.
pub enum Comparison {
    /// One workload, gateline's row beside the others'.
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

/// Run the comparisons the command line picks, or all of them, and print each as it is done.
/// `--list` prints their names and runs nothing.
pub fn run(title: &str, comparisons: Vec<Comparison>) {
    let args: Vec<String> = std::env::args().skip(1).collect();
    if args.iter().any(|arg| arg == "--list") {
        for comparison in &comparisons {
            println!("{}", comparison.name());
        }
        return;
    }
    // Cargo passes `--bench` too; a table is picked by a word, not a flag.
    let words: Vec<&String> = args.iter().filter(|arg| !arg.starts_with('-')).collect();
    println!("{title}");
    println!(
        "Nanoseconds for one operation, the median of {} rounds: lower is better. {} runtime \
         threads, {} operations a caller a round.",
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
        println!("No table is named that. The tables are:");
        for comparison in &comparisons {
            println!("  {}", comparison.name());
        }
    }
}
