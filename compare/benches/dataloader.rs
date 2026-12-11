//! `Pool::batch` vs the `dataloader` crate's `Loader`: single lookups batched into one query.
//!
//! ```sh
//! cargo bench -p gateline-compare --bench dataloader
//! cargo bench -p gateline-compare --bench dataloader -- "16 tasks"
//! cargo bench -p gateline-compare --bench dataloader -- --list
//! ```
//!
//! One op is one lookup: a task loads the value for its key. The batch query resolves every
//! key after one yield, where a real database would take a round trip, so the tables measure
//! the overhead of batching itself. The second column is lookups per query, which is most of
//! what a loader saves once the query is real.
//!
//! Both run one query at a time: the loader by design, the pool because it has one slot. The
//! loader is `dataloader::non_cached::Loader`, so neither side caches results.
//!
//! - **default**: both set up as their docs show. The loader waits 10 yields for more lookups
//!   before running a query. The pool runs a query as soon as its slot is free, for whatever
//!   queued up during the previous one.
//! - **full batches**: both configured to wait for a full batch of one lookup per task: the
//!   loader with its max batch size, the pool with a max batch size and a 1 ms linger.

use std::{
    collections::HashMap,
    sync::{
        Arc,
        atomic::{
            AtomicU64,
            Ordering,
        },
    },
    time::Duration,
};

use dataloader::{
    BatchFn,
    non_cached::Loader,
};
use gateline::{
    Pool,
    Submission,
    profile::Profile,
};
use gateline_compare::{
    Comparison,
    Measure,
    Table,
    gateline,
    ops,
    other,
    run,
    runtime,
    tasks,
};
use tokio::task::yield_now;

/// The key every pool lookup batches under.
const LOOKUPS: u64 = 1;

/// The load, and how batches are formed.
#[derive(Clone, Copy)]
struct Load {
    /// Concurrent tasks, each looking up its own key in a loop.
    tasks: u64,
    /// Wait for a full batch (one lookup per task) instead of taking whatever is queued.
    full: bool,
}

/// One round's result: ns per lookup, and lookups per query.
fn measured(ns: f64, load: Load, queries: &AtomicU64) -> Measure {
    let lookups = load.tasks * ops();
    Measure {
        ns,
        also: lookups as f64 / queries.load(Ordering::Relaxed).max(1) as f64,
    }
}

/// The batch query for the `dataloader` crate: resolves every requested key after one yield.
struct Query {
    queries: Arc<AtomicU64>,
}

impl BatchFn<u64, u64> for Query {
    async fn load(&mut self, keys: &[u64]) -> HashMap<u64, u64> {
        self.queries.fetch_add(1, Ordering::Relaxed);
        yield_now().await;
        keys.iter().map(|&key| (key, key)).collect()
    }
}

/// `dataloader::non_cached::Loader`, used as its docs show: `load(key).await`.
fn loader(load: Load) -> Measure {
    runtime().block_on(async {
        let queries = Arc::new(AtomicU64::new(0));
        let loader = Loader::new(Query {
            queries: Arc::clone(&queries),
        });
        let loader = if load.full {
            loader.with_max_batch_size(load.tasks as usize)
        } else {
            loader
        };
        let ns = tasks(load.tasks, |task| {
            let loader = loader.clone();
            async move {
                for _ in 0..ops() {
                    assert_eq!(loader.load(task).await, task);
                }
            }
        })
        .await;
        measured(ns, load, &queries)
    })
}

/// `Pool::batch`: whichever caller gets the slot runs the query for its whole batch.
fn pool(load: Load) -> Measure {
    runtime().block_on(async {
        let queries = Arc::new(AtomicU64::new(0));
        // Enough request records for every task to queue at once, at any priority.
        let builder = Pool::<u64, u64>::builder(1).max_requests(4_096);
        let builder = if load.full {
            builder.batch_linger(Duration::from_millis(1))
        } else {
            builder
        };
        let (pool, scheduler) = builder.spawn_tokio();
        let ns = tasks(load.tasks, |task| {
            let (pool, queries) = (pool.clone(), Arc::clone(&queries));
            async move {
                let asked = Submission::new(Profile::read_batched(), task).with_key(LOOKUPS);
                let asked = if load.full {
                    asked.with_max_batch_size(load.tasks as u16)
                } else {
                    asked
                };
                for _ in 0..ops() {
                    let found = pool
                        .batch(asked, async |_slot, batch| {
                            queries.fetch_add(1, Ordering::Relaxed);
                            yield_now().await;
                            batch.respond_each(|key| *key);
                        })
                        .await;
                    assert_eq!(found, Ok(task));
                }
            }
        })
        .await;
        scheduler.stop();
        scheduler.join().await.expect("stopped");
        measured(ns, load, &queries)
    })
}

fn lookups(name: &'static str, about: &'static str, load: Load) -> Comparison {
    Comparison::Table(Table {
        name,
        about,
        also: Some("lookups/query"),
        rows: vec![
            gateline("gateline: Pool::batch", move || pool(load)),
            other("dataloader: Loader", move || loader(load)),
        ],
    })
}

fn main() {
    let defaults = "Default settings: the loader waits 10 yields, the pool takes what is queued.";
    let full = "Both wait for a full batch (one lookup per task) before running a query.";
    let table = |name, about, tasks, full| lookups(name, about, Load { tasks, full });
    run(
        "Pool::batch vs dataloader::Loader. One op = one lookup, batched into shared queries.",
        vec![
            table("default: 1 task", defaults, 1, false),
            table("default: 16 tasks", defaults, 16, false),
            table("default: 64 tasks", defaults, 64, false),
            table("full batches: 16 tasks", full, 16, true),
            table("full batches: 64 tasks", full, 64, true),
        ],
    );
}
