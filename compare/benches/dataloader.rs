//! `Pool::batch` beside the `dataloader` crate's `Loader`: lookups asked for one at a time
//! and answered by one query for many.
//!
//! ```sh
//! cargo bench -p gateline-compare --bench dataloader
//! cargo bench -p gateline-compare --bench dataloader -- "16 tasks"
//! cargo bench -p gateline-compare --bench dataloader -- --list
//! ```
//!
//! An operation is one lookup: a task asks for the value of its key and is answered. The
//! query a batch makes answers every key in it after one yield, where a database would take a
//! round trip, so the tables are what the batching itself costs. Beside the time is how many
//! lookups a query answered: with a real query that is the larger part of what a loader
//! saves.
//!
//! Both run one query at a time. The loader does whatever is asked of it; the pool has one
//! slot. The loader is `dataloader::non_cached::Loader`, which remembers no answers: the
//! pool remembers none either.
//!
//! - **as they come**: each as its documentation sets it up. The loader waits ten yields for
//!   more lookups before it runs a query. The pool runs a query as soon as its slot is
//!   free, for whoever asked while the query before was out.
//! - **full batches**: each told to wait for a batch of every task: the loader by its batch
//!   size, the pool by the batch size and a millisecond's linger.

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

/// The key every lookup of the pool's batches under.
const LOOKUPS: u64 = 1;

/// Who looks things up, and how a batch is gathered.
#[derive(Clone, Copy)]
struct Load {
    /// So many tasks at once, each looking up a key of its own, over and over.
    tasks: u64,
    /// Wait for a batch of every task, where the default is to take what has come.
    full: bool,
}

/// What a round measured: nanoseconds for one lookup, and lookups for each query.
fn measured(ns: f64, load: Load, queries: &AtomicU64) -> Measure {
    let lookups = load.tasks * ops();
    Measure {
        ns,
        also: lookups as f64 / queries.load(Ordering::Relaxed).max(1) as f64,
    }
}

/// The one query a batch makes for the `dataloader` crate: every key asked for, after one
/// yield.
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

/// `dataloader::non_cached::Loader`, as its documentation shows it used: `load(key).await`.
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

/// `Pool::batch`: whichever caller is given the slot runs the query for everyone in its
/// batch.
fn pool(load: Load) -> Measure {
    runtime().block_on(async {
        let queries = Arc::new(AtomicU64::new(0));
        // Room for every task to wait at once, whatever its priority.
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
        also: Some("lookups a query"),
        rows: vec![
            gateline("gateline: Pool::batch", move || pool(load)),
            other("dataloader: Loader", move || loader(load)),
        ],
    })
}

fn main() {
    let come = "Each as documented: the loader waits ten yields, the pool takes who has asked.";
    let full = "Each told to wait for a batch of every task before it runs a query.";
    let table = |name, about, tasks, full| lookups(name, about, Load { tasks, full });
    run(
        "Pool::batch and dataloader's Loader: lookups answered by one query for many",
        vec![
            table("as they come: one task", come, 1, false),
            table("as they come: 16 tasks", come, 16, false),
            table("as they come: 64 tasks", come, 64, false),
            table("full batches: 16 tasks", full, 16, true),
            table("full batches: 64 tasks", full, 64, true),
        ],
    );
}
