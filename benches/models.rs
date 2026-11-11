//! The models side by side, through the tokio driver: `cargo bench --bench models --features
//! tokio`. Tasks on a multi-thread runtime each take a slot, hold it across one yield, and give
//! it back, as work that awaits something under its slot does.
//!
//! - `semaphore`: `tokio::sync::Semaphore`, for scale. It orders nothing by urgency.
//! - `dispatch`: `Pool::submit`, and a runner task the dispatch closure spawns per departure.
//! - `lease`: `Pool::lease`; the caller runs under the slot.
//! - `enter`: `Pool::enter` with a key of the caller's own, so every caller leads.
//!
//! With one caller, where the scheduler sleeps between requests and every request that goes
//! through it pays for the wake; with two callers for one slot; and with sixteen, for a slot
//! each, where a lease never meets the scheduler, and for four, where most requests queue.
//! `ns/op` is wall time over operations, all tasks together: throughput, not latency. Medians
//! over rounds.
//!
//! Every pool model runs under both tokio drivers: `spawn`, whose task does every pass, and
//! `spawn_combining`, where the caller whose ring finds the scheduler asleep passes for it.

use std::{
    sync::Arc,
    time::{
        Duration,
        Instant,
    },
};

use gateline::{
    Departure,
    Outcome,
    Policy,
    Pool,
    Scheduler,
    Submission,
    Turn,
    driver,
    profile::Profile,
};
use tokio::{
    runtime::Runtime,
    sync::Semaphore,
    task::yield_now,
};

const WORKERS: usize = 4;
const OPS: u64 = 20_000;
const ROUNDS: usize = 5;

fn runtime() -> Runtime {
    tokio::runtime::Builder::new_multi_thread()
        .worker_threads(WORKERS)
        .enable_time()
        .build()
        .expect("a runtime")
}

/// The median over rounds of the time `round` takes, per operation.
fn measure(
    name: &str,
    tasks: u64,
    slots: u16,
    combining: bool,
    round: fn(u64, u16, bool) -> Duration,
) {
    let mut times: Vec<Duration> = (0..ROUNDS)
        .map(|_| round(tasks, slots, combining))
        .collect();
    times.sort_unstable();
    let ns = times[ROUNDS / 2].as_nanos() as f64 / (tasks * OPS) as f64;
    println!(
        "{name:<36} {tasks:>5} {slots:>5} {ns:>10.1} {:>10.2}",
        1e3 / ns
    );
}

/// The tokio driver, of one kind or the other.
fn drive<P: Send + 'static, A: Send + 'static>(
    combining: bool,
    pool: Pool<P, A>,
    scheduler: Scheduler<P, A>,
    dispatch: impl FnMut(Departure) + Send + 'static,
) -> driver::tokio::Handle {
    if combining {
        driver::tokio::spawn_combining(pool, scheduler, dispatch)
    } else {
        driver::tokio::spawn(pool, scheduler, dispatch)
    }
}

fn semaphore(tasks: u64, slots: u16, _: bool) -> Duration {
    runtime().block_on(async {
        let permits = Arc::new(Semaphore::new(usize::from(slots)));
        let began = Instant::now();
        let tasks: Vec<_> = (0..tasks)
            .map(|_| {
                let permits = Arc::clone(&permits);
                tokio::spawn(async move {
                    for _ in 0..OPS {
                        let permit = permits.acquire().await.expect("open");
                        yield_now().await;
                        drop(permit);
                    }
                })
            })
            .collect();
        for task in tasks {
            task.await.expect("ran");
        }
        began.elapsed()
    })
}

fn dispatch(tasks: u64, slots: u16, combining: bool) -> Duration {
    runtime().block_on(async {
        let (pool, scheduler) = Pool::<u64, u64>::new(slots, 256, Policy::for_slots(slots));
        let runner = pool.clone();
        let handle = drive(combining, pool.clone(), scheduler, move |departure| {
            let pool = runner.clone();
            tokio::spawn(async move {
                yield_now().await;
                for member in pool.members(&departure) {
                    if let Some(payload) = pool.payload(member) {
                        let _ = pool.answer(member, payload);
                    }
                }
                pool.complete(&departure);
            });
        });
        let began = Instant::now();
        let tasks: Vec<_> = (0..tasks)
            .map(|task| {
                let pool = pool.clone();
                tokio::spawn(async move {
                    for _ in 0..OPS {
                        let ticket = loop {
                            match pool.submit(Submission::new(Profile::write(), task)) {
                                Ok(ticket) => break ticket,
                                Err(_) => yield_now().await,
                            }
                        };
                        assert!(matches!(ticket.await, Outcome::Done(_)));
                    }
                })
            })
            .collect();
        for task in tasks {
            task.await.expect("ran");
        }
        let elapsed = began.elapsed();
        handle.stop();
        handle.join().await.expect("stopped");
        elapsed
    })
}

fn lease(tasks: u64, slots: u16, combining: bool) -> Duration {
    runtime().block_on(async {
        let (pool, scheduler) = Pool::<(), ()>::new(slots, 256, Policy::for_slots(slots));
        let handle = drive(combining, pool.clone(), scheduler, |_| {
            unreachable!("callers run their own work")
        });
        let began = Instant::now();
        let tasks: Vec<_> = (0..tasks)
            .map(|_| {
                let pool = pool.clone();
                tokio::spawn(async move {
                    for _ in 0..OPS {
                        let leasing = loop {
                            match pool.lease(Profile::write()) {
                                Ok(leasing) => break leasing,
                                Err(_) => yield_now().await,
                            }
                        };
                        let lease = leasing.await.expect("not refused");
                        yield_now().await;
                        drop(lease);
                    }
                })
            })
            .collect();
        for task in tasks {
            task.await.expect("ran");
        }
        let elapsed = began.elapsed();
        handle.stop();
        handle.join().await.expect("stopped");
        elapsed
    })
}

fn enter(tasks: u64, slots: u16, combining: bool) -> Duration {
    runtime().block_on(async {
        let (pool, scheduler) = Pool::<u64, u64>::new(slots, 256, Policy::for_slots(slots));
        let handle = drive(combining, pool.clone(), scheduler, |_| {
            unreachable!("callers run their own work")
        });
        let began = Instant::now();
        let tasks: Vec<_> = (0..tasks)
            .map(|task| {
                let pool = pool.clone();
                tokio::spawn(async move {
                    let key = task + 1;
                    for _ in 0..OPS {
                        let entering = loop {
                            match pool.enter(Submission::new(Profile::read(), key).keyed(key)) {
                                Ok(entering) => break entering,
                                Err(_) => yield_now().await,
                            }
                        };
                        match entering.await {
                            Turn::Lead(lead) => {
                                yield_now().await;
                                let _ = lead.answer(key);
                                lead.finish();
                            }
                            _ => panic!("a key of its own: it leads"),
                        }
                    }
                })
            })
            .collect();
        for task in tasks {
            task.await.expect("ran");
        }
        let elapsed = began.elapsed();
        handle.stop();
        handle.join().await.expect("stopped");
        elapsed
    })
}

fn main() {
    println!("workers {WORKERS}, ops per task {OPS}, rounds {ROUNDS}\n");
    println!(
        "{:<36} {:>5} {:>5} {:>10} {:>10}",
        "model", "tasks", "slots", "ns/op", "Mops/s"
    );
    // One caller, so the scheduler sleeps between requests; two for one slot; then a slot per
    // task and a quarter as many, under load.
    for (tasks, slots) in [(1, 1), (2, 1), (16, 16), (16, 4)] {
        measure("semaphore", tasks, slots, false, semaphore);
        measure("dispatch", tasks, slots, false, dispatch);
        measure("dispatch, combining", tasks, slots, true, dispatch);
        measure("lease", tasks, slots, false, lease);
        measure("lease, combining", tasks, slots, true, lease);
        measure("enter", tasks, slots, false, enter);
        measure("enter, combining", tasks, slots, true, enter);
        println!();
    }
}
