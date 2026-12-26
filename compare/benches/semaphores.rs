//! `Pool::acquire` vs the semaphores in `tokio`, `async-lock`, `asyncband`, and `saa`.
//!
//! ```sh
//! cargo bench -p gateline-compare --bench semaphores
//! cargo bench -p gateline-compare --bench semaphores -- "1 thread"
//! cargo bench -p gateline-compare --bench semaphores -- --list
//! ```
//!
//! One op is one acquire + release. None of the other semaphores has priorities, weighted
//! permits, or exclusive drains, so these tables compare the cost of a permit, not the
//! features.
//!
//! - **threads**: N threads, each acquiring and releasing in a loop. Uncontended: there are
//!   twice as many permits as threads. This is the cost of the primitive itself, on one core
//!   and across several.
//! - **tasks**: tokio tasks on four runtime threads, each holding its permit across one
//!   yield. The baseline row is the same loop with no semaphore.

use std::{
    future::Future,
    hint::black_box,
    pin::pin,
    sync::{
        Arc,
        Barrier,
    },
    task::{
        Context,
        Waker,
    },
    thread,
    time::Instant,
};

use gateline::{
    Error,
    Pool,
    profile::Profile,
};
use gateline_compare::{
    Comparison,
    Table,
    floor,
    gateline,
    ops,
    other,
    run,
    runtime,
    tasks,
};
use tokio::task::yield_now;

/// `count` threads, started together, each running the future `task` builds: a loop of N
/// operations, each an `.await` that finds a permit free. Nothing waits, so one poll runs it to
/// completion. Returns ns/op as seen by each thread.
fn threads<F: Future<Output = ()>>(count: usize, task: impl Fn(u64) -> F + Sync) -> f64 {
    let each = ops() * 100;
    let barrier = Barrier::new(count);
    let (task, barrier) = (&task, &barrier);
    let spans: Vec<(Instant, Instant)> = thread::scope(|scope| {
        let workers: Vec<_> = (0..count)
            .map(|_| {
                scope.spawn(move || {
                    let mut task = pin!(task(each));
                    barrier.wait();
                    let began = Instant::now();
                    let polled = task.as_mut().poll(&mut Context::from_waker(Waker::noop()));
                    let ended = Instant::now();
                    assert!(polled.is_ready(), "a permit was free every time");
                    (began, ended)
                })
            })
            .collect();
        workers
            .into_iter()
            .map(|worker| worker.join().expect("a thread panicked"))
            .collect()
    });
    let began = spans.iter().map(|span| span.0).min().expect("a thread");
    let ended = spans.iter().map(|span| span.1).max().expect("a thread");
    (ended - began).as_nanos() as f64 / each as f64
}

/// Threads that each acquire and release in a loop, with twice as many permits as threads, so
/// none ever waits.
fn uncontended(name: &'static str, about: &'static str, count: usize) -> Comparison {
    let permits = count * 2;
    Comparison::Table(Table {
        name,
        about,
        also: None,
        rows: vec![
            gateline("gateline: Pool::acquire", move || {
                let (pool, _scheduler) = Pool::slots(permits as u16).build();
                let pool = &pool;
                threads(count, move |each| async move {
                    for _ in 0..each {
                        let permit = pool.acquire(Profile::interactive()).await.expect("room");
                        drop(black_box(permit));
                    }
                })
            }),
            other("tokio: Semaphore", move || {
                let permits = &tokio::sync::Semaphore::new(permits);
                threads(count, move |each| async move {
                    for _ in 0..each {
                        let permit = permits.acquire().await.expect("open");
                        drop(black_box(permit));
                    }
                })
            }),
            other("async-lock: Semaphore", move || {
                let permits = &async_lock::Semaphore::new(permits);
                threads(count, move |each| async move {
                    for _ in 0..each {
                        let permit = permits.acquire().await;
                        drop(black_box(permit));
                    }
                })
            }),
            other("asyncband: Semaphore", move || {
                let permits = &asyncband::semaphore::Semaphore::new(permits);
                threads(count, move |each| async move {
                    for _ in 0..each {
                        let permit = permits.acquire(1).await;
                        drop(black_box(permit));
                    }
                })
            }),
            other("saa: Semaphore", move || {
                let permits = &saa::Semaphore::with_permits(permits);
                threads(count, move |each| async move {
                    for _ in 0..each {
                        permits.acquire_async().await;
                        assert!(black_box(permits.release()));
                    }
                })
            }),
        ],
    })
}

/// Tasks that each acquire a permit, yield once while holding it, and release it.
fn held(name: &'static str, about: &'static str, count: u64, permits: usize) -> Comparison {
    Comparison::Table(Table {
        name,
        about,
        also: None,
        rows: vec![
            floor("baseline (no semaphore)", move || {
                runtime().block_on(tasks(count, |_| async {
                    for _ in 0..ops() {
                        yield_now().await;
                    }
                }))
            }),
            gateline("gateline: Pool::acquire", move || {
                runtime().block_on(async {
                    let (pool, scheduler) = Pool::slots(permits as u16).spawn_tokio();
                    let ns = tasks(count, |_| {
                        let pool = pool.clone();
                        async move {
                            for _ in 0..ops() {
                                let permit = loop {
                                    match pool.acquire(Profile::interactive()).await {
                                        Ok(permit) => break permit,
                                        // The request table is briefly full: retry.
                                        Err(Error::Full) => yield_now().await,
                                        Err(Error::Rejected) => panic!("nothing is shed"),
                                        Err(Error::Closed) => panic!("the scheduler runs"),
                                    }
                                };
                                yield_now().await;
                                drop(permit);
                            }
                        }
                    })
                    .await;
                    scheduler.stop();
                    scheduler.join().await.expect("stopped");
                    ns
                })
            }),
            other("tokio: Semaphore", move || {
                runtime().block_on(async {
                    let permits = Arc::new(tokio::sync::Semaphore::new(permits));
                    tasks(count, |_| {
                        let permits = Arc::clone(&permits);
                        async move {
                            for _ in 0..ops() {
                                let permit = permits.acquire().await.expect("open");
                                yield_now().await;
                                drop(permit);
                            }
                        }
                    })
                    .await
                })
            }),
            other("async-lock: Semaphore", move || {
                runtime().block_on(async {
                    let permits = Arc::new(async_lock::Semaphore::new(permits));
                    tasks(count, |_| {
                        let permits = Arc::clone(&permits);
                        async move {
                            for _ in 0..ops() {
                                let permit = permits.acquire().await;
                                yield_now().await;
                                drop(permit);
                            }
                        }
                    })
                    .await
                })
            }),
            other("asyncband: Semaphore", move || {
                runtime().block_on(async {
                    let permits = Arc::new(asyncband::semaphore::Semaphore::new(permits));
                    tasks(count, |_| {
                        let permits = Arc::clone(&permits);
                        async move {
                            for _ in 0..ops() {
                                let permit = permits.acquire(1).await;
                                yield_now().await;
                                drop(permit);
                            }
                        }
                    })
                    .await
                })
            }),
            other("saa: Semaphore", move || {
                runtime().block_on(async {
                    let permits = Arc::new(saa::Semaphore::with_permits(permits));
                    tasks(count, |_| {
                        let permits = Arc::clone(&permits);
                        async move {
                            for _ in 0..ops() {
                                permits.acquire_async().await;
                                yield_now().await;
                                assert!(permits.release());
                            }
                        }
                    })
                    .await
                })
            }),
        ],
    })
}

fn main() {
    run(
        "Pool::acquire vs four semaphores. One op = acquire + release.",
        vec![
            uncontended(
                "threads: 1 thread",
                "1 thread, acquire + release in a loop. Nothing else is running.",
                1,
            ),
            uncontended(
                "threads: 4 threads",
                "4 threads, acquire + release in a loop. Uncontended: 8 permits.",
                4,
            ),
            uncontended(
                "threads: 8 threads",
                "8 threads, acquire + release in a loop. Uncontended: 16 permits.",
                8,
            ),
            held(
                "tasks: 16 tasks, 16 permits",
                "16 tasks on 4 threads, 16 permits, each held across one yield. No task waits.",
                16,
                16,
            ),
            held(
                "tasks: 16 tasks, 4 permits",
                "16 tasks on 4 threads, 4 permits, each held across one yield. Most tasks wait.",
                16,
                4,
            ),
            held(
                "tasks: 2 tasks, 1 permit",
                "2 tasks on 4 threads, 1 permit, held across one yield. The tasks take turns.",
                2,
                1,
            ),
        ],
    );
}
