//! `Pool::acquire` beside the semaphores a user would reach for: tokio's, `async-lock`'s,
//! `asyncband`'s and `saa`'s.
//!
//! ```sh
//! cargo bench -p gateline-compare --bench semaphores
//! cargo bench -p gateline-compare --bench semaphores -- "one thread"
//! cargo bench -p gateline-compare --bench semaphores -- --list
//! ```
//!
//! An operation is one permit taken and given back. None of the other semaphores orders
//! waiters by priority, weighs a permit, or stops for an exclusive job, as the pool does: the
//! tables are what a permit costs, not what it buys.
//!
//! - **threads**: so many threads, each awaiting a permit and giving it straight back, in a
//!   loop, with permits to spare. What the primitive itself costs, alone and when several
//!   cores use it.
//! - **tasks**: tokio tasks on four runtime threads, each holding its permit across one
//!   yield. `the loop alone` is the same loop with no permit in it.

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

/// `count` threads, started together, each running the task `task` makes: a loop of so many
/// operations, each an `.await` that finds a permit free. Nothing in it waits, so one poll
/// runs it to its end. Returns nanoseconds for one operation as each thread sees it.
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

/// Threads that each take a permit and give it straight back, with twice as many permits as
/// threads, so none ever waits.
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

/// Tasks that each take a permit, yield once holding it, and give it back.
fn held(name: &'static str, about: &'static str, count: u64, permits: usize) -> Comparison {
    Comparison::Table(Table {
        name,
        about,
        also: None,
        rows: vec![
            floor("the loop alone", move || {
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
                                        // No room to wait in for a moment: ask again.
                                        Err(Error::Full) => yield_now().await,
                                        Err(Error::Rejected) => panic!("nothing is shed"),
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
        "Pool::acquire and four semaphores: one permit taken and given back",
        vec![
            uncontended(
                "threads: one thread",
                "One thread takes a permit and gives it straight back. Nothing else is running.",
                1,
            ),
            uncontended(
                "threads: 4 threads",
                "4 threads each take a permit and give it straight back, with permits to spare.",
                4,
            ),
            uncontended(
                "threads: 8 threads",
                "8 threads each take a permit and give it straight back, with permits to spare.",
                8,
            ),
            held(
                "tasks: 16 tasks, 16 permits",
                "16 tasks on 4 threads, a permit for each, held across one yield: none waits.",
                16,
                16,
            ),
            held(
                "tasks: 16 tasks, 4 permits",
                "16 tasks on 4 threads and 4 permits, held across one yield: most wait their turn.",
                16,
                4,
            ),
            held(
                "tasks: 2 tasks, 1 permit",
                "2 tasks on 4 threads pass one permit back and forth, held across one yield.",
                2,
                1,
            ),
        ],
    );
}
