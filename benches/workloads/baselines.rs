//! The crates a user would reach for in place of a way in, each used as its own documentation
//! shows, in the loop every other row runs. Only in a build made with `--cfg gateline_baselines`,
//! the one build that compiles them: see `Cargo.toml`.
//!
//! In place of `Pool::acquire`, a permit: `async-lock`, `asyncband` and `saa`, each a semaphore
//! that orders nothing by priority, and `tower`'s concurrency limit around a service. In place
//! of `Pool::enter`, `asyncband`'s single-flight group with the work under a permit of its
//! semaphore. In place of a batched `Pool::submit`, the `dataloader` crate's loader.

use std::{
    collections::HashMap,
    convert::Infallible,
    sync::{
        Arc,
        atomic::{
            AtomicU64,
            Ordering,
        },
    },
};

use tokio::task::yield_now;
use tower::{
    Service,
    ServiceExt,
};

use super::{
    Ran,
    Round,
    ops,
    runtime,
    shared_key,
    timed,
};

/// `async_lock::Semaphore`: a count, and an `event-listener` list of whoever waits. A permit
/// given back goes to the count, and the first to ask takes it, a waiter or not.
pub fn async_lock(tasks: u64, slots: u16, _: bool) -> Round {
    runtime().block_on(async {
        let permits = Arc::new(async_lock::Semaphore::new(usize::from(slots)));
        timed(tasks, |_| {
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
}

/// `asyncband::semaphore::Semaphore`: a count, and a list of waiters behind a mutex, served in
/// the order they came.
pub fn asyncband(tasks: u64, slots: u16, _: bool) -> Round {
    runtime().block_on(async {
        let permits = Arc::new(asyncband::semaphore::Semaphore::new(usize::from(slots)));
        timed(tasks, |_| {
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
}

/// `saa::Semaphore`: one word, the count and the head of an intrusive queue of waiters, served
/// in the order they came. It has no guard: a permit is given back by hand.
pub fn saa(tasks: u64, slots: u16, _: bool) -> Round {
    runtime().block_on(async {
        let permits = Arc::new(saa::Semaphore::with_permits(usize::from(slots)));
        timed(tasks, |_| {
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
}

/// `tower::limit::ConcurrencyLimit` around a service that yields once: a tokio semaphore, its
/// permit taken when the service is polled ready and held by the response's future. Each task
/// keeps a clone of the service, as a client would.
pub fn tower_limit(tasks: u64, slots: u16, _: bool) -> Round {
    runtime().block_on(async {
        let service = tower::limit::ConcurrencyLimit::new(
            tower::service_fn(|()| async {
                yield_now().await;
                Ok::<(), Infallible>(())
            }),
            usize::from(slots),
        );
        timed(tasks, |_| {
            let mut service = service.clone();
            async move {
                for _ in 0..ops() {
                    let Ok(ready) = service.ready().await;
                    let Ok(()) = ready.call(()).await;
                }
            }
        })
        .await
    })
}

/// What a user of `asyncband` writes in place of `Pool::enter`: its single-flight group, a map
/// of keys in flight behind a mutex, and the work under a permit of its semaphore. A key of
/// the caller's own, so every caller runs the work, as in the `enter` rows.
pub fn asyncband_flight(tasks: u64, slots: u16, _: bool) -> Round {
    runtime().block_on(async {
        let permits = Arc::new(asyncband::semaphore::Semaphore::new(usize::from(slots)));
        let flights = Arc::new(asyncband::singleflight::Group::<u64, u64>::new());
        timed(tasks, |task| {
            let permits = Arc::clone(&permits);
            let flights = Arc::clone(&flights);
            async move {
                let key = task + 1;
                for _ in 0..ops() {
                    let response = flights
                        .work(key, async || {
                            let _permit = permits.acquire(1).await;
                            // The work, done once for everyone waiting on the key.
                            yield_now().await;
                            key
                        })
                        .await;
                    assert_eq!(response, key);
                }
            }
        })
        .await
    })
}

pub fn asyncband_flight_pairs(tasks: u64, slots: u16, _: bool) -> Round {
    asyncband_flight_sharing(tasks, slots, 2)
}

pub fn asyncband_flight_fours(tasks: u64, slots: u16, _: bool) -> Round {
    asyncband_flight_sharing(tasks, slots, 4)
}

pub fn asyncband_flight_herd(tasks: u64, slots: u16, _: bool) -> Round {
    asyncband_flight_sharing(tasks, slots, 0)
}

/// The same with `per` tasks for each key, or one key for them all, as in the `enter, pairs`
/// rows and those after: a caller that finds its key in flight waits for that flight's response.
fn asyncband_flight_sharing(tasks: u64, slots: u16, per: u64) -> Round {
    runtime().block_on(async {
        let permits = Arc::new(asyncband::semaphore::Semaphore::new(usize::from(slots)));
        let flights = Arc::new(asyncband::singleflight::Group::<u64, u64>::new());
        let ran = Ran::default();
        let round = timed(tasks, |task| {
            let permits = Arc::clone(&permits);
            let flights = Arc::clone(&flights);
            let ran = ran.clone();
            async move {
                let key = shared_key(task, per);
                // The task's own, so counting moves no shared line.
                let led = AtomicU64::new(0);
                for _ in 0..ops() {
                    let response = flights
                        .work(key, async || {
                            let _permit = permits.acquire(1).await;
                            led.fetch_add(1, Ordering::Relaxed);
                            // The work, done once for everyone waiting on the key.
                            yield_now().await;
                            key
                        })
                        .await;
                    assert_eq!(response, key);
                }
                ran.add(led.into_inner());
            }
        })
        .await;
        ran.into(round)
    })
}

/// The one read a batch makes for the `dataloader` crate: every id asked for, after one yield.
struct Read {
    batches: Ran,
}

impl dataloader::BatchFn<u64, u64> for Read {
    async fn load(&mut self, ids: &[u64]) -> HashMap<u64, u64> {
        self.batches.add(1);
        yield_now().await;
        ids.iter().map(|&id| (id, id)).collect()
    }
}

/// `dataloader::non_cached::Loader` as its documentation shows: a caller's `load` adds its key
/// to what is pending behind an async mutex, yields ten times for others to add theirs, and
/// then whoever comes back first runs the batch function for everything pending, under the
/// mutex, so one batch is in flight at a time whatever the slots. Each task asks for an id of its
/// own, as in the `batch` rows.
pub fn dataloader(tasks: u64, _: u16, _: bool) -> Round {
    dataloader_with(tasks, false)
}

/// The same told to run a batch as soon as every task has asked.
pub fn dataloader_full(tasks: u64, _: u16, _: bool) -> Round {
    dataloader_with(tasks, true)
}

fn dataloader_with(tasks: u64, full: bool) -> Round {
    runtime().block_on(async {
        let ran = Ran::default();
        let loader = dataloader::non_cached::Loader::new(Read {
            batches: ran.clone(),
        });
        let loader = if full {
            loader.with_max_batch_size(tasks as usize)
        } else {
            loader
        };
        let round = timed(tasks, |task| {
            let loader = loader.clone();
            async move {
                for _ in 0..ops() {
                    assert_eq!(loader.load(task).await, task);
                }
            }
        })
        .await;
        ran.into(round)
    })
}
