//! The crates a user would reach for in place of a way in, each used as its own documentation
//! shows, in the loop every other row runs. Only in a build made with `--cfg rivals`, the one
//! build that compiles them: see `Cargo.toml`.
//!
//! In place of `Pool::lease`, a permit: `async-lock`, `asyncband` and `saa`, each a semaphore
//! that orders nothing by urgency, and `tower`'s concurrency limit around a service. In place
//! of `Pool::enter`, `asyncband`'s single-flight group with the work under a permit of its
//! semaphore.

use std::{
    convert::Infallible,
    sync::Arc,
};

use tokio::task::yield_now;
use tower::{
    Service,
    ServiceExt,
};

use super::{
    Round,
    ops,
    runtime,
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
                    let answer = flights
                        .work(key, async || {
                            let _permit = permits.acquire(1).await;
                            // The work, done once for everyone waiting on the key.
                            yield_now().await;
                            key
                        })
                        .await;
                    assert_eq!(answer, key);
                }
            }
        })
        .await
    })
}

/// The same with two tasks for each key, as in the `enter, pairs` rows: a caller that finds
/// its key in flight waits for that flight's answer.
pub fn asyncband_flight_pairs(tasks: u64, slots: u16, _: bool) -> Round {
    runtime().block_on(async {
        let permits = Arc::new(asyncband::semaphore::Semaphore::new(usize::from(slots)));
        let flights = Arc::new(asyncband::singleflight::Group::<u64, u64>::new());
        timed(tasks, |task| {
            let permits = Arc::clone(&permits);
            let flights = Arc::clone(&flights);
            async move {
                let key = task / 2 + 1;
                for _ in 0..ops() {
                    let answer = flights
                        .work(key, async || {
                            let _permit = permits.acquire(1).await;
                            // The work, done once for everyone waiting on the key.
                            yield_now().await;
                            key
                        })
                        .await;
                    assert_eq!(answer, key);
                }
            }
        })
        .await
    })
}
