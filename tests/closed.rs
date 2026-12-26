//! A pool whose scheduler has gone is closed, under every driver and however the scheduler
//! went: stopped, dropped with the runtime it ran on, or taken down by a dispatch that
//! panicked. Whoever waits for the slot is told, with the slot still held, and so is whoever
//! asks after. Before a pool closed, each of these left its callers waiting for good.
#![cfg(feature = "tokio")]

use std::time::Duration;

use gateline::{
    Error,
    Outcome,
    Pool,
    Submission,
    TryAcquireError,
    profile::{
        Priority,
        Profile,
    },
};
use tokio::runtime::{
    Builder,
    Runtime,
};

/// As long as anybody is given to hear that the pool is closed. Before it closed, nobody did.
const PATIENCE: Duration = Duration::from_secs(20);
const WAITERS: usize = 3;

fn runtime(workers: usize) -> Runtime {
    Builder::new_multi_thread()
        .worker_threads(workers)
        .enable_all()
        .build()
        .unwrap()
}

/// The pool's one slot is held, and callers wait for it; then `go` takes the scheduler away.
/// Every one of them is told the pool is closed, with the slot still held, and so is whoever
/// asks from then on, with the slot free.
fn closes(pool: Pool, go: impl FnOnce()) {
    let app = runtime(2);
    app.block_on(async {
        let held = pool.acquire(Profile::interactive()).await.unwrap();
        let waiters: Vec<_> = (0..WAITERS)
            .map(|_| {
                let pool = pool.clone();
                tokio::spawn(async move { pool.acquire(Profile::interactive()).await.map(drop) })
            })
            .collect();
        tokio::time::sleep(Duration::from_millis(30)).await;
        // Off the runtime for as long as it takes: `go` may block on another.
        tokio::task::block_in_place(go);
        let told = tokio::time::timeout(PATIENCE, async {
            for waiter in waiters {
                assert_eq!(waiter.await.unwrap(), Err(Error::Closed));
            }
        });
        told.await
            .expect("whoever waited is told that the pool is closed");
        drop(held);
        let after = tokio::time::timeout(PATIENCE, pool.acquire(Profile::interactive()));
        assert_eq!(
            after.await.expect("told as it asks").err(),
            Some(Error::Closed)
        );
        assert_eq!(
            pool.try_acquire(Profile::interactive()).err(),
            Some(TryAcquireError::Closed)
        );
    });
}

#[test]
fn a_thread_driver_that_is_stopped_closes_the_pool() {
    let (pool, scheduler) = Pool::slots(1).spawn();
    closes(pool, move || {
        scheduler.stop();
        scheduler.join().unwrap();
    });
}

#[test]
fn a_tokio_driver_that_is_stopped_closes_the_pool() {
    let host = runtime(1);
    let (pool, scheduler) = {
        let _on = host.enter();
        Pool::slots(1).spawn_tokio()
    };
    closes(pool, || {
        scheduler.stop();
        host.block_on(scheduler.join()).unwrap();
    });
}

#[test]
fn a_combining_driver_that_is_stopped_closes_the_pool() {
    let host = runtime(1);
    let (pool, scheduler) = {
        let _on = host.enter();
        Pool::slots(1).spawn_tokio_combining_with(|pool, dispatch| pool.complete(&dispatch))
    };
    closes(pool, || {
        scheduler.stop();
        host.block_on(scheduler.join()).unwrap();
    });
}

/// The runtime the scheduler was spawned on goes away while the pool lives on: a pool kept in
/// a static under `#[tokio::test]`, say.
#[test]
fn a_tokio_driver_whose_runtime_shuts_down_closes_the_pool() {
    let host = runtime(1);
    let (pool, _scheduler) = {
        let _on = host.enter();
        Pool::slots(1).spawn_tokio()
    };
    closes(pool, || host.shutdown_timeout(Duration::from_secs(5)));
}

#[test]
fn a_combining_driver_whose_runtime_shuts_down_closes_the_pool() {
    let host = runtime(1);
    let (pool, _scheduler) = {
        let _on = host.enter();
        Pool::slots(1).spawn_tokio_combining_with(|pool, dispatch| pool.complete(&dispatch))
    };
    closes(pool, || host.shutdown_timeout(Duration::from_secs(5)));
}

/// Callers ask for the slot over and over while critical work is submitted, which the
/// scheduler sends as soon as the slot is its to give: `dispatch` panics on it. Everyone is
/// told the pool is closed, and none waits.
///
/// `callers_tick` for a driver whose callers tick the scheduler themselves: the panic may be
/// any one's of them then, who goes with it and is told nothing.
fn a_dispatch_that_panics_closes(pool: Pool<u64, u64>, callers_tick: bool) {
    let app = runtime(2);
    app.block_on(async {
        let held = pool
            .acquire_owned(Profile::interactive())
            .await
            .expect("the slot is free");
        let callers: Vec<_> = (0..WAITERS)
            .map(|_| {
                let pool = pool.clone();
                tokio::spawn(async move {
                    loop {
                        match pool.acquire(Profile::interactive()).await {
                            Ok(permit) => drop(permit),
                            Err(error) => return error,
                        }
                        tokio::task::yield_now().await;
                    }
                })
            })
            .collect();
        tokio::time::sleep(Duration::from_millis(30)).await;
        let submitter = {
            let pool = pool.clone();
            tokio::spawn(async move {
                let critical = Profile::write().with_priority(Priority::Critical);
                let sent = pool.submit(Submission::new(critical, 1));
                let waits = pool.submit(Submission::new(critical, 2));
                drop(held);
                let waited = waits.await;
                // The work the dispatch was called with went with its panic.
                drop(sent);
                matches!(waited, Outcome::Closed)
            })
        };
        let told = tokio::time::timeout(PATIENCE, async {
            for caller in callers {
                match caller.await {
                    Ok(error) => assert_eq!(error, Error::Closed),
                    Err(gone) => assert!(callers_tick && gone.is_panic(), "{gone}"),
                }
            }
            match submitter.await {
                Ok(closed) => assert!(closed, "the work that waited is closed"),
                Err(gone) => assert!(callers_tick && gone.is_panic(), "{gone}"),
            }
        });
        told.await
            .expect("whoever waited is told that the pool is closed");
        let after = tokio::time::timeout(PATIENCE, pool.acquire(Profile::interactive()));
        assert_eq!(
            after.await.expect("told as it asks").err(),
            Some(Error::Closed)
        );
    });
}

#[test]
fn a_thread_driver_whose_dispatch_panics_closes_the_pool() {
    let (pool, scheduler) =
        Pool::<u64, u64>::builder(1).spawn_with(|_, _| panic!("the dispatch panics"));
    a_dispatch_that_panics_closes(pool, false);
    assert!(scheduler.join().is_err(), "the thread went with the panic");
}

#[test]
fn a_tokio_driver_whose_dispatch_panics_closes_the_pool() {
    let host = runtime(1);
    let (pool, scheduler) = {
        let _on = host.enter();
        Pool::<u64, u64>::builder(1).spawn_tokio_with(|_, _| panic!("the dispatch panics"))
    };
    a_dispatch_that_panics_closes(pool, false);
    let joined = host.block_on(scheduler.join());
    assert!(joined.is_err_and(|error| error.is_panic()));
}

#[test]
fn a_combining_driver_whose_dispatch_panics_closes_the_pool() {
    let host = runtime(1);
    let (pool, scheduler) = {
        let _on = host.enter();
        Pool::<u64, u64>::builder(1)
            .spawn_tokio_combining_with(|_, _| panic!("the dispatch panics"))
    };
    a_dispatch_that_panics_closes(pool, true);
    let joined = host.block_on(scheduler.join());
    assert!(joined.is_err_and(|error| error.is_panic()));
}

/// Under the combining driver the tick that panics may be a caller's, on the caller's thread,
/// with the task asleep. The task is woken to find what the tick left, and goes with a panic
/// of its own, which closes the pool: nobody else would have woken it, the scheduler being
/// left as one that is awake.
#[test]
fn a_caller_whose_tick_panics_in_a_dispatch_closes_the_pool_under_a_combining_driver() {
    // A runtime that runs its tasks only while this thread drives it.
    let host = Builder::new_current_thread().enable_all().build().unwrap();
    let (pool, scheduler) = {
        let _on = host.enter();
        Pool::<u64, u64>::builder(1)
            .spawn_tokio_combining_with(|_, _| panic!("the dispatch panics"))
    };
    // The task ticks, finds nothing, and sleeps.
    host.block_on(async {
        for _ in 0..8 {
            tokio::task::yield_now().await;
        }
    });
    // Exclusive work is the scheduler's to start, and the task is asleep: the notification
    // of this push ticks in its place, and sends the work.
    let exclusive = Submission::new(Profile::exclusive(), 1);
    let ticked = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        drop(pool.submit(exclusive));
    }));
    assert!(
        ticked.is_err(),
        "the tick was the caller's, and so its panic"
    );
    let app = runtime(1);
    let waiter = {
        let pool = pool.clone();
        app.spawn(async move { pool.acquire(Profile::interactive()).await.map(drop) })
    };
    let joined = host.block_on(async { tokio::time::timeout(PATIENCE, scheduler.join()).await });
    let joined = joined.expect("the task is woken to find the tick that panicked");
    assert!(joined.is_err_and(|error| error.is_panic()));
    let told = app.block_on(async { tokio::time::timeout(PATIENCE, waiter).await });
    assert_eq!(
        told.expect("told that the pool is closed").unwrap(),
        Err(Error::Closed)
    );
    assert_eq!(
        pool.try_acquire(Profile::interactive()).err(),
        Some(TryAcquireError::Closed)
    );
}

/// Submitted work that waits for a slot, and work a caller would have run, under a driver
/// that is stopped.
#[test]
fn work_that_waits_under_a_driver_that_is_stopped_is_closed() {
    let host = runtime(1);
    let (pool, scheduler) = {
        let _on = host.enter();
        Pool::<u64, u64>::builder(1).spawn_tokio()
    };
    let app = runtime(2);
    app.block_on(async {
        let held = pool.acquire(Profile::interactive()).await.unwrap();
        let ticket = pool.submit(Submission::new(Profile::write(), 1));
        let shared = {
            let pool = pool.clone();
            tokio::spawn(async move {
                let asked = Submission::new(Profile::read(), 2).with_key(7);
                pool.share(asked, |_| async { 20 }).await
            })
        };
        tokio::time::sleep(Duration::from_millis(30)).await;
        scheduler.stop();
        host.spawn(scheduler.join()).await.unwrap().unwrap();
        let told = tokio::time::timeout(PATIENCE, async {
            assert!(matches!(ticket.await, Outcome::Closed));
            assert_eq!(shared.await.unwrap(), Err(Error::Closed));
        });
        told.await
            .expect("whoever waited is told that the pool is closed");
        drop(held);
    });
}
