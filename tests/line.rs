//! Many callers for a few slots, on real threads: permits of every priority taken, given up and
//! given back, among exclusive jobs, submissions, and a floor that goes up and down. No slot is
//! held twice, an exclusive job is alone but for what may bypass it, everyone who stays is
//! served, and the pool is at rest once they are done.
#![cfg(feature = "tokio")]

use std::{
    sync::{
        Arc,
        atomic::{
            AtomicBool,
            AtomicUsize,
            Ordering,
        },
    },
    time::Duration,
};

use gateline::{
    Error,
    Outcome,
    Pool,
    Submission,
    profile::{
        Priority,
        Profile,
    },
};

const SLOTS: u16 = 3;
const CALLERS: u64 = 24;
const TURNS: u64 = 3_000;

/// A step of a xorshift generator: the test is the same mix every time, in another order.
fn step(state: &mut u64) -> u64 {
    *state ^= *state << 13;
    *state ^= *state >> 7;
    *state ^= *state << 17;
    *state
}

struct Seen {
    held: [AtomicBool; SLOTS as usize + 1],
    ordinary: AtomicUsize,
    exclusive: AtomicBool,
    served: AtomicUsize,
}

async fn caller(pool: Pool<(), ()>, seen: Arc<Seen>, seed: u64) {
    let mut state = seed.wrapping_mul(0x9e37_79b9_7f4a_7c15) | 1;
    for _ in 0..TURNS {
        let roll = step(&mut state) % 1_000;
        let profile = match roll {
            0..1 => Profile::exclusive(),
            1..60 => Profile::critical(),
            60..160 => Profile::background(),
            _ => Profile::write(),
        };
        if (160..200).contains(&roll) {
            // Submitted work, which a runner does; it answers or it was full.
            if let Outcome::Rejected = pool.submit(Submission::new(profile, ())).await {
                panic!("nothing is shed");
            }
            continue;
        }
        let weight = if roll % 50 == 7 { 3 } else { 1 };
        let mut asking = pool.acquire_weighted(profile, weight);
        if (200..300).contains(&roll) {
            // Polled at most a few times, and given up.
            let _ = tokio::time::timeout(Duration::ZERO, &mut asking).await;
            continue;
        }
        let permit = match asking.await {
            Ok(permit) => permit,
            Err(Error::Full) => {
                tokio::task::yield_now().await;
                continue;
            }
            Err(Error::Rejected) => panic!("nothing is shed"),
            Err(Error::Closed) => panic!("the scheduler has not gone"),
        };
        let slot = usize::from(permit.slot());
        assert!(!seen.held[slot].swap(true, Ordering::AcqRel), "held twice");
        if roll == 0 {
            assert_eq!(seen.ordinary.load(Ordering::Acquire), 0, "not alone");
            assert!(!seen.exclusive.swap(true, Ordering::AcqRel));
            tokio::task::yield_now().await;
            seen.exclusive.store(false, Ordering::Release);
        } else {
            let ordinary = profile.priority() != Priority::Critical;
            if ordinary {
                seen.ordinary.fetch_add(1, Ordering::AcqRel);
                assert!(!seen.exclusive.load(Ordering::Acquire), "past an exclusive");
            }
            if roll.is_multiple_of(3) {
                tokio::task::yield_now().await;
            }
            if ordinary {
                seen.ordinary.fetch_sub(1, Ordering::AcqRel);
            }
        }
        seen.held[slot].store(false, Ordering::Release);
        seen.served.fetch_add(1, Ordering::Relaxed);
        drop(permit);
    }
}

async fn everyone_is_served(pool: Pool<(), ()>, seed: u64) {
    let seen = Arc::new(Seen {
        held: std::array::from_fn(|_| AtomicBool::new(false)),
        ordinary: AtomicUsize::new(0),
        exclusive: AtomicBool::new(false),
        served: AtomicUsize::new(0),
    });
    let callers: Vec<_> = (1..=CALLERS)
        .map(|n| tokio::spawn(caller(pool.clone(), Arc::clone(&seen), n + seed * 100)))
        .collect();
    let floor = {
        let pool = pool.clone();
        tokio::spawn(async move {
            loop {
                pool.raise_floor(Priority::Critical);
                tokio::time::sleep(Duration::from_millis(1)).await;
                pool.lower_floor(Priority::BestEffort);
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        })
    };
    let all = async {
        for caller in callers {
            caller.await.expect("a caller panicked");
        }
    };
    if tokio::time::timeout(Duration::from_secs(60), all)
        .await
        .is_err()
    {
        panic!(
            "stranded after {} permits: {:?}",
            seen.served.load(Ordering::Relaxed),
            pool.status()
        );
    }
    floor.abort();
    let _ = floor.await;
    pool.lower_floor(Priority::BestEffort);
    // The last give-back may owe the scheduler a tick.
    for _ in 0..200 {
        if pool.status().busy() == 0 && pool.status().queued() == 0 {
            return;
        }
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    panic!("not at rest: {:?}", pool.status());
}

fn runtime(workers: usize) -> tokio::runtime::Runtime {
    tokio::runtime::Builder::new_multi_thread()
        .worker_threads(workers)
        .enable_time()
        .build()
        .expect("a runtime")
}

#[test]
fn everyone_is_served_under_the_task_driver() {
    for workers in [1, 2, 4] {
        runtime(workers).block_on(async {
            let (pool, scheduler) =
                Pool::<(), ()>::builder(SLOTS).spawn_tokio_with(|pool, dispatch| {
                    drop(pool.job(dispatch));
                });
            everyone_is_served(pool, workers as u64).await;
            scheduler.stop();
            scheduler.join().await.expect("the driver");
        });
    }
}

#[test]
fn everyone_is_served_under_the_combining_driver() {
    runtime(4).block_on(async {
        let (pool, scheduler) =
            Pool::<(), ()>::builder(SLOTS).spawn_tokio_combining_with(|pool, dispatch| {
                drop(pool.job(dispatch));
            });
        everyone_is_served(pool, 7).await;
        scheduler.stop();
        scheduler.join().await.expect("the driver");
    });
}

#[test]
fn everyone_is_served_under_the_thread_driver() {
    runtime(4).block_on(async {
        let (pool, scheduler) = Pool::<(), ()>::builder(SLOTS).spawn_with(|pool, dispatch| {
            drop(pool.job(dispatch));
        });
        everyone_is_served(pool, 9).await;
        scheduler.stop();
        scheduler.join().expect("the driver");
    });
}

/// Slots that go from hand to hand without the scheduler still stop for background work once it has
/// waited out its starvation timeout, however many interactive callers keep asking.
#[test]
fn background_work_is_not_starved_by_slots_that_never_come_back() {
    const TIMEOUT: Duration = Duration::from_millis(30);
    runtime(2).block_on(async {
        let (pool, scheduler) = Pool::<(), ()>::builder(1)
            .starvation_timeout(TIMEOUT)
            .spawn_tokio_with(|pool, dispatch| drop(pool.job(dispatch)));
        let stop = Arc::new(AtomicBool::new(false));
        let callers: Vec<_> = (0..8)
            .map(|_| {
                let (pool, stop) = (pool.clone(), Arc::clone(&stop));
                tokio::spawn(async move {
                    while !stop.load(Ordering::Relaxed) {
                        let permit = pool.acquire(Profile::write()).await.expect("room to wait");
                        tokio::task::yield_now().await;
                        drop(permit);
                    }
                })
            })
            .collect();
        tokio::time::sleep(Duration::from_millis(5)).await;
        for _ in 0..3 {
            let permit =
                tokio::time::timeout(Duration::from_secs(20), pool.acquire(Profile::background()))
                    .await
                    .expect("starved")
                    .expect("room to wait");
            drop(permit);
        }
        stop.store(true, Ordering::Relaxed);
        for caller in callers {
            caller.await.expect("a caller panicked");
        }
        scheduler.stop();
        scheduler.join().await.expect("the driver");
    });
}
