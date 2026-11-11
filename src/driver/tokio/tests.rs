use std::{
    cell::Cell,
    collections::VecDeque,
    future::Future,
    sync::{
        Arc,
        OnceLock,
        atomic::{
            AtomicBool,
            Ordering,
        },
    },
    task::{
        Context,
        Poll,
        Waker,
    },
    thread,
    time::{
        Duration,
        Instant,
    },
};

use super::*;
use crate::{
    Policy,
    Submission,
    Ticket,
    pool::Outcome,
    profile::{
        Profile,
        Urgency,
    },
};

/// Run `future` on a current-thread runtime with its timer, which is all the driver needs.
fn block_on<F: Future>(future: F) -> F::Output {
    tokio::runtime::Builder::new_current_thread()
        .enable_time()
        .build()
        .expect("a runtime")
        .block_on(future)
}

/// Run `future` on a current-thread runtime with no timer.
fn block_on_untimed<F: Future>(future: F) -> F::Output {
    tokio::runtime::Builder::new_current_thread()
        .build()
        .expect("a runtime")
        .block_on(future)
}

/// A pool of `slots` slots driven by a task. Its runner answers each member with twice its
/// payload and completes the trip the moment it departs.
fn serve(slots: u16) -> (Pool<u64, u64>, Handle) {
    serve_with(Policy::for_slots(slots))
}

/// The same, under `policy`, with as many slots as it has room for interactive work.
fn serve_with(policy: Policy) -> (Pool<u64, u64>, Handle) {
    let slots = policy.limits[Urgency::Interactive.index()];
    let (pool, scheduler) = Pool::new(slots, 64, policy);
    let runner = pool.clone();
    let dispatch = move |departure| {
        for member in runner.members(&departure) {
            if let Some(payload) = runner.payload(member) {
                let _ = runner.answer(member, payload * 2);
            }
        }
        runner.complete(&departure);
    };
    let handle = if COMBINING.get() {
        spawn_combining(pool.clone(), scheduler, dispatch)
    } else {
        spawn(pool.clone(), scheduler, dispatch)
    };
    (pool, handle)
}

thread_local! {
    /// Whether `serve` on this thread starts the driver whose ringers pass in its place.
    static COMBINING: Cell<bool> = const { Cell::new(false) };
}

/// Every test here that `serve` drives, again with ringers that pass in the task's place:
/// what holds of the one driver holds of the other.
#[test]
fn the_same_holds_when_ringers_pass_in_the_tasks_place() {
    COMBINING.set(true);
    awaited_tickets_resolve_to_their_answers();
    tasks_submit_at_once_and_each_gets_its_answer();
    callers_on_plain_threads_wake_the_task();
    an_idle_task_parks_and_a_stop_wakes_it();
    a_held_batch_departs_when_the_timer_says_its_hold_is_up();
    a_runtime_without_a_timer_drives_a_policy_that_times_nothing();
    a_task_that_ends_leaves_no_waker_behind();
    a_flood_from_other_threads_leaves_a_current_thread_runtime_to_its_other_tasks();
}

/// The ticket's outcome, from a thread that is not the runtime's; a panic if it has none
/// within a few seconds.
fn settled<'a>(ticket: &mut Ticket<'a, u64, u64>) -> Outcome<'a, u64, u64> {
    let deadline = Instant::now() + Duration::from_secs(5);
    let mut cx = Context::from_waker(Waker::noop());
    loop {
        if let Poll::Ready(outcome) = ticket.poll(&mut cx) {
            return outcome;
        }
        assert!(Instant::now() < deadline, "the request never settled");
        thread::yield_now();
    }
}

/// The answer in `outcome`, by value; a panic if there is none.
fn answer(outcome: Outcome<'_, u64, u64>) -> u64 {
    match outcome {
        Outcome::Done(answer) => *answer,
        other => panic!("{other:?}: no answer"),
    }
}

#[test]
fn awaited_tickets_resolve_to_their_answers() {
    block_on(async {
        let (pool, handle) = serve(2);
        for i in 0..20u64 {
            let ticket = pool
                .submit(Submission::new(Profile::read(), i).keyed(i % 4))
                .unwrap();
            assert_eq!(answer(ticket.await), 2 * i);
        }
        handle.stop();
        handle.join().await.unwrap();
        assert_eq!(pool.ledger().busy(), 0);
    });
}

#[test]
fn tasks_submit_at_once_and_each_gets_its_answer() {
    block_on(async {
        let (pool, handle) = serve(2);
        let tasks: Vec<_> = (0..8u64)
            .map(|task| {
                let pool = pool.clone();
                tokio::spawn(async move {
                    // Identical reads ride one another, so a read's payload is its key.
                    let tickets: Vec<Ticket<'_, u64, u64>> = (0..5u64)
                        .map(|i| {
                            let key = task % 3 + i;
                            pool.submit(Submission::new(Profile::read(), key).keyed(key))
                                .unwrap()
                        })
                        .collect();
                    for (i, ticket) in tickets.into_iter().enumerate() {
                        assert_eq!(answer(ticket.await), 2 * (task % 3 + i as u64));
                    }
                })
            })
            .collect();
        for task in tasks {
            task.await.unwrap();
        }
        handle.stop();
        handle.join().await.unwrap();
        assert_eq!(pool.ledger().busy(), 0);
    });
}

#[test]
fn callers_on_plain_threads_wake_the_task() {
    block_on(async {
        let (pool, handle) = serve(2);
        let callers: Vec<_> = (0..4u64)
            .map(|caller| {
                let pool = pool.clone();
                tokio::task::spawn_blocking(move || {
                    for i in 0..25u64 {
                        let payload = caller * 100 + i;
                        let mut ticket = pool
                            .submit(Submission::new(Profile::write(), payload))
                            .unwrap();
                        assert_eq!(answer(settled(&mut ticket)), 2 * payload);
                    }
                })
            })
            .collect();
        for caller in callers {
            caller.await.unwrap();
        }
        handle.stop();
        handle.join().await.unwrap();
        assert_eq!(pool.ledger().busy(), 0);
    });
}

#[test]
fn an_idle_task_parks_and_a_stop_wakes_it() {
    block_on(async {
        let (pool, handle) = serve(1);
        tokio::time::sleep(Duration::from_millis(5)).await;
        assert!(pool.bell().is_parked(), "nothing to do: it sleeps");
        let asked = Instant::now();
        handle.stop();
        handle.join().await.unwrap();
        assert!(asked.elapsed() < Duration::from_secs(1), "a stop wakes it");
    });
}

/// The pool keeps its ring, and the ring the task's waker slot, for as long as the pool lives.
/// A task that has ended, stopped or aborted, leaves no waker in it to keep the task alive.
#[test]
fn a_task_that_ends_leaves_no_waker_behind() {
    block_on(async {
        let (pool, handle) = serve(1);
        let wake = Arc::clone(&handle.wake);
        tokio::time::sleep(Duration::from_millis(5)).await;
        assert!(
            pool.bell().is_parked(),
            "waiting, with its waker in the slot"
        );
        handle.stop();
        handle.join().await.unwrap();
        assert!(
            wake.waker.take().is_none(),
            "a stopped task took its waker back"
        );

        let (pool, handle) = serve(1);
        let wake = Arc::clone(&handle.wake);
        tokio::time::sleep(Duration::from_millis(5)).await;
        assert!(
            pool.bell().is_parked(),
            "waiting, with its waker in the slot"
        );
        handle.task.abort();
        assert!(handle.join().await.unwrap_err().is_cancelled());
        assert!(
            wake.waker.take().is_none(),
            "an aborted task took its waker back"
        );
    });
}

/// End the process if `body` has not returned within `limit`: what a starved runtime does
/// instead of failing is hang.
fn within<T>(limit: Duration, what: &'static str, body: impl FnOnce() -> T) -> T {
    let done = Arc::new(AtomicBool::new(false));
    let watchdog = {
        let done = Arc::clone(&done);
        thread::spawn(move || {
            let deadline = Instant::now() + limit;
            while !done.load(Ordering::Acquire) {
                if Instant::now() > deadline {
                    eprintln!("{what}: still running after {limit:?}");
                    std::process::exit(101);
                }
                thread::sleep(Duration::from_millis(10));
            }
        })
    };
    let out = body();
    done.store(true, Ordering::Release);
    watchdog.join().unwrap();
    out
}

#[test]
fn a_flood_from_other_threads_leaves_a_current_thread_runtime_to_its_other_tasks() {
    within(PATIENCE, "a starved runtime", || {
        block_on(async {
            let (pool, handle) = serve(2);
            let stop = Arc::new(AtomicBool::new(false));
            let floods: Vec<_> = (0..3)
                .map(|_| {
                    let (pool, stop) = (pool.clone(), Arc::clone(&stop));
                    thread::spawn(move || {
                        while !stop.load(Ordering::Relaxed) {
                            drop(pool.submit(Submission::new(Profile::write(), 1)));
                        }
                    })
                })
                .collect();
            // The flood is under way, so every pass finds work and every park finds a ring.
            thread::sleep(Duration::from_millis(20));
            let other = tokio::spawn(async {
                for _ in 0..TURNS {
                    tokio::task::yield_now().await;
                }
            });
            other.await.expect("the other task ran");
            stop.store(true, Ordering::Relaxed);
            for flood in floods {
                flood.join().unwrap();
            }
            handle.stop();
            handle.join().await.unwrap();
            assert_eq!(pool.ledger().busy(), 0);
        })
    });
}

/// How long a starved runtime is given to show it is not, and how many turns the other task
/// takes: Miri runs a thousand times slower.
const PATIENCE: Duration = Duration::from_secs(if cfg!(miri) { 900 } else { 20 });
const TURNS: usize = if cfg!(miri) { 3 } else { 100 };

#[test]
fn a_task_that_always_finds_work_still_leaves_the_runtime_to_its_other_tasks() {
    within(PATIENCE, "a starved runtime", || {
        block_on(async {
            // In a static, so the runner can keep tickets on it from one trip to the next.
            static POOL: OnceLock<Pool<u64, u64>> = OnceLock::new();
            let (pool, scheduler) = Pool::<u64, u64>::new(2, 64, Policy::for_slots(2));
            assert!(POOL.set(pool).is_ok(), "one run per process");
            let pool: &'static Pool<u64, u64> = POOL.get().expect("set");
            let feeding = Arc::new(AtomicBool::new(true));
            let mut fed: VecDeque<Ticket<'static, u64, u64>> = VecDeque::new();
            let handle = spawn(pool.clone(), scheduler, {
                let feeding = Arc::clone(&feeding);
                move |departure| {
                    for member in pool.members(&departure) {
                        if let Some(payload) = pool.payload(member) {
                            let _ = pool.answer(member, payload * 2);
                        }
                    }
                    pool.complete(&departure);
                    // Every trip brings another, so every pass sends one and every park
                    // finds the bell rung: the task never runs out of work.
                    if feeding.load(Ordering::Relaxed) {
                        fed.push_back(pool.submit(Submission::new(Profile::write(), 1)).unwrap());
                        while fed.len() > 4 {
                            fed.pop_front();
                        }
                    }
                }
            });
            let first = pool.submit(Submission::new(Profile::write(), 1)).unwrap();
            let other = tokio::spawn(async {
                for _ in 0..TURNS {
                    tokio::task::yield_now().await;
                }
            });
            other.await.expect("the other task ran");
            feeding.store(false, Ordering::Relaxed);
            drop(first);
            handle.stop();
            handle.join().await.unwrap();
            assert_eq!(pool.ledger().busy(), 0);
        })
    });
}

#[test]
fn a_runtime_without_a_timer_drives_a_policy_that_times_nothing() {
    block_on_untimed(async {
        let mut policy = Policy::for_slots(2);
        policy.patience = Duration::MAX;
        let (pool, handle) = serve_with(policy);
        for i in 0..20u64 {
            let urgency = if i % 2 == 0 {
                Urgency::Deferred
            } else {
                Urgency::Interactive
            };
            let ticket = pool
                .submit(Submission::new(Profile::write().with_urgency(urgency), i))
                .unwrap();
            assert_eq!(answer(ticket.await), 2 * i);
        }
        handle.stop();
        handle.join().await.unwrap();
    });
}

#[test]
#[should_panic(expected = "timers are disabled")]
fn a_runtime_without_a_timer_is_refused_at_spawn_if_the_policy_times_anything() {
    block_on_untimed(async {
        let _ = serve(2);
    });
}

#[test]
fn a_held_batch_departs_when_the_timer_says_its_hold_is_up() {
    block_on(async {
        let hold = Duration::from_millis(20);
        let mut policy = Policy::for_slots(2);
        policy.batch_hold = hold;
        let (pool, handle) = serve_with(policy);
        // Twice, so the one timer is set, fires, and is set again.
        for round in 0..2u64 {
            let started = Instant::now();
            let ticket = pool
                .submit(
                    Submission::new(Profile::write_batched(), 21 + round)
                        .keyed(9)
                        .sharing_at_most(3),
                )
                .unwrap();
            assert_eq!(answer(ticket.await), 2 * (21 + round));
            let waited = started.elapsed();
            assert!(waited >= hold, "held for its hold: {waited:?}");
            assert!(
                waited < Duration::from_secs(2),
                "and sent when it was up: {waited:?}"
            );
        }
        handle.stop();
        handle.join().await.unwrap();
    });
}
