use std::{
    cell::Cell,
    collections::VecDeque,
    future::Future,
    sync::{
        Arc,
        OnceLock,
        atomic::{
            AtomicBool,
            AtomicUsize,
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

/// The pool keeps its ring for as long as it lives, and under the driver whose ringers pass,
/// the ring keeps the lock the scheduler sits behind. The scheduler keeps the pool. So a task
/// that ends takes its scheduler with it, however it ends: stopped, aborted, or dropped with
/// its runtime. A pool whose handles are gone is then freed, and what it kept is dropped,
/// which under that driver is the dispatch.
#[test]
fn a_task_that_ends_leaves_nothing_that_keeps_the_pool() {
    #[derive(Debug, Clone, Copy)]
    enum Ends {
        Stopped,
        Aborted,
        WithItsRuntime,
    }
    for combining in [false, true] {
        for ends in [Ends::Stopped, Ends::Aborted, Ends::WithItsRuntime] {
            let kept = Arc::new(());
            block_on(async {
                let (pool, scheduler) = Pool::<u64, u64>::new(1, 8, Policy::for_slots(1));
                let held = Arc::clone(&kept);
                let dispatch = move |_: Departure| {
                    let _ = &held;
                };
                let handle = if combining {
                    spawn_combining(pool.clone(), scheduler, dispatch)
                } else {
                    spawn(pool.clone(), scheduler, dispatch)
                };
                // A lease that waits: something for the task, or a ringer, to have passed for.
                let held = pool.lease(Profile::write()).unwrap().await;
                let waited = pool.lease(Profile::write()).unwrap();
                drop(held);
                drop(waited.await);
                match ends {
                    Ends::Stopped => {
                        handle.stop();
                        handle.join().await.unwrap();
                    }
                    Ends::Aborted => {
                        handle.task.abort();
                        assert!(handle.join().await.unwrap_err().is_cancelled());
                    }
                    Ends::WithItsRuntime => drop(handle),
                }
            });
            assert_eq!(
                Arc::strong_count(&kept),
                1,
                "combining {combining}, {ends:?}: the pool, or its dispatch, outlived them"
            );
        }
    }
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
#[cfg_attr(
    miri,
    ignore = "a budget of passes over a full ring for each turn: over six minutes of Miri"
)]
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

/// How long a task of callers is given before one of them is called stranded. Miri's clock
/// moves with the code it runs, and jumps to the next deadline when every thread waits, so a
/// caller that is stranded there still says so at once.
const STRANDED: Duration = Duration::from_secs(if cfg!(miri) { 900 } else { 60 });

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

/// Under the driver whose ringers pass in its place, a submission that leaves nothing to
/// decide is dispatched on the thread that submits, with no pass: a dispatch that answers and
/// completes has done both by the time `submit` returns, on a runtime whose one thread has
/// not polled the task since it was spawned.
#[test]
fn a_submission_with_nothing_to_decide_is_dispatched_by_its_caller() {
    block_on(async {
        COMBINING.set(true);
        let (pool, handle) = serve(2);
        COMBINING.set(false);
        let mut cx = Context::from_waker(Waker::noop());
        for i in 0..4u64 {
            let mut ticket = pool.submit(Submission::new(Profile::write(), i)).unwrap();
            assert_eq!(
                pool.ledger().busy(),
                0,
                "run, and its slot back, before it returned"
            );
            let Poll::Ready(outcome) = ticket.poll(&mut cx) else {
                panic!("answered already")
            };
            assert_eq!(answer(outcome), 2 * i);
        }
        handle.stop();
        handle.join().await.unwrap();
        assert_eq!(pool.ledger().busy(), 0);
    });
}

/// Two threads submit at once, each with room and nothing to decide, and each is inside the
/// dispatch while the other is: neither waits for the other, as it would behind a lock, and
/// neither queues for a scheduler whose task, on a runtime whose one thread is busy here,
/// would never send it.
#[test]
fn two_callers_are_inside_the_dispatch_at_once() {
    block_on(async {
        let (pool, scheduler) = Pool::<u64, u64>::new(2, 8, Policy::for_slots(2));
        let runner = pool.clone();
        let inside = Arc::new(AtomicUsize::new(0));
        let met = Arc::new(AtomicUsize::new(0));
        let (entered, both) = (Arc::clone(&inside), Arc::clone(&met));
        let handle = spawn_combining(pool.clone(), scheduler, move |departure| {
            entered.fetch_add(1, Ordering::AcqRel);
            // Stay until the other caller is in here too, for as long as a test may take.
            let deadline = Instant::now() + Duration::from_secs(30);
            while entered.load(Ordering::Acquire) < 2 && Instant::now() < deadline {
                thread::yield_now();
            }
            if entered.load(Ordering::Acquire) == 2 {
                both.fetch_add(1, Ordering::AcqRel);
            }
            let payload = runner.payload(departure.leader).expect("its payload");
            let _ = runner.answer(departure.leader, payload * 2);
            runner.complete(&departure);
        });
        let callers: Vec<_> = (0..2u64)
            .map(|i| {
                let pool = pool.clone();
                thread::spawn(move || {
                    let mut ticket = pool.submit(Submission::new(Profile::write(), i)).unwrap();
                    let mut cx = Context::from_waker(Waker::noop());
                    let Poll::Ready(outcome) = ticket.poll(&mut cx) else {
                        panic!("dispatched and answered before `submit` returned")
                    };
                    assert_eq!(answer(outcome), 2 * i);
                })
            })
            .collect();
        for caller in callers {
            caller.join().unwrap();
        }
        assert_eq!(met.load(Ordering::Acquire), 2, "each saw the other inside");
        handle.stop();
        handle.join().await.unwrap();
        assert_eq!(pool.ledger().busy(), 0);
    });
}

/// A ride of a submission its caller dispatched itself: the scheduler adopts the departure, if
/// it still flies, and the ride reads its answer either way.
#[test]
fn a_ride_of_a_submission_its_caller_dispatched_reads_its_answer() {
    block_on(async {
        let (pool, scheduler) = Pool::<u64, u64>::new(2, 8, Policy::for_slots(2));
        let (runner, flown) = (
            pool.clone(),
            Arc::new(std::sync::Mutex::new(VecDeque::new())),
        );
        let kept = Arc::clone(&flown);
        // The dispatch keeps each departure for the test to complete when it likes.
        let handle = spawn_combining(pool.clone(), scheduler, move |departure| {
            kept.lock().unwrap().push_back(departure);
        });
        // Ridden while it flies.
        let ticket = pool.submit(Submission::new(Profile::write(), 5)).unwrap();
        assert_eq!(pool.ledger().busy(), 1, "departed as it was submitted");
        let ride = pool.ride(&ticket).unwrap();
        tokio::task::yield_now().await;
        let departure = flown.lock().unwrap().pop_front().expect("dispatched");
        let _ = runner.answer(departure.leader, 50);
        runner.complete(&departure);
        assert_eq!(answer(ride.await), 50);
        assert_eq!(answer(ticket.await), 50);
        // Ridden after it ended, with no pass between.
        let ticket = pool.submit(Submission::new(Profile::write(), 6)).unwrap();
        let departure = flown.lock().unwrap().pop_front().expect("dispatched");
        let _ = runner.answer(departure.leader, 60);
        runner.complete(&departure);
        assert_eq!(pool.ledger().busy(), 0, "ended alone");
        let ride = pool.ride(&ticket).unwrap();
        assert_eq!(answer(ride.await), 60);
        assert_eq!(answer(ticket.await), 60);
        handle.stop();
        handle.join().await.unwrap();
        assert_eq!(pool.ledger().busy(), 0);
    });
}

/// Callers on every worker submit at once under the driver whose dispatch any of them may
/// call, and does: each gets its own answer, and every slot comes back.
#[test]
fn callers_dispatch_at_once_and_each_gets_its_answer() {
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(4)
        .enable_time()
        .build()
        .expect("a runtime");
    runtime.block_on(async {
        let (pool, scheduler) = Pool::<u64, u64>::new(4, 64, Policy::for_slots(4));
        let runner = pool.clone();
        let handle = spawn_combining(pool.clone(), scheduler, move |departure| {
            let pool = runner.clone();
            tokio::spawn(async move {
                tokio::task::yield_now().await;
                for member in pool.members(&departure) {
                    if let Some(payload) = pool.payload(member) {
                        let _ = pool.answer(member, payload * 2);
                    }
                }
                pool.complete(&departure);
            });
        });
        let tasks: Vec<_> = (0..16u64)
            .map(|task| {
                let pool = pool.clone();
                tokio::spawn(async move {
                    for i in 0..if cfg!(miri) { 8u64 } else { 2_000 } {
                        let ticket = loop {
                            match pool.submit(Submission::new(Profile::write(), task * 10_000 + i))
                            {
                                Ok(ticket) => break ticket,
                                Err(_) => tokio::task::yield_now().await,
                            }
                        };
                        assert_eq!(answer(ticket.await), 2 * (task * 10_000 + i));
                    }
                })
            })
            .collect();
        for task in tasks {
            tokio::time::timeout(STRANDED, task)
                .await
                .expect("a caller was stranded")
                .unwrap();
        }
        handle.stop();
        handle.join().await.unwrap();
        assert_eq!(pool.ledger().busy(), 0);
    });
}

/// Tasks on four workers share fewer slots, each holding one across a yield, as the
/// benchmark's rows do, and some give up a lease they have polled once. Returns how many
/// leases that had to wait were handed their slot by whoever gave it back, and how many the
/// scheduler granted. Never more holders than slots, and nothing left behind: no slot, no
/// request, no waiter's word.
fn tasks_that_share_slots(slots: u16, tasks: usize, combining: bool) -> (usize, usize) {
    const ROUNDS: usize = if cfg!(miri) { 20 } else { 3_000 };
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(4)
        .enable_time()
        .build()
        .expect("a runtime");
    runtime.block_on(async move {
        let (pool, scheduler) = Pool::<u64, u64>::new(slots, 64, Policy::for_slots(slots));
        let dispatch = |departure| unreachable!("{departure:?}: leases are not dispatched");
        let handle = if combining {
            spawn_combining(pool.clone(), scheduler, dispatch)
        } else {
            spawn(pool.clone(), scheduler, dispatch)
        };
        let holding = Arc::new(AtomicUsize::new(0));
        let peak = Arc::new(AtomicUsize::new(0));
        let handed = Arc::new(AtomicUsize::new(0));
        let granted = Arc::new(AtomicUsize::new(0));
        // From one moment, all of them: on a busy machine a task can run every round it has
        // before the next is spawned, and then nobody waits for anything.
        let start = Arc::new(tokio::sync::Barrier::new(tasks));
        let joins: Vec<_> = (0..tasks)
            .map(|task| {
                let pool = pool.clone();
                let (holding, peak) = (Arc::clone(&holding), Arc::clone(&peak));
                let (handed, granted) = (Arc::clone(&handed), Arc::clone(&granted));
                let start = Arc::clone(&start);
                tokio::spawn(async move {
                    start.wait().await;
                    for round in 0..ROUNDS {
                        let mut leasing = pool.lease(Profile::write()).expect("room to wait");
                        let waited = leasing.index() != 0;
                        if (round + task) % 13 == 5 {
                            // Polled once, and given up if that was not enough.
                            let once = std::future::poll_fn(|cx| Poll::Ready(leasing.poll(cx)));
                            if let Poll::Ready(lease) = once.await {
                                drop(lease.expect("nothing here is refused"));
                            }
                            continue;
                        }
                        let lease = leasing.await.expect("nothing here is refused");
                        if lease.queued() {
                            granted.fetch_add(1, Ordering::Relaxed);
                        } else if waited {
                            handed.fetch_add(1, Ordering::Relaxed);
                        }
                        let now = holding.fetch_add(1, Ordering::AcqRel) + 1;
                        peak.fetch_max(now, Ordering::AcqRel);
                        tokio::task::yield_now().await;
                        holding.fetch_sub(1, Ordering::AcqRel);
                        drop(lease);
                    }
                })
            })
            .collect();
        for join in joins {
            tokio::time::timeout(Duration::from_secs(120), join)
                .await
                .expect("every lease is granted in the end")
                .unwrap();
        }
        // A granted lease is completed by its caller and retired on a pass after that.
        let deadline = Instant::now() + Duration::from_secs(30);
        while pool.ledger() != crate::ledger::Ledger::new(slots) || !nothing_claimed(&pool, 64) {
            assert!(
                Instant::now() < deadline,
                "never settled: {:?}",
                pool.ledger()
            );
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
        handle.stop();
        handle.join().await.unwrap();
        assert!(
            peak.load(Ordering::Acquire) <= usize::from(slots),
            "never over"
        );
        assert_eq!(pool.shared().alone.waiter(), 0, "nobody left waiting alone");
        (
            handed.load(Ordering::Relaxed),
            granted.load(Ordering::Relaxed),
        )
    })
}

/// Two tasks and one slot: the one that waits is alone, the driver sleeps, and whoever gives
/// the slot back hands it on, with no pass. Under each driver.
#[test]
fn two_tasks_hand_one_slot_to_each_other() {
    for combining in [false, true] {
        let (handed, granted) = tasks_that_share_slots(1, 2, combining);
        eprintln!("2 tasks, 1 slot, combining {combining}: handed on {handed}, granted {granted}");
        assert!(
            handed > 0 || cfg!(miri),
            "combining {combining}: no slot was ever handed on, of {granted} that were waited for"
        );
    }
}

/// More tasks than one can wait alone behind: the scheduler orders them, and takes the one
/// that waited alone with the rest. Under each driver.
#[test]
fn many_tasks_share_few_slots_with_one_or_none_waiting_alone() {
    for combining in [false, true] {
        for (slots, tasks) in [(1, 3), (2, 3), (2, 6)] {
            let (handed, granted) = tasks_that_share_slots(slots, tasks, combining);
            eprintln!(
                "{tasks} tasks, {slots} slots, combining {combining}: handed on {handed}, granted \
                 {granted}"
            );
        }
    }
}

/// Is every request index of `pool`, which has `requests` of them, free?
fn nothing_claimed(pool: &Pool<u64, u64>, requests: u16) -> bool {
    (1..=requests).all(|index| !pool.shared().requests.is_claimed(index))
}

/// What a ticket, a ride of it and a promotion of it come to, in the order a caller made
/// them, with the dispatch keeping each departure until the script completes it: under the
/// driver whose callers dispatch for themselves, if `direct`, and under the task driver, which
/// dispatches every departure from a pass, if not.
fn ridden_promoted_and_dropped(direct: bool) -> Vec<String> {
    block_on(async move {
        let (pool, scheduler) = Pool::<u64, u64>::new(2, 8, Policy::for_slots(2));
        let flown = Arc::new(std::sync::Mutex::new(VecDeque::new()));
        let kept = Arc::clone(&flown);
        let dispatch = move |departure| kept.lock().unwrap().push_back(departure);
        let handle = if direct {
            spawn_combining(pool.clone(), scheduler, dispatch)
        } else {
            spawn(pool.clone(), scheduler, dispatch)
        };
        let perform = |times: u64| {
            let departure = flown.lock().unwrap().pop_front().expect("dispatched");
            for member in pool.members(&departure) {
                if let Some(payload) = pool.payload(member) {
                    let _ = pool.answer(member, payload * times);
                }
            }
            pool.complete(&departure);
        };
        let pass = || tokio::task::yield_now();
        let mut read = Vec::new();

        // Promoted while it flies, and again once it is over.
        let ticket = pool.submit(Submission::new(Profile::write(), 1)).unwrap();
        pass().await;
        ticket.promote(Urgency::Critical);
        pass().await;
        assert_eq!(flown.lock().unwrap().len(), 1, "dispatched once");
        perform(10);
        pass().await;
        ticket.promote(Urgency::Critical);
        pass().await;
        read.push(format!("promoted: {:?}", ticket.await));

        // Dropped while it flies: the runner performs it all the same.
        let ticket = pool.submit(Submission::new(Profile::write(), 2)).unwrap();
        pass().await;
        drop(ticket);
        pass().await;
        perform(10);
        pass().await;
        read.push(format!("dropped: busy {}", pool.ledger().busy()));

        // Ridden, and the ticket dropped before the ride is seated, and after.
        for seated_first in [false, true] {
            let ticket = pool.submit(Submission::new(Profile::write(), 3)).unwrap();
            pass().await;
            let ride = pool.ride(&ticket).unwrap();
            if seated_first {
                pass().await;
            }
            drop(ticket);
            pass().await;
            perform(10);
            pass().await;
            read.push(format!("ride of a dropped ticket: {:?}", ride.await));
        }

        // Ridden, and the ride dropped while it flies.
        let ticket = pool.submit(Submission::new(Profile::write(), 4)).unwrap();
        pass().await;
        let ride = pool.ride(&ticket).unwrap();
        pass().await;
        drop(ride);
        pass().await;
        perform(10);
        read.push(format!("ride dropped: {:?}", ticket.await));

        // A ride of a ride, the first made before the departure ends and the second after.
        let ticket = pool.submit(Submission::new(Profile::write(), 5)).unwrap();
        pass().await;
        let ride = pool.ride(&ticket).unwrap();
        pass().await;
        perform(10);
        pass().await;
        let again = pool.ride(&ride).unwrap();
        read.push(format!("a ride's ride: {:?}", again.await));
        read.push(format!("the ride: {:?}", ride.await));
        read.push(format!("the ticket: {:?}", ticket.await));

        pass().await;
        handle.stop();
        handle.join().await.unwrap();
        assert_eq!(pool.ledger().busy(), 0, "every slot back");
        assert!(nothing_claimed(&pool, 8), "and every request index");
        read
    })
}

/// A submission its caller dispatched is ridden, promoted and dropped as one the scheduler
/// sent is: the same answers, nothing dispatched twice, nothing kept.
#[test]
fn a_submission_its_caller_dispatched_reads_as_one_the_scheduler_sent() {
    let sent = ridden_promoted_and_dropped(false);
    let direct = ridden_promoted_and_dropped(true);
    assert_eq!(direct, sent);
    assert_eq!(
        sent.first().map(String::as_str),
        Some("promoted: Done(10)"),
        "{sent:?}"
    );
}

/// Callers on every worker submit, ride, promote and drop at once, under the driver whose
/// callers dispatch for themselves, with a runner spawned for each departure and with a
/// dispatch that performs it there and then, on whichever thread called: every ticket still
/// held reads its own answer, nobody is left waiting, and every slot and request index comes
/// back.
#[test]
fn callers_that_dispatch_ride_promote_and_drop_at_once() {
    for inline in [false, true] {
        let runtime = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(4)
            .enable_time()
            .build()
            .expect("a runtime");
        runtime.block_on(async move {
            let (pool, scheduler) = Pool::<u64, u64>::new(4, 64, Policy::for_slots(4));
            let runner = pool.clone();
            let perform = |pool: &Pool<u64, u64>, departure: &Departure| {
                for member in pool.members(departure) {
                    if let Some(payload) = pool.payload(member) {
                        let _ = pool.answer(member, payload * 2);
                    }
                }
                pool.complete(departure);
            };
            let handle = spawn_combining(pool.clone(), scheduler, move |departure| {
                if inline {
                    perform(&runner, &departure);
                } else {
                    let pool = runner.clone();
                    tokio::spawn(async move {
                        tokio::task::yield_now().await;
                        perform(&pool, &departure);
                    });
                }
            });
            let tasks: Vec<_> = (0..16u64)
                .map(|task| {
                    let pool = pool.clone();
                    tokio::spawn(async move {
                        for i in 0..if cfg!(miri) { 8u64 } else { 4_000 } {
                            let payload = task * 10_000 + i;
                            let ticket = loop {
                                match pool.submit(Submission::new(Profile::write(), payload)) {
                                    Ok(ticket) => break ticket,
                                    Err(_) => tokio::task::yield_now().await,
                                }
                            };
                            match (i + task) % 6 {
                                0 => assert_eq!(answer(ticket.await), 2 * payload),
                                1 => {
                                    if let Ok(ride) = pool.ride(&ticket) {
                                        assert_eq!(answer(ride.await), 2 * payload);
                                    }
                                    assert_eq!(answer(ticket.await), 2 * payload);
                                }
                                2 => {
                                    let ride = pool.ride(&ticket);
                                    drop(ticket);
                                    if let Ok(ride) = ride {
                                        let _ = ride.await;
                                    }
                                }
                                3 => {
                                    ticket.promote(Urgency::Critical);
                                    assert_eq!(answer(ticket.await), 2 * payload);
                                }
                                4 => drop(ticket),
                                _ => {
                                    let ride = pool.ride(&ticket);
                                    assert_eq!(answer(ticket.await), 2 * payload);
                                    drop(ride);
                                }
                            }
                        }
                    })
                })
                .collect();
            for task in tasks {
                tokio::time::timeout(STRANDED, task)
                    .await
                    .expect("a caller was stranded")
                    .unwrap();
            }
            // Runners of tickets nobody waited for may still be at work.
            let deadline = Instant::now() + Duration::from_secs(30);
            while (pool.ledger().busy() != 0 || !nothing_claimed(&pool, 64))
                && Instant::now() < deadline
            {
                tokio::task::yield_now().await;
            }
            handle.stop();
            handle.join().await.unwrap();
            assert_eq!(pool.ledger().busy(), 0, "every slot back");
            assert!(nothing_claimed(&pool, 64), "and every request index");
        });
    }
}
