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
        Priority,
        Profile,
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

/// A pool of `slots` slots driven by a task. Its runner responds to each member with twice its
/// payload and completes the group the moment it starts.
fn serve(slots: u16) -> (Pool<u64, u64>, Handle) {
    serve_with(Policy::for_slots(slots))
}

/// The same, under `policy`, with as many slots as it has room for interactive work.
fn serve_with(policy: Policy) -> (Pool<u64, u64>, Handle) {
    let slots = policy.slot_limits[Priority::Interactive.index()];
    let (pool, scheduler) = Pool::new(slots, 64, policy);
    let runner = pool.clone();
    let dispatch = move |work| {
        for member in runner.members(&work) {
            if let Some(payload) = runner.payload(member) {
                let _ = runner.respond(member, payload * 2);
            }
        }
        runner.complete(&work);
    };
    let handle = if COMBINING.get() {
        spawn_combining(pool.clone(), scheduler, dispatch)
    } else {
        spawn(pool.clone(), scheduler, dispatch)
    };
    (pool, handle)
}

thread_local! {
    /// Whether `serve` on this thread starts the driver whose notifiers tick in its place.
    static COMBINING: Cell<bool> = const { Cell::new(false) };
}

/// Every test here that `serve` drives, again with notifiers that tick in the task's place:
/// what holds of the one driver holds of the other.
#[test]
fn the_same_holds_when_notifiers_tick_in_the_tasks_place() {
    COMBINING.set(true);
    awaited_tickets_resolve_to_their_responses();
    tasks_submit_at_once_and_each_gets_its_response();
    callers_on_plain_threads_wake_the_task();
    an_idle_task_parks_and_a_stop_wakes_it();
    a_lingering_batch_starts_when_the_timer_says_its_linger_is_up();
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

/// The response in `outcome`, by value; a panic if there is none.
fn response(outcome: Outcome<'_, u64, u64>) -> u64 {
    match outcome {
        Outcome::Done(response) => *response,
        other => panic!("{other:?}: no response"),
    }
}

#[test]
fn awaited_tickets_resolve_to_their_responses() {
    block_on(async {
        let (pool, handle) = serve(2);
        for i in 0..20u64 {
            let ticket = pool.submit(Submission::new(Profile::read(), i).with_key(i % 4));
            assert_eq!(response(ticket.await), 2 * i);
        }
        handle.stop();
        handle.join().await.unwrap();
        assert_eq!(pool.status().busy(), 0);
    });
}

#[test]
fn tasks_submit_at_once_and_each_gets_its_response() {
    block_on(async {
        let (pool, handle) = serve(2);
        let tasks: Vec<_> = (0..8u64)
            .map(|task| {
                let pool = pool.clone();
                tokio::spawn(async move {
                    // Identical reads coalesce, so a read's payload is its key.
                    let tickets: Vec<Ticket<'_, u64, u64>> = (0..5u64)
                        .map(|i| {
                            let key = task % 3 + i;
                            pool.submit(Submission::new(Profile::read(), key).with_key(key))
                        })
                        .collect();
                    for (i, ticket) in tickets.into_iter().enumerate() {
                        assert_eq!(response(ticket.await), 2 * (task % 3 + i as u64));
                    }
                })
            })
            .collect();
        for task in tasks {
            task.await.unwrap();
        }
        handle.stop();
        handle.join().await.unwrap();
        assert_eq!(pool.status().busy(), 0);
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
                        let mut ticket = pool.submit(Submission::new(Profile::write(), payload));
                        assert_eq!(response(settled(&mut ticket)), 2 * payload);
                    }
                })
            })
            .collect();
        for caller in callers {
            caller.await.unwrap();
        }
        handle.stop();
        handle.join().await.unwrap();
        assert_eq!(pool.status().busy(), 0);
    });
}

#[test]
fn an_idle_task_parks_and_a_stop_wakes_it() {
    block_on(async {
        let (pool, handle) = serve(1);
        tokio::time::sleep(Duration::from_millis(5)).await;
        assert!(pool.park_state().is_parked(), "nothing to do: it sleeps");
        let asked = Instant::now();
        handle.stop();
        handle.join().await.unwrap();
        assert!(asked.elapsed() < Duration::from_secs(1), "a stop wakes it");
    });
}

/// The pool keeps what its notification calls, and that keeps the task's waker slot, for as long
/// as the pool lives. A task that has ended, stopped or aborted, leaves no waker in it to keep the
/// task alive.
#[test]
fn a_task_that_ends_leaves_no_waker_behind() {
    block_on(async {
        let (pool, handle) = serve(1);
        let wake = Arc::clone(&handle.wake);
        tokio::time::sleep(Duration::from_millis(5)).await;
        assert!(
            pool.park_state().is_parked(),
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
            pool.park_state().is_parked(),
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

/// The pool keeps what its notification calls for as long as it lives, and under the driver whose
/// notifiers tick, that keeps the lock the scheduler sits behind. The scheduler keeps the pool. So
/// a task that ends takes its scheduler with it, however it ends: stopped, aborted, or dropped
/// with its runtime. A pool whose handles are gone is then freed, and what it kept is dropped,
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
                let dispatch = move |_: Dispatch| {
                    let _ = &held;
                };
                let handle = if combining {
                    spawn_combining(pool.clone(), scheduler, dispatch)
                } else {
                    spawn(pool.clone(), scheduler, dispatch)
                };
                // An acquire that waits: something for the task, or a notifier, to have ticked for.
                let held = pool.acquire(Profile::write()).await;
                let waited = pool.acquire(Profile::write());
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

/// A dispatch that responds and completes there and then needs the pool, and one that owned
/// a handle to it would keep the pool that keeps it. A pool made by
/// [`Builder::spawn_tokio_combining_with`](crate::Builder::spawn_tokio_combining_with) lends
/// its dispatch the pool for each call, by a handle that keeps nothing: whether a caller
/// dispatched or a tick did, and when the task has ended and the last handle goes, the pool
/// goes, and the dispatch with it.
#[test]
fn a_dispatch_lent_its_pool_does_not_keep_it() {
    let kept = Arc::new(());
    block_on(async {
        let held = Arc::clone(&kept);
        let lent = Arc::new(AtomicUsize::new(0));
        let seen = Arc::clone(&lent);
        let (pool, handle) =
            Pool::<u64, u64>::builder(2).spawn_tokio_combining_with(move |pool, dispatch| {
                let _ = &held;
                seen.store(core::ptr::from_ref(pool.shared()).addr(), Ordering::Release);
                let job = pool.job(dispatch);
                for member in job.members() {
                    if let Some(payload) = member.payload() {
                        let _ = member.respond(payload * 2);
                    }
                }
            });
        // Dispatched by its caller, inside `submit`: there is room, and nothing to decide.
        for i in 0..4 {
            let ticket = pool.submit(Submission::new(Profile::write(), i));
            assert_eq!(response(ticket.await), 2 * i);
        }
        assert_eq!(
            lent.load(Ordering::Acquire),
            core::ptr::from_ref(pool.shared()).addr(),
            "lent the pool it was submitted to"
        );
        // And by a tick: no room, so the request waits for a slot to come back.
        let slots = [
            pool.acquire(Profile::write()).await.expect("room"),
            pool.acquire(Profile::write()).await.expect("room"),
        ];
        let waiting = pool.submit(Submission::new(Profile::write(), 21));
        drop(slots);
        assert_eq!(response(waiting.await), 42);

        assert_eq!(Arc::strong_count(&kept), 2, "the pool keeps its dispatch");
        handle.stop();
        handle.join().await.unwrap();
        assert_eq!(
            pool.holders(),
            1,
            "and nothing keeps the pool but this handle"
        );
    });
    assert_eq!(
        Arc::strong_count(&kept),
        1,
        "the dispatch went with its pool"
    );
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
    ignore = "a budget of ticks over a full ring for each turn: over six minutes of Miri"
)]
fn a_flood_from_other_threads_leaves_a_current_thread_runtime_to_its_other_tasks() {
    within(TIMEOUT, "a starved runtime", || {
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
            // The flood is under way, so every tick finds work and every park finds a notification.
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
            assert_eq!(pool.status().busy(), 0);
        })
    });
}

/// How long a starved runtime is given to show it is not, and how many turns the other task
/// takes: Miri runs a thousand times slower.
const TIMEOUT: Duration = Duration::from_secs(if cfg!(miri) { 900 } else { 20 });
const TURNS: usize = if cfg!(miri) { 3 } else { 100 };

/// How long a task of callers is given before one of them is called stranded. Miri's clock
/// moves with the code it runs, and jumps to the next deadline when every thread waits, so a
/// caller that is stranded there still says so at once.
const STRANDED: Duration = Duration::from_secs(if cfg!(miri) { 900 } else { 60 });

#[test]
fn a_task_that_always_finds_work_still_leaves_the_runtime_to_its_other_tasks() {
    within(TIMEOUT, "a starved runtime", || {
        block_on(async {
            // In a static, so the runner can keep tickets on it from one group to the next.
            static POOL: OnceLock<Pool<u64, u64>> = OnceLock::new();
            let (pool, scheduler) = Pool::<u64, u64>::new(2, 64, Policy::for_slots(2));
            assert!(POOL.set(pool).is_ok(), "one run per process");
            let pool: &'static Pool<u64, u64> = POOL.get().expect("set");
            let feeding = Arc::new(AtomicBool::new(true));
            let mut fed: VecDeque<Ticket<'static, u64, u64>> = VecDeque::new();
            let handle = spawn(pool.clone(), scheduler, {
                let feeding = Arc::clone(&feeding);
                move |dispatch| {
                    for member in pool.members(&dispatch) {
                        if let Some(payload) = pool.payload(member) {
                            let _ = pool.respond(member, payload * 2);
                        }
                    }
                    pool.complete(&dispatch);
                    // Every group brings another, so every tick sends one and every park
                    // finds the scheduler notified: the task never runs out of work.
                    if feeding.load(Ordering::Relaxed) {
                        fed.push_back(pool.submit(Submission::new(Profile::write(), 1)));
                        while fed.len() > 4 {
                            fed.pop_front();
                        }
                    }
                }
            });
            let first = pool.submit(Submission::new(Profile::write(), 1));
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
            assert_eq!(pool.status().busy(), 0);
        })
    });
}

#[test]
fn a_runtime_without_a_timer_drives_a_policy_that_times_nothing() {
    block_on_untimed(async {
        let mut policy = Policy::for_slots(2);
        policy.starvation_timeout = Duration::MAX;
        let (pool, handle) = serve_with(policy);
        for i in 0..20u64 {
            let priority = if i % 2 == 0 {
                Priority::Background
            } else {
                Priority::Interactive
            };
            let ticket = pool.submit(Submission::new(Profile::write().with_priority(priority), i));
            assert_eq!(response(ticket.await), 2 * i);
        }
        handle.stop();
        handle.join().await.unwrap();
    });
}

#[test]
#[should_panic(expected = "timers are disabled")]
fn a_runtime_without_a_timer_is_rejected_at_spawn_if_the_policy_times_anything() {
    block_on_untimed(async {
        let _ = serve(2);
    });
}

#[test]
fn a_lingering_batch_starts_when_the_timer_says_its_linger_is_up() {
    block_on(async {
        let linger = Duration::from_millis(20);
        let mut policy = Policy::for_slots(2);
        policy.batch_linger = linger;
        let (pool, handle) = serve_with(policy);
        // Twice, so the one timer is set, fires, and is set again.
        for round in 0..2u64 {
            let started = Instant::now();
            let ticket = pool.submit(
                Submission::new(Profile::write_batched(), 21 + round)
                    .with_key(9)
                    .with_max_batch_size(3),
            );
            assert_eq!(response(ticket.await), 2 * (21 + round));
            let waited = started.elapsed();
            assert!(waited >= linger, "lingered for its linger: {waited:?}");
            assert!(
                waited < Duration::from_secs(2),
                "and sent when it was up: {waited:?}"
            );
        }
        handle.stop();
        handle.join().await.unwrap();
    });
}

/// Under the driver whose notifiers tick in its place, a submission that leaves nothing to
/// decide is dispatched on the thread that submits, with no tick: a dispatch that responds and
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
            let mut ticket = pool.submit(Submission::new(Profile::write(), i));
            assert_eq!(
                pool.status().busy(),
                0,
                "run, and its slot back, before it returned"
            );
            let Poll::Ready(outcome) = ticket.poll(&mut cx) else {
                panic!("has its response already")
            };
            assert_eq!(response(outcome), 2 * i);
        }
        handle.stop();
        handle.join().await.unwrap();
        assert_eq!(pool.status().busy(), 0);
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
        let handle = spawn_combining(pool.clone(), scheduler, move |dispatch| {
            entered.fetch_add(1, Ordering::AcqRel);
            // Stay until the other caller is in here too, for as long as a test may take.
            let deadline = Instant::now() + Duration::from_secs(30);
            while entered.load(Ordering::Acquire) < 2 && Instant::now() < deadline {
                thread::yield_now();
            }
            if entered.load(Ordering::Acquire) == 2 {
                both.fetch_add(1, Ordering::AcqRel);
            }
            let payload = runner.payload(dispatch.leader).expect("its payload");
            let _ = runner.respond(dispatch.leader, payload * 2);
            runner.complete(&dispatch);
        });
        let callers: Vec<_> = (0..2u64)
            .map(|i| {
                let pool = pool.clone();
                thread::spawn(move || {
                    let mut ticket = pool.submit(Submission::new(Profile::write(), i));
                    let mut cx = Context::from_waker(Waker::noop());
                    let Poll::Ready(outcome) = ticket.poll(&mut cx) else {
                        panic!("dispatched and responded to before `submit` returned")
                    };
                    assert_eq!(response(outcome), 2 * i);
                })
            })
            .collect();
        for caller in callers {
            caller.join().unwrap();
        }
        assert_eq!(met.load(Ordering::Acquire), 2, "each saw the other inside");
        handle.stop();
        handle.join().await.unwrap();
        assert_eq!(pool.status().busy(), 0);
    });
}

/// A follower of a submission its caller dispatched itself: the scheduler adopts the dispatch, if
/// it is still in flight, and the follower reads its response either way.
#[test]
fn a_follower_of_a_submission_its_caller_dispatched_reads_its_response() {
    block_on(async {
        let (pool, scheduler) = Pool::<u64, u64>::new(2, 8, Policy::for_slots(2));
        let (runner, dispatched) = (
            pool.clone(),
            Arc::new(std::sync::Mutex::new(VecDeque::new())),
        );
        let kept = Arc::clone(&dispatched);
        // The dispatch keeps each dispatch for the test to complete when it likes.
        let handle = spawn_combining(pool.clone(), scheduler, move |dispatch| {
            kept.lock().unwrap().push_back(dispatch);
        });
        // Followed while it is in flight.
        let ticket = pool.submit(Submission::new(Profile::write(), 5));
        assert_eq!(pool.status().busy(), 1, "dispatched as it was submitted");
        let follower = pool.follow(&ticket);
        tokio::task::yield_now().await;
        let dispatch = dispatched.lock().unwrap().pop_front().expect("dispatched");
        let _ = runner.respond(dispatch.leader, 50);
        runner.complete(&dispatch);
        assert_eq!(response(follower.await), 50);
        assert_eq!(response(ticket.await), 50);
        // Followed after it ended, with no tick between.
        let ticket = pool.submit(Submission::new(Profile::write(), 6));
        let dispatch = dispatched.lock().unwrap().pop_front().expect("dispatched");
        let _ = runner.respond(dispatch.leader, 60);
        runner.complete(&dispatch);
        assert_eq!(pool.status().busy(), 0, "ended alone");
        let follower = pool.follow(&ticket);
        assert_eq!(response(follower.await), 60);
        assert_eq!(response(ticket.await), 60);
        handle.stop();
        handle.join().await.unwrap();
        assert_eq!(pool.status().busy(), 0);
    });
}

/// Callers on every worker submit at once under the driver whose dispatch any of them may
/// call, and does: each gets its own response, and every slot comes back.
#[test]
fn callers_dispatch_at_once_and_each_gets_its_response() {
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(4)
        .enable_time()
        .build()
        .expect("a runtime");
    runtime.block_on(async {
        let (pool, scheduler) = Pool::<u64, u64>::new(4, 64, Policy::for_slots(4));
        let runner = pool.clone();
        let handle = spawn_combining(pool.clone(), scheduler, move |dispatch| {
            let pool = runner.clone();
            tokio::spawn(async move {
                tokio::task::yield_now().await;
                for member in pool.members(&dispatch) {
                    if let Some(payload) = pool.payload(member) {
                        let _ = pool.respond(member, payload * 2);
                    }
                }
                pool.complete(&dispatch);
            });
        });
        let tasks: Vec<_> = (0..16u64)
            .map(|task| {
                let pool = pool.clone();
                tokio::spawn(async move {
                    for i in 0..if cfg!(miri) { 8u64 } else { 2_000 } {
                        let ticket = loop {
                            let ticket =
                                pool.submit(Submission::new(Profile::write(), task * 10_000 + i));
                            if ticket.index() != 0 {
                                break ticket;
                            }
                            tokio::task::yield_now().await;
                        };
                        assert_eq!(response(ticket.await), 2 * (task * 10_000 + i));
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
        assert_eq!(pool.status().busy(), 0);
    });
}

/// Tasks on four workers share fewer slots, each holding one across a yield, as the
/// benchmark's rows do, and some give up an acquire they have polled once. Returns how many
/// acquires that had to wait were handed their slot by whoever gave it back, and how many the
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
        let dispatch = |work| unreachable!("{work:?}: acquires are not dispatched");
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
                        let mut acquire = pool.acquire(Profile::write());
                        let waited = acquire.index() != 0;
                        if (round + task) % 13 == 5 {
                            // Polled once, and given up if that was not enough.
                            let once = std::future::poll_fn(|cx| Poll::Ready(acquire.poll(cx)));
                            if let Poll::Ready(permit) = once.await {
                                drop(permit.expect("nothing here is rejected"));
                            }
                            continue;
                        }
                        let permit = acquire.await.expect("nothing here is rejected");
                        if permit.queued() {
                            granted.fetch_add(1, Ordering::Relaxed);
                        } else if waited {
                            handed.fetch_add(1, Ordering::Relaxed);
                        }
                        let now = holding.fetch_add(1, Ordering::AcqRel) + 1;
                        peak.fetch_max(now, Ordering::AcqRel);
                        tokio::task::yield_now().await;
                        holding.fetch_sub(1, Ordering::AcqRel);
                        drop(permit);
                    }
                })
            })
            .collect();
        for join in joins {
            tokio::time::timeout(Duration::from_secs(120), join)
                .await
                .expect("every acquire is granted in the end")
                .unwrap();
        }
        // A granted permit is completed by its caller and retired on a tick after that.
        let deadline = Instant::now() + Duration::from_secs(30);
        while pool.status() != crate::status::PoolStatus::new(slots) || !nothing_claimed(&pool, 64)
        {
            assert!(
                Instant::now() < deadline,
                "never settled: {:?}",
                pool.status()
            );
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
        handle.stop();
        handle.join().await.unwrap();
        assert!(
            peak.load(Ordering::Acquire) <= usize::from(slots),
            "never over"
        );
        assert_eq!(
            pool.shared().sole_waiter.waiter(),
            0,
            "nobody left waiting as the sole waiter"
        );
        (
            handed.load(Ordering::Relaxed),
            granted.load(Ordering::Relaxed),
        )
    })
}

/// Two tasks and one slot: the one that waits is the sole waiter, the driver sleeps, and whoever
/// gives the slot back hands it on, with no tick. Under each driver.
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

/// More tasks than one can wait as the sole waiter behind: the scheduler orders them, and takes
/// the one that waited as the sole waiter with the rest. Under each driver.
#[test]
fn many_tasks_share_few_slots_with_one_or_none_waiting_as_the_sole_waiter() {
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

/// What a ticket, a follower of it and a promotion of it come to, in the order a caller made
/// them, with the dispatch keeping each dispatch until the script completes it: under the
/// driver whose callers dispatch for themselves, if `direct`, and under the task driver, which
/// dispatches every dispatch from a tick, if not.
fn followed_promoted_and_dropped(direct: bool) -> Vec<String> {
    block_on(async move {
        let (pool, scheduler) = Pool::<u64, u64>::new(2, 8, Policy::for_slots(2));
        let dispatched = Arc::new(std::sync::Mutex::new(VecDeque::new()));
        let kept = Arc::clone(&dispatched);
        let dispatch = move |work| kept.lock().unwrap().push_back(work);
        let handle = if direct {
            spawn_combining(pool.clone(), scheduler, dispatch)
        } else {
            spawn(pool.clone(), scheduler, dispatch)
        };
        let perform = |times: u64| {
            let work = dispatched.lock().unwrap().pop_front().expect("dispatched");
            for member in pool.members(&work) {
                if let Some(payload) = pool.payload(member) {
                    let _ = pool.respond(member, payload * times);
                }
            }
            pool.complete(&work);
        };
        let tick = || tokio::task::yield_now();
        let mut read = Vec::new();

        // Promoted while it is in flight, and again once it is over.
        let ticket = pool.submit(Submission::new(Profile::write(), 1));
        tick().await;
        ticket.promote(Priority::Critical);
        tick().await;
        assert_eq!(dispatched.lock().unwrap().len(), 1, "dispatched once");
        perform(10);
        tick().await;
        ticket.promote(Priority::Critical);
        tick().await;
        read.push(format!("promoted: {:?}", ticket.await));

        // Dropped while it is in flight: the runner performs it all the same.
        let ticket = pool.submit(Submission::new(Profile::write(), 2));
        tick().await;
        drop(ticket);
        tick().await;
        perform(10);
        tick().await;
        read.push(format!("dropped: busy {}", pool.status().busy()));

        // Followed, and the ticket dropped before the follower is attached, and after.
        for attached_first in [false, true] {
            let ticket = pool.submit(Submission::new(Profile::write(), 3));
            tick().await;
            let follower = pool.follow(&ticket);
            if attached_first {
                tick().await;
            }
            drop(ticket);
            tick().await;
            perform(10);
            tick().await;
            read.push(format!(
                "follower of a dropped ticket: {:?}",
                follower.await
            ));
        }

        // Followed, and the follower dropped while it is in flight.
        let ticket = pool.submit(Submission::new(Profile::write(), 4));
        tick().await;
        let follower = pool.follow(&ticket);
        tick().await;
        drop(follower);
        tick().await;
        perform(10);
        read.push(format!("follower dropped: {:?}", ticket.await));

        // A follower of a follower, the first made before the dispatch ends and the second after.
        let ticket = pool.submit(Submission::new(Profile::write(), 5));
        tick().await;
        let follower = pool.follow(&ticket);
        tick().await;
        perform(10);
        tick().await;
        let again = pool.follow(&follower);
        read.push(format!("a follower's follower: {:?}", again.await));
        read.push(format!("the follower: {:?}", follower.await));
        read.push(format!("the ticket: {:?}", ticket.await));

        tick().await;
        handle.stop();
        handle.join().await.unwrap();
        assert_eq!(pool.status().busy(), 0, "every slot back");
        assert!(nothing_claimed(&pool, 8), "and every request index");
        read
    })
}

/// A submission its caller dispatched is followed, promoted and dropped as one the scheduler
/// sent is: the same responses, nothing dispatched twice, nothing kept.
#[test]
fn a_submission_its_caller_dispatched_reads_as_one_the_scheduler_sent() {
    let sent = followed_promoted_and_dropped(false);
    let direct = followed_promoted_and_dropped(true);
    assert_eq!(direct, sent);
    assert_eq!(
        sent.first().map(String::as_str),
        Some("promoted: Done(10)"),
        "{sent:?}"
    );
}

/// Callers on every worker submit, follow, promote and drop at once, under the driver whose
/// callers dispatch for themselves, with a runner spawned for each dispatch and with a
/// dispatch that performs it there and then, on whichever thread called: every ticket still
/// held reads its own response, nobody is left waiting, and every slot and request index comes
/// back.
#[test]
fn callers_that_dispatch_follow_promote_and_drop_at_once() {
    for inline in [false, true] {
        let runtime = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(4)
            .enable_time()
            .build()
            .expect("a runtime");
        runtime.block_on(async move {
            let (pool, scheduler) = Pool::<u64, u64>::new(4, 64, Policy::for_slots(4));
            let runner = pool.clone();
            let perform = |pool: &Pool<u64, u64>, dispatch: &Dispatch| {
                for member in pool.members(dispatch) {
                    if let Some(payload) = pool.payload(member) {
                        let _ = pool.respond(member, payload * 2);
                    }
                }
                pool.complete(dispatch);
            };
            let handle = spawn_combining(pool.clone(), scheduler, move |dispatch| {
                if inline {
                    perform(&runner, &dispatch);
                } else {
                    let pool = runner.clone();
                    tokio::spawn(async move {
                        tokio::task::yield_now().await;
                        perform(&pool, &dispatch);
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
                                let ticket =
                                    pool.submit(Submission::new(Profile::write(), payload));
                                if ticket.index() != 0 {
                                    break ticket;
                                }
                                tokio::task::yield_now().await;
                            };
                            match (i + task) % 6 {
                                0 => assert_eq!(response(ticket.await), 2 * payload),
                                1 => {
                                    let follower = pool.follow(&ticket);
                                    // A follower of index zero is one the pool had no room for.
                                    if follower.index() != 0 {
                                        assert_eq!(response(follower.await), 2 * payload);
                                    }
                                    assert_eq!(response(ticket.await), 2 * payload);
                                }
                                2 => {
                                    let follower = pool.follow(&ticket);
                                    drop(ticket);
                                    let _ = follower.await;
                                }
                                3 => {
                                    ticket.promote(Priority::Critical);
                                    assert_eq!(response(ticket.await), 2 * payload);
                                }
                                4 => drop(ticket),
                                _ => {
                                    let follower = pool.follow(&ticket);
                                    assert_eq!(response(ticket.await), 2 * payload);
                                    drop(follower);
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
            while (pool.status().busy() != 0 || !nothing_claimed(&pool, 64))
                && Instant::now() < deadline
            {
                tokio::task::yield_now().await;
            }
            handle.stop();
            handle.join().await.unwrap();
            assert_eq!(pool.status().busy(), 0, "every slot back");
            assert!(nothing_claimed(&pool, 64), "and every request index");
        });
    }
}

/// Under combining, when the task is parked with a long timer armed (here a background starvation
/// timeout) and a combiner's tick names an earlier deadline (a short batch linger), the task is
/// woken to shorten its timer without running a duplicate tick and the batch fires on time.
#[test]
fn a_shorter_deadline_from_a_combiner_preempts_a_longer_armed_timer() {
    block_on(async {
        let linger = Duration::from_millis(20);
        let mut policy = Policy::for_slots(2);
        policy.slot_limits[Priority::Background.index()] = 1;
        policy.starvation_timeout = Duration::from_secs(10);
        policy.batch_linger = linger;
        COMBINING.set(true);
        let (pool, handle) = serve_with(policy);
        COMBINING.set(false);

        // Hold 1 of 2 slots: background work has no room and waits with the 10 s starvation
        // timeout, arming the task's Sleep for 10 s out.
        let held = pool.acquire(Profile::interactive()).await.expect("room");
        let bg = pool.submit(Submission::new(
            Profile::write().with_priority(Priority::Background),
            100,
        ));
        tokio::time::sleep(Duration::from_millis(5)).await;
        assert!(
            pool.park_state().is_parked(),
            "task parked with long timer armed"
        );

        // Interactive batch still has room (slot 2), lingers for 20 ms via a combiner tick.
        let started = Instant::now();
        let batch = pool.submit(
            Submission::new(Profile::write_batched(), 21)
                .with_key(9)
                .with_max_batch_size(3),
        );
        let out = tokio::time::timeout(Duration::from_secs(2), batch)
            .await
            .expect("combiner shortened the armed timer");
        assert_eq!(response(out), 42);
        let waited = started.elapsed();
        assert!(waited >= linger, "lingered for its linger: {waited:?}");

        drop(held);
        assert_eq!(response(bg.await), 200);
        handle.stop();
        handle.join().await.unwrap();
        assert_eq!(pool.status().busy(), 0);
    });
}

/// Under combining, a lingering batch that fills early leaves the task's Sleep armed for the
/// earlier deadline. A subsequent batch whose deadline is later reuses that earlier timer without
/// waking the task, and still fires promptly once its own linger expires.
#[test]
fn a_later_linger_after_an_early_full_batch_still_fires_on_time() {
    block_on(async {
        let linger = Duration::from_millis(25);
        let mut policy = Policy::for_slots(2);
        policy.batch_linger = linger;
        COMBINING.set(true);
        let (pool, handle) = serve_with(policy);
        COMBINING.set(false);

        // Batch 1: member 1 arms the timer for t0 + 25 ms; member 2 arrives after 5 ms and
        // fills the batch immediately via a combiner tick.
        let first_a = pool.submit(
            Submission::new(Profile::write_batched(), 1)
                .with_key(11)
                .with_max_batch_size(2),
        );
        tokio::time::sleep(Duration::from_millis(5)).await;
        assert!(pool.park_state().is_parked(), "task armed timer and parked");
        let first_b = pool.submit(
            Submission::new(Profile::write_batched(), 2)
                .with_key(11)
                .with_max_batch_size(2),
        );
        assert_eq!(response(first_a.await), 2);
        assert_eq!(response(first_b.await), 4);

        // Batch 2: only 1 member arrives at t0 + 5 ms; its deadline (t0 + 30 ms) is later than
        // the already-armed timer (t0 + 25 ms). When the earlier timer fires at t0 + 25 ms, the
        // task re-arms for t0 + 30 ms and dispatches Batch 2 on time.
        let started = Instant::now();
        let second = pool.submit(
            Submission::new(Profile::write_batched(), 3)
                .with_key(11)
                .with_max_batch_size(2),
        );
        let out = tokio::time::timeout(Duration::from_secs(2), second)
            .await
            .expect("second lingering batch fired");
        assert_eq!(response(out), 6);
        let waited = started.elapsed();
        assert!(waited >= linger, "lingered for its linger: {waited:?}");

        handle.stop();
        handle.join().await.unwrap();
        assert_eq!(pool.status().busy(), 0);
    });
}

/// A waiting flight leader that queued quietly under full slots still settles its followers
/// promptly if cancelled, even while all slots remain held.
#[test]
fn a_cancelled_waiting_flight_leader_under_full_slots_still_settles_its_follower() {
    block_on(async {
        let (pool, handle) = Pool::<u64, u64>::builder(1).max_requests(16).spawn_tokio();
        let held = pool.acquire(Profile::interactive()).await.expect("slot 1");
        // Put one waiter in the scheduler so `tight` and `queued_bit(Interactive)` are set.
        let waiter = pool.acquire(Profile::interactive());
        tokio::time::sleep(Duration::from_millis(5)).await;
        assert!(pool.park_state().is_parked());

        // Enter a keyed read (leader waits unseen in the ring), then a best-effort follower
        // joins its flight directly in `flights`.
        let leader = pool.enter(Submission::new(Profile::read(), 1).with_key(42));
        let follower = pool.enter(
            Submission::new(Profile::read().with_priority(Priority::BestEffort), 2).with_key(42),
        );
        // Cancel the waiting leader while the only slot stays held: `give_up` wakes the
        // scheduler so the best-effort follower is promptly rejected instead of stalling.
        drop(leader);
        let out = tokio::time::timeout(Duration::from_secs(2), follower)
            .await
            .expect("follower settled promptly after leader cancelled");
        assert!(matches!(out, crate::Entered::Rejected), "{out:?}");

        drop(held);
        drop(waiter.await.expect("granted"));
        handle.stop();
        handle.join().await.unwrap();
        assert_eq!(pool.status().busy(), 0);
    });
}
