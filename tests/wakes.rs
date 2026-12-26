//! No wake is lost. The scheduler wakes a ticket's waker in place, by reference, and whoever
//! frees the index takes it out; no waker is kept from one claim to the next and nothing sweeps.
//! Lost-wake stress on a spinning scheduler, the std driver and the tokio driver, with callers
//! that park, fresh and kept wakers, and request indices that move between threads; a race
//! check of the slot's read with no atomic against the release's take, for Miri; and a
//! promotion after a finish. `GATELINE_ITERS` and `GATELINE_RACE_ITERS` lengthen the hunt.
//!
//! And callers on plain threads notifying the tokio driver at once, which a driver slot that
//! woke in place could lose a notification to: the first wake still held the slot when a second
//! notification found the task parked again, and that wake did nothing.

use std::{
    sync::{
        Arc,
        atomic::{
            AtomicBool,
            AtomicU64,
            AtomicUsize,
            Ordering,
        },
    },
    task::{
        Context,
        Poll,
        Wake,
        Waker,
    },
    thread,
    time::{
        Duration,
        Instant,
    },
};

use gateline::{
    Dispatch,
    Outcome,
    Policy,
    Pool,
    State,
    Submission,
    profile::{
        Priority,
        Profile,
    },
};

/// Respond to every member with its payload plus one, then complete.
fn run(pool: &Pool<u64, u64>, dispatch: &Dispatch) {
    for member in pool.members(dispatch) {
        if let Some(payload) = pool.payload(member) {
            let _ = pool.respond(member, payload.wrapping_add(1));
        }
    }
    pool.complete(dispatch);
}

/// A waker that unparks the thread that made it, and counts.
struct Unpark {
    thread: thread::Thread,
    wakes: AtomicU64,
}

impl Wake for Unpark {
    fn wake(self: Arc<Self>) {
        self.wake_by_ref();
    }

    fn wake_by_ref(self: &Arc<Self>) {
        self.wakes.fetch_add(1, Ordering::Relaxed);
        self.thread.unpark();
    }
}

fn unparker() -> Waker {
    Waker::from(Arc::new(Unpark {
        thread: thread::current(),
        wakes: AtomicU64::new(0),
    }))
}

#[derive(Default)]
struct Tally {
    requests: AtomicU64,
    timeouts: AtomicU64,
    full_retries: AtomicU64,
}

/// One caller: `iters` requests, each awaited by parking, with a 2 s timeout that counts as a
/// lost wake, and a 20 s one that fails the test outright. `fresh`: a new waker per request, so
/// the registration always writes; otherwise one waker for the thread. `keyed`: every other
/// request a keyed read, following others.
fn park_caller(
    pool: &Pool<u64, u64>,
    id: u64,
    iters: u64,
    fresh: bool,
    keyed: bool,
    tally: &Tally,
) {
    let kept = unparker();
    for i in 0..iters {
        let payload = (id << 32) | i;
        let following = keyed && i % 2 == 0;
        let submission = if following {
            Submission::new(Profile::read(), payload).with_key(1 + (i % 3))
        } else {
            Submission::new(Profile::write(), payload)
        };
        let mut ticket = loop {
            let ticket = pool.submit(submission);
            if ticket.index() != 0 {
                break ticket;
            }
            tally.full_retries.fetch_add(1, Ordering::Relaxed);
            thread::yield_now();
        };
        let waker = if fresh { unparker() } else { kept.clone() };
        let mut cx = Context::from_waker(&waker);
        let began = Instant::now();
        loop {
            match ticket.poll(&mut cx) {
                Poll::Ready(Outcome::Done(response)) => {
                    if !following {
                        assert_eq!(
                            *response,
                            payload.wrapping_add(1),
                            "someone else's response"
                        );
                    }
                    break;
                }
                Poll::Ready(Outcome::NoResponse) => panic!("no response"),
                Poll::Ready(Outcome::Rejected) => panic!("rejected"),
                Poll::Ready(Outcome::Closed) => panic!("the scheduler has not gone"),
                Poll::Ready(Outcome::Full) => panic!("the pool had room"),
                Poll::Pending => {
                    let start = Instant::now();
                    thread::park_timeout(Duration::from_secs(2));
                    if start.elapsed() >= Duration::from_secs(2) {
                        tally.timeouts.fetch_add(1, Ordering::Relaxed);
                    }
                    assert!(
                        began.elapsed() < Duration::from_secs(20),
                        "request {i} of caller {id} never finished: {:?}",
                        ticket.state()
                    );
                }
            }
        }
        tally.requests.fetch_add(1, Ordering::Relaxed);
        drop(ticket);
    }
}

fn report(name: &str, tally: &Tally) {
    eprintln!(
        "{name}: requests {} timeouts {} full-retries {}",
        tally.requests.load(Ordering::Relaxed),
        tally.timeouts.load(Ordering::Relaxed),
        tally.full_retries.load(Ordering::Relaxed),
    );
    assert_eq!(
        tally.timeouts.load(Ordering::Relaxed),
        0,
        "{name}: a caller waited 2 s"
    );
}

/// Requests per caller; `GATELINE_ITERS` raises it for a longer hunt.
fn iters() -> u64 {
    std::env::var("GATELINE_ITERS")
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(2_000)
}

/// A spinning scheduler thread, eight parking callers on six request indices, so indices move
/// between threads all the time: half the callers register a fresh waker per request, half keep
/// one; some follow by key.
#[test]
#[cfg_attr(miri, ignore)]
fn spinning_scheduler_parking_callers_lose_no_wake() {
    let (pool, mut scheduler) = Pool::<u64, u64>::new(4, 6, Policy::for_slots(4));
    let tally = Tally::default();
    let stop = AtomicBool::new(false);
    let iters = iters();
    thread::scope(|scope| {
        let (pool, tally, stop) = (&pool, &tally, &stop);
        scope.spawn(move || {
            while !stop.load(Ordering::Acquire) {
                scheduler.tick(Instant::now, &mut |dispatch| run(pool, &dispatch));
            }
        });
        let callers: Vec<_> = (0..8u64)
            .map(|id| {
                scope.spawn(move || park_caller(pool, id, iters, id % 2 == 0, id >= 6, tally))
            })
            .collect();
        for caller in callers {
            caller.join().unwrap();
        }
        stop.store(true, Ordering::Release);
    });
    report("spinning scheduler", &tally);
}

/// The shipped std driver, which spins, then parks the scheduler: the same callers.
#[test]
#[cfg_attr(miri, ignore)]
fn std_driver_parking_callers_lose_no_wake() {
    let (pool, scheduler) = Pool::<u64, u64>::new(4, 6, Policy::for_slots(4));
    let runner = pool.clone();
    let handle = gateline::driver::spawn(pool.clone(), scheduler, move |dispatch| {
        run(&runner, &dispatch)
    });
    let tally = Tally::default();
    let iters = iters() / 2;
    thread::scope(|scope| {
        let (pool, tally) = (&pool, &tally);
        let callers: Vec<_> = (0..8u64)
            .map(|id| {
                scope.spawn(move || park_caller(pool, id, iters, id % 2 == 0, id >= 6, tally))
            })
            .collect();
        for caller in callers {
            caller.join().unwrap();
        }
    });
    handle.stop();
    handle.join().unwrap();
    report("std driver", &tally);
}

/// The tokio driver with 64 caller tasks on 16 indices, each awaiting its ticket under a 2 s
/// timeout. A timeout is a lost wake.
#[cfg(feature = "tokio")]
#[test]
#[cfg_attr(miri, ignore)]
fn tokio_driver_tasks_lose_no_wake() {
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(4)
        .enable_time()
        .build()
        .unwrap();
    let timeouts = Arc::new(AtomicU64::new(0));
    let requests = Arc::new(AtomicU64::new(0));
    let iters = iters() / 10;
    runtime.block_on(async {
        let (pool, scheduler) = Pool::<u64, u64>::new(4, 16, Policy::for_slots(4));
        let runner = pool.clone();
        let handle = gateline::driver::tokio::spawn(pool.clone(), scheduler, move |dispatch| {
            run(&runner, &dispatch)
        });
        let tasks: Vec<_> = (0..64u64)
            .map(|id| {
                let (pool, timeouts, requests) =
                    (pool.clone(), Arc::clone(&timeouts), Arc::clone(&requests));
                tokio::spawn(async move {
                    for i in 0..iters {
                        let payload = (id << 32) | i;
                        let ticket = loop {
                            let ticket = pool.submit(Submission::new(Profile::write(), payload));
                            if ticket.index() != 0 {
                                break ticket;
                            }
                            tokio::task::yield_now().await;
                        };
                        match tokio::time::timeout(Duration::from_secs(2), ticket).await {
                            Ok(Outcome::Done(response)) => assert_eq!(*response, payload + 1),
                            Ok(_) => panic!("not done"),
                            Err(_) => {
                                timeouts.fetch_add(1, Ordering::Relaxed);
                            }
                        }
                        requests.fetch_add(1, Ordering::Relaxed);
                    }
                })
            })
            .collect();
        for task in tasks {
            task.await.unwrap();
        }
        handle.stop();
        handle.join().await.unwrap();
    });
    eprintln!(
        "tokio driver: requests {} timeouts {}",
        requests.load(Ordering::Relaxed),
        timeouts.load(Ordering::Relaxed)
    );
    assert_eq!(timeouts.load(Ordering::Relaxed), 0);
}

/// The tokio driver on a current-thread runtime, notified by callers on plain threads that spin
/// on their tickets and submit again at once, so notifications that find the task parked come
/// from several threads close together, while the last one's wake may still be under way: a wake
/// from a plain thread unparks the runtime's thread, a syscall. Every notification that finds
/// the task parked must wake it; a lost one leaves the task asleep and every caller spinning
/// until its deadline. With the slot woken in place, this lost a notification within a few
/// hundred requests.
#[cfg(feature = "tokio")]
#[test]
#[cfg_attr(miri, ignore)]
fn tokio_driver_notified_by_plain_threads_at_once_loses_no_notification() {
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_time()
        .build()
        .unwrap();
    let requests = Arc::new(AtomicU64::new(0));
    let iters = iters();
    runtime.block_on(async {
        let (pool, scheduler) = Pool::<u64, u64>::new(2, 64, Policy::for_slots(2));
        let runner = pool.clone();
        let handle = gateline::driver::tokio::spawn(pool.clone(), scheduler, move |dispatch| {
            run(&runner, &dispatch)
        });
        let callers: Vec<_> = (0..4u64)
            .map(|id| {
                let (pool, requests) = (pool.clone(), Arc::clone(&requests));
                thread::spawn(move || {
                    let mut cx = Context::from_waker(Waker::noop());
                    for i in 0..iters {
                        let payload = (id << 32) | i;
                        let mut ticket = pool.submit(Submission::new(Profile::write(), payload));
                        let deadline = Instant::now() + Duration::from_secs(10);
                        loop {
                            match ticket.poll(&mut cx) {
                                Poll::Ready(Outcome::Done(response)) => {
                                    assert_eq!(*response, payload + 1);
                                    break;
                                }
                                Poll::Ready(_) => panic!("not done"),
                                Poll::Pending => {
                                    assert!(
                                        Instant::now() < deadline,
                                        "request {i} of caller {id} never settled: a \
                                         notification lost"
                                    );
                                    thread::yield_now();
                                }
                            }
                        }
                        requests.fetch_add(1, Ordering::Relaxed);
                    }
                })
            })
            .collect();
        // This thread runs the runtime, and so the task, while the callers work.
        while !callers.iter().all(thread::JoinHandle::is_finished) {
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
        for caller in callers {
            caller.join().unwrap();
        }
        handle.stop();
        handle.join().await.unwrap();
    });
    eprintln!(
        "tokio driver, plain-thread callers: requests {}",
        requests.load(Ordering::Relaxed)
    );
}

/// A waker that counts.
struct Count(AtomicUsize);

impl Wake for Count {
    fn wake(self: Arc<Self>) {
        self.0.fetch_add(1, Ordering::Relaxed);
    }

    fn wake_by_ref(self: &Arc<Self>) {
        self.0.fetch_add(1, Ordering::Relaxed);
    }
}

/// For Miri's race detector: two callers spin-poll on two request indices while the scheduler
/// thread ticks, so indices move between the callers, each registering kept and fresh wakers in
/// turn, the second poll of each ticket reading the slot with no atomic, while the scheduler wakes
/// in place and the last reader out takes the waker as it frees the index.
#[test]
fn cross_claim_race_check() {
    let (pool, mut scheduler) = Pool::<u64, u64>::new(1, 2, Policy::for_slots(1));
    let stop = AtomicBool::new(false);
    let iters: u64 = std::env::var("GATELINE_RACE_ITERS")
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(if cfg!(miri) { 12 } else { 2_000 });
    thread::scope(|scope| {
        let (pool, stop) = (&pool, &stop);
        scope.spawn(move || {
            while !stop.load(Ordering::Acquire) {
                scheduler.tick(Instant::now, &mut |dispatch| run(pool, &dispatch));
                thread::yield_now();
            }
        });
        let callers: Vec<_> = (0..2u64)
            .map(|id| {
                scope.spawn(move || {
                    let kept = Waker::from(Arc::new(Count(AtomicUsize::new(0))));
                    for i in 0..iters {
                        let payload = (id << 32) | i;
                        let mut ticket = loop {
                            let ticket = pool.submit(Submission::new(Profile::write(), payload));
                            if ticket.index() != 0 {
                                break ticket;
                            }
                            thread::yield_now();
                        };
                        let waker = if i % 3 == 0 {
                            Waker::from(Arc::new(Count(AtomicUsize::new(0))))
                        } else {
                            kept.clone()
                        };
                        let mut cx = Context::from_waker(&waker);
                        let mut spins = 0u64;
                        loop {
                            match ticket.poll(&mut cx) {
                                Poll::Ready(Outcome::Done(response)) => {
                                    assert_eq!(*response, payload + 1);
                                    break;
                                }
                                Poll::Ready(_) => panic!("not done"),
                                Poll::Pending => {
                                    spins += 1;
                                    assert!(spins < 10_000_000, "never finished");
                                    thread::yield_now();
                                }
                            }
                        }
                    }
                })
            })
            .collect();
        for caller in callers {
            caller.join().unwrap();
        }
        stop.store(true, Ordering::Release);
    });
}

/// A promotion after the ticket saw its request finished does nothing: a finished request goes
/// nowhere, and the word keeps the priority it finished with.
#[test]
fn promote_after_a_finish_is_a_no_op() {
    let (pool, mut scheduler) = Pool::<u64, u64>::new(1, 2, Policy::for_slots(1));
    let now = Instant::now();
    let mut ticket = pool.submit(Submission::new(
        Profile::write().with_priority(Priority::Background),
        1,
    ));
    scheduler.tick(now, &mut |dispatch| run(&pool, &dispatch));
    scheduler.tick(now, &mut |dispatch| run(&pool, &dispatch));
    assert!(matches!(
        ticket.poll(&mut Context::from_waker(Waker::noop())),
        Poll::Ready(Outcome::Done(_))
    ));
    ticket.promote(Priority::Critical);
    assert_eq!(ticket.profile().priority(), Priority::Background);
    assert_eq!(ticket.state(), State::Done);
    drop(ticket);
}
