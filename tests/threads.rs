//! Real threads: a scheduler thread with an inline runner, and callers on other threads. Keyed
//! reads that follow each other, reading responses in place from the record while other followers
//! add to and leave the reader word on the same line; and followers of a request that another
//! thread is promoting. For Miri's race detector.
use std::{
    sync::atomic::{
        AtomicBool,
        Ordering,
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

use gateline::{
    Outcome,
    Policy,
    Pool,
    Scheduler,
    Submission,
    profile::{
        Priority,
        Profile,
    },
};

const CALLERS: u64 = 3;
const ROUNDS: u64 = if cfg!(miri) { 4 } else { 2000 };

/// Tick and run what is dispatched, inline, until `stop`: each group's leader is responded to with
/// its payload and one. Between ticks the thread yields, or sleeps for `pause` if that is longer
/// than nothing, so that a tick finds what several callers pushed meanwhile.
fn serve(
    pool: &Pool<u64, Box<u64>>,
    mut scheduler: Scheduler<u64, Box<u64>>,
    stop: &AtomicBool,
    pause: Duration,
) {
    while !stop.load(Ordering::Acquire) {
        let mut dispatches = Vec::new();
        scheduler.tick(Instant::now(), &mut |d| dispatches.push(d));
        for d in dispatches {
            for m in pool.members(&d) {
                if let Some(p) = pool.payload(m)
                    && m == d.leader
                {
                    assert!(pool.respond(m, Box::new(p + 1)).is_ok());
                }
            }
            pool.complete(&d);
        }
        if pause.is_zero() {
            thread::yield_now();
        } else {
            thread::sleep(pause);
        }
    }
}

/// Stops the scheduler thread when the callers are through, or one of them panics: a scope
/// waits for every thread in it.
struct Stop<'a>(&'a AtomicBool);

impl Drop for Stop<'_> {
    fn drop(&mut self) {
        self.0.store(true, Ordering::Release);
    }
}

#[test]
fn threaded_keyed_followers_read_in_place() {
    let (pool, scheduler) = Pool::<u64, Box<u64>>::new(2, 64, Policy::for_slots(2));
    let stop = AtomicBool::new(false);
    let (pool, stop) = (&pool, &stop);
    thread::scope(|s| {
        s.spawn(move || serve(pool, scheduler, stop, Duration::ZERO));
        let _stop = Stop(stop);
        let callers: Vec<_> = (0..CALLERS)
            .map(|t| {
                s.spawn(move || {
                    let mut cx = Context::from_waker(Waker::noop());
                    for i in 0..ROUNDS {
                        let key = (i + t) % 2 + 1;
                        let mut ticket = loop {
                            let t =
                                pool.submit(Submission::new(Profile::read(), key).with_key(key));
                            if t.index() != 0 {
                                break t;
                            }
                            thread::yield_now();
                        };
                        let out = loop {
                            match ticket.poll(&mut cx) {
                                Poll::Ready(o) => break o,
                                Poll::Pending => thread::yield_now(),
                            }
                        };
                        match out {
                            Outcome::Done(response) => {
                                assert_eq!(**response, key + 1);
                                let again = response.clone();
                                drop(ticket);
                                assert_eq!(**again, key + 1);
                                drop(response);
                                assert_eq!(**again, key + 1);
                            }
                            Outcome::NoResponse => panic!("no response"),
                            Outcome::Rejected => panic!("rejected"),
                            Outcome::Closed => panic!("the scheduler has not gone"),
                            Outcome::Full => panic!("the pool had room"),
                        }
                    }
                })
            })
            .collect();
        for c in callers {
            c.join().unwrap();
        }
    });
}

/// Requests promoted on one thread while another follows each and promotes the follower, and a
/// scheduler that ticks now and then. A follower is pushed at a priority its target has not been
/// pushed at yet, or is promoted past it, so a tick can come to the follower first: it attaches
/// the target before it, and the follower reads the target's response, never rejected.
#[test]
fn threaded_follows_of_requests_being_promoted_are_never_rejected() {
    const BATCH: u64 = 16;
    let (pool, scheduler) = Pool::<u64, Box<u64>>::new(2, 64, Policy::for_slots(2));
    let stop = AtomicBool::new(false);
    let (pool, stop) = (&pool, &stop);
    thread::scope(|s| {
        s.spawn(move || serve(pool, scheduler, stop, Duration::from_micros(50)));
        let _stop = Stop(stop);
        let mut cx = Context::from_waker(Waker::noop());
        let background = Profile::read().with_priority(Priority::Background);
        for base in (0..ROUNDS).step_by(BATCH as usize) {
            let mut targets: Vec<_> = (base..ROUNDS.min(base + BATCH))
                .map(|i| pool.submit(Submission::new(background, i)))
                .collect();
            let mut followers = thread::scope(|batch| {
                let targets = &targets;
                batch.spawn(move || {
                    for target in targets {
                        target.promote(Priority::Critical);
                    }
                });
                let follower = batch.spawn(move || {
                    let follow = |target| {
                        let ticket = pool.follow(target);
                        ticket.promote(Priority::Critical);
                        ticket
                    };
                    targets.iter().map(follow).collect::<Vec<_>>()
                });
                follower.join().unwrap()
            });
            let followers = (base..).zip(&mut followers);
            for (i, ticket) in followers.chain((base..).zip(&mut targets)) {
                let out = loop {
                    match ticket.poll(&mut cx) {
                        Poll::Ready(o) => break o,
                        Poll::Pending => thread::yield_now(),
                    }
                };
                match out {
                    Outcome::Done(response) => assert_eq!(**response, i + 1),
                    Outcome::NoResponse => panic!("no response"),
                    Outcome::Rejected => panic!("rejected"),
                    Outcome::Closed => panic!("the scheduler has not gone"),
                    Outcome::Full => panic!("the pool had room"),
                }
            }
        }
    });
}
