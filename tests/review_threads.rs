//! From the l3-layout review: real threads. A scheduler thread with an inline runner, and callers on other threads
//! submitting keyed reads that ride each other, reading answers in place from the record while
//! other riders add to and leave the reader word on the same line. For Miri's race detector.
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
    time::Instant,
};

use gateline::{
    Outcome,
    Policy,
    Pool,
    Submission,
    profile::Profile,
};

const CALLERS: u64 = 3;
const ROUNDS: u64 = if cfg!(miri) { 4 } else { 2000 };

#[test]
fn review_threaded_keyed_riders_read_in_place() {
    let (pool, mut scheduler) = Pool::<u64, Box<u64>>::new(2, 64, Policy::for_slots(2));
    let stop = AtomicBool::new(false);
    let (pool, stop) = (&pool, &stop);
    thread::scope(|s| {
        s.spawn(move || {
            while !stop.load(Ordering::Acquire) {
                let mut deps = Vec::new();
                scheduler.pass(Instant::now(), &mut |d| deps.push(d));
                for d in deps {
                    for m in pool.members(&d) {
                        if let Some(p) = pool.payload(m)
                            && m == d.leader
                        {
                            assert!(pool.answer(m, Box::new(p + 1)).is_ok());
                        }
                    }
                    pool.complete(&d);
                }
                thread::yield_now();
            }
        });
        let callers: Vec<_> = (0..CALLERS)
            .map(|t| {
                s.spawn(move || {
                    let mut cx = Context::from_waker(Waker::noop());
                    for i in 0..ROUNDS {
                        let key = (i + t) % 2 + 1;
                        let mut ticket = loop {
                            match pool.submit(Submission::new(Profile::read(), key).keyed(key)) {
                                Ok(t) => break t,
                                Err(_) => thread::yield_now(),
                            }
                        };
                        let out = loop {
                            match ticket.poll(&mut cx) {
                                Poll::Ready(o) => break o,
                                Poll::Pending => thread::yield_now(),
                            }
                        };
                        match out {
                            Outcome::Done(ans) => {
                                assert_eq!(**ans, key + 1);
                                let again = ans.clone();
                                drop(ticket);
                                assert_eq!(**again, key + 1);
                                drop(ans);
                                assert_eq!(**again, key + 1);
                            }
                            Outcome::Unanswered => panic!("unanswered"),
                            Outcome::Refused => panic!("refused"),
                        }
                    }
                })
            })
            .collect();
        for c in callers {
            c.join().unwrap();
        }
        stop.store(true, Ordering::Release);
    });
}
