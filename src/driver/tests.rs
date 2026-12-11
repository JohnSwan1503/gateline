use std::{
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
    profile::Profile,
};

/// A pool of `slots` slots driven by a thread. Its runner responds to each member with twice its
/// payload and completes the group the moment it starts.
fn serve(slots: u16) -> (Pool<u64, u64>, Handle) {
    let (pool, scheduler) = Pool::new(slots, 64, Policy::for_slots(slots));
    let runner = pool.clone();
    let handle = spawn(pool.clone(), scheduler, move |dispatch| {
        for member in runner.members(&dispatch) {
            if let Some(payload) = runner.payload(member) {
                let _ = runner.respond(member, payload * 2);
            }
        }
        runner.complete(&dispatch);
    });
    (pool, handle)
}

/// The ticket's outcome, or a panic if it has none within a few seconds.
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

fn wait_until_parked(pool: &Pool<u64, u64>) {
    let deadline = Instant::now() + Duration::from_secs(5);
    while !pool.park_state().is_parked() {
        assert!(Instant::now() < deadline, "the driver never parked");
        thread::yield_now();
    }
}

#[test]
fn a_driver_serves_callers_until_stopped() {
    let (pool, handle) = serve(2);
    // Identical reads coalesce and share one response, so a read's payload is its key.
    let mut tickets: Vec<Ticket<'_, u64, u64>> = (0..20u64)
        .map(|i| pool.submit(Submission::new(Profile::read(), i % 4).with_key(i % 4)))
        .collect();
    for (i, ticket) in tickets.iter_mut().enumerate() {
        assert_eq!(response(settled(ticket)), 2 * (i as u64 % 4));
    }
    handle.stop();
    handle.join().unwrap();
    assert_eq!(pool.status().busy(), 0);
}

#[test]
fn callers_on_many_threads_share_one_driver() {
    let (pool, handle) = serve(4);
    thread::scope(|scope| {
        for caller in 0..4u64 {
            let pool = &pool;
            scope.spawn(move || {
                for i in 0..if cfg!(miri) { 6u64 } else { 50 } {
                    // Identical reads coalesce, so a read's payload is its key.
                    let (payload, submission) = if i % 2 == 0 {
                        (
                            i % 4,
                            Submission::new(Profile::read(), i % 4).with_key(i % 4),
                        )
                    } else {
                        let payload = caller * 1000 + i;
                        (
                            payload,
                            Submission::new(Profile::write(), payload).with_key(caller),
                        )
                    };
                    let mut ticket = pool.submit(submission);
                    assert_eq!(response(settled(&mut ticket)), 2 * payload);
                }
            });
        }
    });
    handle.stop();
    handle.join().unwrap();
    assert_eq!(pool.status().busy(), 0);
}

#[test]
fn a_submission_wakes_a_parked_driver() {
    let (pool, handle) = serve(1);
    wait_until_parked(&pool);
    let mut ticket = pool.submit(Submission::new(Profile::write(), 21));
    assert_eq!(response(settled(&mut ticket)), 42);
    handle.stop();
    handle.join().unwrap();
}

#[test]
fn an_idle_driver_parks_and_a_stop_wakes_it() {
    let (pool, handle) = serve(1);
    wait_until_parked(&pool);
    thread::sleep(Duration::from_millis(5));
    assert!(pool.park_state().is_parked(), "still asleep: nothing to do");
    let asked = Instant::now();
    handle.stop();
    handle.join().unwrap();
    assert!(
        asked.elapsed() < Duration::from_secs(1),
        "a stop unparks it"
    );
}

/// Wait until the driver sleeps with nothing to see: parked, and not notified since. Unlike
/// [`wait_until_parked`], not while a wake is on its way to it.
fn wait_until_asleep(pool: &Pool<u64, u64>) {
    // Under Miri the clock moves with the code that runs, the other threads' too.
    let patience = if cfg!(miri) { 600 } else { 5 };
    let deadline = Instant::now() + Duration::from_secs(patience);
    while !pool.park_state().is_asleep() {
        assert!(Instant::now() < deadline, "the driver never slept");
        thread::yield_now();
    }
}

/// Of `requests` requests in a closed loop, how many had to wake the driver. Only a notification
/// that finds it parked wakes it, and that notification stamps `notified_at` first, so a request
/// across which the stamp moved had one. With `once_asleep`, each request waits for the driver to
/// sleep before it is submitted, where a closed loop comes straight back.
fn woken_across(pool: &Pool<u64, u64>, handle: &Handle, requests: u64, once_asleep: bool) -> u64 {
    let stamp = || handle.control.notified_at.load(Ordering::Relaxed);
    let (mut woken, mut last) = (0, stamp());
    for i in 0..requests {
        if once_asleep {
            wait_until_asleep(pool);
        }
        let mut ticket = pool.submit(Submission::new(Profile::write(), i));
        assert_eq!(response(settled(&mut ticket)), 2 * i);
        drop(ticket);
        if stamp() != last {
            woken += 1;
            last = stamp();
        }
    }
    woken
}

#[test]
fn a_closed_loop_keeps_the_driver_awake_and_a_ceiling_of_zero_parks_it() {
    let (pool, handle) = serve(1);
    // Under Miri the first loop runs for what it touches and counts nothing: its clock moves
    // with the code it runs, so how long a spin lasts there says nothing about a processor.
    let (many, few) = if cfg!(miri) { (30, 10) } else { (1000, 200) };
    // Spinning, it is woken by nobody: a caller straight back finds the park state idle, not
    // parked, and wakes nothing. A loaded machine may preempt the caller past the spin now and
    // then.
    let woken = woken_across(&pool, &handle, many, false);
    assert!(
        woken < many / 2 || cfg!(miri),
        "{woken} of {many} requests woke a spinning driver"
    );
    // Parking at once, as it did before it spun: a request that comes once it sleeps wakes it,
    // every time. One that comes straight back, as above, may find it still on its way to
    // sleep and wake nobody, and how often is the machine's to say: on a busy one, most of the
    // time. So each request here waits for the sleep, and the count is exact.
    handle.spin_up_to(Duration::ZERO);
    let woken = woken_across(&pool, &handle, few, true);
    assert_eq!(woken, few, "every request to a driver that slept woke it");
    handle.stop();
    handle.join().unwrap();
}

#[test]
fn the_spin_grows_to_catch_a_notification_that_came_soon_and_halves_after_a_lull() {
    let ceiling = Spin::CEILING;
    let mut spin = Spin { budget: ceiling };
    spin.woke(ceiling, ceiling * 4);
    assert_eq!(spin.budget, ceiling / 2, "a lull halves it");
    for _ in 0..32 {
        spin.woke(ceiling, Duration::from_secs(1));
    }
    assert_eq!(
        spin.budget,
        Spin::FLOOR,
        "down to the floor, and no further"
    );
    spin.woke(ceiling, Duration::from_micros(10));
    assert_eq!(
        spin.budget,
        Duration::from_micros(20),
        "a notification 10 us after it parked: spin twice that next time"
    );
    spin.woke(ceiling, Duration::from_nanos(100));
    assert_eq!(spin.budget, Spin::FLOOR, "never under the floor");
    spin.woke(ceiling, ceiling - Duration::from_nanos(1));
    assert_eq!(spin.budget, ceiling, "never over the ceiling");
    let lower = Duration::from_micros(5);
    spin.woke(lower, Duration::from_micros(4));
    assert_eq!(spin.budget, lower, "nor over a lower one set since");
    spin.woke(Duration::ZERO, Duration::from_secs(1));
    assert_eq!(
        spin.budget,
        Duration::ZERO,
        "a ceiling of zero: no spin at all"
    );
}

#[test]
fn a_driver_told_not_to_spin_parks_at_once() {
    let (pool, handle) = serve(1);
    handle.spin_up_to(Duration::ZERO);
    for i in 0..20u64 {
        let mut ticket = pool.submit(Submission::new(Profile::write(), i));
        assert_eq!(response(settled(&mut ticket)), 2 * i);
        drop(ticket);
        wait_until_parked(&pool);
    }
    handle.spin_up_to(Duration::from_micros(10));
    let mut ticket = pool.submit(Submission::new(Profile::write(), 7));
    assert_eq!(response(settled(&mut ticket)), 14);
    drop(ticket);
    // Nothing that long is a spin: it counts as a second, and the thread still serves.
    handle.spin_up_to(Duration::MAX);
    let mut ticket = pool.submit(Submission::new(Profile::write(), 8));
    assert_eq!(response(settled(&mut ticket)), 16);
    drop(ticket);
    handle.stop();
    handle.join().unwrap();
}

/// A spin can be long: up to a second, with the ceiling raised, after a notification that came long
/// after the tick before it. A stop ends it at once, not when it runs out.
#[test]
fn a_stop_ends_a_long_spin_at_once() {
    let (pool, handle) = serve(1);
    handle.spin_up_to(Duration::from_secs(1));
    // Its first spin, of the default length, runs out.
    wait_until_parked(&pool);
    thread::sleep(Duration::from_millis(300));
    // A notification 300 ms after it went idle, within the ceiling: its next spin goes to twice
    // that.
    let mut ticket = pool.submit(Submission::new(Profile::write(), 1));
    assert_eq!(response(settled(&mut ticket)), 2);
    drop(ticket);
    thread::sleep(Duration::from_millis(100));
    assert!(
        !pool.park_state().is_parked(),
        "spinning still, 100 ms into a spin of 600"
    );
    let asked = Instant::now();
    handle.stop();
    handle.join().unwrap();
    assert!(
        asked.elapsed() < Duration::from_millis(100),
        "a stop ends the spin: it took {:?}",
        asked.elapsed()
    );
}
