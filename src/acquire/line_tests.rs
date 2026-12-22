//! The line, tick by tick: which acquires the scheduler puts in it, who hands them a slot, and
//! when a slot given back is not the line's after all. Every pool here has been handed a clock
//! and its scheduler has parked, as under a driver: without a driver there is no line.

use std::{
    task::Waker,
    time::{
        Duration,
        Instant,
    },
};

use super::*;
use crate::{
    Policy,
    Submission,
    pool::Outcome,
    scheduler::Scheduler,
    status::queued_bit,
};

type Req = &'static str;
type Res = u32;

fn pool_with(policy: Policy, slots: u16, requests: u16) -> (Pool<Req, Res>, Scheduler<Req, Res>) {
    let (pool, scheduler) = Pool::new(slots, requests, policy);
    pool.hand_clock(Instant::now);
    assert!(scheduler.try_park());
    (pool, scheduler)
}

fn pool(slots: u16) -> (Pool<Req, Res>, Scheduler<Req, Res>) {
    pool_with(Policy::for_slots(slots), slots, 32)
}

/// A tick at `now`, and another for as long as the park after it fails, as a driver ticks.
fn tick_at(scheduler: &mut Scheduler<Req, Res>, now: Instant) -> Vec<Dispatch> {
    let mut sent = Vec::new();
    loop {
        scheduler.tick(now, &mut |dispatch| sent.push(dispatch));
        if scheduler.try_park() {
            return sent;
        }
    }
}

fn tick(scheduler: &mut Scheduler<Req, Res>) {
    assert!(tick_at(scheduler, Instant::now()).is_empty());
}

fn cx() -> Context<'static> {
    Context::from_waker(Waker::noop())
}

fn permit<'a>(acquire: &mut Acquire<'a, Req, Res>) -> Permit<'a, Req, Res> {
    match acquire.poll(&mut cx()) {
        Poll::Ready(Ok(permit)) => permit,
        other => panic!("{other:?}"),
    }
}

fn waiting<'a>(pool: &'a Pool<Req, Res>, profile: Profile) -> Acquire<'a, Req, Res> {
    let mut acquire = pool.acquire(profile);
    assert!(acquire.poll(&mut cx()).is_pending(), "no room");
    acquire
}

fn at_rest(pool: &Pool<Req, Res>, slots: u16) {
    assert_eq!(pool.status(), PoolStatus::new(slots));
    let requests = &pool.shared().requests;
    assert!((1..=requests.capacity()).all(|index| !requests.is_claimed(index)));
}

/// How many are in line, claimed or not.
fn in_line(pool: &Pool<Req, Res>) -> u64 {
    pool.shared().line.word.load(Ordering::Acquire) >> Line::END & 0xff
}

/// Several wait, and the slot goes from one to the next in the order they came, with its count,
/// and no tick between.
#[test]
fn a_slot_goes_along_the_line_in_order_with_no_tick() {
    let (pool, mut scheduler) = pool(1);
    let mut held = permit(&mut pool.acquire(Profile::write()));
    let slot = held.slot();
    let mut waiters: Vec<_> = (0..8).map(|_| waiting(&pool, Profile::write())).collect();
    tick(&mut scheduler);
    assert_eq!(in_line(&pool), 8);

    // Six of the eight: the sixth leaves the line a quarter full, which notifies the scheduler.
    for turn in 0..6 {
        assert!(!pool.park_state().is_notified(), "turn {turn}");
        drop(held);
        assert_eq!(pool.status().busy(), 1, "the count never went back");
        for later in &mut waiters[turn + 1..] {
            assert!(later.poll(&mut cx()).is_pending(), "in the order they came");
        }
        held = permit(&mut waiters[turn]);
        assert_eq!(held.slot(), slot, "the very slot");
        assert!(!held.queued(), "with no group");
    }
    assert!(pool.park_state().is_notified(), "the line runs low");
    // And goes on until it has been filled.
    for waiter in &mut waiters[6..] {
        drop(held);
        held = permit(waiter);
    }
    tick(&mut scheduler);
    assert_eq!(scheduler.waiting(), 0);
    drop(held);
    tick(&mut scheduler);
    at_rest(&pool, 1);
}

/// Who comes while the line stands waits behind it, moves nothing and notifies nobody; and has
/// its turn once the line has been filled again.
#[test]
fn who_comes_while_the_line_stands_waits_behind_it_and_notifies_nobody() {
    let (pool, mut scheduler) = pool(1);
    let mut held = permit(&mut pool.acquire(Profile::write()));
    let mut order: Vec<_> = (0..4).map(|_| waiting(&pool, Profile::write())).collect();
    tick(&mut scheduler);
    let status = pool.status();
    order.extend((0..4).map(|_| waiting(&pool, Profile::write())));
    assert_eq!(pool.status(), status, "nothing moved the pool status");
    assert!(!pool.park_state().is_notified());
    assert_eq!(pool.shared().queue.len(), 4, "in their ring");

    for turn in 0..order.len() {
        drop(held);
        if pool.park_state().is_notified() {
            tick(&mut scheduler);
        }
        for later in &mut order[turn + 1..] {
            assert!(later.poll(&mut cx()).is_pending(), "turn {turn}");
        }
        held = permit(&mut order[turn]);
    }
    drop(held);
    tick(&mut scheduler);
    at_rest(&pool, 1);
}

/// A critical acquire that comes while interactive ones are in line goes before all of them,
/// though no tick has seen it.
#[test]
fn a_critical_acquire_is_not_passed_by_the_line() {
    let (pool, mut scheduler) = pool(1);
    let held = permit(&mut pool.acquire(Profile::write()));
    let mut first = waiting(&pool, Profile::write());
    let mut second = waiting(&pool, Profile::write());
    tick(&mut scheduler);
    assert_eq!(in_line(&pool), 2);
    let mut critical = waiting(&pool, Profile::critical());
    drop(held);
    assert!(first.poll(&mut cx()).is_pending(), "not along the line");
    assert!(pool.park_state().is_notified());
    tick(&mut scheduler);
    drop(permit(&mut critical));
    tick(&mut scheduler);
    assert!(second.poll(&mut cx()).is_pending());
    drop(permit(&mut first));
    drop(permit(&mut second));
    tick(&mut scheduler);
    at_rest(&pool, 1);
}

/// The same for critical work of another kind, and pushed when the scheduler has been notified
/// already and has yet to tick, when a submission marks no rank for itself.
#[test]
fn a_critical_submission_stops_the_line_whatever_the_scheduler_is_doing() {
    let (pool, mut scheduler) = pool(1);
    let held = permit(&mut pool.acquire(Profile::write()));
    let mut first = waiting(&pool, Profile::write());
    let mut second = waiting(&pool, Profile::write());
    tick(&mut scheduler);
    pool.park_state().notify();
    let critical = pool.submit(Submission::new(Profile::critical(), "urgent"));
    assert_ne!(
        pool.status().queued() & queued_bit(Priority::Critical),
        0,
        "marked, for whoever gives a slot back before the tick"
    );
    drop(held);
    assert!(first.poll(&mut cx()).is_pending(), "not along the line");
    let sent = tick_at(&mut scheduler, Instant::now());
    assert_eq!(sent.len(), 1);
    assert_eq!(sent[0].leader, critical.index());
    pool.complete(&sent[0]);
    drop(critical);
    tick(&mut scheduler);
    drop(permit(&mut first));
    drop(permit(&mut second));
    tick(&mut scheduler);
    at_rest(&pool, 1);
}

/// One in line that gives up is passed over, and finished once; the slot goes to the next.
#[test]
fn who_gives_up_in_line_is_passed_over() {
    let (pool, mut scheduler) = pool(1);
    let held = permit(&mut pool.acquire(Profile::write()));
    let first = waiting(&pool, Profile::write());
    let mut second = waiting(&pool, Profile::write());
    let third = waiting(&pool, Profile::write());
    tick(&mut scheduler);
    drop(first);
    drop(held);
    let held = permit(&mut second);
    drop(third);
    drop(held);
    tick(&mut scheduler);
    at_rest(&pool, 1);
}

/// One that was handed its slot and never polled it out gives it on as it is dropped.
#[test]
fn a_slot_handed_to_one_that_gives_up_goes_on_along_the_line() {
    let (pool, mut scheduler) = pool(1);
    let held = permit(&mut pool.acquire(Profile::write()));
    let first = waiting(&pool, Profile::write());
    let mut second = waiting(&pool, Profile::write());
    tick(&mut scheduler);
    drop(held);
    drop(first);
    drop(permit(&mut second));
    tick(&mut scheduler);
    at_rest(&pool, 1);
}

/// A floor raised over the line stops it, and once it is down again they go on in order.
#[test]
fn a_raised_floor_stops_the_line() {
    let (pool, mut scheduler) = pool(1);
    let held = permit(&mut pool.acquire(Profile::write()));
    let mut first = waiting(&pool, Profile::write());
    let mut second = waiting(&pool, Profile::write());
    tick(&mut scheduler);
    pool.raise_floor(Priority::Critical);
    drop(held);
    assert_eq!(pool.status().busy(), 0, "given back");
    tick(&mut scheduler);
    assert!(first.poll(&mut cx()).is_pending());
    pool.lower_floor(Priority::BestEffort);
    tick(&mut scheduler);
    assert!(second.poll(&mut cx()).is_pending());
    drop(permit(&mut first));
    drop(permit(&mut second));
    tick(&mut scheduler);
    at_rest(&pool, 1);
}

/// A pool that sheds rejects who is in line, and who was pushed behind it.
#[test]
fn shedding_rejects_the_line_and_who_waits_behind_it() {
    let (pool, mut scheduler) = pool(1);
    let held = permit(&mut pool.acquire(Profile::write()));
    let mut waiters: Vec<_> = (0..3).map(|_| waiting(&pool, Profile::write())).collect();
    tick(&mut scheduler);
    waiters.push(waiting(&pool, Profile::write()));
    pool.shed_below(Priority::Critical);
    tick(&mut scheduler);
    for waiter in &mut waiters {
        assert!(matches!(
            waiter.poll(&mut cx()),
            Poll::Ready(Err(Error::Rejected))
        ));
    }
    drop((waiters, held));
    pool.lower_floor(Priority::BestEffort);
    tick(&mut scheduler);
    at_rest(&pool, 1);
}

/// An exclusive job goes after whoever was in line before it, and before whoever came after,
/// and runs alone.
#[test]
fn an_exclusive_job_takes_its_place_behind_the_line() {
    let (pool, mut scheduler) = pool(2);
    let held = [(); 2].map(|()| permit(&mut pool.acquire(Profile::write())));
    let mut before = [(); 2].map(|()| waiting(&pool, Profile::write()));
    tick(&mut scheduler);
    let mut exclusive = waiting(&pool, Profile::exclusive());
    let mut after = waiting(&pool, Profile::write());
    drop(held);
    tick(&mut scheduler);
    let before = [permit(&mut before[0]), permit(&mut before[1])];
    assert!(exclusive.poll(&mut cx()).is_pending());
    let [one, other] = before;
    drop(one);
    tick(&mut scheduler);
    assert!(exclusive.poll(&mut cx()).is_pending(), "still draining");
    assert!(after.poll(&mut cx()).is_pending());
    drop(other);
    tick(&mut scheduler);
    let alone = permit(&mut exclusive);
    assert!(alone.exclusive());
    assert!(after.poll(&mut cx()).is_pending());
    drop(alone);
    tick(&mut scheduler);
    drop(permit(&mut after));
    tick(&mut scheduler);
    at_rest(&pool, 2);
}

/// The line goes as far as the first that weighs something else, since a slot goes on with the
/// weight it was taken with; that one is the scheduler's to send, in its turn.
#[test]
fn the_line_ends_at_another_weight() {
    let (pool, mut scheduler) = pool(1);
    let held = permit(&mut pool.acquire(Profile::write()));
    let mut light = waiting(&pool, Profile::write());
    let mut heavy = pool.acquire_weighted(Profile::write(), 5);
    assert!(heavy.poll(&mut cx()).is_pending());
    let mut last = waiting(&pool, Profile::write());
    tick(&mut scheduler);
    assert_eq!(in_line(&pool), 1);
    drop(held);
    drop(permit(&mut light));
    tick(&mut scheduler);
    assert_eq!(pool.status().weight(), 5);
    assert!(last.poll(&mut cx()).is_pending());
    drop(permit(&mut heavy));
    tick(&mut scheduler);
    drop(permit(&mut last));
    tick(&mut scheduler);
    at_rest(&pool, 1);
}

/// Background work that has waited out its starvation timeout goes before interactive work, and
/// while it waits for that there is no line to pass it.
#[test]
fn there_is_no_line_ahead_of_overdue_background_work() {
    let policy = Policy {
        starvation_timeout: Duration::from_millis(5),
        ..Policy::for_slots(1)
    };
    let (pool, mut scheduler) = pool_with(policy, 1, 32);
    let held = permit(&mut pool.acquire(Profile::write()));
    let mut background = waiting(&pool, Profile::background());
    let mut first = waiting(&pool, Profile::write());
    let mut second = waiting(&pool, Profile::write());
    tick(&mut scheduler);
    assert_eq!(in_line(&pool), 2, "not overdue yet");
    assert!(tick_at(&mut scheduler, Instant::now() + Duration::from_secs(1)).is_empty());
    assert_eq!(in_line(&pool), 0);
    drop(held);
    assert!(first.poll(&mut cx()).is_pending());
    tick_at(&mut scheduler, Instant::now() + Duration::from_secs(1));
    drop(permit(&mut background));
    tick(&mut scheduler);
    drop(permit(&mut first));
    drop(permit(&mut second));
    tick(&mut scheduler);
    at_rest(&pool, 1);
}

/// Submitted work between acquires keeps its place: the line ends where it stands.
#[test]
fn submitted_work_keeps_its_place_between_acquires() {
    let (pool, mut scheduler) = pool(1);
    let held = permit(&mut pool.acquire(Profile::write()));
    let mut first = waiting(&pool, Profile::write());
    let ticket = pool.submit(Submission::new(Profile::write(), "work"));
    let mut last = waiting(&pool, Profile::write());
    tick(&mut scheduler);
    assert_eq!(in_line(&pool), 1);
    drop(held);
    drop(permit(&mut first));
    let sent = tick_at(&mut scheduler, Instant::now());
    assert_eq!(sent.len(), 1);
    assert_eq!(sent[0].leader, ticket.index());
    assert!(last.poll(&mut cx()).is_pending());
    assert!(pool.respond(ticket.index(), 7).is_ok());
    pool.complete(&sent[0]);
    tick(&mut scheduler);
    drop(permit(&mut last));
    let mut ticket = ticket;
    assert!(matches!(
        ticket.poll(&mut cx()),
        Poll::Ready(Outcome::Done(_))
    ));
    drop(ticket);
    tick(&mut scheduler);
    at_rest(&pool, 1);
}

/// As many callers as the pool has requests, each back in the queue as soon as it has been
/// served: whoever is handed a slot along the line asks again while the group that kept its
/// place still stands, and there is always a group for it.
#[test]
fn a_full_table_of_callers_goes_round_and_round() {
    let policy = Policy {
        request_limits: [Some(8); 4],
        ..Policy::for_slots(1)
    };
    let (pool, mut scheduler) = pool_with(policy, 1, 8);
    let mut held = permit(&mut pool.acquire(Profile::write()));
    let mut line: std::collections::VecDeque<_> =
        (0..8).map(|_| waiting(&pool, Profile::write())).collect();
    for turn in 0..200 {
        drop(held);
        // A tick only now and then, and always once the slot came back to nobody.
        if pool.status().busy() == 0 || turn % 7 == 0 {
            tick(&mut scheduler);
        }
        held = permit(&mut line.pop_front().expect("somebody waits"));
        line.push_back(waiting(&pool, Profile::write()));
    }
    drop((held, line));
    tick(&mut scheduler);
    at_rest(&pool, 1);
}
