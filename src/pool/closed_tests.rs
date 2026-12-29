//! A pool whose scheduler has gone is closed. Whoever waited is told so as it goes, whoever
//! asks after is told as it asks, slot or no slot, and what already had a slot keeps it and
//! ends as ever. Tick by tick, with the scheduler dropped by hand: what a driver's `stop`
//! comes to.

use core::task::{
    Context,
    Poll,
};
use std::{
    panic::{
        AssertUnwindSafe,
        catch_unwind,
    },
    sync::{
        Arc,
        atomic::AtomicUsize,
    },
    task::{
        Wake,
        Waker,
    },
    time::Duration,
};

use super::*;
use crate::{
    Entered,
    acquire,
    acquire::Acquire,
    node::Submission,
    policy::Policy,
    profile::{
        Priority,
        Profile,
    },
    scheduler::{
        Dispatch,
        Scheduler,
        still,
    },
    status::{
        ExclusiveState,
        PoolStatus,
    },
};

type Pooled = Pool<u64, u64>;
type Ticked = Scheduler<u64, u64>;

fn pool(slots: u16) -> (Pooled, Ticked) {
    Pool::new(slots, 32, Policy::for_slots(slots))
}

/// A pool as it stands under a driver: handed a clock, its scheduler parked. The clock is
/// one that stands still, so that a coalesce window is not missed by a slow run.
fn driven(slots: u16) -> (Pooled, Ticked) {
    let (pool, scheduler) = pool(slots);
    pool.hand_clock(still);
    assert!(scheduler.try_park());
    (pool, scheduler)
}

/// A tick, and another for as long as the park after it fails, as a driver ticks.
fn tick(scheduler: &mut Ticked) -> Vec<Dispatch> {
    let mut dispatches = Vec::new();
    loop {
        scheduler.tick(still(), &mut |dispatch| dispatches.push(dispatch));
        if scheduler.try_park() {
            return dispatches;
        }
    }
}

fn cx() -> Context<'static> {
    Context::from_waker(Waker::noop())
}

/// A permit taken at once.
fn permit(pool: &Pooled, profile: Profile) -> crate::Permit<'_, u64, u64> {
    match pool.acquire(profile).poll(&mut cx()) {
        Poll::Ready(Ok(permit)) => permit,
        other => panic!("{other:?}"),
    }
}

/// An acquire that found no room, polled once by a waker that counts its wakes.
fn waiting<'a>(pool: &'a Pooled, profile: Profile) -> (Acquire<'a, u64, u64>, Arc<Woken>) {
    let woken = Arc::new(Woken(AtomicUsize::new(0)));
    let mut acquire = pool.acquire(profile);
    let waker = Waker::from(Arc::clone(&woken));
    assert!(
        acquire.poll(&mut Context::from_waker(&waker)).is_pending(),
        "no room"
    );
    (acquire, woken)
}

struct Woken(AtomicUsize);

impl Wake for Woken {
    fn wake(self: Arc<Self>) {
        self.0.fetch_add(1, core::sync::atomic::Ordering::Relaxed);
    }
}

impl Woken {
    fn times(&self) -> usize {
        self.0.load(core::sync::atomic::Ordering::Relaxed)
    }
}

fn closed(acquire: &mut Acquire<'_, u64, u64>) -> bool {
    matches!(acquire.poll(&mut cx()), Poll::Ready(Err(Error::Closed)))
}

/// Nobody holds a slot, nothing is marked, and no request is claimed.
fn at_rest(pool: &Pooled, slots: u16) {
    assert_eq!(pool.status(), PoolStatus::new(slots));
    assert!((1..=32).all(|index| !pool.shared().requests.is_claimed(index)));
}

#[test]
fn a_pool_whose_scheduler_is_dropped_is_closed_to_whoever_asks_with_every_slot_free() {
    let (pool, scheduler) = pool(2);
    drop(permit(&pool, Profile::write()));
    assert!(!pool.shared().is_closed());
    drop(scheduler);
    assert!(pool.shared().is_closed());
    assert!(pool.park_state().is_closed());

    // A permit, at every priority, and one for a job that runs alone.
    for priority in Priority::ALL {
        let profile = Profile::write().with_priority(priority);
        assert!(closed(&mut pool.acquire(profile)), "{priority:?}");
        assert_eq!(
            pool.try_acquire(profile).err(),
            Some(TryAcquireError::Closed)
        );
        assert_eq!(
            pool.try_acquire_owned(profile).err(),
            Some(TryAcquireError::Closed)
        );
        let mut owned = core::pin::pin!(pool.acquire_owned(profile));
        assert!(matches!(
            owned.as_mut().poll(&mut cx()),
            Poll::Ready(Err(Error::Closed))
        ));
    }
    assert!(closed(&mut pool.acquire(Profile::exclusive())));
    // Submitted work, and a follower of it.
    let mut ticket = pool.submit(Submission::new(Profile::write(), 1));
    assert_eq!(ticket.index(), 0, "no request");
    assert!(matches!(
        ticket.poll(&mut cx()),
        Poll::Ready(Outcome::Closed)
    ));
    assert!(matches!(
        pool.follow(&ticket).poll(&mut cx()),
        Poll::Ready(Outcome::Closed)
    ));
    // Work its caller runs, keyed and not.
    let read = Submission::new(Profile::read(), 2);
    for asked in [read, read.with_key(7)] {
        assert!(matches!(
            pool.enter(asked).poll(&mut cx()),
            Poll::Ready(Entered::Closed)
        ));
    }
    at_rest(&pool, 2);
    // And it stays closed, whatever is done to the floor.
    pool.shed_below(Priority::Critical);
    pool.lower_floor(Priority::BestEffort);
    assert!(closed(&mut pool.acquire(Profile::write())));
    assert_eq!(
        pool.try_acquire(Profile::write()).err(),
        Some(TryAcquireError::Closed)
    );
    at_rest(&pool, 2);
}

#[test]
fn the_pool_may_go_before_its_scheduler_and_after_it() {
    let (pool, scheduler) = pool(1);
    drop(pool);
    drop(scheduler);
    let (pool, scheduler) = pool_of_one();
    let other = pool.clone();
    drop(scheduler);
    drop(pool);
    assert!(closed(&mut other.acquire(Profile::write())));
}

fn pool_of_one() -> (Pooled, Ticked) {
    pool(1)
}

#[test]
fn acquires_that_wait_are_told_as_the_scheduler_goes_and_each_is_woken() {
    let (pool, mut scheduler) = pool(1);
    let held = permit(&pool, Profile::write());
    // Three the scheduler has attached, and two it has yet to pop.
    let mut waiters: Vec<_> = (0..3).map(|_| waiting(&pool, Profile::write())).collect();
    assert!(tick(&mut scheduler).is_empty());
    assert_eq!(scheduler.waiting(), 3);
    waiters.push(waiting(&pool, Profile::write()));
    waiters.push(waiting(
        &pool,
        Profile::write().with_priority(Priority::Critical),
    ));
    drop(scheduler);
    for (acquire, woken) in &mut waiters {
        assert_eq!(woken.times(), 1, "woken for it, once");
        assert!(closed(acquire));
    }
    assert_eq!(pool.status().queued(), 0, "no rank is left marked");
    // The slot is free, and nobody is given it.
    drop(held);
    assert!(closed(&mut pool.acquire(Profile::write())));
    drop(waiters);
    at_rest(&pool, 1);
}

#[test]
fn whoever_waits_as_the_sole_waiter_is_told() {
    let (pool, scheduler) = driven(1);
    let held = permit(&pool, Profile::write());
    let (mut acquire, woken) = waiting(&pool, Profile::write());
    assert_ne!(pool.shared().sole_waiter.waiter(), 0, "it wrote itself in");
    drop(scheduler);
    assert_eq!(pool.shared().sole_waiter.waiter(), 0);
    assert_eq!(woken.times(), 1);
    assert!(closed(&mut acquire));
    // The slot it waited for comes back to nobody.
    drop(held);
    at_rest(&pool, 1);
}

#[test]
fn whoever_stands_in_line_and_whoever_waits_behind_it_unseen_is_told() {
    let (pool, mut scheduler) = driven(1);
    let held = permit(&pool, Profile::write());
    let mut waiters: Vec<_> = (0..3).map(|_| waiting(&pool, Profile::write())).collect();
    assert!(tick(&mut scheduler).is_empty());
    assert!(pool.shared().line.stands(), "the three are in line");
    // Behind the line: pushed by its rank's mark, with no notification.
    waiters.push(waiting(&pool, Profile::write()));
    assert!(pool.park_state().is_asleep(), "nobody was told of the last");
    drop(scheduler);
    assert!(!pool.shared().line.stands());
    for (acquire, woken) in &mut waiters {
        assert_eq!(woken.times(), 1);
        assert!(closed(acquire));
    }
    drop(held);
    drop(waiters);
    at_rest(&pool, 1);
}

#[test]
fn a_slot_handed_along_the_line_as_the_pool_closes_is_kept() {
    let (pool, mut scheduler) = driven(1);
    let held = permit(&pool, Profile::write());
    let mut waiters: Vec<_> = (0..2).map(|_| waiting(&pool, Profile::write())).collect();
    assert!(tick(&mut scheduler).is_empty());
    // The slot goes to the first in line, with no tick; and then the scheduler goes.
    drop(held);
    drop(scheduler);
    let (first, second) = waiters.split_at_mut(1);
    let kept = match first[0].0.poll(&mut cx()) {
        Poll::Ready(Ok(permit)) => permit,
        other => panic!("{other:?}"),
    };
    assert!(closed(&mut second[0].0));
    assert_eq!(pool.status().busy(), 1);
    drop(kept);
    drop(waiters);
    at_rest(&pool, 1);
}

#[test]
fn submitted_work_that_waits_is_closed_and_work_that_runs_is_finished() {
    let (pool, mut scheduler) = pool(1);
    let mut runs = pool.submit(Submission::new(Profile::read(), 1).with_key(7));
    let dispatches = tick(&mut scheduler);
    assert_eq!(dispatches.len(), 1);
    let mut waits = pool.submit(Submission::new(Profile::write(), 2));
    // One that follows what runs, attached after it left; and one that follows what waits.
    let mut follows_running = pool.follow(&runs);
    let mut follows_waiting = pool.follow(&waits);
    assert!(tick(&mut scheduler).is_empty());
    // And one of each that the scheduler has yet to pop.
    let mut late = pool.submit(Submission::new(Profile::write(), 3));
    let mut follows_unseen = pool.follow(&runs);
    drop(scheduler);

    for ticket in [&mut waits, &mut follows_waiting, &mut late] {
        assert!(matches!(
            ticket.poll(&mut cx()),
            Poll::Ready(Outcome::Closed)
        ));
    }
    assert!(runs.poll(&mut cx()).is_pending(), "it runs still");
    assert!(follows_running.poll(&mut cx()).is_pending());
    assert!(matches!(
        follows_unseen.poll(&mut cx()),
        Poll::Ready(Outcome::Closed)
    ));
    // Its runner responds and completes it, as ever, and whoever was in it reads that.
    assert_eq!(pool.respond(dispatches[0].leader, 70), Ok(()));
    pool.complete(&dispatches[0]);
    for ticket in [&mut runs, &mut follows_running] {
        match ticket.poll(&mut cx()) {
            Poll::Ready(Outcome::Done(response)) => assert_eq!(*response, 70),
            other => panic!("{other:?}"),
        }
    }
    drop((
        runs,
        waits,
        follows_running,
        follows_waiting,
        late,
        follows_unseen,
    ));
    at_rest(&pool, 1);
}

/// By a group the scheduler formed, which it retires, and by a flight it never saw, which
/// its leader ends alone.
#[test]
fn a_caller_that_leads_as_the_pool_closes_finishes_for_whoever_joined() {
    for under_a_driver in [false, true] {
        let (pool, mut scheduler) = if under_a_driver { driven(1) } else { pool(1) };
        let read = Submission::new(Profile::read(), 5).with_key(7);
        let mut leads = pool.enter(read);
        if !under_a_driver {
            assert!(
                leads.poll(&mut cx()).is_pending(),
                "the scheduler's to send"
            );
        }
        let mut joined = pool.enter(read);
        if !under_a_driver {
            assert!(tick(&mut scheduler).is_empty());
        }
        let leader = match leads.poll(&mut cx()) {
            Poll::Ready(Entered::Leader(leader)) => leader,
            other => panic!("{other:?}, under a driver: {under_a_driver}"),
        };
        assert!(joined.poll(&mut cx()).is_pending());
        drop(scheduler);
        assert!(
            joined.poll(&mut cx()).is_pending(),
            "what it joined runs still"
        );
        assert_eq!(leader.respond(50), Ok(()));
        leader.finish();
        match joined.poll(&mut cx()) {
            Poll::Ready(Entered::Done(response)) => assert_eq!(*response, 50),
            other => panic!("{other:?}, under a driver: {under_a_driver}"),
        }
        // Nobody leads the next one.
        assert!(matches!(
            pool.enter(read).poll(&mut cx()),
            Poll::Ready(Entered::Closed)
        ));
        drop(joined);
        at_rest(&pool, 1);
    }
}

#[test]
fn a_flight_that_waits_for_its_slot_is_closed_with_whoever_joined_it() {
    for ticked in [false, true] {
        let (pool, mut scheduler) = pool(1);
        let held = permit(&pool, Profile::write());
        let read = Submission::new(Profile::read(), 5).with_key(7);
        let mut entries: Vec<_> = (0..3).map(|_| pool.enter(read)).collect();
        // One of them critical, which a floor that sheds would send on to lead.
        entries.push(pool.enter(
            Submission::new(Profile::read().with_priority(Priority::Critical), 5).with_key(7),
        ));
        for enter in &mut entries {
            assert!(enter.poll(&mut cx()).is_pending());
        }
        if ticked {
            assert!(tick(&mut scheduler).is_empty());
        }
        drop(scheduler);
        for enter in &mut entries {
            assert!(
                matches!(enter.poll(&mut cx()), Poll::Ready(Entered::Closed)),
                "ticked: {ticked}"
            );
        }
        drop(held);
        drop(entries);
        at_rest(&pool, 1);
    }
}

#[test]
fn a_batch_that_lingers_is_closed() {
    let (pool, mut scheduler) = pool(2);
    scheduler.policy_mut().batch_linger = Duration::from_secs(1);
    let batched = || {
        Submission::new(Profile::write_batched(), 1)
            .with_key(9)
            .with_max_batch_size(4)
    };
    let mut first = pool.submit(batched());
    assert!(tick(&mut scheduler).is_empty(), "it lingers");
    assert_eq!(scheduler.waiting(), 1);
    // One more for the batch, which the scheduler has yet to see.
    let mut second = pool.submit(batched());
    drop(scheduler);
    for ticket in [&mut first, &mut second] {
        assert!(matches!(
            ticket.poll(&mut cx()),
            Poll::Ready(Outcome::Closed)
        ));
    }
    drop((first, second));
    at_rest(&pool, 2);
}

#[test]
fn an_exclusive_job_that_drains_is_closed_and_its_drain_is_over() {
    let (pool, mut scheduler) = pool(2);
    let held = permit(&pool, Profile::write());
    let (mut exclusive, woken) = waiting(&pool, Profile::exclusive());
    assert!(tick(&mut scheduler).is_empty());
    assert_eq!(pool.status().exclusive(), ExclusiveState::Draining);
    drop(scheduler);
    assert_eq!(woken.times(), 1);
    assert!(closed(&mut exclusive));
    assert_eq!(pool.status().exclusive(), ExclusiveState::Open);
    drop(held);
    drop(exclusive);
    at_rest(&pool, 2);
}

#[test]
fn an_exclusive_job_that_runs_as_the_pool_closes_ends_as_ever() {
    let (pool, mut scheduler) = pool(2);
    let (mut exclusive, _) = waiting(&pool, Profile::exclusive());
    assert!(tick(&mut scheduler).is_empty());
    let alone = match exclusive.poll(&mut cx()) {
        Poll::Ready(Ok(permit)) => permit,
        other => panic!("{other:?}"),
    };
    assert!(alone.exclusive());
    let (mut behind, _) = waiting(&pool, Profile::write());
    drop(scheduler);
    assert!(closed(&mut behind));
    assert_eq!(pool.status().exclusive(), ExclusiveState::Held);
    drop(alone);
    drop(behind);
    at_rest(&pool, 2);
}

#[test]
fn a_permit_the_scheduler_granted_is_given_back_to_a_closed_pool() {
    let (pool, mut scheduler) = pool(1);
    let held = permit(&pool, Profile::write());
    let (mut acquire, _) = waiting(&pool, Profile::write());
    assert!(tick(&mut scheduler).is_empty());
    drop(held);
    assert!(tick(&mut scheduler).is_empty());
    let granted = match acquire.poll(&mut cx()) {
        Poll::Ready(Ok(permit)) => permit,
        other => panic!("{other:?}"),
    };
    drop(scheduler);
    assert_eq!(pool.status().busy(), 1);
    drop(granted);
    at_rest(&pool, 1);
}

/// What a caller does that read the pool open, and came to wait once it had closed: the
/// request is pushed after the scheduler's last look, and the notification its push makes
/// finds nobody to wake. Whoever notifies ticks in the scheduler's place.
#[test]
fn a_request_pushed_once_the_pool_is_closed_is_told_by_its_own_notification() {
    let (pool, scheduler) = driven(1);
    let held = permit(&pool, Profile::write());
    drop(scheduler);
    assert!(!pool.park_state().is_asleep(), "nobody waits unseen by it");
    let shared = pool.shared();
    let profile = Profile::write();
    let index = shared.claim_request(profile.priority()).expect("room");
    shared.requests.get(index).reset_acquire(profile, 1);
    assert!(
        matches!(
            acquire::wait_as_sole_waiter(shared, index, profile, 1, false),
            acquire::Wait::Queue { owed: false }
        ),
        "nobody writes itself in beside a scheduler that has gone"
    );
    shared.push_acquire(index, profile, false, true);
    let mut acquire = Acquire::queued(&pool, index);
    assert!(closed(&mut acquire));
    assert_eq!(pool.status().queued(), 0, "the mark it made is cleared");
    drop(held);
    at_rest(&pool, 1);
}

/// A dispatch that panics takes the scheduler with it, as the stack unwinds: the pool is
/// closed all the same, and whoever waited for a slot is told.
#[test]
fn a_scheduler_dropped_by_a_panic_in_a_dispatch_closes_the_pool() {
    let (pool, scheduler) = pool(1);
    let mut sent = pool.submit(Submission::new(Profile::write(), 1));
    let mut waits = pool.submit(Submission::new(Profile::write(), 2));
    // A job that runs alone asks the scheduler, slot or no slot.
    let (mut acquire, woken) = waiting(&pool, Profile::exclusive());
    let panicked = catch_unwind(AssertUnwindSafe(move || {
        let mut scheduler = scheduler;
        scheduler.tick(still(), &mut |_| panic!("the dispatch panics"));
    }));
    assert!(panicked.is_err());
    assert!(pool.shared().is_closed());
    assert_eq!(woken.times(), 1);
    assert!(closed(&mut acquire));
    assert!(matches!(
        waits.poll(&mut cx()),
        Poll::Ready(Outcome::Closed)
    ));
    // The group the tick had started went with the panic: nobody was handed it to complete.
    assert!(sent.poll(&mut cx()).is_pending());
    assert!(closed(&mut pool.acquire(Profile::write())));
}
