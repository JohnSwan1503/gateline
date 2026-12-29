//! Shedding. [`Pool::shed_below`] rejects what is below the floor, where
//! [`Pool::raise_floor`] holds it back. What arrives is told so where it arrives, with no
//! request claimed and nothing sent to the scheduler; what waits already is rejected by the
//! tick the shedding brings.

use core::task::{
    Context,
    Poll,
};
use std::{
    pin::pin,
    sync::{
        Arc,
        atomic::{
            AtomicBool,
            AtomicUsize,
            Ordering,
        },
    },
    task::Waker,
    thread,
    time::{
        Duration,
        Instant,
    },
};

use super::*;
use crate::{
    Batch,
    Entered,
    WorkError,
    acquire,
    node::Submission,
    policy::Policy,
    profile::{
        Access,
        Hold,
        Priority,
        Profile,
        Sharing,
    },
    request::State,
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

/// A tick, by a clock that stands still, collecting what it dispatches.
fn tick(scheduler: &mut Ticked) -> Vec<Dispatch> {
    let mut dispatches = Vec::new();
    scheduler.tick(still(), &mut |dispatch| dispatches.push(dispatch));
    dispatches
}

fn cx() -> Context<'static> {
    Context::from_waker(Waker::noop())
}

fn nothing_claimed(pool: &Pooled) -> bool {
    (1..=32).all(|index| !pool.shared().requests.is_claimed(index))
}

/// Work that changes state, at `priority`.
fn at(priority: Priority) -> Profile {
    Profile::write().with_priority(priority)
}

fn submitted(pool: &Pooled, priority: Priority, payload: u64) -> Ticket<'_, u64, u64> {
    pool.submit(Submission::new(at(priority), payload))
}

/// A permit taken at once.
fn permit(pool: &Pooled, profile: Profile) -> crate::Permit<'_, u64, u64> {
    match pool.acquire(profile).poll(&mut cx()) {
        Poll::Ready(Ok(permit)) => permit,
        other => panic!("{other:?}"),
    }
}

fn rejected(ticket: &mut Ticket<'_, u64, u64>) -> bool {
    matches!(ticket.poll(&mut cx()), Poll::Ready(Outcome::Rejected))
}

fn shed_byte(pool: &Pooled) -> u8 {
    pool.shared().shed_floor.load(Ordering::Relaxed)
}

#[test]
fn work_below_a_shed_floor_is_rejected_where_it_arrives_and_claims_nothing() {
    let (pool, mut scheduler) = pool(2);
    let prior = pool.shed_below(Priority::Critical);
    assert_eq!(prior.floor(), Priority::BestEffort, "the pool as it was");
    assert_eq!(pool.status().floor(), Priority::Critical);
    assert!(
        pool.park_state().is_notified(),
        "the scheduler is told, for what waits"
    );
    assert!(tick(&mut scheduler).is_empty());
    assert!(scheduler.try_park());

    // Submitted work, and a follower of it.
    let mut ticket = submitted(&pool, Priority::Interactive, 1);
    assert_eq!(ticket.index(), 0, "no request");
    assert_eq!(ticket.state(), State::Rejected);
    assert_eq!(ticket.profile(), Profile::write());
    assert!(rejected(&mut ticket));
    assert!(rejected(&mut pool.follow(&ticket)));
    // Work its caller runs, keyed and not.
    let read = Submission::new(Profile::read(), 2);
    for asked in [read, read.with_key(7)] {
        let mut enter = pool.enter(asked);
        assert!(!enter.is_full());
        assert!(matches!(
            enter.poll(&mut cx()),
            Poll::Ready(Entered::Rejected)
        ));
    }
    // A permit.
    let mut acquire = pool.acquire(Profile::background());
    assert_eq!(acquire.index(), 0, "no request");
    assert!(!acquire.is_full());
    assert_eq!(
        format!("{acquire:?}"),
        "Acquire { ready: None, index: 0, unqueued: Rejected }"
    );
    assert!(matches!(
        acquire.poll(&mut cx()),
        Poll::Ready(Err(Error::Rejected))
    ));
    // An exclusive job, which never takes the fast path.
    let mut job = pool.acquire(Profile::exclusive());
    assert_eq!(job.index(), 0, "no request");
    assert!(matches!(
        job.poll(&mut cx()),
        Poll::Ready(Err(Error::Rejected))
    ));

    assert!(nothing_claimed(&pool));
    assert_eq!(pool.shared().queue.len(), 0, "nothing pushed");
    assert!(
        !pool.park_state().is_notified(),
        "and the scheduler heard of none of it"
    );
    assert_eq!(pool.status().busy(), 0);

    // Critical work is never below the floor.
    let held = permit(&pool, Profile::critical());
    let mut critical = submitted(&pool, Priority::Critical, 3);
    assert_ne!(critical.index(), 0);
    let dispatched = tick(&mut scheduler);
    assert_eq!(dispatched.len(), 1);
    assert_eq!(pool.respond(dispatched[0].leader, 30), Ok(()));
    pool.complete(&dispatched[0]);
    assert!(matches!(
        critical.poll(&mut cx()),
        Poll::Ready(Outcome::Done(response)) if *response == 30
    ));
    drop((critical, held));
    tick(&mut scheduler);
    assert!(nothing_claimed(&pool));
}

#[test]
#[should_panic(expected = "polled after it resolved")]
fn an_acquire_that_said_it_was_rejected_is_not_polled_again() {
    let (pool, _scheduler) = pool(1);
    pool.shed_below(Priority::Critical);
    let mut acquire = pool.acquire(Profile::write());
    assert!(acquire.poll(&mut cx()).is_ready());
    let _ = acquire.poll(&mut cx());
}

#[test]
fn a_floor_sheds_what_is_below_it_and_nothing_else() {
    let (pool, mut scheduler) = pool(4);
    pool.shed_below(Priority::Interactive);
    let mut best_effort = submitted(&pool, Priority::BestEffort, 0);
    let mut background = submitted(&pool, Priority::Background, 1);
    let mut interactive = submitted(&pool, Priority::Interactive, 2);
    let mut critical = submitted(&pool, Priority::Critical, 3);
    assert!(rejected(&mut best_effort));
    assert!(rejected(&mut background));
    let dispatched = tick(&mut scheduler);
    assert_eq!(dispatched.len(), 2, "at the floor, and above it");
    for dispatch in &dispatched {
        pool.complete(dispatch);
    }
    assert!(matches!(
        interactive.poll(&mut cx()),
        Poll::Ready(Outcome::NoResponse)
    ));
    assert!(matches!(
        critical.poll(&mut cx()),
        Poll::Ready(Outcome::NoResponse)
    ));
    drop(permit(&pool, Profile::write()));
    assert!(matches!(
        pool.acquire(Profile::background()).poll(&mut cx()),
        Poll::Ready(Err(Error::Rejected))
    ));

    // The lowest priority has nothing below it: a floor there is no floor.
    pool.lower_floor(Priority::BestEffort);
    pool.shed_below(Priority::BestEffort);
    assert_eq!(shed_byte(&pool), 0);
    drop(permit(&pool, Profile::best_effort()));
}

#[test]
fn what_waits_below_the_floor_is_rejected_by_the_tick_the_shedding_brings() {
    let (pool, mut scheduler) = pool(1);
    let held = permit(&pool, Profile::write());
    let mut interactive = submitted(&pool, Priority::Interactive, 1);
    let mut background = submitted(&pool, Priority::Background, 2);
    let mut critical = submitted(&pool, Priority::Critical, 3);
    let mut acquire = pool.acquire(Profile::write());
    assert!(acquire.poll(&mut cx()).is_pending());
    assert!(tick(&mut scheduler).is_empty(), "no room: all four wait");
    assert!(scheduler.try_park());

    pool.shed_below(Priority::Critical);
    assert!(pool.park_state().is_notified());
    assert!(tick(&mut scheduler).is_empty());
    assert!(rejected(&mut interactive));
    assert!(rejected(&mut background));
    assert!(matches!(
        acquire.poll(&mut cx()),
        Poll::Ready(Err(Error::Rejected))
    ));
    assert!(critical.poll(&mut cx()).is_pending(), "never below it");

    drop(held);
    let dispatched = tick(&mut scheduler);
    assert_eq!(dispatched.len(), 1);
    assert_eq!(dispatched[0].leader, critical.index());
    pool.complete(&dispatched[0]);
    drop((interactive, background, critical, acquire));
    tick(&mut scheduler);
    assert!(nothing_claimed(&pool));
    assert_eq!(
        pool.status(),
        PoolStatus::new(1).floor_raised(Priority::Critical)
    );
}

/// A batch that lingers to grow has a slot to go to and waits by choice. Shed, it does not
/// wait its linger out.
#[test]
fn a_batch_that_lingers_is_shed_at_once() {
    let policy = Policy {
        batch_linger: Duration::from_secs(10),
        ..Policy::for_slots(2)
    };
    let (pool, mut scheduler) = Pool::<u64, u64>::new(2, 32, policy);
    let lookup = |id| Submission::new(Profile::read_batched(), id).with_key(5);
    let mut first = pool.submit(lookup(1));
    let mut second = pool.submit(lookup(2));
    assert!(
        tick(&mut scheduler).is_empty(),
        "room, and it lingers to grow"
    );
    pool.shed_below(Priority::Critical);
    assert!(tick(&mut scheduler).is_empty());
    assert!(rejected(&mut first));
    assert!(rejected(&mut second));
    drop((first, second));
    tick(&mut scheduler);
    assert!(nothing_claimed(&pool));

    // And its key is free for the next batch, once work is let in again.
    pool.lower_floor(Priority::BestEffort);
    let mut next = pool.submit(lookup(3));
    assert!(
        tick(&mut scheduler).is_empty(),
        "it lingers as the first did"
    );
    assert!(next.poll(&mut cx()).is_pending());
}

const EXCLUSIVE: Profile = Profile::new(
    Access::Exclusive,
    Hold::Brief,
    Sharing::Unshared,
    Priority::Interactive,
);

/// A floor that only holds work back does not hold back an exclusive job: the scheduler
/// begins its drain whatever the floor. This is how it was before shedding, pinned here so
/// that what shedding changes is seen to be shedding's.
#[test]
fn a_floor_that_holds_work_back_does_not_hold_back_an_exclusive_job() {
    let (pool, mut scheduler) = pool(2);
    let held = permit(&pool, Profile::write());
    pool.raise_floor(Priority::Critical);
    let mut job = pool.acquire(EXCLUSIVE);
    assert!(job.poll(&mut cx()).is_pending());
    tick(&mut scheduler);
    assert_eq!(pool.status().exclusive(), ExclusiveState::Draining);
    drop(held);
    tick(&mut scheduler);
    let Poll::Ready(Ok(running)) = job.poll(&mut cx()) else {
        panic!("it runs, under the floor")
    };
    assert_eq!(pool.status().exclusive(), ExclusiveState::Held);
    drop(running);
}

/// Shed, an exclusive job that waits is rejected before it begins a drain, which would stop
/// the pool for work that is not coming. One whose drain has begun goes on: the pool is
/// stopped for it already.
#[test]
fn an_exclusive_job_that_waits_is_shed_and_one_that_drains_is_not() {
    let (pool, mut scheduler) = pool(2);
    let held = permit(&pool, Profile::write());
    let mut draining = pool.acquire(EXCLUSIVE);
    let mut waiting = pool.acquire(EXCLUSIVE);
    assert!(draining.poll(&mut cx()).is_pending());
    assert!(waiting.poll(&mut cx()).is_pending());
    tick(&mut scheduler);
    assert_eq!(pool.status().exclusive(), ExclusiveState::Draining);

    pool.shed_below(Priority::Critical);
    tick(&mut scheduler);
    assert!(matches!(
        waiting.poll(&mut cx()),
        Poll::Ready(Err(Error::Rejected))
    ));
    assert!(
        draining.poll(&mut cx()).is_pending(),
        "one permit still out"
    );
    drop(held);
    tick(&mut scheduler);
    let Poll::Ready(Ok(running)) = draining.poll(&mut cx()) else {
        panic!("the drain it began is seen through")
    };
    drop(running);
    assert_eq!(pool.status().exclusive(), ExclusiveState::Open);

    // And with nothing draining, the job that waits is rejected before it starts one.
    let (pool, mut scheduler) = self::pool(2);
    let held = permit(&pool, Profile::write());
    let mut job = pool.acquire(EXCLUSIVE);
    assert!(job.poll(&mut cx()).is_pending());
    pool.shed_below(Priority::Critical);
    tick(&mut scheduler);
    assert_eq!(pool.status().exclusive(), ExclusiveState::Open, "no drain");
    assert!(matches!(
        job.poll(&mut cx()),
        Poll::Ready(Err(Error::Rejected))
    ));
    drop(held);
}

/// A pool a driver has handed its clock, whose scheduler sleeps: one whose callers lead
/// their own keys' flights and wait as the sole waiter, with no tick.
fn driven(slots: u16) -> (Pooled, Ticked) {
    let (pool, scheduler) = pool(slots);
    pool.hand_clock(Instant::now);
    assert!(scheduler.try_park());
    (pool, scheduler)
}

/// Tick by the clock the pool was handed until the scheduler parks, as a driver does: a
/// tick that notified the scheduler for itself is followed by another. Returns how many
/// ticks that took.
fn drive(scheduler: &mut Ticked) -> usize {
    let mut ticks = 0;
    loop {
        scheduler.tick(Instant::now(), &mut |dispatch| {
            panic!("{dispatch:?}: callers run their own work")
        });
        ticks += 1;
        assert!(ticks < 1_000, "never settled");
        if scheduler.try_park() {
            return ticks;
        }
    }
}

#[test]
fn the_sole_waiter_is_shed() {
    let (pool, mut scheduler) = driven(1);
    let held = permit(&pool, Profile::write());
    let mut waiter = pool.acquire(Profile::write());
    assert!(waiter.poll(&mut cx()).is_pending());
    assert_eq!(
        pool.shared().sole_waiter.waiter() as u16,
        waiter.index(),
        "it waits where no tick sees it"
    );
    pool.shed_below(Priority::Critical);
    assert!(
        pool.park_state().is_notified(),
        "so the shedding brings one"
    );
    drive(&mut scheduler);
    assert!(matches!(
        waiter.poll(&mut cx()),
        Poll::Ready(Err(Error::Rejected))
    ));
    assert_eq!(pool.shared().sole_waiter.waiter(), 0);
    drop(waiter);
    drop(held);
    drive(&mut scheduler);
    assert!(nothing_claimed(&pool));
}

/// A caller that leads its key's flight and waits for a slot, with callers joined to it
/// that wait on its response. Shed, the leader is rejected, and the flight is over before
/// it left: whoever had joined is attached afresh and judged by its own priority.
#[test]
fn a_flight_that_waits_is_shed_and_whoever_joined_it_is_judged_afresh() {
    const HERD: usize = 24;
    let (pool, mut scheduler) = driven(1);
    let held = permit(&pool, Profile::write());
    let asked = Submission::new(Profile::read(), 7).with_key(7);
    let mut leader = pool.enter(asked);
    assert!(leader.poll(&mut cx()).is_pending());
    let mut herd: Vec<_> = (0..HERD).map(|_| pool.enter(asked)).collect();
    for follower in &mut herd {
        assert!(follower.poll(&mut cx()).is_pending());
    }
    assert_eq!(pool.shared().queue.len(), 0, "all of it with no tick");

    pool.shed_below(Priority::Critical);
    let ticks = drive(&mut scheduler);
    assert!(matches!(
        leader.poll(&mut cx()),
        Poll::Ready(Entered::Rejected)
    ));
    for follower in &mut herd {
        assert!(matches!(
            follower.poll(&mut cx()),
            Poll::Ready(Entered::Rejected)
        ));
    }
    // The leader's group, and then one group for all who had joined it: not a tick each.
    eprintln!("a flight of {} shed in {ticks} ticks", HERD + 1);
    assert!(ticks <= 3, "{ticks} ticks");
    drop((leader, herd));
    drop(held);
    drive(&mut scheduler);
    assert!(nothing_claimed(&pool));
    assert_eq!(pool.status().busy(), 0);
}

/// A flight a critical caller joined waits at that caller's priority, and is not below the
/// floor whatever its leader asked at: whether the scheduler had seen the flight move up
/// before the shedding, or learns of both in one tick.
#[test]
fn a_flight_a_critical_caller_joined_is_not_shed() {
    for seen_before in [true, false] {
        a_flight_moved_up_is_not_shed(seen_before);
    }
}

fn a_flight_moved_up_is_not_shed(seen_before: bool) {
    let (pool, mut scheduler) = driven(1);
    let held = permit(&pool, Profile::write());
    let asked = Submission::new(Profile::read(), 7).with_key(7);
    let urgent = Submission::new(Profile::read().with_priority(Priority::Critical), 7).with_key(7);
    let mut leader = pool.enter(asked);
    assert!(leader.poll(&mut cx()).is_pending());
    let mut joined = pool.enter(urgent);
    assert!(joined.poll(&mut cx()).is_pending());
    if seen_before {
        drive(&mut scheduler);
    }

    pool.shed_below(Priority::Critical);
    drive(&mut scheduler);
    assert!(
        leader.poll(&mut cx()).is_pending(),
        "it leads for a critical caller"
    );
    drop(held);
    drive(&mut scheduler);
    let Poll::Ready(Entered::Leader(leading)) = leader.poll(&mut cx()) else {
        panic!("leads")
    };
    leading.respond(70).expect("the first response");
    leading.finish();
    drive(&mut scheduler);
    assert!(matches!(
        joined.poll(&mut cx()),
        Poll::Ready(Entered::Done(response)) if *response == 70
    ));
}

#[test]
fn lowering_the_floor_ends_the_shedding_as_far_as_it_is_lowered() {
    let (pool, mut scheduler) = pool(2);
    pool.shed_below(Priority::Critical);
    assert_eq!(shed_byte(&pool), Priority::Critical.discriminant());

    // Part of the way: interactive work is let in, and background work is still shed.
    let prior = pool.lower_floor(Priority::Interactive);
    assert_eq!(prior.floor(), Priority::Critical);
    assert_eq!(pool.status().floor(), Priority::Interactive);
    assert_eq!(shed_byte(&pool), Priority::Interactive.discriminant());
    drop(permit(&pool, Profile::write()));
    assert!(rejected(&mut submitted(&pool, Priority::Background, 1)));

    // All the way: nothing is shed, and a floor raised from here holds work back, as it
    // did before any shedding.
    pool.lower_floor(Priority::BestEffort);
    assert_eq!(shed_byte(&pool), 0);
    pool.raise_floor(Priority::Interactive);
    assert_eq!(shed_byte(&pool), 0, "raised, and shedding nothing");
    let mut background = submitted(&pool, Priority::Background, 2);
    assert_ne!(background.index(), 0);
    assert!(tick(&mut scheduler).is_empty(), "held back");
    assert!(background.poll(&mut cx()).is_pending(), "and not rejected");
    pool.lower_floor(Priority::BestEffort);
    let dispatched = tick(&mut scheduler);
    assert_eq!(dispatched.len(), 1, "it goes once the floor is down");
    pool.complete(&dispatched[0]);
}

/// The two floors are two words, written one after the other, so one may be seen up
/// without the other. Work is shed only where both are.
#[test]
fn work_is_shed_only_where_both_floors_say_so() {
    // The byte up over a floor that is down: nothing is shed, at the door or in a tick.
    let (pool, mut scheduler) = pool(1);
    pool.shared()
        .shed_floor
        .store(Priority::Critical.discriminant(), Ordering::Relaxed);
    let held = permit(&pool, Profile::write());
    let mut waiting = submitted(&pool, Priority::Interactive, 1);
    assert_ne!(waiting.index(), 0, "taken");
    let mut enter = pool.enter(Submission::new(Profile::read(), 2));
    assert!(enter.poll(&mut cx()).is_pending());
    assert!(tick(&mut scheduler).is_empty());
    assert!(waiting.poll(&mut cx()).is_pending(), "and kept");
    drop(enter);
    drop(held);
    assert_eq!(tick(&mut scheduler).len(), 1);

    // The floor up with the byte down: work below it waits.
    let (pool, mut scheduler) = self::pool(1);
    pool.shed_below(Priority::Critical);
    pool.shared().shed_floor.store(0, Ordering::Relaxed);
    let mut waiting = submitted(&pool, Priority::Interactive, 1);
    assert_ne!(waiting.index(), 0);
    assert!(tick(&mut scheduler).is_empty());
    assert!(waiting.poll(&mut cx()).is_pending());
    let mut acquire = pool.acquire(Profile::write());
    assert_ne!(acquire.index(), 0, "sent to the scheduler, to wait");
    assert!(acquire.poll(&mut cx()).is_pending());
}

#[test]
fn the_fast_path_says_whether_the_pool_sheds_what_it_refused() {
    // Each take that sticks keeps its slot: four of them.
    let (pool, _scheduler) = pool(4);
    let take = |profile| acquire::take(pool.shared(), profile, 1);
    assert!(take(Profile::write()).is_ok());
    pool.raise_floor(Priority::Critical);
    let held_back = take(Profile::write()).expect_err("below the floor");
    assert!(!held_back.rejected, "to wait for the floor");
    assert!(!take(EXCLUSIVE).expect_err("the scheduler's").rejected);
    pool.shed_below(Priority::Critical);
    assert!(take(Profile::write()).expect_err("below it").rejected);
    assert!(take(EXCLUSIVE).expect_err("the scheduler's").rejected);
    assert!(take(Profile::critical()).is_ok(), "never below it");
    pool.lower_floor(Priority::BestEffort);
    assert!(take(Profile::write()).is_ok());
}

/// The policy may say that a raised floor rejects: then `raise_floor` is `shed_below`. It is
/// read as the floor is raised, by the policy the scheduler last ticked with.
#[test]
fn a_policy_may_have_every_raised_floor_shed() {
    let (pool, mut scheduler) = Pool::<u64, u64>::builder(2)
        .reject_below_floor(true)
        .unstarted();
    assert!(scheduler.policy().reject_below_floor);
    pool.raise_floor(Priority::Critical);
    assert_eq!(shed_byte(&pool), Priority::Critical.discriminant());
    assert!(rejected(&mut submitted(&pool, Priority::Interactive, 1)));
    pool.lower_floor(Priority::BestEffort);

    // Changed between ticks, it is published by the next.
    scheduler.policy_mut().reject_below_floor = false;
    pool.raise_floor(Priority::Critical);
    assert_ne!(shed_byte(&pool), 0, "the old policy still, until a tick");
    pool.lower_floor(Priority::BestEffort);
    tick(&mut scheduler);
    pool.raise_floor(Priority::Critical);
    assert_eq!(shed_byte(&pool), 0);
    let mut held_back = submitted(&pool, Priority::Interactive, 2);
    assert_ne!(held_back.index(), 0);
    assert!(tick(&mut scheduler).is_empty());
    assert!(held_back.poll(&mut cx()).is_pending());

    // And by default it holds work back.
    let (pool, scheduler) = Pool::<u64, u64>::builder(2).unstarted();
    assert!(!scheduler.policy().reject_below_floor);
    pool.raise_floor(Priority::Critical);
    assert_eq!(shed_byte(&pool), 0);
}

/// Every way in that takes the work and returns its response says the pool's reason.
#[test]
fn shared_and_batched_work_and_owned_permits_say_they_were_shed() {
    let (pool, _scheduler) = pool(2);
    pool.shed_below(Priority::Critical);
    let read = Submission::new(Profile::read(), 1).with_key(3);
    let ready = |cx: &mut Context<'_>| cx.waker().wake_by_ref();
    ready(&mut cx());

    let mut shared = pin!(pool.share(read, |_| async { 1 }));
    assert_eq!(
        shared.as_mut().poll(&mut cx()),
        Poll::Ready(Err(Error::Rejected))
    );
    let mut fallible = pin!(pool.try_share(read, |_| async { Ok::<u64, ()>(1) }));
    assert_eq!(
        fallible.as_mut().poll(&mut cx()),
        Poll::Ready(Err(WorkError::Rejected))
    );
    let lookup = Submission::new(Profile::read_batched(), 1).with_key(3);
    let mut batched = pin!(pool.batch(lookup, async |_, batch: &Batch<'_, u64, u64>| {
        batch.respond_each(|id| *id);
    }));
    assert_eq!(
        batched.as_mut().poll(&mut cx()),
        Poll::Ready(Err(Error::Rejected))
    );

    let holders = pool.holders();
    let mut owned = pool.acquire_owned(Profile::write());
    assert!(matches!(
        owned.poll(&mut cx()),
        Poll::Ready(Err(Error::Rejected))
    ));
    assert_eq!(pool.holders(), holders, "and its handle is let go");
    assert!(nothing_claimed(&pool));

    // A pool that erases its types is the same pool underneath.
    let (dynamic, mut scheduler) = crate::DynamicPool::builder(2).unstarted();
    let prior = dynamic.shed_below(Priority::Interactive);
    assert_eq!(prior.floor(), Priority::BestEffort);
    assert_eq!(dynamic.status().floor(), Priority::Interactive);
    let background = Submission::new(Profile::read().with_priority(Priority::Background), ());
    let mut shared = pin!(dynamic.share(background.with_key(3), |_| async { 1u64 }));
    assert_eq!(
        shared.as_mut().poll(&mut cx()),
        Poll::Ready(Err(Error::Rejected))
    );
    let mut admitted = pin!(dynamic.share(Profile::read(), |_| async { 1u64 }));
    assert!(admitted.as_mut().poll(&mut cx()).is_pending(), "taken");
    scheduler.tick(still(), &mut |_| unreachable!("callers run their own work"));
    assert_eq!(admitted.as_mut().poll(&mut cx()), Poll::Ready(Ok(1)));
}

/// Callers of three priorities against a driver's thread, while another thread sheds and
/// lets work in again as fast as it can: every caller is answered, done or rejected, critical
/// work is never rejected, and once the floor is down for good nothing is left behind.
#[test]
fn work_arriving_while_the_floor_goes_up_and_down_is_answered_one_way_or_the_other() {
    const SLOTS: u16 = 2;
    let (pool, scheduler) = Pool::<u64, u64>::new(SLOTS, 64, Policy::for_slots(SLOTS));
    let runner = pool.clone();
    let handle = crate::driver::spawn(pool.clone(), scheduler, move |dispatch| {
        let job = runner.job(dispatch);
        for member in job.members() {
            if let Some(payload) = member.payload() {
                let _ = member.respond(payload);
            }
        }
    });
    let stop = AtomicBool::new(false);
    let (done, shed) = (AtomicUsize::new(0), AtomicUsize::new(0));
    let rounds = if cfg!(miri) { 30 } else { 3_000 };
    thread::scope(|scope| {
        let floor = scope.spawn(|| {
            while !stop.load(Ordering::Relaxed) {
                pool.shed_below(Priority::Critical);
                thread::yield_now();
                pool.lower_floor(Priority::BestEffort);
                thread::yield_now();
            }
        });
        let callers: Vec<_> = (0..3usize)
            .map(|caller| {
                let (pool, done, shed) = (&pool, &done, &shed);
                scope.spawn(move || {
                    struct Unpark(thread::Thread);
                    impl std::task::Wake for Unpark {
                        fn wake(self: Arc<Self>) {
                            self.0.unpark();
                        }
                    }
                    let waker = Waker::from(Arc::new(Unpark(thread::current())));
                    let mut cx = Context::from_waker(&waker);
                    let priority = [
                        Priority::Background,
                        Priority::Interactive,
                        Priority::Critical,
                    ][caller];
                    for payload in 0..rounds {
                        let mut ticket = submitted(pool, priority, payload);
                        // Longer under Miri, whose clock moves with the code that runs; see
                        // `owned_permits_cross_threads_and_never_hold_more_than_the_slots`.
                        let patience = if cfg!(miri) { 600 } else { 20 };
                        let deadline = Instant::now() + Duration::from_secs(patience);
                        let outcome = loop {
                            if let Poll::Ready(outcome) = ticket.poll(&mut cx) {
                                break outcome;
                            }
                            assert!(Instant::now() < deadline, "never answered");
                            thread::park_timeout(Duration::from_millis(1));
                        };
                        match outcome {
                            Outcome::Done(response) => {
                                assert_eq!(*response, payload);
                                done.fetch_add(1, Ordering::Relaxed);
                            }
                            Outcome::Rejected => {
                                assert_ne!(priority, Priority::Critical, "never below the floor");
                                shed.fetch_add(1, Ordering::Relaxed);
                            }
                            other => panic!("{other:?}"),
                        }
                    }
                })
            })
            .collect();
        for caller in callers {
            caller.join().unwrap();
        }
        stop.store(true, Ordering::Relaxed);
        floor.join().unwrap();
    });
    pool.lower_floor(Priority::BestEffort);
    assert_eq!(shed_byte(&pool), 0);
    let deadline = Instant::now() + Duration::from_secs(if cfg!(miri) { 600 } else { 30 });
    while pool.status() != PoolStatus::new(SLOTS)
        || (1..=64).any(|index| pool.shared().requests.is_claimed(index))
    {
        assert!(
            Instant::now() < deadline,
            "never settled: {:?}",
            pool.status()
        );
        thread::sleep(Duration::from_millis(1));
    }
    handle.stop();
    handle.join().unwrap();
    assert_eq!(
        done.load(Ordering::Relaxed) + shed.load(Ordering::Relaxed),
        3 * rounds as usize
    );
    eprintln!(
        "done {}, shed {}",
        done.load(Ordering::Relaxed),
        shed.load(Ordering::Relaxed)
    );
}
