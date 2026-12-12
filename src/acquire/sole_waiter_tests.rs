//! An acquire that waits as the sole waiter, tick by tick: the pool's one place for a waiter the
//! scheduler has not seen, who hands it a slot, and when it is the scheduler's after all. Every
//! pool here has been handed a clock, as a driver hands one, and its scheduler has parked, as a
//! driver parks one that finds nothing to do: without either nothing waits as the sole waiter.

use std::{
    sync::{
        Arc,
        atomic::{
            AtomicUsize,
            Ordering,
        },
    },
    task::{
        Wake,
        Waker,
    },
    time::{
        Duration,
        Instant,
    },
};

use super::*;
use crate::{
    Policy,
    Submission,
    enter::Entered,
    profile::{
        Hold,
        Sharing,
    },
    scheduler::Scheduler,
    status::queued_bit,
};

type Req = &'static str;
type Res = u32;

/// A pool a driver has handed its clock, whose scheduler sleeps.
fn pool(slots: u16) -> (Pool<Req, Res>, Scheduler<Req, Res>) {
    pool_of(slots, 32)
}

fn pool_of(slots: u16, requests: u16) -> (Pool<Req, Res>, Scheduler<Req, Res>) {
    let (pool, scheduler) = Pool::new(slots, requests, Policy::for_slots(slots));
    pool.hand_clock(Instant::now);
    assert!(scheduler.try_park());
    (pool, scheduler)
}

/// A tick, and the park a driver follows it with. If the tick notified the scheduler for itself,
/// the park fails and the scheduler stays awake, as a driver's would, to tick again.
fn tick(scheduler: &mut Scheduler<Req, Res>) {
    scheduler.tick(Instant::now(), &mut |dispatch| {
        panic!("{dispatch:?}: acquires are not dispatched")
    });
    scheduler.try_park();
}

fn cx() -> Context<'static> {
    Context::from_waker(Waker::noop())
}

/// A permit the fast path took at once.
fn fast<'a>(pool: &'a Pool<Req, Res>, profile: Profile) -> Permit<'a, Req, Res> {
    match pool.acquire(profile).poll(&mut cx()) {
        Poll::Ready(Ok(permit)) => permit,
        other => panic!("{other:?}"),
    }
}

/// An acquire that found no room, polled once.
fn waiting<'a>(pool: &'a Pool<Req, Res>, profile: Profile) -> Acquire<'a, Req, Res> {
    let mut acquire = pool.acquire(profile);
    assert!(acquire.poll(&mut cx()).is_pending(), "no room");
    acquire
}

/// The request that waits as the sole waiter in `pool`, or zero.
fn sole_waiter(pool: &Pool<Req, Res>) -> u16 {
    pool.shared().sole_waiter.waiter() as u16
}

fn nothing_claimed(pool: &Pool<Req, Res>) -> bool {
    (1..=32).all(|index| !pool.shared().requests.is_claimed(index))
}

struct Counter(AtomicUsize);

impl Wake for Counter {
    fn wake(self: Arc<Self>) {
        self.0.fetch_add(1, Ordering::AcqRel);
    }
}

/// Two callers and one slot, the case this is for: the one that waits never meets the
/// scheduler, and the slot goes from hand to hand with its count.
#[test]
fn an_acquire_that_waits_as_the_sole_waiter_is_handed_the_slot_with_no_tick() {
    let (pool, scheduler) = pool(1);
    let counter = Arc::new(Counter(AtomicUsize::new(0)));
    let waker = Waker::from(Arc::clone(&counter));
    let held = fast(&pool, Profile::write());
    let slot = held.slot();
    let mut next = pool.acquire(Profile::write());
    let index = next.index();
    assert!(next.poll(&mut Context::from_waker(&waker)).is_pending());
    assert_eq!(sole_waiter(&pool), index, "it wrote itself in");
    assert_eq!(pool.shared().queue.len(), 0, "and pushed nothing");
    assert!(!pool.park_state().is_notified(), "and notified nobody");

    drop(held);
    assert_eq!(sole_waiter(&pool), 0, "claimed by the give-back");
    assert_eq!(counter.0.load(Ordering::Acquire), 1, "and woken");
    assert_eq!(pool.status().busy(), 1, "the count never went back");
    assert!(pool.shared().slots.is_claimed(slot), "nor the slot's index");
    assert!(
        !pool.park_state().is_notified(),
        "and the scheduler hears nothing"
    );

    let Poll::Ready(Ok(permit)) = next.poll(&mut Context::from_waker(&waker)) else {
        panic!("handed the slot")
    };
    assert_eq!(permit.slot(), slot, "the very slot");
    assert!(!permit.queued(), "its own, as one the fast path took");
    assert!(
        nothing_claimed(&pool),
        "the request was over as it resolved"
    );

    // And on again, to whoever waits as the sole waiter next.
    let mut third = waiting(&pool, Profile::read());
    drop(permit);
    let Poll::Ready(Ok(permit)) = third.poll(&mut cx()) else {
        panic!("handed the slot")
    };
    drop(permit);
    assert_eq!(pool.status(), crate::status::PoolStatus::new(1));
    assert!(!pool.park_state().is_notified());
    assert!(scheduler.try_park(), "nothing ever notified it");
}

/// A second waiter is the scheduler's to order, and so is the first from then on: the tick the
/// second's push brings takes the first out of its place before it pops the second.
#[test]
fn a_second_waiter_puts_both_in_the_schedulers_hands_in_the_order_they_came() {
    let (pool, mut scheduler) = pool(1);
    let held = fast(&pool, Profile::write());
    let mut first = waiting(&pool, Profile::write());
    assert_eq!(sole_waiter(&pool), first.index());
    let mut second = waiting(&pool, Profile::write());
    assert_eq!(sole_waiter(&pool), first.index(), "the place is taken");
    assert_eq!(pool.shared().queue.len(), 1, "so the second is pushed");
    assert!(pool.park_state().is_notified());

    tick(&mut scheduler);
    assert_eq!(sole_waiter(&pool), 0, "adopted");
    assert_eq!(scheduler.waiting(), 2, "both wait with the scheduler now");
    assert_eq!(pool.status().queued(), queued_bit(Priority::Interactive));

    drop(held);
    tick(&mut scheduler);
    assert!(second.poll(&mut cx()).is_pending(), "the first came first");
    let Poll::Ready(Ok(permit)) = first.poll(&mut cx()) else {
        panic!("granted")
    };
    assert!(permit.queued(), "by the scheduler");
    drop(permit);
    tick(&mut scheduler);
    let Poll::Ready(Ok(permit)) = second.poll(&mut cx()) else {
        panic!("granted")
    };
    drop(permit);
    tick(&mut scheduler);
    assert_eq!(pool.status(), crate::status::PoolStatus::new(1));
    assert!(nothing_claimed(&pool));
}

/// While the scheduler holds anything, a newcomer does not wait as the sole waiter: it would be
/// handed a slot ahead of what came before it.
#[test]
fn nothing_waits_as_the_sole_waiter_beside_what_the_scheduler_holds() {
    let (pool, mut scheduler) = pool(1);
    let held = fast(&pool, Profile::write());
    let first = waiting(&pool, Profile::write());
    let second = waiting(&pool, Profile::write());
    tick(&mut scheduler);
    assert_eq!(sole_waiter(&pool), 0);
    let third = waiting(&pool, Profile::write());
    assert_eq!(sole_waiter(&pool), 0, "a rank is marked: queued");
    assert_eq!(pool.shared().queue.len(), 1);
    drop((first, second, third));
    drop(held);
    tick(&mut scheduler);
    tick(&mut scheduler);
    assert_eq!(pool.status(), crate::status::PoolStatus::new(1));
    assert!(nothing_claimed(&pool));
}

/// A waiter that gives up before anyone came for it takes itself back out: no word left
/// anywhere, and nothing for the scheduler to reject.
#[test]
fn a_sole_waiter_that_gives_up_leaves_nothing_behind() {
    let (pool, scheduler) = pool(1);
    let held = fast(&pool, Profile::write());
    let acquire = waiting(&pool, Profile::write());
    drop(acquire);
    assert_eq!(sole_waiter(&pool), 0);
    assert!(nothing_claimed(&pool));
    assert!(!pool.park_state().is_notified());
    drop(held);
    assert_eq!(pool.status(), crate::status::PoolStatus::new(1));
    assert!(scheduler.try_park());
}

/// A slot handed to a caller that then goes away, unpolled, is given back by its drop, or
/// goes on to whoever waits as the sole waiter by then.
#[test]
fn a_slot_handed_on_and_never_taken_goes_back_or_on() {
    let (pool, scheduler) = pool(1);
    let held = fast(&pool, Profile::write());
    let acquire = waiting(&pool, Profile::write());
    drop(held);
    assert_eq!(pool.status().busy(), 1, "handed");
    drop(acquire);
    assert_eq!(pool.status(), crate::status::PoolStatus::new(1), "and back");
    assert!(nothing_claimed(&pool));

    let held = fast(&pool, Profile::write());
    let acquire = waiting(&pool, Profile::write());
    drop(held);
    let mut next = waiting(&pool, Profile::write());
    assert_eq!(sole_waiter(&pool), next.index(), "the place is free again");
    drop(acquire);
    let Poll::Ready(Ok(permit)) = next.poll(&mut cx()) else {
        panic!("handed on by the drop")
    };
    assert_eq!(pool.status().busy(), 1);
    drop(permit);
    assert_eq!(pool.status(), crate::status::PoolStatus::new(1));
    assert!(nothing_claimed(&pool));
    assert!(scheduler.try_park(), "nothing ever notified it");
}

/// The pieces of the race a single thread cannot run whole: the give-back claims the waiter,
/// the waiter gives up, and the hand finds it gone. The request is the hander's to finish.
#[test]
fn a_waiter_that_gives_up_as_it_is_claimed_is_finished_by_the_hander() {
    let (pool, _scheduler) = pool(1);
    let held = fast(&pool, Profile::write());
    let acquire = waiting(&pool, Profile::write());
    let index = acquire.index();
    let shared = pool.shared();
    assert!(
        shared.sole_waiter.claim(shared.sole_waiter.waiter()),
        "the give-back's"
    );
    drop(acquire);
    assert!(
        shared.requests.is_claimed(index),
        "given up, and not its caller's to free"
    );
    assert!(
        !shared.requests.get(index).grant().hand(held.slot()),
        "gone"
    );
    finish(shared, index);
    assert!(!shared.requests.is_claimed(index));
    drop(held);
    assert_eq!(pool.status(), crate::status::PoolStatus::new(1));
}

/// A slot goes on with the weight it was taken with. A waiter that asks another weight is not
/// handed it: the slot goes back, the give-back notifies the scheduler, and the tick it brings
/// hands the waiter the slot, with no group, since nothing else waits.
#[test]
fn a_waiter_of_another_weight_is_handed_the_slot_by_the_tick_the_give_back_brings() {
    let (pool, mut scheduler) = pool(1);
    let held = fast(&pool, Profile::write());
    let mut heavy = pool.acquire_weighted(Profile::write(), 3);
    assert!(heavy.poll(&mut cx()).is_pending());
    assert_eq!(sole_waiter(&pool), heavy.index());
    drop(held);
    assert_eq!(pool.status().busy(), 0, "not handed: given back");
    assert_eq!(sole_waiter(&pool), heavy.index(), "still there");
    assert!(pool.park_state().is_notified(), "so the scheduler is told");
    tick(&mut scheduler);
    assert_eq!(sole_waiter(&pool), 0);
    assert_eq!(scheduler.waiting(), 0, "never attached");
    let Poll::Ready(Ok(permit)) = heavy.poll(&mut cx()) else {
        panic!("handed the slot")
    };
    assert!(!permit.queued(), "by the scheduler, and with no group");
    assert_eq!(pool.status().weight(), 3);
    drop(permit);
    assert_eq!(pool.status(), crate::status::PoolStatus::new(1));
    assert!(nothing_claimed(&pool), "with nothing left to retire");
}

/// A waiter the pool would not admit even with the slot back, here because the weight still
/// in flight stays over its rank's weight limit, is not handed it: the slot goes back, and the
/// scheduler is told of the waiter. It finds no slot the waiter may have, and nothing else
/// waiting, and leaves the waiter where it was.
#[test]
fn a_waiter_the_slot_would_not_let_through_is_not_handed_it() {
    let policy = Policy {
        weight_limits: [4; 4],
        ..Policy::for_slots(3)
    };
    let (pool, mut scheduler) = Pool::<Req, Res>::new(3, 32, policy);
    pool.hand_clock(Instant::now);
    assert!(scheduler.try_park());
    let weighing = |weight| match pool
        .acquire_weighted(Profile::write(), weight)
        .poll(&mut cx())
    {
        Poll::Ready(Ok(permit)) => permit,
        other => panic!("{other:?}"),
    };
    // Three in flight, under the weight limit; then eight, over it.
    let (first, second) = (weighing(3), weighing(5));
    let mut third = pool.acquire_weighted(Profile::write(), 3);
    assert!(third.poll(&mut cx()).is_pending(), "over the weight limit");
    assert_eq!(sole_waiter(&pool), third.index());
    drop(first);
    assert_eq!(
        pool.status().busy(),
        1,
        "five still in flight, over the weight limit: given back, not handed on"
    );
    assert_eq!(sole_waiter(&pool), third.index());
    assert!(pool.park_state().is_notified(), "so the scheduler is told");
    tick(&mut scheduler);
    assert_eq!(sole_waiter(&pool), third.index(), "and leaves it there");
    assert_eq!(scheduler.waiting(), 0);
    assert!(third.poll(&mut cx()).is_pending());
    drop(second);
    assert_eq!(
        pool.status().busy(),
        0,
        "of another weight: given back again"
    );
    tick(&mut scheduler);
    let Poll::Ready(Ok(permit)) = third.poll(&mut cx()) else {
        panic!("under the weight limit again")
    };
    assert!(!permit.queued(), "handed the slot by the tick");
    drop(permit);
    assert_eq!(pool.status(), crate::status::PoolStatus::new(3));
    assert!(nothing_claimed(&pool));
}

/// Background work is timed and best-effort work with no room is rejected: both are the
/// scheduler's to do, so neither waits as the sole waiter. Nor does an exclusive job, whose drain
/// is the scheduler's to start. Interactive and critical work, which the scheduler would simply
/// hold until a slot came, does.
#[test]
fn only_work_the_scheduler_would_simply_hold_waits_as_the_sole_waiter() {
    let exclusive = Profile::new(
        Access::Exclusive,
        Hold::Long,
        Sharing::Unshared,
        Priority::Interactive,
    );
    let cases = [
        (Profile::read(), true),
        (Profile::write(), true),
        (Profile::read().with_priority(Priority::Critical), true),
        (Profile::write().with_priority(Priority::Background), false),
        (Profile::write().with_priority(Priority::BestEffort), false),
        (exclusive, false),
    ];
    for (profile, is_sole_waiter) in cases {
        let (pool, mut scheduler) = pool(1);
        let held = fast(&pool, Profile::write());
        let mut acquire = waiting(&pool, profile);
        if is_sole_waiter {
            assert_eq!(sole_waiter(&pool), acquire.index(), "{profile:?}");
            assert_eq!(pool.shared().queue.len(), 0, "{profile:?}");
            drop(held);
            assert!(acquire.poll(&mut cx()).is_ready(), "{profile:?}: handed on");
        } else {
            assert_eq!(sole_waiter(&pool), 0, "{profile:?}");
            assert_eq!(pool.shared().queue.len(), 1, "{profile:?}: pushed");
            tick(&mut scheduler);
            if profile.priority() == Priority::BestEffort {
                assert!(
                    matches!(
                        acquire.poll(&mut cx()),
                        Poll::Ready(Err(crate::Error::Rejected))
                    ),
                    "rejected, as it always was"
                );
            }
            drop(held);
            tick(&mut scheduler);
        }
        drop(acquire);
        tick(&mut scheduler);
        tick(&mut scheduler);
        assert_eq!(
            pool.status(),
            crate::status::PoolStatus::new(1),
            "{profile:?}"
        );
        assert!(nothing_claimed(&pool), "{profile:?}");
    }
}

/// A scheduler ticked by hand, with no driver, decides everything itself: nothing waits as the
/// sole waiter, and a give-back hands nothing on, parked or not.
#[test]
fn without_a_driver_every_waiter_is_the_schedulers() {
    let (pool, mut scheduler) = Pool::<Req, Res>::new(1, 32, Policy::for_slots(1));
    assert!(scheduler.try_park());
    let held = fast(&pool, Profile::write());
    let mut acquire = waiting(&pool, Profile::write());
    assert_eq!(sole_waiter(&pool), 0);
    assert_eq!(pool.shared().queue.len(), 1);
    tick(&mut scheduler);
    drop(held);
    assert!(acquire.poll(&mut cx()).is_pending(), "not until a tick");
    tick(&mut scheduler);
    assert!(acquire.poll(&mut cx()).is_ready());
}

/// Room that came as the waiter wrote itself in is in the word its look returns: it takes
/// itself back out and takes the slot, and nobody ever saw its request.
#[test]
fn room_that_came_as_it_wrote_itself_in_is_taken_by_the_waiter() {
    let (pool, scheduler) = pool(1);
    let shared = pool.shared();
    // A request as `acquire` makes one, at the point the fast path has rejected it, and the
    // slot it was rejected for given back since.
    let index = shared.requests.claim().unwrap();
    shared
        .requests
        .get(index)
        .reset_as(&Submission::new(Profile::write(), ()), 0, true);
    let Wait::Took(slot) = wait_as_sole_waiter(shared, index, Profile::write(), 1, false) else {
        panic!("room")
    };
    assert_eq!(sole_waiter(&pool), 0, "taken back out");
    assert_eq!(pool.status().busy(), 1);
    assert!(shared.slots.is_claimed(slot));
    assert!(!pool.park_state().is_notified());
    // What `acquire` does with it.
    shared.requests.get(index).readers().finish();
    leave(shared, index);
    assert!(nothing_claimed(&pool));
    drop(Permit::fast(shared, slot, 1));
    assert_eq!(pool.status(), crate::status::PoolStatus::new(1));
    assert!(scheduler.try_park());
}

/// The same for the leader of a key's flight that found no room: with room back as it
/// writes itself in, it takes the slot, and its flight leaves there and then, as one whose
/// leader found room at once.
#[test]
fn room_that_came_as_a_flights_leader_wrote_itself_in_sends_the_flight_off() {
    let (pool, scheduler) = pool(1);
    let shared = pool.shared();
    let profile = Profile::read();
    // A request as `enter` makes one, at the point `enter_flight` has claimed its key's slot and
    // the take has rejected it, and the slot it was rejected for given back since.
    let index = shared.requests.claim().unwrap();
    shared
        .requests
        .get(index)
        .reset_as(&Submission::new(profile, ()).with_key(7), 0, true);
    assert!(shared.flights.claim(7, index).is_ok());
    assert_eq!(
        wait_or_finish(shared, index, profile, 7, 1, false, Instant::now),
        Ok(())
    );
    assert_eq!(sole_waiter(&pool), 0, "taken back out");
    assert_eq!(pool.status().busy(), 1);
    assert!(!pool.park_state().is_notified());
    let seen = shared.flights.look(7);
    assert_eq!((seen.leader(), seen.waits()), (index, 0), "it has left");
    assert_ne!(
        shared.flights.since(7),
        crate::flights::CLOSED,
        "at a moment"
    );
    // Its caller finds the dispatch granted, and ends it as one it formed.
    let dispatch = shared
        .requests
        .get(index)
        .grant()
        .granted(index)
        .expect("it leads");
    end_direct(shared, &dispatch, false, false, Notifier::RunsOn);
    assert!(shared.flights.look(7).free());
    assert!(nothing_claimed(&pool));
    assert_eq!(pool.status(), crate::status::PoolStatus::new(1));
    assert!(scheduler.try_park());
}

/// A rank marked between a waiter's writing itself in and its look is in the word the look
/// returns: it takes itself back out, and is the scheduler's.
#[test]
fn a_rank_marked_as_it_wrote_itself_in_sends_the_waiter_to_the_scheduler() {
    let (pool, _scheduler) = pool(1);
    let shared = pool.shared();
    let held = fast(&pool, Profile::write());
    shared.status.queue(queued_bit(Priority::Background));
    let word = SoleWaiter::word(7, Priority::Interactive, 1, 3);
    assert_eq!(
        settle(
            &shared.sole_waiter,
            &shared.status,
            &shared.published,
            word,
            0
        ),
        Settled::Queue
    );
    assert_eq!(sole_waiter(&pool), 0, "taken back out");
    shared.status.dequeue(queued_bit(Priority::Background));
    assert_eq!(
        settle(
            &shared.sole_waiter,
            &shared.status,
            &shared.published,
            word,
            0
        ),
        Settled::SoleWaiter,
        "nothing marked, no room: it waits there"
    );
    assert!(shared.sole_waiter.claim(word));
    drop(held);
}

/// A waiter that wrote itself in just before the scheduler marked a rank is not handed a slot past
/// what the scheduler holds: the slot goes back, and the give-back notifies the scheduler, for the
/// mark or for the waiter.
#[test]
fn a_give_back_hands_nothing_on_past_a_marked_rank() {
    let (pool, mut scheduler) = pool(1);
    let shared = pool.shared();
    let held = fast(&pool, Profile::write());
    let mut acquire = waiting(&pool, Profile::write());
    assert_eq!(sole_waiter(&pool), acquire.index());
    shared.status.queue(queued_bit(Priority::Critical));
    drop(held);
    assert_eq!(pool.status().busy(), 0, "given back, not handed on");
    assert_eq!(sole_waiter(&pool), acquire.index());
    assert!(pool.park_state().is_notified());
    shared.status.dequeue(queued_bit(Priority::Critical));
    tick(&mut scheduler);
    let Poll::Ready(Ok(permit)) = acquire.poll(&mut cx()) else {
        panic!("adopted, and handed the slot that was back")
    };
    drop(permit);
    assert_eq!(pool.status(), crate::status::PoolStatus::new(1));
}

/// A caller that finds no room, and no room in the request table either, cannot queue: but
/// the count its attempt took and gave back may be the room a sole waiter looked for and
/// did not see. So it notifies the scheduler.
#[test]
fn a_caller_rejected_by_a_full_table_notifies_the_scheduler_for_a_sole_waiter() {
    let (pool, mut scheduler) = pool_of(1, 1);
    let held = fast(&pool, Profile::write());
    let mut acquire = waiting(&pool, Profile::write());
    assert_eq!(sole_waiter(&pool), acquire.index());
    assert!(!pool.park_state().is_notified());
    assert!(
        pool.acquire(Profile::write()).is_full(),
        "the table is full"
    );
    assert!(
        pool.park_state().is_notified(),
        "the scheduler is told of the waiter"
    );
    tick(&mut scheduler);
    assert_eq!(
        sole_waiter(&pool),
        acquire.index(),
        "and finds no slot for it, and nothing else waiting: it waits on where it was"
    );
    drop(held);
    assert!(
        acquire.poll(&mut cx()).is_ready(),
        "handed on, with no tick"
    );
}

/// A slot that comes back from work its caller led, an entry's, is handed on as a permit's is.
#[test]
fn a_leader_that_finishes_hands_its_slot_to_an_acquire_that_waits_as_the_sole_waiter() {
    let (pool, scheduler) = Pool::<(), u32>::new(1, 32, Policy::for_slots(1));
    pool.hand_clock(Instant::now);
    assert!(scheduler.try_park());
    let Poll::Ready(Entered::Leader(leader)) = pool
        .enter(Submission::new(Profile::write(), ()))
        .poll(&mut cx())
    else {
        panic!("room: it leads at once")
    };
    let mut acquire = pool.acquire(Profile::write());
    assert!(acquire.poll(&mut cx()).is_pending());
    assert_eq!(pool.shared().sole_waiter.waiter() as u16, acquire.index());
    leader.finish();
    assert_eq!(pool.status().busy(), 1, "handed on, count and all");
    assert!(!pool.park_state().is_notified());
    let Poll::Ready(Ok(permit)) = acquire.poll(&mut cx()) else {
        panic!("handed the slot")
    };
    drop(permit);
    assert_eq!(pool.status(), crate::status::PoolStatus::new(1));
    assert!(scheduler.try_park());
}

/// An acquire the scheduler pops with nothing else waiting is not attached. With a slot free it
/// is handed that slot, with no group: nothing to retire, and its give-back needs no tick.
#[test]
fn an_acquire_that_is_all_that_waits_is_handed_a_slot_with_no_group() {
    let (pool, mut scheduler) = pool(1);
    let held = fast(&pool, Profile::write());
    // Awake as the acquire comes, so it is pushed.
    pool.park_state().begin_tick();
    let mut acquire = waiting(&pool, Profile::write());
    assert_eq!(pool.shared().queue.len(), 1);
    drop(held);
    tick(&mut scheduler);
    assert_eq!(scheduler.waiting(), 0, "never attached");
    assert_eq!(pool.status().queued(), 0, "nothing marked");
    assert_eq!(pool.status().busy(), 1, "the slot is taken for it");
    let Poll::Ready(Ok(permit)) = acquire.poll(&mut cx()) else {
        panic!("handed the slot")
    };
    assert!(!permit.queued(), "its own, as one the fast path took");
    assert!(nothing_claimed(&pool), "over as it resolved");
    drop(permit);
    assert_eq!(pool.status(), crate::status::PoolStatus::new(1));
    assert!(
        !pool.park_state().is_notified(),
        "and nothing for the scheduler to do"
    );
}

/// With no slot free, the scheduler leaves such an acquire in the sole waiter's place, as the
/// acquire would have written itself in had it found the scheduler asleep: whoever gives a slot
/// back hands it on.
#[test]
fn an_acquire_that_is_all_that_waits_and_has_no_slot_is_left_in_the_sole_waiters_place() {
    let (pool, mut scheduler) = pool(1);
    let held = fast(&pool, Profile::write());
    pool.park_state().begin_tick();
    let mut acquire = waiting(&pool, Profile::write());
    assert_eq!(sole_waiter(&pool), 0, "pushed");
    assert_eq!(
        pool.status().queued(),
        queued_bit(Priority::Interactive),
        "with its rank marked, until a tick has seen it"
    );
    tick(&mut scheduler);
    assert_eq!(
        sole_waiter(&pool),
        acquire.index(),
        "left there by the scheduler, its own mark no bar"
    );
    assert_eq!(scheduler.waiting(), 0, "never attached");
    assert_eq!(pool.status().queued(), 0, "nothing marked");
    drop(held);
    assert!(!pool.park_state().is_notified(), "handed on, with no tick");
    let Poll::Ready(Ok(permit)) = acquire.poll(&mut cx()) else {
        panic!("handed the slot")
    };
    drop(permit);
    assert_eq!(pool.status(), crate::status::PoolStatus::new(1));
    assert!(nothing_claimed(&pool));

    // And one that gives up there is out of it, whoever put it in.
    let held = fast(&pool, Profile::write());
    pool.park_state().begin_tick();
    let acquire = waiting(&pool, Profile::write());
    tick(&mut scheduler);
    assert_eq!(sole_waiter(&pool), acquire.index());
    drop(acquire);
    assert_eq!(sole_waiter(&pool), 0);
    assert!(nothing_claimed(&pool));
    drop(held);
    assert_eq!(pool.status(), crate::status::PoolStatus::new(1));
}

/// An acquire pushed behind one that waits as the sole waiter is not all that waits, and the
/// scheduler does not hand it a slot past the waiter: both are attached, the waiter in front.
#[test]
fn an_acquire_pushed_behind_a_sole_waiter_does_not_pass_it() {
    let (pool, mut scheduler) = pool(1);
    let held = fast(&pool, Profile::write());
    // Of another weight than the slot's holder, so the slot is not handed on to it.
    let mut heavy = pool.acquire_weighted(Profile::write(), 3);
    assert!(heavy.poll(&mut cx()).is_pending());
    assert_eq!(sole_waiter(&pool), heavy.index());
    let mut light = waiting(&pool, Profile::write());
    assert_eq!(pool.shared().queue.len(), 1, "the place is taken: pushed");
    drop(held);
    assert_eq!(pool.status().busy(), 0, "given back, with a slot free");
    tick(&mut scheduler);
    assert!(light.poll(&mut cx()).is_pending(), "the waiter came first");
    let Poll::Ready(Ok(permit)) = heavy.poll(&mut cx()) else {
        panic!("granted")
    };
    assert!(permit.queued(), "attached, one of two");
    drop(permit);
    tick(&mut scheduler);
    let Poll::Ready(Ok(permit)) = light.poll(&mut cx()) else {
        panic!("granted")
    };
    drop(permit);
    tick(&mut scheduler);
    assert_eq!(pool.status(), crate::status::PoolStatus::new(1));
    assert!(nothing_claimed(&pool));
}

/// What a slot given back would not serve is the scheduler's to wait out, as it always was:
/// an acquire under a raised floor is attached, and goes when the floor comes down.
#[test]
fn an_acquire_that_is_all_that_waits_under_a_raised_floor_is_attached() {
    let (pool, mut scheduler) = pool(2);
    let held = fast(&pool, Profile::write());
    pool.raise_floor(Priority::Critical);
    let mut acquire = waiting(&pool, Profile::write());
    assert_eq!(
        sole_waiter(&pool),
        acquire.index(),
        "asleep, and nothing marked"
    );
    drop(held);
    assert_eq!(pool.status().busy(), 0, "under the floor: not handed on");
    assert!(pool.park_state().is_notified(), "and the scheduler is told");
    tick(&mut scheduler);
    assert_eq!(sole_waiter(&pool), 0);
    assert_eq!(
        scheduler.waiting(),
        1,
        "attached: the floor is the scheduler's to wait out"
    );
    assert!(acquire.poll(&mut cx()).is_pending());
    pool.lower_floor(Priority::BestEffort);
    tick(&mut scheduler);
    let Poll::Ready(Ok(permit)) = acquire.poll(&mut cx()) else {
        panic!("the floor is down")
    };
    assert!(permit.queued(), "a group, as it was attached");
    drop(permit);
    tick(&mut scheduler);
    assert_eq!(pool.status(), crate::status::PoolStatus::new(2));
    assert!(nothing_claimed(&pool));
}

/// A pool with one waiter at a time comes to rest on slots handed from hand to hand, whatever
/// went before. Two wait at once and the scheduler attaches both, in groups; when one is left,
/// it is granted its group; and the next acquire the scheduler has to itself gets a slot with
/// no group, after which nothing notifies the scheduler.
#[test]
fn one_waiter_at_a_time_comes_to_rest_on_slots_handed_on() {
    let (pool, mut scheduler) = pool(1);
    let held = fast(&pool, Profile::write());
    let mut first = waiting(&pool, Profile::write());
    let mut second = waiting(&pool, Profile::write());
    tick(&mut scheduler);
    assert_eq!(scheduler.waiting(), 2, "two at once: attached");
    drop(held);
    tick(&mut scheduler);
    let Poll::Ready(Ok(permit)) = first.poll(&mut cx()) else {
        panic!("granted")
    };
    assert!(permit.queued(), "a group");
    drop(permit);
    tick(&mut scheduler);
    let Poll::Ready(Ok(group)) = second.poll(&mut cx()) else {
        panic!("granted")
    };
    assert!(group.queued(), "a group");
    assert_eq!(scheduler.waiting(), 0, "and nothing waits");

    // One waiter from here on. It waits as the sole waiter, behind a slot held in a group.
    let mut third = waiting(&pool, Profile::write());
    assert_eq!(sole_waiter(&pool), third.index());
    drop(group);
    assert!(
        pool.park_state().is_notified(),
        "a group is the scheduler's to retire"
    );
    tick(&mut scheduler);
    let Poll::Ready(Ok(mut permit)) = third.poll(&mut cx()) else {
        panic!("handed the slot")
    };
    assert!(!permit.queued(), "with no group: the only thing waiting");
    assert_eq!(scheduler.waiting(), 0);

    // And from then on the slot goes from hand to hand, and the scheduler sleeps.
    for _ in 0..4 {
        let mut next = waiting(&pool, Profile::write());
        assert_eq!(sole_waiter(&pool), next.index());
        drop(permit);
        assert!(
            !pool.park_state().is_notified(),
            "nothing for the scheduler"
        );
        let Poll::Ready(Ok(handed)) = next.poll(&mut cx()) else {
            panic!("handed the slot")
        };
        assert!(!handed.queued());
        permit = handed;
    }
    drop(permit);
    assert_eq!(pool.status(), crate::status::PoolStatus::new(1));
    assert!(nothing_claimed(&pool));
    assert!(scheduler.try_park(), "nothing notified it");
}

/// A waiter comes to the place only while the scheduler sleeps and is not notified. Then no
/// tick is under way and nothing pushed before the waiter came waits unseen, which it would
/// be handed a slot ahead of. Awake, or notified, the scheduler is given the waiter by a
/// push, behind what came first.
#[test]
fn a_waiter_comes_to_the_place_only_while_the_scheduler_sleeps() {
    // Awake: a tick is under way, or about to be.
    let (pool, mut scheduler) = pool(1);
    let held = fast(&pool, Profile::write());
    pool.park_state().begin_tick();
    let awake = waiting(&pool, Profile::write());
    assert_eq!(sole_waiter(&pool), 0, "awake");
    assert_eq!(pool.shared().queue.len(), 1, "pushed");
    drop(awake);
    tick(&mut scheduler);
    assert!(nothing_claimed(&pool));

    // Asleep, and notified: a wake is on its way, for something this waiter came after.
    assert!(pool.park_state().notify(), "it slept");
    let notified = waiting(&pool, Profile::write());
    assert_eq!(sole_waiter(&pool), 0, "notified");
    assert_eq!(pool.shared().queue.len(), 1, "pushed");
    drop(notified);
    tick(&mut scheduler);
    assert!(nothing_claimed(&pool));

    // Asleep, and not notified.
    let asleep = waiting(&pool, Profile::write());
    assert_eq!(sole_waiter(&pool), asleep.index());
    assert_eq!(pool.shared().queue.len(), 0);
    drop(asleep);
    drop(held);
    assert_eq!(pool.status(), crate::status::PoolStatus::new(1));
    assert!(nothing_claimed(&pool));
}

/// What was pushed before an acquire came stays ahead of it, seen by the scheduler or not: its
/// push notified the scheduler, so the acquire finds the scheduler notified, and queues behind
/// it; and an acquire that was pushed marked its rank, which says as much.
#[test]
fn what_was_pushed_before_an_acquire_came_stays_ahead_of_it() {
    let (pool, mut scheduler) = pool(1);
    let held = fast(&pool, Profile::write());
    // The scheduler is awake as the first comes, so the first is pushed, and notifies it.
    pool.park_state().begin_tick();
    let mut first = waiting(&pool, Profile::write());
    assert_eq!(sole_waiter(&pool), 0);
    assert!(pool.park_state().is_notified());
    // Nobody waits as the sole waiter, and the first has marked its rank: the second queues.
    assert_eq!(pool.status().queued(), queued_bit(Priority::Interactive));
    let mut second = waiting(&pool, Profile::write());
    assert_eq!(sole_waiter(&pool), 0, "notified: something came first");
    assert_eq!(pool.shared().queue.len(), 2);

    drop(held);
    tick(&mut scheduler);
    assert!(second.poll(&mut cx()).is_pending(), "the first came first");
    let Poll::Ready(Ok(permit)) = first.poll(&mut cx()) else {
        panic!("granted")
    };
    drop(permit);
    tick(&mut scheduler);
    let Poll::Ready(Ok(permit)) = second.poll(&mut cx()) else {
        panic!("granted")
    };
    drop(permit);
    tick(&mut scheduler);
    assert_eq!(pool.status(), crate::status::PoolStatus::new(1));
    assert!(nothing_claimed(&pool));
}

/// An acquire that queues marks its rank as it does, so one that comes after it, at its
/// priority or a lower one, takes no slot past it, though no tick has attached it yet and a
/// slot is free: the slot is the first's, by the tick its push brought. A more urgent one is
/// held back by no mark below it.
#[test]
fn an_acquire_that_has_queued_is_not_passed_by_one_that_comes_after_it() {
    let (pool, mut scheduler) = pool(1);
    let held = fast(&pool, Profile::write());
    // The scheduler is awake as the first comes, so the first is pushed.
    pool.park_state().begin_tick();
    let mut first = waiting(&pool, Profile::write());
    assert_eq!(pool.shared().queue.len(), 1, "pushed");
    assert_eq!(pool.status().queued(), queued_bit(Priority::Interactive));

    // The slot goes back before any tick, and is there to take.
    drop(held);
    assert_eq!(pool.status().busy(), 0);
    let mut same = waiting(&pool, Profile::write());
    let mut lower = waiting(&pool, Profile::write().with_priority(Priority::Background));
    assert_eq!(pool.status().busy(), 0, "neither took it");
    assert_eq!(
        pool.status().queued(),
        queued_bit(Priority::Interactive) | queued_bit(Priority::Background),
        "and the one below marked its own rank"
    );
    let urgent = fast(&pool, Profile::write().with_priority(Priority::Critical));
    drop(urgent);

    for waiter in [&mut first, &mut same, &mut lower] {
        tick(&mut scheduler);
        let Poll::Ready(Ok(permit)) = waiter.poll(&mut cx()) else {
            panic!("granted, in the order they came and by priority")
        };
        drop(permit);
    }
    tick(&mut scheduler);
    assert_eq!(pool.status(), crate::status::PoolStatus::new(1));
    assert!(nothing_claimed(&pool));
}

/// Two acquires that both wait with the scheduler do not keep each other there. Whoever gives
/// the slot up and asks again queues behind the one that waits, and the tick that follows
/// settles that one first: the newcomer is then all that waits, and is left in the sole
/// waiter's place, where slots are handed on with no tick.
#[test]
fn two_acquires_with_the_scheduler_come_back_to_slots_handed_on() {
    let (pool, mut scheduler) = pool(1);
    let held = fast(&pool, Profile::write());
    // Awake as they come, so both are pushed, and a tick attaches both.
    pool.park_state().begin_tick();
    let mut first = waiting(&pool, Profile::write());
    let mut second = waiting(&pool, Profile::write());
    tick(&mut scheduler);
    assert_eq!(scheduler.waiting(), 2);
    drop(held);
    tick(&mut scheduler);
    let Poll::Ready(Ok(permit)) = first.poll(&mut cx()) else {
        panic!("granted")
    };
    assert!(permit.queued(), "through a group");
    assert_eq!(
        scheduler.waiting(),
        1,
        "and the second waits, with the scheduler"
    );

    // The first gives the slot up and asks again at once: the second's rank is marked, so it
    // queues behind, before any tick.
    drop(permit);
    let mut again = waiting(&pool, Profile::write());
    assert_eq!(pool.shared().queue.len(), 1, "pushed");
    let ticked = scheduler.tick(Instant::now(), &mut |dispatch| {
        panic!("{dispatch:?}: acquires are not dispatched")
    });
    scheduler.try_park();
    assert_eq!(ticked.dispatched, 1, "the one that waited, counted");
    let Poll::Ready(Ok(permit)) = second.poll(&mut cx()) else {
        panic!("granted, ahead of the one that came after it")
    };
    assert_eq!(
        sole_waiter(&pool),
        again.index(),
        "and the one that came after is all that waits: left in the place"
    );
    assert_eq!(scheduler.waiting(), 0, "never attached");
    assert_eq!(pool.status().queued(), 0, "with nothing marked");

    // From here the slot goes from hand to hand.
    drop(permit);
    tick(&mut scheduler);
    let Poll::Ready(Ok(permit)) = again.poll(&mut cx()) else {
        panic!("handed the slot")
    };
    assert!(!permit.queued(), "with no group");
    let mut next = waiting(&pool, Profile::write());
    assert_eq!(sole_waiter(&pool), next.index(), "wrote itself in");
    drop(permit);
    assert!(!pool.park_state().is_notified(), "handed on, with no tick");
    let Poll::Ready(Ok(permit)) = next.poll(&mut cx()) else {
        panic!("handed the slot")
    };
    drop(permit);
    assert_eq!(pool.status(), crate::status::PoolStatus::new(1));
    assert!(nothing_claimed(&pool));
}

/// The same when the one that waits is the more urgent of the two. It goes, and the mark at
/// its rank, the scheduler's to clear when the pass ends, is no bar to leaving the one that
/// came after it in the sole waiter's place.
#[test]
fn an_acquire_behind_a_more_urgent_one_that_waits_is_left_in_the_place_as_that_one_goes() {
    let critical = Profile::write().with_priority(Priority::Critical);
    let (pool, mut scheduler) = pool(1);
    let held = fast(&pool, Profile::write());
    // Awake as they come, so both are pushed, and a tick attaches both.
    pool.park_state().begin_tick();
    let mut first = waiting(&pool, critical);
    let mut second = waiting(&pool, critical);
    tick(&mut scheduler);
    assert_eq!(scheduler.waiting(), 2);
    drop(held);
    tick(&mut scheduler);
    let Poll::Ready(Ok(permit)) = first.poll(&mut cx()) else {
        panic!("granted")
    };
    assert_eq!(
        scheduler.waiting(),
        1,
        "and the second waits, with the scheduler"
    );

    drop(permit);
    let mut interactive = waiting(&pool, Profile::write());
    assert_eq!(
        pool.shared().queue.len(),
        1,
        "pushed: a more urgent rank is marked"
    );
    tick(&mut scheduler);
    let Poll::Ready(Ok(permit)) = second.poll(&mut cx()) else {
        panic!("granted")
    };
    assert_eq!(
        sole_waiter(&pool),
        interactive.index(),
        "and the interactive one is all that waits: left in the place"
    );
    assert_eq!(scheduler.waiting(), 0, "never attached");
    assert_eq!(pool.status().queued(), 0, "with nothing marked");
    drop(permit);
    tick(&mut scheduler);
    let Poll::Ready(Ok(permit)) = interactive.poll(&mut cx()) else {
        panic!("handed the slot")
    };
    assert!(!permit.queued(), "with no group");
    drop(permit);
    assert_eq!(pool.status(), crate::status::PoolStatus::new(1));
    assert!(nothing_claimed(&pool));
}

/// The one group that waits is tried ahead of an acquire popped behind it only if it is at
/// least as urgent as that acquire. A critical acquire that queues behind an interactive one
/// is attached, and the pass sends it first.
#[test]
fn a_more_urgent_acquire_is_not_passed_by_the_one_group_that_waits() {
    let (pool, mut scheduler) = pool(1);
    let held = fast(&pool, Profile::write());
    // Awake as they come, so both are pushed, and a tick attaches both.
    pool.park_state().begin_tick();
    let mut first = waiting(&pool, Profile::write());
    let mut second = waiting(&pool, Profile::write());
    tick(&mut scheduler);
    assert_eq!(scheduler.waiting(), 2);
    drop(held);
    tick(&mut scheduler);
    let Poll::Ready(Ok(permit)) = first.poll(&mut cx()) else {
        panic!("granted")
    };
    assert_eq!(
        scheduler.waiting(),
        1,
        "and the second waits, with the scheduler"
    );

    let mut critical = waiting(&pool, Profile::write().with_priority(Priority::Critical));
    assert_eq!(pool.shared().queue.len(), 1, "pushed");
    drop(permit);
    tick(&mut scheduler);
    assert!(second.poll(&mut cx()).is_pending(), "by priority");
    let Poll::Ready(Ok(permit)) = critical.poll(&mut cx()) else {
        panic!("granted, ahead of the less urgent one that waited")
    };
    drop(permit);
    tick(&mut scheduler);
    let Poll::Ready(Ok(permit)) = second.poll(&mut cx()) else {
        panic!("granted")
    };
    drop(permit);
    tick(&mut scheduler);
    assert_eq!(pool.status(), crate::status::PoolStatus::new(1));
    assert!(nothing_claimed(&pool));
}

/// And only one group: with two that wait, the pass orders them, and an acquire popped behind
/// them brings neither forward.
#[test]
fn two_groups_that_wait_are_left_to_the_pass_as_an_acquire_is_popped_behind_them() {
    let (pool, mut scheduler) = pool(1);
    let held = fast(&pool, Profile::write());
    // Awake as they come, so both are pushed, and a tick attaches both.
    pool.park_state().begin_tick();
    let mut first = waiting(&pool, Profile::write());
    let mut critical = waiting(&pool, Profile::write().with_priority(Priority::Critical));
    tick(&mut scheduler);
    assert_eq!(scheduler.waiting(), 2);
    let mut third = waiting(&pool, Profile::write());
    assert_eq!(pool.shared().queue.len(), 1, "pushed");
    drop(held);
    tick(&mut scheduler);
    assert!(first.poll(&mut cx()).is_pending(), "by priority");
    assert!(third.poll(&mut cx()).is_pending());
    for acquire in [&mut critical, &mut first, &mut third] {
        let Poll::Ready(Ok(permit)) = acquire.poll(&mut cx()) else {
            panic!("granted, by priority and then as they came")
        };
        drop(permit);
        tick(&mut scheduler);
    }
    assert_eq!(pool.status(), crate::status::PoolStatus::new(1));
    assert!(nothing_claimed(&pool));
}

/// Nor is a batch that lingers to grow sent off early because an acquire was popped behind it:
/// the acquire is attached and goes past it, as anything may, and the batch stays open.
#[test]
fn a_batch_that_lingers_is_not_sent_off_for_an_acquire_popped_behind_it() {
    let (pool, mut scheduler) = pool(1);
    scheduler.policy_mut().batch_linger = Duration::from_secs(60);
    let held = fast(&pool, Profile::write());
    let mut batch = pool.enter(
        Submission::new(Profile::write_batched(), "rows")
            .with_key(9)
            .with_max_batch_size(3),
    );
    assert!(batch.poll(&mut cx()).is_pending(), "no room");
    tick(&mut scheduler);
    assert_eq!(scheduler.waiting(), 1, "the batch, its caller's to run");
    // Awake as the acquire comes, so it is pushed.
    pool.park_state().begin_tick();
    let mut acquire = waiting(&pool, Profile::write());
    assert_eq!(pool.shared().queue.len(), 1);
    drop(held);
    tick(&mut scheduler);
    let Poll::Ready(Ok(permit)) = acquire.poll(&mut cx()) else {
        panic!("granted: the batch lingers")
    };
    assert!(permit.queued(), "attached, one of two");
    assert!(batch.poll(&mut cx()).is_pending(), "still open, to grow");
    assert_eq!(scheduler.waiting(), 1);
}

/// Nor is an exclusive job, which waits for the pool to drain and not for a slot: with a slot
/// free and another held, it is not started beside the holder.
#[test]
fn an_exclusive_job_is_not_sent_off_for_an_acquire_popped_behind_it() {
    let exclusive = Profile::new(
        Access::Exclusive,
        Hold::Long,
        Sharing::Unshared,
        Priority::Interactive,
    );
    let (pool, mut scheduler) = pool(2);
    let held = fast(&pool, Profile::write());
    let other = fast(&pool, Profile::write());
    let mut job = waiting(&pool, exclusive);
    let mut acquire = waiting(&pool, Profile::write());
    assert_eq!(pool.shared().queue.len(), 2, "both pushed");
    drop(held);
    tick(&mut scheduler);
    assert!(
        job.poll(&mut cx()).is_pending(),
        "a slot is held yet: it drains"
    );
    assert!(acquire.poll(&mut cx()).is_pending(), "behind the job");
    drop(other);
    tick(&mut scheduler);
    let Poll::Ready(Ok(permit)) = job.poll(&mut cx()) else {
        panic!("drained")
    };
    assert!(acquire.poll(&mut cx()).is_pending());
    drop(permit);
    tick(&mut scheduler);
    let Poll::Ready(Ok(permit)) = acquire.poll(&mut cx()) else {
        panic!("granted")
    };
    drop(permit);
    tick(&mut scheduler);
    assert_eq!(pool.status(), crate::status::PoolStatus::new(2));
    assert!(nothing_claimed(&pool));
}

/// A waiter is taken by the scheduler ahead of what a tick pops, whatever its rank: the tick
/// that a critical request's push brings attaches the waiter too, and the critical one goes
/// first, as it would have from the rings.
#[test]
fn a_waiter_adopted_beside_more_urgent_work_waits_its_turn_by_priority() {
    let (pool, mut scheduler) = pool(1);
    let held = fast(&pool, Profile::write());
    let mut waiter = waiting(&pool, Profile::write());
    assert_eq!(sole_waiter(&pool), waiter.index());
    let mut critical = waiting(&pool, Profile::write().with_priority(Priority::Critical));
    assert_eq!(pool.shared().queue.len(), 1, "the place is taken: pushed");
    tick(&mut scheduler);
    assert_eq!(sole_waiter(&pool), 0, "adopted");
    assert_eq!(scheduler.waiting(), 2);

    drop(held);
    tick(&mut scheduler);
    assert!(waiter.poll(&mut cx()).is_pending(), "by priority");
    let Poll::Ready(Ok(permit)) = critical.poll(&mut cx()) else {
        panic!("granted")
    };
    drop(permit);
    tick(&mut scheduler);
    let Poll::Ready(Ok(permit)) = waiter.poll(&mut cx()) else {
        panic!("granted")
    };
    drop(permit);
    tick(&mut scheduler);
    assert_eq!(pool.status(), crate::status::PoolStatus::new(1));
    assert!(nothing_claimed(&pool));
}

/// A slot given back is handed on only while the scheduler sleeps with nothing to see. A more
/// urgent acquire pushed since the waiter came has notified it, and which of the two goes first
/// is the scheduler's to say, though no tick has attached either yet: the slot goes back to the
/// pool, and the tick that notification brings grants it by priority.
#[test]
fn a_slot_given_back_is_not_handed_on_past_a_more_urgent_push_the_scheduler_has_yet_to_see() {
    let (pool, mut scheduler) = pool(1);
    let held = fast(&pool, Profile::write());
    let mut waiter = waiting(&pool, Profile::write());
    assert_eq!(sole_waiter(&pool), waiter.index());
    let mut critical = waiting(&pool, Profile::write().with_priority(Priority::Critical));
    assert_eq!(pool.shared().queue.len(), 1, "the place is taken: pushed");
    assert!(
        pool.park_state().is_notified(),
        "and the scheduler notified"
    );

    // No tick yet: the scheduler has seen neither.
    drop(held);
    assert_eq!(pool.status().busy(), 0, "given back, with a slot free");
    assert_eq!(sole_waiter(&pool), waiter.index(), "and not handed on");
    assert!(waiter.poll(&mut cx()).is_pending());

    tick(&mut scheduler);
    assert_eq!(sole_waiter(&pool), 0, "adopted");
    assert!(waiter.poll(&mut cx()).is_pending(), "by priority");
    let Poll::Ready(Ok(permit)) = critical.poll(&mut cx()) else {
        panic!("granted")
    };
    drop(permit);
    tick(&mut scheduler);
    let Poll::Ready(Ok(permit)) = waiter.poll(&mut cx()) else {
        panic!("granted")
    };
    drop(permit);
    tick(&mut scheduler);
    assert_eq!(pool.status(), crate::status::PoolStatus::new(1));
    assert!(nothing_claimed(&pool));
}

/// And one pushed at the waiter's own priority goes behind it, as it came: the slot is not
/// handed on, and the tick takes the waiter first.
#[test]
fn a_slot_given_back_before_the_tick_a_second_waiter_brings_goes_to_the_first() {
    let (pool, mut scheduler) = pool(1);
    let held = fast(&pool, Profile::write());
    let mut first = waiting(&pool, Profile::write());
    assert_eq!(sole_waiter(&pool), first.index());
    let mut second = waiting(&pool, Profile::write());
    assert!(pool.park_state().is_notified());

    drop(held);
    assert_eq!(pool.status().busy(), 0, "given back, with a slot free");
    tick(&mut scheduler);
    assert!(second.poll(&mut cx()).is_pending(), "the first came first");
    let Poll::Ready(Ok(permit)) = first.poll(&mut cx()) else {
        panic!("granted")
    };
    drop(permit);
    tick(&mut scheduler);
    let Poll::Ready(Ok(permit)) = second.poll(&mut cx()) else {
        panic!("granted")
    };
    drop(permit);
    tick(&mut scheduler);
    assert_eq!(pool.status(), crate::status::PoolStatus::new(1));
    assert!(nothing_claimed(&pool));
}

/// With two pushed behind the waiter it is the same: the first of them, attached, is not
/// tried as the second is popped, ahead of the waiter that came before both.
#[test]
fn a_slot_given_back_before_the_tick_two_more_waiters_bring_goes_to_the_first() {
    let (pool, mut scheduler) = pool(1);
    let held = fast(&pool, Profile::write());
    let mut first = waiting(&pool, Profile::write());
    assert_eq!(sole_waiter(&pool), first.index());
    let mut second = waiting(&pool, Profile::write());
    let mut third = waiting(&pool, Profile::write());
    assert_eq!(
        pool.shared().queue.len(),
        2,
        "the place is taken: both pushed"
    );

    drop(held);
    assert_eq!(pool.status().busy(), 0, "given back, with a slot free");
    tick(&mut scheduler);
    assert!(second.poll(&mut cx()).is_pending(), "the first came first");
    assert!(third.poll(&mut cx()).is_pending());
    for acquire in [&mut first, &mut second, &mut third] {
        let Poll::Ready(Ok(permit)) = acquire.poll(&mut cx()) else {
            panic!("granted, in the order they came")
        };
        drop(permit);
        tick(&mut scheduler);
    }
    assert_eq!(pool.status(), crate::status::PoolStatus::new(1));
    assert!(nothing_claimed(&pool));
}

/// A word read from the place claims the waiter that was read, and not one that came since
/// for the same request, of the same priority and weight: its index was claimed again, and
/// the generation in the word moved on. So a look at the pool taken for one waiter is never
/// spent on another.
#[test]
fn a_word_read_before_a_waiter_left_claims_nobody_who_came_after() {
    let (pool, scheduler) = pool(1);
    let shared = pool.shared();
    let held = fast(&pool, Profile::write());
    let first = waiting(&pool, Profile::write());
    let index = first.index();
    // A give-back's read.
    let read = shared.sole_waiter.waiter();
    assert_eq!(SoleWaiter::read(read), (index, Priority::Interactive, 1));
    // The waiter gives up, and another comes for the same index, priority and weight.
    drop(first);
    let second = waiting(&pool, Profile::write());
    assert_eq!(second.index(), index, "the index is claimed again");
    let now = shared.sole_waiter.waiter();
    assert_eq!(SoleWaiter::read(now), SoleWaiter::read(read));
    assert_ne!(now, read, "on another claim of it");
    assert!(
        !shared.sole_waiter.claim(read),
        "the first is gone, whoever waits now"
    );
    assert_eq!(shared.sole_waiter.waiter(), now, "and the second waits on");
    // The scheduler takes the second as the entry its push would have been.
    assert_eq!(
        adopt(&shared.sole_waiter),
        Some((
            index,
            Priority::Interactive,
            shared.requests.get(index).generation()
        ))
    );
    assert_eq!(adopt(&shared.sole_waiter), None, "once");
    assert_eq!(shared.sole_waiter.waiter(), 0);
    drop((held, scheduler, second));
}

/// The fields of the word hold what they are given, whole, with every field full.
#[test]
fn the_waiters_word_keeps_each_field_whole() {
    let cases = [
        (u16::MAX, Priority::Critical, u16::MAX, u16::MAX),
        (1, Priority::BestEffort, 0, 0),
        (0x1234, Priority::Interactive, 0xabcd, 0x8001),
    ];
    for (index, priority, weight, generation) in cases {
        let sole_waiter = SoleWaiter::new();
        let word = SoleWaiter::word(index, priority, weight, generation);
        assert_ne!(word, 0, "never nobody");
        assert!(sole_waiter.publish(word));
        assert!(!sole_waiter.publish(word), "one place");
        assert_eq!(
            SoleWaiter::read(sole_waiter.waiter()),
            (index, priority, weight)
        );
        assert_eq!(adopt(&sole_waiter), Some((index, priority, generation)));
        assert_eq!(sole_waiter.waiter(), 0);
        assert!(!sole_waiter.claim(word), "once");
    }
}

/// A few threads and fewer slots against a driver thread, with interactive and critical
/// acquires, some given up while they wait and some dropped unpolled: a sole waiter, the
/// give-backs that hand it a slot, the tick that adopts it when a second waiter comes, and
/// the callers that go away under all three. Never more holders than slots, nobody left
/// waiting, and nothing left anywhere at the end: no slot, no request, no waiter's word.
fn callers_that_wait_as_sole_waiter_and_give_up(
    slots: u16,
    callers: usize,
    spin: Option<Duration>,
) {
    use std::{
        sync::atomic::AtomicBool,
        thread,
    };

    let (pool, scheduler) = Pool::<Req, Res>::new(slots, 64, Policy::for_slots(slots));
    let handle = crate::driver::spawn(pool.clone(), scheduler, |_| unreachable!());
    // A waiter comes to the place only while the driver's thread sleeps, and a thread that
    // spins between ticks seldom does under callers in a loop.
    if let Some(spin) = spin {
        handle.spin_up_to(spin);
    }
    let holding = AtomicUsize::new(0);
    let peak = AtomicUsize::new(0);
    let handed = AtomicUsize::new(0);
    let granted = AtomicUsize::new(0);
    let failed = AtomicBool::new(false);
    thread::scope(|scope| {
        for caller in 0..callers {
            let (pool, holding, peak, handed, granted, failed) =
                (&pool, &holding, &peak, &handed, &granted, &failed);
            scope.spawn(move || {
                struct Unpark(thread::Thread);
                impl Wake for Unpark {
                    fn wake(self: Arc<Self>) {
                        self.0.unpark();
                    }
                }
                let waker = Waker::from(Arc::new(Unpark(thread::current())));
                let mut cx = Context::from_waker(&waker);
                let profile = if caller % 3 == 2 {
                    Profile::read().with_priority(Priority::Critical)
                } else {
                    Profile::write()
                };
                let rounds = if cfg!(miri) { 30 } else { 4_000 };
                for round in 0..rounds {
                    if failed.load(Ordering::Relaxed) {
                        return;
                    }
                    let mut acquire = pool.acquire(profile);
                    let waited = acquire.index() != 0;
                    match (round + caller) % 11 {
                        // Dropped before it was ever polled.
                        3 => continue,
                        // Polled once, and given up if that was not enough.
                        7 => {
                            if let Poll::Ready(permit) = acquire.poll(&mut cx) {
                                drop(permit.expect("nothing here is rejected"));
                            }
                            continue;
                        }
                        _ => {}
                    }
                    // Longer under Miri, whose clock moves with the code that runs; see
                    // `owned_permits_cross_threads_and_never_hold_more_than_the_slots`.
                    let patience = if cfg!(miri) { 600 } else { 20 };
                    let deadline = Instant::now() + Duration::from_secs(patience);
                    let permit = loop {
                        if let Poll::Ready(permit) = acquire.poll(&mut cx) {
                            break permit.expect("nothing here is rejected");
                        }
                        if Instant::now() >= deadline {
                            failed.store(true, Ordering::Relaxed);
                            panic!("an acquire was never granted: {:?}", pool.status());
                        }
                        thread::park_timeout(Duration::from_millis(1));
                    };
                    if permit.queued() {
                        granted.fetch_add(1, Ordering::Relaxed);
                    } else if waited {
                        handed.fetch_add(1, Ordering::Relaxed);
                    }
                    let now = holding.fetch_add(1, Ordering::AcqRel) + 1;
                    peak.fetch_max(now, Ordering::AcqRel);
                    if round % 5 == 0 {
                        thread::yield_now();
                    }
                    holding.fetch_sub(1, Ordering::AcqRel);
                    drop(permit);
                }
            });
        }
    });
    // Quiet first, as the other stress test waits: a caller completes a granted permit after
    // its last poll, and the driver retires it on a tick after that.
    let deadline = Instant::now() + Duration::from_secs(if cfg!(miri) { 600 } else { 30 });
    while pool.status() != crate::status::PoolStatus::new(slots)
        || (1..=64).any(|index| pool.shared().requests.is_claimed(index))
    {
        assert!(
            Instant::now() < deadline,
            "never settled: {:?}, waiter {:#x}",
            pool.status(),
            pool.shared().sole_waiter.waiter()
        );
        thread::sleep(Duration::from_millis(1));
    }
    handle.stop();
    handle.join().unwrap();
    assert!(
        peak.load(Ordering::Acquire) <= usize::from(slots),
        "never over"
    );
    assert_eq!(
        pool.shared().sole_waiter.waiter(),
        0,
        "nobody left waiting as the sole waiter"
    );
    assert!((1..=slots).all(|slot| !pool.shared().slots.is_claimed(slot)));
    // Not asserted, since it depends on the machine, but both ways to a slot were taken.
    eprintln!(
        "{callers} callers, {slots} slots, spin {spin:?}: handed on {}, granted by the \
         scheduler {}",
        handed.load(Ordering::Relaxed),
        granted.load(Ordering::Relaxed)
    );
}

#[test]
fn two_callers_and_one_slot_wait_as_sole_waiter_and_give_up() {
    callers_that_wait_as_sole_waiter_and_give_up(1, 2, Some(Duration::ZERO));
}

#[test]
fn three_callers_and_one_slot_wait_as_sole_waiter_and_give_up() {
    callers_that_wait_as_sole_waiter_and_give_up(1, 3, Some(Duration::ZERO));
}

#[test]
fn five_callers_and_two_slots_wait_as_sole_waiter_and_give_up() {
    callers_that_wait_as_sole_waiter_and_give_up(2, 5, Some(Duration::ZERO));
}

#[test]
fn two_callers_and_one_slot_wait_as_sole_waiter_and_give_up_beside_a_thread_that_spins() {
    callers_that_wait_as_sole_waiter_and_give_up(1, 2, None);
}

/// A flight is moved up, for a more urgent request the scheduler joined to it, before its leader
/// has come to rest where it waits as the sole waiter, so the tick that moved it up found nobody
/// there to attach. The leader finds its word moved up once it is there, and notifies the
/// scheduler; and the tick the notification brings attaches it to a group at that priority.
#[test]
fn a_leader_that_comes_to_rest_under_a_flight_moved_up_notifies_the_scheduler_to_be_attached() {
    let (pool, mut scheduler) = pool(1);
    let shared = pool.shared();
    let held = fast(&pool, Profile::write());
    let profile = Profile::read();
    // A request as `enter` makes one, at the point its flight says that it waits.
    let index = shared.requests.claim().unwrap();
    shared
        .requests
        .get(index)
        .reset_as(&Submission::new(profile, ()).with_key(7), 0, true);
    assert!(shared.flights.claim(7, index).is_ok());
    shared.flights.wait(7, profile.priority().index() as u8);
    shared.requests.get(index).grant().wait_flight();
    // The scheduler, meanwhile.
    let seen = shared.flights.reserve(7);
    assert!(
        shared
            .flights
            .raise(7, seen, Priority::Critical.index() as u8)
    );
    shared.flights.unreserve(7);

    assert_eq!(
        wait_alone_or_finish(shared, index, profile, 7, 1, false, Instant::now),
        Ok(())
    );
    assert_eq!(sole_waiter(&pool), index, "it waits as the sole waiter");
    assert!(
        pool.park_state().is_notified(),
        "and notified the scheduler"
    );
    tick(&mut scheduler);
    assert_eq!(
        sole_waiter(&pool),
        0,
        "attached, at the priority its word says"
    );
    assert_eq!(pool.status().queued(), queued_bit(Priority::Critical));

    drop(held);
    tick(&mut scheduler);
    let dispatch = shared
        .requests
        .get(index)
        .grant()
        .granted(index)
        .expect("it leads");
    end_direct(shared, &dispatch, false, false, Notifier::RunsOn);
    assert!(shared.flights.look(7).free());
    tick(&mut scheduler);
    assert!(nothing_claimed(&pool));
    assert_eq!(pool.status(), crate::status::PoolStatus::new(1));
}
