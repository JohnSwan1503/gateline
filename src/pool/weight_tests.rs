//! Weight: what a trip takes its slot with and gives back, the marks a policy holds the weight in
//! flight to, and the cap a batch is held to by what it carries.

use std::{
    task::Waker,
    time::Duration,
};

use super::*;
use crate::{
    enter::{
        Entering,
        Turn,
    },
    lease::Lease,
    ledger::{
        Limit,
        queued_bit,
    },
    profile::{
        Effect,
        Hold,
        Profile,
        Sharing,
        Urgency,
    },
    request::Role,
    scheduler::still,
};

type P = &'static str;
type A = u32;

/// Four slots, every urgency free to hold all of them, and each urgency's weight mark as given,
/// by its index.
fn marked(weights: [u32; 4]) -> (Pool<P, A>, Scheduler<P, A>) {
    let policy = Policy {
        limits: [4; 4],
        weights,
        ..Policy::for_slots(4)
    };
    Pool::new(4, 32, policy)
}

/// A pass by a clock that stands still: a rider is in its window however long the test took.
fn pass(scheduler: &mut Scheduler<P, A>) -> Vec<Departure> {
    let mut departures = Vec::new();
    scheduler.pass(still(), &mut |departure| departures.push(departure));
    departures
}

fn cx() -> Context<'static> {
    Context::from_waker(Waker::noop())
}

fn work(weight: u16) -> Submission<P> {
    Submission::new(Profile::write(), "work").weighing(weight)
}

fn at(urgency: Urgency) -> Profile {
    Profile::write().with_urgency(urgency)
}

/// A lease the fast path took at once.
fn fast(pool: &Pool<P, A>, profile: Profile, weight: u16) -> Lease<'_, P, A> {
    match pool
        .lease_weighing(profile, weight)
        .expect("room in the arena")
        .poll(&mut cx())
    {
        Poll::Ready(Some(lease)) => {
            assert!(!lease.queued(), "the fast path took it");
            lease
        }
        other => panic!("{other:?}"),
    }
}

/// A lease request the fast path turned to the scheduler.
fn queued(pool: &Pool<P, A>, profile: Profile, weight: u16) -> Leasing<'_, P, A> {
    let mut leasing = pool
        .lease_weighing(profile, weight)
        .expect("room in the arena");
    assert_ne!(leasing.index(), 0, "sent to the scheduler");
    assert!(leasing.poll(&mut cx()).is_pending(), "waiting for a grant");
    leasing
}

fn granted<'a>(leasing: &mut Leasing<'a, P, A>) -> Lease<'a, P, A> {
    match leasing.poll(&mut cx()) {
        Poll::Ready(Some(lease)) => lease,
        other => panic!("{other:?}"),
    }
}

#[test]
fn a_trip_takes_its_slot_with_its_weight_and_gives_both_back() {
    let (pool, mut scheduler) = marked([u32::MAX; 4]);
    let _light = pool.submit(work(1)).unwrap();
    let _heavy = pool.submit(work(40)).unwrap();
    let _none = pool.submit(work(0)).unwrap();
    let departures = pass(&mut scheduler);
    assert_eq!(departures.len(), 3);
    let ledger = pool.ledger();
    assert_eq!((ledger.busy(), ledger.weight()), (3, 41));
    pool.complete(&departures[1]);
    let ledger = pool.ledger();
    assert_eq!((ledger.busy(), ledger.weight()), (2, 1), "the heavy one's");
    pool.complete(&departures[0]);
    pool.complete(&departures[2]);
    pass(&mut scheduler);
    assert_eq!(pool.ledger(), Ledger::new(4));
}

#[test]
fn work_waits_while_the_weight_in_flight_is_at_its_mark_and_goes_when_it_is_under() {
    let (pool, mut scheduler) = marked([10; 4]);
    let _a = pool.submit(work(6)).unwrap();
    let _b = pool.submit(work(6)).unwrap();
    let c = pool.submit(work(1)).unwrap();
    let departures = pass(&mut scheduler);
    assert_eq!(
        departures.len(),
        2,
        "six in flight is under the mark, so the second goes whole; twelve is not"
    );
    let ledger = pool.ledger();
    assert_eq!((ledger.busy(), ledger.weight()), (2, 12));
    assert_eq!(
        ledger.queued(),
        queued_bit(Urgency::Interactive),
        "the third waits, with two slots free, and its rank is marked"
    );
    assert_eq!(c.state(), State::Seated);
    assert!(scheduler.park());

    // The completion that brings the weight under the mark is the one the scheduler hears of.
    pool.complete(&departures[0]);
    assert_eq!(pool.ledger().weight(), 6);
    let departures = pass(&mut scheduler);
    assert_eq!(departures.len(), 1);
    assert_eq!(departures[0].leader, c.index());
    assert_eq!(pool.ledger().weight(), 7);
    assert_eq!(pool.ledger().queued(), 0, "nothing waits");
}

#[test]
fn each_urgency_goes_by_its_own_mark() {
    // Deferred work goes while less than five is in flight, interactive while less than twenty,
    // critical whatever is, and opportunistic work never.
    let (pool, mut scheduler) = marked([0, 5, 20, u32::MAX]);
    let _held = pool.submit(work(6)).unwrap();
    assert_eq!(pass(&mut scheduler).len(), 1);
    let deferred = pool
        .submit(Submission::new(at(Urgency::Deferred), "work"))
        .unwrap();
    let mut shed = pool
        .submit(Submission::new(at(Urgency::Opportunistic), "work"))
        .unwrap();
    let interactive = pool.submit(work(30)).unwrap();
    let departures = pass(&mut scheduler);
    assert_eq!(departures.len(), 1);
    assert_eq!(
        departures[0].leader,
        interactive.index(),
        "six in flight is under interactive work's mark, and over deferred work's"
    );
    assert_eq!(deferred.state(), State::Seated, "deferred work waits");
    assert!(
        matches!(shed.poll(&mut cx()), Poll::Ready(Outcome::Refused)),
        "opportunistic work at its mark is turned away, as with no slot"
    );
    assert_eq!(pool.ledger().weight(), 36);
    assert_eq!(pool.ledger().queued(), queued_bit(Urgency::Deferred));

    // Thirty-six is over interactive work's mark too. Critical work has none.
    let next = pool.submit(work(1)).unwrap();
    let critical = pool
        .submit(Submission::new(at(Urgency::Critical), "work").weighing(u16::MAX))
        .unwrap();
    let departures = pass(&mut scheduler);
    assert_eq!(departures.len(), 1);
    assert_eq!(departures[0].leader, critical.index());
    assert_eq!(next.state(), State::Seated);
    assert_eq!(pool.ledger().weight(), 36 + u32::from(u16::MAX));
    assert_eq!(
        pool.ledger().queued(),
        queued_bit(Urgency::Deferred) | queued_bit(Urgency::Interactive)
    );
}

#[test]
fn a_give_back_rings_only_when_it_brings_the_weight_under_a_waiting_ranks_mark() {
    // Deferred work goes while less than five is in flight. Nine is, in three interactive
    // leases, with a slot free.
    let (pool, mut scheduler) = marked([u32::MAX, 5, u32::MAX, u32::MAX]);
    let four = fast(&pool, Profile::write(), 4);
    let three = fast(&pool, Profile::write(), 3);
    let two = fast(&pool, Profile::write(), 2);
    assert_eq!(pool.ledger().weight(), 9);
    let mut deferred = queued(&pool, at(Urgency::Deferred), 1);
    assert!(pass(&mut scheduler).is_empty());
    assert_eq!(pool.ledger().queued(), queued_bit(Urgency::Deferred));
    assert!(scheduler.park());

    drop(two);
    assert!(
        !pool.bell().is_rung(),
        "seven in flight: nothing deferred work can use"
    );
    // An interactive lease is not held back by the mark below it, nor by deferred work's weight
    // mark; its give-back leaves seven again.
    drop(fast(&pool, Profile::write(), 50));
    assert!(!pool.bell().is_rung());
    drop(three);
    assert!(pool.bell().is_rung(), "four in flight: under the mark");
    pass(&mut scheduler);
    let lease = granted(&mut deferred);
    assert!(lease.queued());
    assert_eq!(pool.ledger().weight(), 5);
    drop((lease, four));
    pass(&mut scheduler);
    assert_eq!(pool.ledger(), Ledger::new(4));
}

#[test]
fn a_lease_the_scheduler_grants_gives_back_the_weight_it_asked_with() {
    let (pool, mut scheduler) = marked([10; 4]);
    let held = fast(&pool, Profile::write(), 10);
    let mut waiting = queued(&pool, Profile::write(), 7);
    assert!(pass(&mut scheduler).is_empty());
    drop(held);
    pass(&mut scheduler);
    let lease = granted(&mut waiting);
    assert_eq!(pool.ledger().weight(), 7, "the weight its request carried");
    drop(lease);
    assert_eq!(pool.ledger().weight(), 0);

    // One given up after its grant gives it back too, by whoever completes the grant.
    let held = fast(&pool, Profile::write(), 10);
    let waiting = queued(&pool, Profile::write(), 7);
    drop(held);
    pass(&mut scheduler);
    assert_eq!(pool.ledger().weight(), 7, "granted, and not yet taken");
    drop(waiting);
    assert_eq!(pool.ledger().weight(), 0);
    pass(&mut scheduler);
    assert_eq!(pool.ledger(), Ledger::new(4));
}

#[test]
fn a_fast_path_turned_away_by_the_weight_leaves_none_behind() {
    let (pool, mut scheduler) = marked([10; 4]);
    let held = fast(&pool, Profile::write(), 10);
    let waiting = queued(&pool, Profile::write(), 300);
    assert_eq!(
        (pool.ledger().busy(), pool.ledger().weight()),
        (1, 10),
        "its add undone, weight and all"
    );
    drop(waiting);
    drop(held);
    pass(&mut scheduler);
    assert_eq!(pool.ledger(), Ledger::new(4));
}

#[test]
fn a_batch_weighs_what_its_members_do_and_riders_weigh_nothing() {
    let (pool, mut scheduler) = marked([u32::MAX; 4]);
    let write = Submission::new(Profile::write_batched(), "work").keyed(9);
    let _batch: Vec<_> = [3, 4, 5]
        .into_iter()
        .map(|weight| pool.submit(write.weighing(weight)).unwrap())
        .collect();
    let read = Submission::new(Profile::read(), "work")
        .keyed(7)
        .weighing(6);
    let _riders: Vec<_> = (0..3).map(|_| pool.submit(read).unwrap()).collect();
    let departures = pass(&mut scheduler);
    assert_eq!(departures.len(), 2);
    assert_eq!(pool.members(&departures[0]).count(), 3);
    assert_eq!(pool.trip(departures[0].trip).weight(), 12, "3 + 4 + 5");
    assert_eq!(pool.members(&departures[1]).count(), 3);
    assert_eq!(
        pool.trip(departures[1].trip).weight(),
        6,
        "the leader's: no work is done for a rider"
    );
    assert_eq!(pool.ledger().weight(), 18);

    // A rider that joins in flight changes nothing the completion gives back.
    let _late = pool.submit(read).unwrap();
    assert!(pass(&mut scheduler).is_empty());
    assert_eq!(pool.trip(departures[1].trip).tickets(), 4, "it joined");
    assert_eq!(pool.ledger().weight(), 18);
    pool.complete(&departures[1]);
    assert_eq!(pool.ledger().weight(), 12);
    pool.complete(&departures[0]);
    pass(&mut scheduler);
    assert_eq!(pool.ledger(), Ledger::new(4));
}

#[test]
fn a_batch_grows_to_the_least_weight_any_member_will_carry() {
    let (pool, mut scheduler) = marked([u32::MAX; 4]);
    let write = Submission::new(Profile::write_batched(), "work").keyed(9);
    let tickets: Vec<_> = [
        write.weighing(4),
        write.weighing(4).carrying_at_most(10),
        // Would make twelve: over what the second member will carry. It leads the next trip.
        write.weighing(4),
        write.weighing(4),
        // Heavier than its own cap: it travels with nothing else.
        write.weighing(9).carrying_at_most(5),
        write.weighing(1),
    ]
    .into_iter()
    .map(|submission| pool.submit(submission).unwrap())
    .collect();
    let departures = pass(&mut scheduler);
    let trips: Vec<(usize, u16)> = departures
        .iter()
        .map(|departure| {
            (
                pool.members(departure).count(),
                pool.trip(departure.trip).weight(),
            )
        })
        .collect();
    assert_eq!(trips, [(2, 8), (2, 8), (1, 9), (1, 1)]);
    let roles: Vec<Role> = tickets
        .iter()
        .map(|ticket| ticket.request().role())
        .collect();
    assert_eq!(
        roles,
        [
            Role::Leader,
            Role::Member,
            Role::Leader,
            Role::Member,
            Role::Leader,
            Role::Leader
        ]
    );
    assert_eq!(pool.ledger().weight(), 26);
}

/// The weight lane of a trip is sixteen bits, and a batch stops short of it: before, two
/// members of forty thousand carried into the slot lane beside it.
#[test]
fn a_batch_never_outgrows_its_weight_lane() {
    let (pool, mut scheduler) = marked([u32::MAX; 4]);
    let write = Submission::new(Profile::write_batched(), "work").keyed(9);
    let _tickets: Vec<_> = [40_000, 25_535, 1, u16::MAX]
        .into_iter()
        .map(|weight| pool.submit(write.weighing(weight)).unwrap())
        .collect();
    let departures = pass(&mut scheduler);
    let weights: Vec<u16> = departures
        .iter()
        .map(|departure| pool.trip(departure.trip).weight())
        .collect();
    assert_eq!(
        weights,
        [u16::MAX, 1, u16::MAX],
        "full to the unit, and no further"
    );
    for departure in &departures {
        assert_eq!(pool.trip(departure.trip).slot(), departure.slot);
        pool.complete(departure);
    }
    pass(&mut scheduler);
    assert_eq!(pool.ledger(), Ledger::new(4));
}

#[test]
fn a_batch_full_by_weight_is_not_held_back_to_grow() {
    let (pool, mut scheduler) = marked([u32::MAX; 4]);
    scheduler.policy_mut().batch_hold = Duration::from_secs(1);
    let write = Submission::new(Profile::write_batched(), "work");
    let full = pool
        .submit(write.keyed(1).weighing(8).carrying_at_most(8))
        .unwrap();
    let room = pool
        .submit(write.keyed(2).weighing(7).carrying_at_most(8))
        .unwrap();
    let departures = pass(&mut scheduler);
    assert_eq!(
        departures.len(),
        1,
        "nothing more would fit: it goes at once"
    );
    assert_eq!(departures[0].leader, full.index());
    assert_eq!(room.state(), State::Seated, "room for one more unit: held");
}

#[test]
fn what_passes_a_fence_and_the_job_behind_it_move_no_weight() {
    let (pool, mut scheduler) = marked([10; 4]);
    let _held = pool.submit(work(3)).unwrap();
    let before = pass(&mut scheduler);
    let exclusive = Profile::new(
        Effect::Exclusive,
        Hold::Brief,
        Sharing::Singular,
        Urgency::Interactive,
    );
    let _job = pool
        .submit(Submission::new(exclusive, "job").weighing(500))
        .unwrap();
    assert!(
        pass(&mut scheduler).is_empty(),
        "the fence is up, and drains"
    );
    let _probe = pool
        .submit(Submission::new(at(Urgency::Critical), "probe").weighing(700))
        .unwrap();
    let passing = pass(&mut scheduler);
    assert_eq!(passing.len(), 1, "the probe passes the fence");
    assert!(passing[0].passing);
    assert_eq!(pool.ledger().weight(), 3, "unweighed");
    pool.complete(&passing[0]);
    assert_eq!(pool.ledger().weight(), 3);
    pool.complete(&before[0]);
    assert_eq!(pool.ledger().weight(), 0);
    let job = pass(&mut scheduler);
    assert_eq!(job.len(), 1);
    assert!(job[0].exclusive);
    assert_eq!(
        pool.ledger().weight(),
        0,
        "the fence is its hold on the pool"
    );
    pool.complete(&job[0]);
    pass(&mut scheduler);
    assert_eq!(pool.ledger(), Ledger::new(4));
}

#[test]
fn work_a_caller_leads_is_weighed_as_it_is_for_a_runner() {
    let (pool, mut scheduler) = marked([10; 4]);
    fn poll<'a>(entering: &mut Entering<'a, P, A>) -> Option<crate::enter::Lead<'a, P, A>> {
        match entering.poll(&mut cx()) {
            Poll::Ready(Turn::Lead(lead)) => Some(lead),
            _ => None,
        }
    }
    let write = Submission::new(Profile::write_batched(), "work").keyed(9);
    let mut a = pool.enter(write.weighing(6)).unwrap();
    let mut b = pool.enter(write.weighing(5)).unwrap();
    let mut c = pool.enter(work(1)).unwrap();
    pass(&mut scheduler);
    let lead = poll(&mut a).expect("the first leads the batch");
    assert_eq!(lead.members().count(), 2);
    assert_eq!(pool.ledger().weight(), 11);
    assert!(poll(&mut b).is_none(), "aboard, and not leading");
    assert!(poll(&mut c).is_none(), "over the mark: it waits");
    lead.finish();
    assert_eq!(pool.ledger().weight(), 0);
    pass(&mut scheduler);
    let lead = poll(&mut c).expect("and goes once the batch is done");
    assert_eq!(pool.ledger().weight(), 1);
    lead.finish();
    pass(&mut scheduler);
    drop((a, b, c));
    assert_eq!(pool.ledger(), Ledger::new(4));
}

#[test]
fn new_marks_reach_leases_at_the_next_pass() {
    let (pool, mut scheduler) = marked([10; 4]);
    let held = fast(&pool, Profile::write(), 10);
    let mut waiting = queued(&pool, Profile::write(), 1);
    assert!(pass(&mut scheduler).is_empty());
    scheduler.policy_mut().weights = [u32::MAX; 4];
    assert_eq!(
        scheduler.policy().limit(Urgency::Interactive),
        Limit::slots(4)
    );
    pass(&mut scheduler);
    let lease = granted(&mut waiting);
    assert_eq!(pool.ledger().weight(), 11);
    drop(fast(&pool, Profile::write(), 1));
    drop((lease, held));
    pass(&mut scheduler);
    assert_eq!(pool.ledger(), Ledger::new(4));
}
