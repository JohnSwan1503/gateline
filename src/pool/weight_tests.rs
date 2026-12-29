//! Weight: what a group takes its slot with and gives back, the weight limits a policy holds the
//! weight in flight to, and the cap a batch is held to by what it carries.

use core::task::{
    Context,
    Poll,
};
use std::{
    task::Waker,
    time::Duration,
};

use super::*;
use crate::{
    acquire::{
        Acquire,
        Permit,
    },
    enter::{
        Enter,
        Entered,
    },
    node::Submission,
    policy::Policy,
    profile::{
        Access,
        Hold,
        Priority,
        Profile,
        Sharing,
    },
    request::{
        Role,
        State,
    },
    scheduler::{
        Dispatch,
        Scheduler,
        still,
    },
    status::{
        Limit,
        PoolStatus,
        queued_bit,
    },
};

type Req = &'static str;
type Res = u32;

/// Four slots, every priority free to hold all of them, and each priority's weight limit as
/// given, by its index.
fn with_weight_limits(weights: [u32; 4]) -> (Pool<Req, Res>, Scheduler<Req, Res>) {
    let policy = Policy {
        slot_limits: [4; 4],
        weight_limits: weights,
        ..Policy::for_slots(4)
    };
    Pool::new(4, 32, policy)
}

/// A tick by a clock that stands still: a follower is in its window however long the test took.
fn tick(scheduler: &mut Scheduler<Req, Res>) -> Vec<Dispatch> {
    let mut dispatches = Vec::new();
    scheduler.tick(still(), &mut |dispatch| dispatches.push(dispatch));
    dispatches
}

fn cx() -> Context<'static> {
    Context::from_waker(Waker::noop())
}

fn work(weight: u16) -> Submission<Req> {
    Submission::new(Profile::write(), "work").with_weight(weight)
}

fn at(priority: Priority) -> Profile {
    Profile::write().with_priority(priority)
}

/// A permit the fast path took at once.
fn fast(pool: &Pool<Req, Res>, profile: Profile, weight: u16) -> Permit<'_, Req, Res> {
    match pool.acquire_weighted(profile, weight).poll(&mut cx()) {
        Poll::Ready(Ok(permit)) => {
            assert!(!permit.queued(), "the fast path took it");
            permit
        }
        other => panic!("{other:?}"),
    }
}

/// An acquire the fast path turned to the scheduler.
fn queued(pool: &Pool<Req, Res>, profile: Profile, weight: u16) -> Acquire<'_, Req, Res> {
    let mut acquire = pool.acquire_weighted(profile, weight);
    assert_ne!(acquire.index(), 0, "sent to the scheduler");
    assert!(acquire.poll(&mut cx()).is_pending(), "waiting for a grant");
    acquire
}

fn granted<'a>(acquire: &mut Acquire<'a, Req, Res>) -> Permit<'a, Req, Res> {
    match acquire.poll(&mut cx()) {
        Poll::Ready(Ok(permit)) => permit,
        other => panic!("{other:?}"),
    }
}

#[test]
fn a_group_takes_its_slot_with_its_weight_and_gives_both_back() {
    let (pool, mut scheduler) = with_weight_limits([u32::MAX; 4]);
    let _light = pool.submit(work(1));
    let _heavy = pool.submit(work(40));
    let _none = pool.submit(work(0));
    let dispatches = tick(&mut scheduler);
    assert_eq!(dispatches.len(), 3);
    let status = pool.status();
    assert_eq!((status.busy(), status.weight()), (3, 41));
    pool.complete(&dispatches[1]);
    let status = pool.status();
    assert_eq!((status.busy(), status.weight()), (2, 1), "the heavy one's");
    pool.complete(&dispatches[0]);
    pool.complete(&dispatches[2]);
    tick(&mut scheduler);
    assert_eq!(pool.status(), PoolStatus::new(4));
}

#[test]
fn work_waits_while_the_weight_in_flight_is_at_its_weight_limit_and_goes_when_it_is_under() {
    let (pool, mut scheduler) = with_weight_limits([10; 4]);
    let _a = pool.submit(work(6));
    let _b = pool.submit(work(6));
    let c = pool.submit(work(1));
    let dispatches = tick(&mut scheduler);
    assert_eq!(
        dispatches.len(),
        2,
        "six in flight is under the weight limit, so the second goes whole; twelve is not"
    );
    let status = pool.status();
    assert_eq!((status.busy(), status.weight()), (2, 12));
    assert_eq!(
        status.queued(),
        queued_bit(Priority::Interactive),
        "the third waits, with two slots free, and its rank is marked"
    );
    assert_eq!(c.state(), State::Scheduled);
    assert!(scheduler.try_park());

    // The completion that brings the weight under the weight limit is the one the scheduler
    // hears of.
    pool.complete(&dispatches[0]);
    assert_eq!(pool.status().weight(), 6);
    let dispatches = tick(&mut scheduler);
    assert_eq!(dispatches.len(), 1);
    assert_eq!(dispatches[0].leader, c.index());
    assert_eq!(pool.status().weight(), 7);
    assert_eq!(pool.status().queued(), 0, "nothing waits");
}

#[test]
fn each_priority_goes_by_its_own_weight_limit() {
    // Background work goes while less than five is in flight, interactive while less than twenty,
    // critical whatever is, and best-effort work never.
    let (pool, mut scheduler) = with_weight_limits([0, 5, 20, u32::MAX]);
    let _held = pool.submit(work(6));
    assert_eq!(tick(&mut scheduler).len(), 1);
    let background = pool.submit(Submission::new(at(Priority::Background), "work"));
    let mut shed = pool.submit(Submission::new(at(Priority::BestEffort), "work"));
    let interactive = pool.submit(work(30));
    let dispatches = tick(&mut scheduler);
    assert_eq!(dispatches.len(), 1);
    assert_eq!(
        dispatches[0].leader,
        interactive.index(),
        "six in flight is under interactive work's weight limit, and over background work's"
    );
    assert_eq!(
        background.state(),
        State::Scheduled,
        "background work waits"
    );
    assert!(
        matches!(shed.poll(&mut cx()), Poll::Ready(Outcome::Rejected)),
        "best-effort work at its weight limit is rejected, as with no slot"
    );
    assert_eq!(pool.status().weight(), 36);
    assert_eq!(pool.status().queued(), queued_bit(Priority::Background));

    // Thirty-six is over interactive work's weight limit too. Critical work has none.
    let next = pool.submit(work(1));
    let critical =
        pool.submit(Submission::new(at(Priority::Critical), "work").with_weight(u16::MAX));
    let dispatches = tick(&mut scheduler);
    assert_eq!(dispatches.len(), 1);
    assert_eq!(dispatches[0].leader, critical.index());
    assert_eq!(next.state(), State::Scheduled);
    assert_eq!(pool.status().weight(), 36 + u32::from(u16::MAX));
    assert_eq!(
        pool.status().queued(),
        queued_bit(Priority::Background) | queued_bit(Priority::Interactive)
    );
}

#[test]
fn a_give_back_notifies_the_scheduler_only_when_it_brings_a_waiting_rank_under_its_weight_limit() {
    // Background work goes while less than five is in flight. Nine is, in three interactive
    // permits, with a slot free.
    let (pool, mut scheduler) = with_weight_limits([u32::MAX, 5, u32::MAX, u32::MAX]);
    let four = fast(&pool, Profile::write(), 4);
    let three = fast(&pool, Profile::write(), 3);
    let two = fast(&pool, Profile::write(), 2);
    assert_eq!(pool.status().weight(), 9);
    let mut background = queued(&pool, at(Priority::Background), 1);
    assert!(tick(&mut scheduler).is_empty());
    assert_eq!(pool.status().queued(), queued_bit(Priority::Background));
    assert!(scheduler.try_park());

    drop(two);
    assert!(
        !pool.park_state().is_notified(),
        "seven in flight: nothing background work can use"
    );
    // An interactive acquire is not held back by the mark below it, nor by background work's weight
    // limit; its give-back leaves seven again.
    drop(fast(&pool, Profile::write(), 50));
    assert!(!pool.park_state().is_notified());
    drop(three);
    assert!(
        pool.park_state().is_notified(),
        "four in flight: under the weight limit"
    );
    tick(&mut scheduler);
    let permit = granted(&mut background);
    assert!(permit.queued());
    assert_eq!(pool.status().weight(), 5);
    drop((permit, four));
    tick(&mut scheduler);
    assert_eq!(pool.status(), PoolStatus::new(4));
}

#[test]
fn an_acquire_the_scheduler_grants_gives_back_the_weight_it_asked_with() {
    let (pool, mut scheduler) = with_weight_limits([10; 4]);
    let held = fast(&pool, Profile::write(), 10);
    let mut waiting = queued(&pool, Profile::write(), 7);
    assert!(tick(&mut scheduler).is_empty());
    drop(held);
    tick(&mut scheduler);
    let permit = granted(&mut waiting);
    assert_eq!(pool.status().weight(), 7, "the weight its request carried");
    drop(permit);
    assert_eq!(pool.status().weight(), 0);

    // One given up after its grant gives it back too, by whoever completes the grant.
    let held = fast(&pool, Profile::write(), 10);
    let waiting = queued(&pool, Profile::write(), 7);
    drop(held);
    tick(&mut scheduler);
    assert_eq!(pool.status().weight(), 7, "granted, and not yet taken");
    drop(waiting);
    assert_eq!(pool.status().weight(), 0);
    tick(&mut scheduler);
    assert_eq!(pool.status(), PoolStatus::new(4));
}

#[test]
fn a_fast_path_rejected_by_the_weight_leaves_none_behind() {
    let (pool, mut scheduler) = with_weight_limits([10; 4]);
    let held = fast(&pool, Profile::write(), 10);
    let waiting = queued(&pool, Profile::write(), 300);
    assert_eq!(
        (pool.status().busy(), pool.status().weight()),
        (1, 10),
        "its add undone, weight and all"
    );
    drop(waiting);
    drop(held);
    tick(&mut scheduler);
    assert_eq!(pool.status(), PoolStatus::new(4));
}

#[test]
fn a_batch_weighs_what_its_members_do_and_followers_weigh_nothing() {
    let (pool, mut scheduler) = with_weight_limits([u32::MAX; 4]);
    let write = Submission::new(Profile::write_batched(), "work").with_key(9);
    let _batch: Vec<_> = [3, 4, 5]
        .into_iter()
        .map(|weight| pool.submit(write.with_weight(weight)))
        .collect();
    let read = Submission::new(Profile::read(), "work")
        .with_key(7)
        .with_weight(6);
    let _followers: Vec<_> = (0..3).map(|_| pool.submit(read)).collect();
    let dispatches = tick(&mut scheduler);
    assert_eq!(dispatches.len(), 2);
    assert_eq!(pool.members(&dispatches[0]).count(), 3);
    assert_eq!(pool.group(dispatches[0].group).weight(), 12, "3 + 4 + 5");
    assert_eq!(pool.members(&dispatches[1]).count(), 3);
    assert_eq!(
        pool.group(dispatches[1].group).weight(),
        6,
        "the leader's: no work is done for a follower"
    );
    assert_eq!(pool.status().weight(), 18);

    // A follower that joins in flight changes nothing the completion gives back.
    let _late = pool.submit(read);
    assert!(tick(&mut scheduler).is_empty());
    assert_eq!(
        pool.group(dispatches[1].group).member_count(),
        4,
        "it joined"
    );
    assert_eq!(pool.status().weight(), 18);
    pool.complete(&dispatches[1]);
    assert_eq!(pool.status().weight(), 12);
    pool.complete(&dispatches[0]);
    tick(&mut scheduler);
    assert_eq!(pool.status(), PoolStatus::new(4));
}

#[test]
fn a_batch_grows_to_the_least_weight_any_member_will_carry() {
    let (pool, mut scheduler) = with_weight_limits([u32::MAX; 4]);
    let write = Submission::new(Profile::write_batched(), "work").with_key(9);
    let tickets: Vec<_> = [
        write.with_weight(4),
        write.with_weight(4).with_max_batch_weight(10),
        // Would make twelve: over what the second member will carry. It leads the next group.
        write.with_weight(4),
        write.with_weight(4),
        // Heavier than its own cap: it travels with nothing else.
        write.with_weight(9).with_max_batch_weight(5),
        write.with_weight(1),
    ]
    .into_iter()
    .map(|submission| pool.submit(submission))
    .collect();
    let dispatches = tick(&mut scheduler);
    let groups: Vec<(usize, u16)> = dispatches
        .iter()
        .map(|dispatch| {
            (
                pool.members(dispatch).count(),
                pool.group(dispatch.group).weight(),
            )
        })
        .collect();
    assert_eq!(groups, [(2, 8), (2, 8), (1, 9), (1, 1)]);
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
    assert_eq!(pool.status().weight(), 26);
}

/// The weight field of a group is sixteen bits, and a batch stops short of it: before, two
/// members of forty thousand carried into the slot field beside it.
#[test]
fn a_batch_never_outgrows_its_weight_field() {
    let (pool, mut scheduler) = with_weight_limits([u32::MAX; 4]);
    let write = Submission::new(Profile::write_batched(), "work").with_key(9);
    let _tickets: Vec<_> = [40_000, 25_535, 1, u16::MAX]
        .into_iter()
        .map(|weight| pool.submit(write.with_weight(weight)))
        .collect();
    let dispatches = tick(&mut scheduler);
    let weights: Vec<u16> = dispatches
        .iter()
        .map(|dispatch| pool.group(dispatch.group).weight())
        .collect();
    assert_eq!(
        weights,
        [u16::MAX, 1, u16::MAX],
        "full to the unit, and no further"
    );
    for dispatch in &dispatches {
        assert_eq!(pool.group(dispatch.group).slot(), dispatch.slot);
        pool.complete(dispatch);
    }
    tick(&mut scheduler);
    assert_eq!(pool.status(), PoolStatus::new(4));
}

#[test]
fn a_batch_full_by_weight_does_not_linger_to_grow() {
    let (pool, mut scheduler) = with_weight_limits([u32::MAX; 4]);
    scheduler.policy_mut().batch_linger = Duration::from_secs(1);
    let write = Submission::new(Profile::write_batched(), "work");
    let full = pool.submit(write.with_key(1).with_weight(8).with_max_batch_weight(8));
    let room = pool.submit(write.with_key(2).with_weight(7).with_max_batch_weight(8));
    let dispatches = tick(&mut scheduler);
    assert_eq!(
        dispatches.len(),
        1,
        "nothing more would fit: it goes at once"
    );
    assert_eq!(dispatches[0].leader, full.index());
    assert_eq!(
        room.state(),
        State::Scheduled,
        "room for one more unit: it lingers"
    );
}

#[test]
fn what_bypasses_the_exclusive_state_and_the_job_behind_it_move_no_weight() {
    let (pool, mut scheduler) = with_weight_limits([10; 4]);
    let _held = pool.submit(work(3));
    let before = tick(&mut scheduler);
    let exclusive = Profile::new(
        Access::Exclusive,
        Hold::Brief,
        Sharing::Unshared,
        Priority::Interactive,
    );
    let _job = pool.submit(Submission::new(exclusive, "job").with_weight(500));
    assert!(tick(&mut scheduler).is_empty(), "the drain has started");
    let _probe = pool.submit(Submission::new(at(Priority::Critical), "probe").with_weight(700));
    let bypassing = tick(&mut scheduler);
    assert_eq!(bypassing.len(), 1, "the probe bypasses the exclusive state");
    assert!(bypassing[0].bypass);
    assert_eq!(pool.status().weight(), 3, "unweighed");
    pool.complete(&bypassing[0]);
    assert_eq!(pool.status().weight(), 3);
    pool.complete(&before[0]);
    assert_eq!(pool.status().weight(), 0);
    let job = tick(&mut scheduler);
    assert_eq!(job.len(), 1);
    assert!(job[0].exclusive);
    assert_eq!(
        pool.status().weight(),
        0,
        "the exclusive state is its hold on the pool"
    );
    pool.complete(&job[0]);
    tick(&mut scheduler);
    assert_eq!(pool.status(), PoolStatus::new(4));
}

#[test]
fn work_a_caller_leads_is_weighed_as_it_is_for_a_runner() {
    let (pool, mut scheduler) = with_weight_limits([10; 4]);
    fn poll<'a>(enter: &mut Enter<'a, Req, Res>) -> Option<crate::enter::Leader<'a, Req, Res>> {
        match enter.poll(&mut cx()) {
            Poll::Ready(Entered::Leader(leader)) => Some(leader),
            _ => None,
        }
    }
    let write = Submission::new(Profile::write_batched(), "work").with_key(9);
    let mut a = pool.enter(write.with_weight(6));
    let mut b = pool.enter(write.with_weight(5));
    let mut c = pool.enter(work(1));
    tick(&mut scheduler);
    let leader = poll(&mut a).expect("the first leads the batch");
    assert_eq!(leader.members().count(), 2);
    assert_eq!(pool.status().weight(), 11);
    assert!(poll(&mut b).is_none(), "joined, and not leading");
    assert!(poll(&mut c).is_none(), "over the weight limit: it waits");
    leader.finish();
    assert_eq!(pool.status().weight(), 0);
    tick(&mut scheduler);
    let leader = poll(&mut c).expect("and goes once the batch is done");
    assert_eq!(pool.status().weight(), 1);
    leader.finish();
    tick(&mut scheduler);
    drop((a, b, c));
    assert_eq!(pool.status(), PoolStatus::new(4));
}

#[test]
fn new_weight_limits_reach_acquires_at_the_next_tick() {
    let (pool, mut scheduler) = with_weight_limits([10; 4]);
    let held = fast(&pool, Profile::write(), 10);
    let mut waiting = queued(&pool, Profile::write(), 1);
    assert!(tick(&mut scheduler).is_empty());
    scheduler.policy_mut().weight_limits = [u32::MAX; 4];
    assert_eq!(
        scheduler.policy().limit(Priority::Interactive),
        Limit::slots(4)
    );
    tick(&mut scheduler);
    let permit = granted(&mut waiting);
    assert_eq!(pool.status().weight(), 11);
    drop(fast(&pool, Profile::write(), 1));
    drop((permit, held));
    tick(&mut scheduler);
    assert_eq!(pool.status(), PoolStatus::new(4));
}
