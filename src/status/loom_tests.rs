use loom::{
    sync::Arc,
    thread,
};

use super::*;
use crate::{
    acquire::{
        PublishedPolicy,
        wanted_under,
    },
    queue::AtomicParkState,
};

const I: Priority = Priority::Interactive;
const B: Priority = Priority::Background;

/// A give-back, as a permit's: the release, then a notification only if the scheduler wants
/// it, by the limits the published policy holds when it looks. `true` if its notification woke
/// the scheduler.
fn give_back(
    status: &AtomicPoolStatus,
    park_state: &AtomicParkState,
    published: &PublishedPolicy,
) -> bool {
    give_back_weighing(status, park_state, published, 1)
}

/// The same, for work that weighed `weight`.
fn give_back_weighing(
    status: &AtomicPoolStatus,
    park_state: &AtomicParkState,
    published: &PublishedPolicy,
    weight: u16,
) -> bool {
    let prior = status.release(weight);
    prior.awaited() && wanted_under(prior, weight, published) && park_state.notify()
}

/// The scheduler, one tick at `priority` under `limit`: look, try to take a slot, and if it
/// cannot, mark the rank and look once more; if that fails too, notify itself if the pool
/// status has room after all (its own add may have hidden a release's room), then park. `true`
/// if it took the slot, and whether it parked.
fn scheduler(
    status: &AtomicPoolStatus,
    park_state: &AtomicParkState,
    priority: Priority,
    limit: Limit,
) -> (bool, bool) {
    park_state.begin_tick();
    if status.take(priority, 1, limit).is_ok() {
        return (true, false);
    }
    status.queue(queued_bit(priority));
    if status.take(priority, 1, limit).is_ok() {
        return (true, false);
    }
    if status.load().admits(priority, limit) {
        park_state.notify();
    }
    (false, park_state.park())
}

fn published_policy(limits: [u16; 4]) -> Arc<PublishedPolicy> {
    Arc::new(PublishedPolicy::new(limits.map(Limit::slots), |_| true))
}

/// A holder gives the one slot back while the scheduler is rejected for want of it: either the
/// scheduler's second look takes it, or the release finds the mark, sees the slot would let
/// the rank through, and its notification wakes the parked scheduler. Never a parked scheduler
/// beside a free slot and no notification.
#[test]
fn loom_a_release_the_scheduler_waits_for_is_taken_or_notifies_it() {
    loom::model(|| {
        let status = Arc::new(AtomicPoolStatus::new(PoolStatus::new(1).taken(1)));
        let park_state = Arc::new(AtomicParkState::new());
        let published = published_policy([1; 4]);
        let holder = {
            let (status, park_state, published) = (
                Arc::clone(&status),
                Arc::clone(&park_state),
                Arc::clone(&published),
            );
            thread::spawn(move || give_back(&status, &park_state, &published))
        };
        let (took, parked) = scheduler(&status, &park_state, I, Limit::slots(1));
        let woke = holder.join().unwrap();
        assert!(
            took || !parked || woke,
            "parked by a free slot, with nobody to wake it"
        );
    });
}

/// The same, with an acquire racing for the slot the holder gives back, at the scheduler's
/// rank: its take is rejected by the mark or lands before it, and its undo or its own release
/// notifies the scheduler if the scheduler waits on it.
#[test]
fn loom_an_acquire_racing_the_scheduler_neither_jumps_the_mark_nor_strands_it() {
    loom::model(|| {
        let status = Arc::new(AtomicPoolStatus::new(PoolStatus::new(1).taken(1)));
        let park_state = Arc::new(AtomicParkState::new());
        let published = published_policy([1; 4]);
        let first = {
            let (status, park_state, published) = (
                Arc::clone(&status),
                Arc::clone(&park_state),
                Arc::clone(&published),
            );
            thread::spawn(move || give_back(&status, &park_state, &published))
        };
        let second = {
            let (status, park_state, published) = (
                Arc::clone(&status),
                Arc::clone(&park_state),
                Arc::clone(&published),
            );
            thread::spawn(move || match status.take_fast(I, 1, Limit::slots(1)) {
                Ok(prior) => {
                    assert_eq!(prior.queued(), 0, "an acquire never jumps the mark");
                    give_back(&status, &park_state, &published)
                }
                Err(undone) => {
                    undone.awaited() && wanted_under(undone, 1, &published) && park_state.notify()
                }
            })
        };
        let (took, parked) = scheduler(&status, &park_state, I, Limit::slots(1));
        let woke = first.join().unwrap() | second.join().unwrap();
        assert!(
            took || !parked || woke,
            "parked by a free slot, with nobody to wake it"
        );
    });
}

/// Background work may hold one of two slots, and both are held. Two holders give theirs back
/// while the scheduler is rejected: the first release leaves background work at its limit, so
/// it need not notify the scheduler; the one that brings the count under the limit must, or
/// the scheduler's second look must see it.
#[test]
fn loom_the_release_that_lets_the_waiting_rank_through_notifies_the_scheduler() {
    loom::model(|| {
        let status = Arc::new(AtomicPoolStatus::new(PoolStatus::new(2).taken(1).taken(1)));
        let park_state = Arc::new(AtomicParkState::new());
        let published = published_policy([1, 1, 2, 2]);
        let holders: Vec<_> = (0..2)
            .map(|_| {
                let (status, park_state, published) = (
                    Arc::clone(&status),
                    Arc::clone(&park_state),
                    Arc::clone(&published),
                );
                thread::spawn(move || give_back(&status, &park_state, &published))
            })
            .collect();
        let (took, parked) = scheduler(&status, &park_state, B, Limit::slots(1));
        let woke = holders
            .into_iter()
            .fold(false, |woke, holder| holder.join().unwrap() | woke);
        assert!(
            took || !parked || woke,
            "parked under its limit, with nobody to wake it"
        );
    });
}

/// Background work goes while the weight in flight is below three, and two holders have five
/// in flight between them, with slots to spare. They give theirs back while the scheduler is
/// rejected: the release that leaves the weight at its limit need not notify the scheduler;
/// the one that brings it under must, or the scheduler's second look must see it.
#[test]
fn loom_the_release_that_brings_the_weight_under_its_limit_notifies_the_scheduler() {
    loom::model(|| {
        let status = Arc::new(AtomicPoolStatus::new(PoolStatus::new(4).taken(2).taken(3)));
        let park_state = Arc::new(AtomicParkState::new());
        let limit = Limit::new(4, 3);
        let published = Arc::new(PublishedPolicy::new([limit; 4], |_| true));
        let holders: Vec<_> = [2, 3]
            .into_iter()
            .map(|weight| {
                let (status, park_state, published) = (
                    Arc::clone(&status),
                    Arc::clone(&park_state),
                    Arc::clone(&published),
                );
                thread::spawn(move || give_back_weighing(&status, &park_state, &published, weight))
            })
            .collect();
        let (took, parked) = scheduler(&status, &park_state, B, limit);
        let woke = holders
            .into_iter()
            .fold(false, |woke, holder| holder.join().unwrap() | woke);
        assert!(
            took || !parked || woke,
            "parked under its weight limit, with nobody to wake it"
        );
    });
}

/// The scheduler raises background work's limit from one to two of three slots, with background
/// work marked waiting from before, while a holder gives one of the two held slots back. The
/// new limit lets background work through with that slot back and the old does not, so the
/// give-back must read the new limit if it lands after the scheduler's look: the scheduler
/// marks its ranks again after it stores the limits, and the give-back reads them after its
/// release, which that mark orders.
#[test]
fn loom_a_release_after_new_limits_reads_them() {
    loom::model(|| {
        let status = Arc::new(AtomicPoolStatus::new(
            PoolStatus::new(3)
                .taken(1)
                .taken(1)
                .with_queued(queued_bit(B)),
        ));
        let park_state = Arc::new(AtomicParkState::new());
        let published = published_policy([1, 1, 3, 3]);
        let holder = {
            let (status, park_state, published) = (
                Arc::clone(&status),
                Arc::clone(&park_state),
                Arc::clone(&published),
            );
            thread::spawn(move || give_back(&status, &park_state, &published))
        };
        park_state.begin_tick();
        published.publish([1, 2, 3, 3].map(Limit::slots), |_| true);
        status.queue(queued_bit(B));
        let took = status.take(B, 1, Limit::slots(2)).is_ok();
        if !took && status.load().admits(B, Limit::slots(2)) {
            park_state.notify();
        }
        let parked = !took && park_state.park();
        let woke = holder.join().unwrap();
        assert!(
            took || !parked || woke,
            "parked under its new limit, with nobody to wake it"
        );
    });
}
