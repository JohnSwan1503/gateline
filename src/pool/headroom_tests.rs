//! Headroom. Work at a priority is taken only while one of the pool's first so many requests
//! is free, by the policy's request limits, and what lies past a priority's limit is room
//! that nothing at that priority or below can use up.

use core::task::{
    Context,
    Poll,
};
use std::{
    task::Waker,
    thread,
    time::{
        Duration,
        Instant,
    },
};

use super::*;
use crate::{
    Entered,
    node::Submission,
    policy::Policy,
    profile::{
        Priority,
        Profile,
    },
    scheduler::{
        Scheduler,
        still,
    },
};

type Pooled = Pool<u64, u64>;

/// Four slots and room for sixty-four requests: thirty-two of them for best-effort work,
/// forty-eight for background work, sixty for interactive work, and all for critical work.
fn pool() -> (Pooled, Scheduler<u64, u64>) {
    Pool::new(4, 64, Policy::for_slots(4))
}

fn cx() -> Context<'static> {
    Context::from_waker(Waker::noop())
}

fn at(priority: Priority) -> Submission<u64> {
    Submission::new(Profile::write().with_priority(priority), 0)
}

/// Submit at `priority` until the pool says it is full: the tickets it gave.
fn flood(pool: &Pooled, priority: Priority) -> Vec<Ticket<'_, u64, u64>> {
    let mut held = Vec::new();
    loop {
        let mut ticket = pool.submit(at(priority));
        if ticket.index() == 0 {
            assert!(matches!(ticket.poll(&mut cx()), Poll::Ready(Outcome::Full)));
            return held;
        }
        held.push(ticket);
    }
}

fn in_use(pool: &Pooled) -> usize {
    (1..=64)
        .filter(|&index| pool.shared().requests.is_claimed(index))
        .count()
}

#[test]
fn a_flood_of_lesser_work_leaves_room_for_more_urgent_work() {
    let (pool, mut scheduler) = pool();
    assert_eq!(
        scheduler.policy().resolved_request_limits(64),
        [32, 48, 60, 64]
    );

    // Background work takes what it may, and no more: none of it past its limit.
    let background = flood(&pool, Priority::Background);
    assert_eq!(background.len(), 48);
    assert!(background.iter().all(|ticket| ticket.index() <= 48));
    assert_eq!(in_use(&pool), 48);
    // Best-effort work, whose share lies within that, finds none of it free.
    assert!(flood(&pool, Priority::BestEffort).is_empty());
    // Interactive work takes what is left of its own share.
    let interactive = flood(&pool, Priority::Interactive);
    assert_eq!(interactive.len(), 12);
    assert!(
        interactive
            .iter()
            .all(|ticket| (49..=60).contains(&ticket.index()))
    );
    assert_eq!(in_use(&pool), 60);

    // And with both at their limit, critical work still has room, however it comes: work
    // submitted, a follower of it, work its caller runs, and a permit that must wait.
    let critical = pool.submit(at(Priority::Critical));
    assert!(critical.index() > 60);
    let follower = pool.follow(&critical);
    assert!(follower.index() > 60);
    let mut entered = pool.enter(at(Priority::Critical));
    assert!(!entered.is_full());
    assert!(entered.poll(&mut cx()).is_pending(), "it waits its turn");
    let held: Vec<_> = (0..4).map(|_| pool.acquire(Profile::critical())).collect();
    assert_eq!(pool.status().busy(), 4, "every slot, taken at once");
    let waiting = pool.acquire(Profile::critical());
    assert!(waiting.index() > 60, "the last of the room");
    assert_eq!(in_use(&pool), 64);
    // Until there is none at all.
    let mut full = pool.acquire(Profile::critical());
    assert!(matches!(
        full.poll(&mut cx()),
        Poll::Ready(Err(Error::Full))
    ));
    assert!(matches!(
        pool.enter(at(Priority::Critical)).poll(&mut cx()),
        Poll::Ready(Entered::Full)
    ));

    // A follower takes its room as what it follows did: one of background work finds none.
    let mut lesser = pool.follow(&background[0]);
    assert_eq!(lesser.index(), 0);
    assert!(matches!(lesser.poll(&mut cx()), Poll::Ready(Outcome::Full)));

    // Room given back within a priority's share is that priority's to take again.
    drop(background);
    drop((critical, follower, entered, waiting, held, interactive));
    while in_use(&pool) != 0 {
        scheduler.tick(still(), &mut |dispatch| pool.complete(&dispatch));
    }
    let again = pool.submit(at(Priority::BestEffort));
    assert!((1..=32).contains(&again.index()));
}

/// An interactive caller is told the pool is full while room is left, because that room is
/// not its to take. It is the pool's answer to the flood, and the caller's to act on.
#[test]
fn work_is_told_the_pool_is_full_at_its_own_limit() {
    let (pool, _scheduler) = pool();
    let held = flood(&pool, Priority::Interactive);
    assert_eq!(held.len(), 60);
    // The four slots are free, and a permit taken at once claims no request.
    let slots: Vec<_> = (0..4).map(|_| pool.acquire(Profile::write())).collect();
    assert_eq!(pool.status().busy(), 4);
    // One that must wait needs room to wait in, and has none.
    let mut waits = pool.acquire(Profile::write());
    assert!(waits.is_full());
    assert!(matches!(
        waits.poll(&mut cx()),
        Poll::Ready(Err(Error::Full))
    ));
    // A critical one has.
    let mut urgent = pool.acquire(Profile::critical());
    assert!(urgent.index() > 60);
    assert!(urgent.poll(&mut cx()).is_pending());
    drop(slots);
}

/// The limits are the policy's, and a policy changed between ticks is published by the next:
/// callers claim by the limits the scheduler last ticked with.
#[test]
fn request_limits_follow_the_policy_the_scheduler_has_now() {
    let (pool, mut scheduler) = pool();
    scheduler.policy_mut().request_limits[Priority::Interactive.index()] = Some(5);
    assert_eq!(
        flood(&pool, Priority::Interactive).len(),
        60,
        "until a tick"
    );
    scheduler.tick(still(), &mut |dispatch| pool.complete(&dispatch));
    while in_use(&pool) != 0 {
        scheduler.tick(still(), &mut |dispatch| pool.complete(&dispatch));
    }
    let held = flood(&pool, Priority::Interactive);
    assert_eq!(held.len(), 5);
    assert!(held.iter().all(|ticket| ticket.index() <= 5));
    assert_eq!(flood(&pool, Priority::Critical).len(), 59);
    drop(held);

    // A pool with room for fewer than eight keeps none of it back, and one may be told to.
    let (small, _scheduler) = Pool::<u64, u64>::new(2, 6, Policy::for_slots(2));
    assert_eq!(flood(&small, Priority::BestEffort).len(), 6);
    let kept = Policy {
        request_limits: [Some(1), Some(2), Some(3), None],
        ..Policy::for_slots(2)
    };
    let (small, _scheduler) = Pool::<u64, u64>::new(2, 6, kept);
    assert_eq!(flood(&small, Priority::BestEffort).len(), 1);
    assert_eq!(flood(&small, Priority::Critical).len(), 5);
}

/// Callers of every priority at once, from threads whose homes lie anywhere in the table,
/// under a driver that completes what they submit: nobody is ever given a request past its
/// priority's limit.
#[test]
fn callers_on_many_threads_keep_to_their_shares() {
    let (pool, scheduler) = pool();
    let runner = pool.clone();
    let handle = crate::driver::spawn(pool.clone(), scheduler, move |dispatch| {
        runner.complete(&dispatch);
    });
    let limits = [32, 48, 60, 64];
    let rounds = if cfg!(miri) { 20 } else { 2_000 };
    thread::scope(|scope| {
        for caller in 0..8usize {
            let pool = &pool;
            scope.spawn(move || {
                let priority = Priority::ALL[caller % 4];
                for _ in 0..rounds {
                    let held: Vec<_> = (0..6).map(|_| pool.submit(at(priority))).collect();
                    for ticket in &held {
                        assert!(ticket.index() <= limits[priority.index()]);
                    }
                }
            });
        }
    });
    // Settled: what was dropped unread is retired a tick after its group ends.
    let deadline = Instant::now() + Duration::from_secs(if cfg!(miri) { 600 } else { 30 });
    while in_use(&pool) != 0 || pool.status().busy() != 0 {
        assert!(
            Instant::now() < deadline,
            "never settled: {:?}",
            pool.status()
        );
        thread::sleep(Duration::from_millis(1));
    }
    handle.stop();
    handle.join().unwrap();
}
