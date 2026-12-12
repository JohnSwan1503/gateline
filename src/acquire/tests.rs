use std::{
    sync::{
        Arc,
        atomic::{
            AtomicBool,
            AtomicUsize,
            Ordering,
        },
    },
    task::{
        Wake,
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
    Outcome,
    Policy,
    Submission,
    profile::{
        Hold,
        Sharing,
    },
    scheduler::{
        Scheduler,
        still,
    },
    status::{
        ExclusiveState,
        queued_bit,
    },
};

type Req = &'static str;
type Res = u32;

const INTERACTIVE: Priority = Priority::Interactive;

fn pool(slots: u16) -> (Pool<Req, Res>, Scheduler<Req, Res>) {
    Pool::new(slots, 32, Policy::for_slots(slots))
}

fn at(priority: Priority) -> Profile {
    Profile::write().with_priority(priority)
}

/// A tick, collecting what it dispatches. By a clock that stands still: background work is
/// overdue when a test says so, not when the machine was slow.
fn tick(scheduler: &mut Scheduler<Req, Res>) -> Vec<Dispatch> {
    let mut dispatches = Vec::new();
    scheduler.tick(still(), &mut |dispatch| dispatches.push(dispatch));
    dispatches
}

fn cx() -> Context<'static> {
    Context::from_waker(Waker::noop())
}

/// A permit the fast path took at once.
fn fast<'a>(pool: &'a Pool<Req, Res>, profile: Profile) -> Permit<'a, Req, Res> {
    let mut acquire = pool.acquire(profile);
    assert_eq!(acquire.index(), 0, "the fast path took it");
    match acquire.poll(&mut cx()) {
        Poll::Ready(Ok(permit)) => {
            assert!(!permit.queued());
            permit
        }
        other => panic!("{other:?}"),
    }
}

/// An acquire the fast path turned to the scheduler.
fn queued<'a>(pool: &'a Pool<Req, Res>, profile: Profile) -> Acquire<'a, Req, Res> {
    let mut acquire = pool.acquire(profile);
    assert_ne!(acquire.index(), 0, "sent to the scheduler");
    assert!(acquire.poll(&mut cx()).is_pending(), "waiting for a grant");
    acquire
}

/// The permit `acquire` was granted.
fn granted<'a>(acquire: &mut Acquire<'a, Req, Res>) -> Permit<'a, Req, Res> {
    match acquire.poll(&mut cx()) {
        Poll::Ready(Ok(permit)) => {
            assert!(permit.queued(), "the scheduler granted it");
            permit
        }
        other => panic!("{other:?}"),
    }
}

struct Counter(AtomicUsize);

impl Wake for Counter {
    fn wake(self: Arc<Self>) {
        self.0.fetch_add(1, Ordering::AcqRel);
    }
}

#[test]
fn an_acquire_takes_a_slot_at_once_and_gives_it_back() {
    let (pool, mut scheduler) = pool(2);
    let permit = fast(&pool, Profile::write());
    assert!((1..=2).contains(&permit.slot()));
    assert!(pool.shared().slots.is_claimed(permit.slot()));
    assert_eq!(pool.status().busy(), 1);
    assert!(
        !pool.park_state().is_notified(),
        "the scheduler hears nothing of it"
    );
    assert_eq!(pool.shared().queue.len(), 0, "nothing queued");
    let other = fast(&pool, Profile::read());
    assert_ne!(other.slot(), permit.slot(), "a slot each");
    let slot = permit.slot();
    drop(permit);
    assert!(!pool.shared().slots.is_claimed(slot));
    assert_eq!(pool.status().busy(), 1);
    drop(other);
    assert_eq!(pool.status(), crate::status::PoolStatus::new(2), "all back");
    assert!(
        !pool.park_state().is_notified(),
        "nobody waited, so nobody was notified"
    );
    assert!(tick(&mut scheduler).is_empty());
    assert!(scheduler.try_park(), "nothing to do");
}

#[test]
fn an_acquire_with_no_room_is_granted_by_the_scheduler_when_a_slot_comes_back() {
    let (pool, mut scheduler) = pool(2);
    let counter = Arc::new(Counter(AtomicUsize::new(0)));
    let waker = Waker::from(Arc::clone(&counter));
    let held = [(); 2].map(|()| fast(&pool, Profile::write()));
    let mut acquire = pool.acquire(Profile::write());
    assert!(
        acquire.poll(&mut Context::from_waker(&waker)).is_pending(),
        "no room: it waits for the scheduler"
    );
    assert!(
        tick(&mut scheduler).is_empty(),
        "no room for it there either"
    );
    assert_eq!(
        pool.status().queued(),
        queued_bit(INTERACTIVE),
        "its rank is marked"
    );
    assert!(
        scheduler.try_park(),
        "nothing to do until a slot comes back"
    );
    let [first, second] = held;
    drop(first);
    assert!(
        pool.park_state().is_notified(),
        "a release the scheduler waits for notifies it"
    );
    assert!(
        tick(&mut scheduler).is_empty(),
        "granted to its caller, not dispatched"
    );
    assert_eq!(counter.0.load(Ordering::Acquire), 1, "the caller is woken");
    let permit = granted(&mut acquire);
    assert_eq!(pool.status().busy(), 2);
    assert_eq!(pool.status().queued(), 0, "nothing waits now: unmarked");
    drop(acquire);
    drop(permit);
    drop(second);
    assert!(tick(&mut scheduler).is_empty(), "retires the granted group");
    assert_eq!(pool.status(), crate::status::PoolStatus::new(2));
    assert_eq!(
        counter.0.load(Ordering::Acquire),
        1,
        "the finish wakes nobody: the caller left before the complete"
    );
    assert!(scheduler.try_park());
    assert!(
        (1..=32).all(|index| !pool.shared().requests.is_claimed(index)),
        "the request's index is free again"
    );
}

#[test]
fn an_acquire_does_not_jump_a_group_waiting_at_its_rank_or_above() {
    // Eight slots: background work may hold six of them, interactive and critical all eight.
    let (pool, mut scheduler) = pool(8);
    let mut held: Vec<_> = (0..8).map(|_| fast(&pool, Profile::write())).collect();
    // A dispatched request at interactive finds no room, and waits.
    let ticket = pool.submit(Submission::new(Profile::write(), "first"));
    assert!(tick(&mut scheduler).is_empty());
    assert_eq!(pool.status().queued(), queued_bit(INTERACTIVE));
    held.truncate(5);
    assert_eq!(pool.status().busy(), 5, "three free, under every limit");
    // Interactive and background acquires do not take them ahead of the waiting group...
    let mut interactive = queued(&pool, Profile::write());
    let mut background = queued(&pool, at(Priority::Background));
    // ...but critical outranks it, as at the scheduler.
    let critical = fast(&pool, at(Priority::Critical));
    assert_eq!(pool.status().busy(), 6);
    // The waiting group goes first, then the interactive acquire; background finds its six held.
    let dispatches = tick(&mut scheduler);
    assert_eq!(dispatches.len(), 1);
    assert_eq!(dispatches[0].leader, ticket.index());
    let permit = granted(&mut interactive);
    assert!(background.poll(&mut cx()).is_pending());
    assert_eq!(pool.status().queued(), queued_bit(Priority::Background));
    pool.complete(&dispatches[0]);
    drop(critical);
    drop(permit);
    tick(&mut scheduler);
    let permit = granted(&mut background);
    assert_eq!(pool.status().queued(), 0);
    drop((permit, interactive, background, ticket, held));
    tick(&mut scheduler);
    assert_eq!(pool.status(), crate::status::PoolStatus::new(8));
}

#[test]
fn priority_order_holds_under_contention() {
    let (pool, mut scheduler) = pool(1);
    let held = fast(&pool, Profile::write());
    let mut background = queued(&pool, at(Priority::Background));
    let mut interactive = queued(&pool, at(Priority::Interactive));
    let mut critical = queued(&pool, at(Priority::Critical));
    assert!(tick(&mut scheduler).is_empty());
    assert_eq!(
        pool.status().queued(),
        queued_bit(Priority::Critical) | queued_bit(INTERACTIVE) | queued_bit(Priority::Background)
    );
    // A late interactive acquire does not pass the interactive request already waiting.
    let mut late = queued(&pool, at(Priority::Interactive));
    drop(held);
    tick(&mut scheduler);
    let permit = granted(&mut critical);
    assert!(interactive.poll(&mut cx()).is_pending());
    assert!(background.poll(&mut cx()).is_pending());
    drop(permit);
    tick(&mut scheduler);
    let permit = granted(&mut interactive);
    assert!(late.poll(&mut cx()).is_pending());
    assert!(background.poll(&mut cx()).is_pending());
    assert_eq!(
        pool.status().queued(),
        queued_bit(INTERACTIVE) | queued_bit(Priority::Background),
        "critical has nothing waiting now"
    );
    drop(permit);
    tick(&mut scheduler);
    let permit = granted(&mut late);
    drop(permit);
    tick(&mut scheduler);
    let permit = granted(&mut background);
    assert_eq!(pool.status().queued(), 0);
    drop(permit);
    tick(&mut scheduler);
    drop((critical, interactive, late, background));
    assert_eq!(pool.status(), crate::status::PoolStatus::new(1));
}

#[test]
fn an_overdue_background_group_holds_back_interactive_acquires_too() {
    let (pool, mut scheduler) = pool(4);
    // Background may hold three of the four slots; fill those three.
    let held = [(); 3].map(|()| fast(&pool, Profile::write()));
    let mut background = queued(&pool, at(Priority::Background));
    tick(&mut scheduler);
    assert_eq!(pool.status().queued(), queued_bit(Priority::Background));
    // An interactive acquire may pass a background group.
    drop(fast(&pool, Profile::write()));
    // Once the background group has waited past the policy's starvation timeout, it goes first.
    let later = still() + scheduler.policy().starvation_timeout * 2;
    scheduler.tick(later, &mut |_| unreachable!());
    assert_eq!(
        pool.status().queued(),
        queued_bit(INTERACTIVE) | queued_bit(Priority::Background),
        "ranked with interactive work, and still a background group, which a give-back that would \
         let it through notifies the scheduler for"
    );
    let interactive = queued(&pool, Profile::write());
    assert!(
        fast_or_none(&pool, at(Priority::Critical)).is_some(),
        "critical still passes"
    );
    let [first, ..] = held;
    drop(first);
    scheduler.tick(later, &mut |_| unreachable!());
    let permit = granted(&mut background);
    drop((permit, background, interactive));
}

#[test]
fn an_acquire_the_pool_has_no_room_for_says_so_at_its_first_poll_and_holds_nothing() {
    // One slot, and at most one request waiting.
    let (pool, mut scheduler) = Pool::<Req, Res>::new(1, 1, Policy::for_slots(1));
    let held = fast(&pool, Profile::write());
    let mut waiting = queued(&pool, Profile::write());
    let mut full = pool.acquire(Profile::write());
    assert!(full.is_full());
    assert_eq!(full.index(), 0, "it has no request");
    assert!(matches!(
        full.poll(&mut cx()),
        Poll::Ready(Err(Error::Full))
    ));
    assert!(!full.is_full(), "said once");
    drop(full);
    // It took nothing, and is in nobody's way: the slot goes to the one that waits.
    tick(&mut scheduler);
    drop(held);
    tick(&mut scheduler);
    drop(granted(&mut waiting));
    drop(waiting);
    tick(&mut scheduler);
    assert_eq!(pool.status(), crate::status::PoolStatus::new(1));
    assert_eq!(
        Error::Full.to_string(),
        "no slot free, and no room to wait for one"
    );
    assert_eq!(Error::Rejected.to_string(), "rejected by the pool");
}

#[test]
#[should_panic(expected = "polled after it resolved")]
fn an_acquire_that_said_the_pool_was_full_is_not_polled_again() {
    let (pool, _scheduler) = Pool::<Req, Res>::new(1, 1, Policy::for_slots(1));
    let _held = fast(&pool, Profile::write());
    let _waiting = queued(&pool, Profile::write());
    let mut full = pool.acquire(Profile::write());
    assert!(full.poll(&mut cx()).is_ready());
    let _ = full.poll(&mut cx());
}

fn fast_or_none<'a>(pool: &'a Pool<Req, Res>, profile: Profile) -> Option<Permit<'a, Req, Res>> {
    let mut acquire = pool.acquire(profile);
    if acquire.index() != 0 {
        return None;
    }
    match acquire.poll(&mut cx()) {
        Poll::Ready(permit) => permit.ok(),
        Poll::Pending => None,
    }
}

#[test]
fn an_exclusive_job_stops_acquires_and_waits_for_the_permits_out_to_drain() {
    let (pool, mut scheduler) = pool(2);
    let held = [(); 2].map(|()| fast(&pool, Profile::write()));
    let exclusive = Profile::new(
        Access::Exclusive,
        Hold::Brief,
        Sharing::Unshared,
        Priority::Interactive,
    );
    let mut job = queued(&pool, exclusive);
    assert!(tick(&mut scheduler).is_empty());
    assert_eq!(pool.status().exclusive(), ExclusiveState::Draining);
    let [first, second] = held;
    drop(first);
    assert!(pool.park_state().is_notified(), "the drain is awaited");
    // Interactive work does not bypass the exclusive state; brief critical work would, in a bypass
    // slot.
    let mut blocked = queued(&pool, Profile::write());
    tick(&mut scheduler);
    assert!(job.poll(&mut cx()).is_pending(), "one still out");
    drop(second);
    tick(&mut scheduler);
    let permit = granted(&mut job);
    assert!(permit.exclusive());
    assert_eq!(pool.status().exclusive(), ExclusiveState::Held);
    assert!(fast_or_none(&pool, Profile::write()).is_none(), "exclusive");
    drop(permit);
    assert_eq!(
        pool.status().exclusive(),
        ExclusiveState::Open,
        "ended by the drop"
    );
    tick(&mut scheduler);
    let permit = granted(&mut blocked);
    drop((permit, blocked, job));
    tick(&mut scheduler);
    assert_eq!(pool.status(), crate::status::PoolStatus::new(2));
}

#[test]
fn the_floor_sends_acquires_below_it_to_the_scheduler() {
    let (pool, mut scheduler) = pool(2);
    pool.shared().status.raise_floor(INTERACTIVE);
    let mut background = queued(&pool, at(Priority::Background));
    drop(fast(&pool, Profile::write()));
    assert!(tick(&mut scheduler).is_empty());
    assert!(
        background.poll(&mut cx()).is_pending(),
        "shed while the floor is up"
    );
    pool.shared().status.lower_floor(Priority::BestEffort);
    tick(&mut scheduler);
    drop(granted(&mut background));
    drop(background);
    tick(&mut scheduler);
    assert_eq!(pool.status().busy(), 0);
}

#[test]
fn an_acquire_dropped_before_its_grant_leaves_the_slot_to_the_next() {
    let (pool, mut scheduler) = pool(1);
    let held = fast(&pool, Profile::write());
    let acquire = queued(&pool, Profile::write());
    let index = acquire.index();
    assert!(tick(&mut scheduler).is_empty());
    drop(acquire);
    drop(held);
    // The group starts for nobody: the scheduler completes it at once.
    assert!(tick(&mut scheduler).is_empty());
    assert_eq!(pool.status().busy(), 0, "the slot came straight back");
    tick(&mut scheduler);
    assert!(
        !pool.shared().requests.is_claimed(index),
        "and the request is freed"
    );
    drop(fast(&pool, Profile::write()));
}

#[test]
fn an_acquire_dropped_while_still_waiting_is_rejected_and_freed() {
    let (pool, mut scheduler) = pool(1);
    let held = fast(&pool, Profile::write());
    let acquire = queued(&pool, Profile::write());
    let index = acquire.index();
    drop(acquire);
    assert!(
        tick(&mut scheduler).is_empty(),
        "cancelled: rejected, not attached"
    );
    assert!(!pool.shared().requests.is_claimed(index));
    assert_eq!(pool.status().queued(), 0, "nothing waits");
    drop(held);
}

#[test]
fn an_acquire_dropped_after_its_grant_completes_it() {
    let (pool, mut scheduler) = pool(1);
    let held = fast(&pool, Profile::write());
    let acquire = queued(&pool, Profile::write());
    let index = acquire.index();
    tick(&mut scheduler);
    drop(held);
    tick(&mut scheduler);
    assert!(
        pool.shared()
            .requests
            .get(index)
            .grant()
            .granted(index)
            .is_some()
    );
    assert_eq!(pool.status().busy(), 1, "granted, held");
    drop(acquire);
    assert_eq!(pool.status().busy(), 0, "completed by the drop");
    tick(&mut scheduler);
    assert!(!pool.shared().requests.is_claimed(index));
}

#[test]
fn a_rejected_acquire_resolves_to_none() {
    let (pool, mut scheduler) = pool(1);
    // Best-effort work with no room is rejected.
    let held = fast(&pool, Profile::write());
    let mut best_effort = queued(&pool, at(Priority::BestEffort));
    tick(&mut scheduler);
    assert!(matches!(
        best_effort.poll(&mut cx()),
        Poll::Ready(Err(crate::Error::Rejected))
    ));
    drop(best_effort);
    drop(held);
    // An open-ended hold is kept out by the default policy, here and at the scheduler.
    let feed = Profile::new(
        Access::Read,
        Hold::OpenEnded,
        Sharing::Unshared,
        Priority::Interactive,
    );
    let mut acquire = queued(&pool, feed);
    tick(&mut scheduler);
    assert!(matches!(
        acquire.poll(&mut cx()),
        Poll::Ready(Err(crate::Error::Rejected))
    ));
    drop(acquire);
    assert_eq!(pool.status(), crate::status::PoolStatus::new(1));
    assert!((1..=32).all(|index| !pool.shared().requests.is_claimed(index)));
}

#[test]
fn dispatched_requests_still_go_to_the_dispatch_closure() {
    let (pool, mut scheduler) = pool(2);
    let held = [(); 2].map(|()| fast(&pool, Profile::write()));
    let ticket = pool.submit(Submission::new(Profile::write(), "dispatched"));
    let mut acquire = queued(&pool, Profile::write());
    drop(held);
    let dispatches = tick(&mut scheduler);
    assert_eq!(dispatches.len(), 1, "only the submitted request");
    assert_eq!(dispatches[0].leader, ticket.index());
    assert_eq!(pool.payload(dispatches[0].leader), Some("dispatched"));
    assert_eq!(pool.respond(dispatches[0].leader, 7), Ok(()));
    pool.complete(&dispatches[0]);
    let permit = granted(&mut acquire);
    tick(&mut scheduler);
    let mut ticket = ticket;
    match Pin::new(&mut ticket).poll(&mut cx()) {
        Poll::Ready(Outcome::Done(response)) => assert_eq!(*response, 7),
        other => panic!("{other:?}"),
    }
    drop((permit, acquire, ticket));
}

#[test]
fn acquires_follow_the_policy_the_scheduler_has_now() {
    let (pool, mut scheduler) = pool(4);
    scheduler.policy_mut().slot_limits[INTERACTIVE.index()] = 1;
    // Not yet published: the old limit stands until the next tick.
    let a = fast(&pool, Profile::write());
    let b = fast(&pool, Profile::write());
    drop((a, b));
    tick(&mut scheduler);
    let a = fast(&pool, Profile::write());
    let b = queued(&pool, Profile::write());
    drop((a, b));
    scheduler.policy_mut().accepts = |_| false;
    tick(&mut scheduler);
    assert!(
        fast_or_none(&pool, at(Priority::Critical)).is_none(),
        "nothing may take"
    );
    tick(&mut scheduler);
}

#[test]
fn an_acquire_from_a_thread_is_woken_by_a_driver_thread() {
    let (pool, scheduler) = pool(1);
    let handle = crate::driver::spawn(pool.clone(), scheduler, |_| unreachable!());
    let held = fast(&pool, Profile::write());
    thread::scope(|scope| {
        let waiter = scope.spawn(|| {
            let mut acquire = pool.acquire(Profile::write());
            let me = thread::current();
            struct Unpark(thread::Thread);
            impl Wake for Unpark {
                fn wake(self: Arc<Self>) {
                    self.0.unpark();
                }
            }
            let waker = Waker::from(Arc::new(Unpark(me)));
            let mut cx = Context::from_waker(&waker);
            let deadline = Instant::now() + Duration::from_secs(5);
            loop {
                if let Poll::Ready(permit) = acquire.poll(&mut cx) {
                    break permit.expect("granted").slot();
                }
                assert!(Instant::now() < deadline, "never granted");
                thread::park_timeout(Duration::from_millis(100));
            }
        });
        thread::sleep(Duration::from_millis(20));
        drop(held);
        assert_eq!(waiter.join().unwrap(), 1);
    });
    handle.stop();
    handle.join().unwrap();
    assert_eq!(pool.status().busy(), 0);
}

/// Many threads acquiring at three priorities against a driver thread, never more than the slots
/// at once, and everything back at the end. The fast path, the scheduler's grants, and the
/// notifications between them, under real contention.
#[test]
fn permits_from_many_threads_never_hold_more_than_the_slots() {
    const SLOTS: u16 = 3;
    let (pool, scheduler) = Pool::<Req, Res>::new(SLOTS, 64, Policy::for_slots(SLOTS));
    let handle = crate::driver::spawn(pool.clone(), scheduler, |_| unreachable!());
    let holding = AtomicUsize::new(0);
    let peak = AtomicUsize::new(0);
    let granted = AtomicUsize::new(0);
    let stop = AtomicBool::new(false);
    thread::scope(|scope| {
        for caller in 0..if cfg!(miri) { 4usize } else { 8 } {
            let (pool, holding, peak, granted, stop) = (&pool, &holding, &peak, &granted, &stop);
            scope.spawn(move || {
                struct Unpark(thread::Thread);
                impl Wake for Unpark {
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
                ][caller % 3];
                let rounds = if cfg!(miri) { 20 } else { 2_000 };
                for i in 0..rounds {
                    let mut acquire = pool.acquire(at(priority));
                    // Longer under Miri, whose clock moves with the code that runs; see
                    // `owned_permits_cross_threads_and_never_hold_more_than_the_slots`.
                    let patience = if cfg!(miri) { 600 } else { 10 };
                    let deadline = Instant::now() + Duration::from_secs(patience);
                    let permit = loop {
                        if let Poll::Ready(permit) = acquire.poll(&mut cx) {
                            break permit.expect("nothing here is rejected");
                        }
                        assert!(Instant::now() < deadline, "an acquire was never granted");
                        thread::park_timeout(Duration::from_millis(1));
                    };
                    if permit.queued() {
                        granted.fetch_add(1, Ordering::Relaxed);
                    }
                    let now = holding.fetch_add(1, Ordering::AcqRel) + 1;
                    peak.fetch_max(now, Ordering::AcqRel);
                    if i % 7 == 0 {
                        thread::yield_now();
                    }
                    holding.fetch_sub(1, Ordering::AcqRel);
                    drop(permit);
                    if stop.load(Ordering::Relaxed) {
                        break;
                    }
                }
            });
        }
    });
    let _ = stop;
    // Quiescent first: a caller completes a granted permit after its last poll, and the driver
    // retires it on a tick after that. A stop asked before then ends the driver with the group
    // unretired and its request claimed, which is the driver's missing drain, not an acquire's.
    let deadline = Instant::now() + Duration::from_secs(if cfg!(miri) { 600 } else { 30 });
    while pool.status() != crate::status::PoolStatus::new(SLOTS)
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
    assert!(
        peak.load(Ordering::Acquire) <= usize::from(SLOTS),
        "never over"
    );
    assert_eq!(pool.status().busy(), 0, "every slot back");
    assert!((1..=SLOTS).all(|slot| !pool.shared().slots.is_claimed(slot)));
    assert!(
        (1..=64).all(|index| !pool.shared().requests.is_claimed(index)),
        "every request freed"
    );
    // Not asserted, since it depends on the machine, but the contended path was taken.
    eprintln!(
        "granted by the scheduler: {}",
        granted.load(Ordering::Relaxed)
    );
}

/// Background work may hold six of eight slots, and a background acquire waits for one of them. An
/// interactive permit given back with the count still at six or more cannot serve it, so it
/// notifies nobody, and a parked scheduler stays parked; the give-back that brings the count under
/// six notifies the scheduler.
#[test]
fn a_give_back_notifies_the_scheduler_only_if_the_slot_could_serve_what_waits() {
    let (pool, mut scheduler) = pool(8);
    let mut held: Vec<_> = (0..6).map(|_| fast(&pool, Profile::write())).collect();
    let mut background = queued(&pool, at(Priority::Background));
    assert!(tick(&mut scheduler).is_empty());
    assert_eq!(pool.status().queued(), queued_bit(Priority::Background));
    assert!(scheduler.try_park());
    for _ in 0..3 {
        drop(fast(&pool, Profile::write()));
        assert!(
            !pool.park_state().is_notified(),
            "six of eight still busy: nothing background work could take"
        );
    }
    drop(held.pop());
    assert!(
        pool.park_state().is_notified(),
        "five busy: background work fits"
    );
    tick(&mut scheduler);
    let permit = granted(&mut background);
    drop((permit, background, held));
    tick(&mut scheduler);
    assert_eq!(pool.status(), crate::status::PoolStatus::new(8));
}

/// A fast path rejected owes a notification only if its undo leaves room for a rank that waits.
#[test]
fn an_undo_owes_a_notification_only_if_it_leaves_room_for_what_waits() {
    // Four slots, background work admitted while fewer than three are busy. All four held: a
    // background acquire waits, and marks.
    let (pool, mut scheduler) = pool(4);
    let mut held: Vec<_> = (0..4).map(|_| fast(&pool, Profile::write())).collect();
    let mut background = queued(&pool, at(Priority::Background));
    tick(&mut scheduler);
    assert_eq!(pool.status().queued(), queued_bit(Priority::Background));
    assert!(scheduler.try_park());
    // An interactive acquire finds no room, and its undo leaves four busy: background work cannot
    // use that, so no notification is owed.
    assert_eq!(
        take(pool.shared(), Profile::write(), 1).map_err(|failed| failed.owed),
        Err(false)
    );
    // One given back leaves three busy: still nothing for background work, and no notification.
    drop(held.pop());
    assert!(
        !pool.park_state().is_notified(),
        "three busy: background work does not fit"
    );
    // A second leaves two: room, and the give-back notifies the scheduler for it.
    drop(held.pop());
    assert!(
        pool.park_state().is_notified(),
        "two busy: background work fits"
    );
    // Before the scheduler looks, a background acquire sees `tight` still set from the last tick
    // and rejects read-only without modifying the status word, so no undo occurs and nothing is
    // owed.
    assert_eq!(
        take(pool.shared(), at(Priority::Background), 1).map_err(|failed| failed.owed),
        Err(false)
    );
    // When `tight` is clear (the last tick left room for interactive work, e.g. 3 of 4 busy),
    // `take` performs an optimistic add + undo; with room for waiting background work (2 busy),
    // that undo owes a notification.
    pool.shared()
        .tight
        .store(false, core::sync::atomic::Ordering::Relaxed);
    assert_eq!(
        take(pool.shared(), at(Priority::Background), 1).map_err(|failed| failed.owed),
        Err(true)
    );
    tick(&mut scheduler);
    let permit = granted(&mut background);
    drop((permit, background, held));
    tick(&mut scheduler);
    assert_eq!(pool.status(), crate::status::PoolStatus::new(4));
}

/// A give-back decides by the limits the scheduler published last: here background work's limit
/// rises from six to seven of eight while it waits with seven busy, so a give-back to six notifies
/// the scheduler, which under the old limit it would not.
#[test]
fn a_give_back_notifies_the_scheduler_by_the_limits_published_last() {
    let (pool, mut scheduler) = pool(8);
    let mut held: Vec<_> = (0..7).map(|_| fast(&pool, Profile::write())).collect();
    let mut background = queued(&pool, at(Priority::Background));
    tick(&mut scheduler);
    assert_eq!(pool.status().queued(), queued_bit(Priority::Background));
    scheduler.policy_mut().slot_limits[Priority::Background.index()] = 7;
    assert!(
        tick(&mut scheduler).is_empty(),
        "seven busy: still no room at seven"
    );
    assert!(scheduler.try_park());
    drop(held.pop());
    assert!(
        pool.park_state().is_notified(),
        "six busy: room under the new limit"
    );
    tick(&mut scheduler);
    let permit = granted(&mut background);
    drop((permit, background, held));
    tick(&mut scheduler);
}

/// An overdue background group holds interactive acquires back only while it is next in line, one
/// slot given back from going: while background work's share is over-full, the slot an interactive
/// acquire takes is one the background group could not use, so the acquire keeps the fast path.
#[test]
fn an_overdue_background_group_holds_back_interactive_acquires_only_when_next_in_line() {
    // Eight slots; background work is admitted while fewer than six are busy. Seven held.
    let (pool, mut scheduler) = pool(8);
    let mut held: Vec<_> = (0..7).map(|_| fast(&pool, Profile::write())).collect();
    let mut background = queued(&pool, at(Priority::Background));
    tick(&mut scheduler);
    let later = still() + scheduler.policy().starvation_timeout * 2;
    scheduler.tick(later, &mut |_| unreachable!());
    assert_eq!(
        pool.status().queued(),
        queued_bit(Priority::Background),
        "overdue, but two slots from going: interactive acquires keep the fast path"
    );
    drop(fast(&pool, Profile::write()));
    drop(held.pop());
    assert!(
        !pool.park_state().is_notified(),
        "six busy: still nothing background work could take"
    );
    // Six busy: the next slot back lets it through, so interactive acquires now wait behind it.
    scheduler.tick(later, &mut |_| unreachable!());
    assert_eq!(
        pool.status().queued(),
        queued_bit(Priority::Background) | queued_bit(INTERACTIVE)
    );
    let mut interactive = queued(&pool, Profile::write());
    drop(held.pop());
    assert!(
        pool.park_state().is_notified(),
        "five busy: room for the background group"
    );
    scheduler.tick(later, &mut |_| unreachable!());
    let first = granted(&mut background);
    let second = granted(&mut interactive);
    assert_eq!(pool.status().queued(), 0, "nothing waits");
    drop((first, second, background, interactive, held));
    tick(&mut scheduler);
    assert_eq!(pool.status(), crate::status::PoolStatus::new(8));
}

/// A permit and an acquire are each a pointer and a word, which is what lets a caller with
/// room take a slot and give it back in registers; see [`RawPermit`]. A field added to either
/// puts them back in memory, and costs every such caller a few nanoseconds.
#[test]
fn a_permit_and_an_acquire_are_two_words_each() {
    use core::mem::size_of;
    let two_words = 2 * size_of::<usize>();
    assert_eq!(size_of::<Permit<'static, Req, Res>>(), two_words);
    assert_eq!(size_of::<Option<Permit<'static, Req, Res>>>(), two_words);
    assert_eq!(size_of::<Acquire<'static, Req, Res>>(), two_words);
    assert_eq!(size_of::<RawPermit>(), size_of::<u64>());
    assert_eq!(size_of::<RawAcquire>(), size_of::<u64>());
}

#[test]
fn a_permits_word_keeps_what_gives_the_slot_back() {
    // A slot the fast path took: the slot and its weight, at their widest.
    for (slot, weight) in [(1, 1), (7, 300), (u16::MAX, u16::MAX), (u16::MAX, 0)] {
        let taken = RawPermit::taken(slot, weight);
        assert!(!taken.is_granted());
        assert_eq!((taken.slot(), taken.weight()), (slot, weight));
        assert_eq!(taken.dispatch(), None);
    }
    // A dispatch the scheduler granted: every field of it, each way round.
    for exclusive in [false, true] {
        for bypass in [false, true] {
            for (group, slot, leader) in [(1, 2, 3), (u16::MAX, 1, 2), (1, u16::MAX, u16::MAX)] {
                let dispatch = Dispatch {
                    group,
                    slot,
                    leader,
                    last: leader,
                    exclusive,
                    bypass,
                };
                let granted = RawPermit::granted(&dispatch);
                assert!(granted.is_granted());
                assert_eq!(granted.slot(), slot);
                assert_eq!(granted.dispatch(), Some(dispatch));
            }
        }
    }
}

#[test]
fn an_acquires_word_says_what_it_holds_or_waits_for() {
    // A slot the fast path took, at its widest: polled out, it is the permit's own word.
    for (slot, weight) in [(1, 1), (u16::MAX, u16::MAX)] {
        let ready = RawAcquire::ready(slot, weight);
        assert_eq!(ready.permit(), Some(RawPermit::taken(slot, weight)));
        assert_eq!((ready.index(), ready.unqueued()), (0, Unqueued::None));
    }
    // A request that waits.
    for index in [1, u16::MAX] {
        let waiting = RawAcquire::waiting(index);
        assert_eq!(waiting.permit(), None);
        assert_eq!(
            (waiting.index(), waiting.unqueued()),
            (index, Unqueued::None)
        );
    }
    // Neither, and why; and nothing at all.
    for (state, why) in [
        (RawAcquire::FULL, Unqueued::Full),
        (RawAcquire::REJECTED, Unqueued::Rejected),
        (RawAcquire::RESOLVED, Unqueued::None),
    ] {
        assert_eq!(state.permit(), None);
        assert_eq!((state.index(), state.unqueued()), (0, why));
    }
    assert!(RawAcquire::FULL != RawAcquire::REJECTED);
    assert!(RawAcquire::FULL != RawAcquire::RESOLVED);
}

#[test]
fn an_acquire_dropped_unpolled_gives_back_the_slot_the_fast_path_took() {
    let (pool, _scheduler) = pool(2);
    let unpolled = pool.acquire_weighted(Profile::write(), 3);
    assert_eq!((unpolled.index(), pool.status().busy()), (0, 1));
    assert_eq!(pool.status().weight(), 3);
    drop(unpolled);
    assert_eq!((pool.status().busy(), pool.status().weight()), (0, 0));
    // And once polled out, the permit has the slot and the acquire nothing: its drop gives
    // nothing back a second time.
    let mut acquire = pool.acquire(Profile::write());
    let Poll::Ready(Ok(permit)) = acquire.poll(&mut Context::from_waker(Waker::noop())) else {
        panic!("room")
    };
    drop(acquire);
    assert_eq!(pool.status().busy(), 1, "the permit still holds it");
    drop(permit);
    assert_eq!(pool.status().busy(), 0);
}

#[test]
fn try_acquire_takes_a_free_slot_and_returns_busy_at_slot_or_weight_limits() {
    let policy = Policy {
        weight_limits: [10, 10, 10, 10],
        ..Policy::for_slots(4)
    };
    let (pool, _scheduler) = Pool::<Req, Res>::new(4, 16, policy);

    let first = pool
        .try_acquire_weighted(Profile::background(), 4)
        .expect("slot free");
    assert!((1..=4).contains(&first.slot()));
    assert!(!first.queued());
    assert_eq!((pool.status().busy(), pool.status().weight()), (1, 4));

    let second = pool
        .try_acquire_weighted(Profile::background(), 6)
        .expect("under weight limit");
    assert_ne!(second.slot(), first.slot());
    assert_eq!((pool.status().busy(), pool.status().weight()), (2, 10));

    // Weight limit (10) reached even though two slots are free.
    assert_eq!(
        pool.try_acquire(Profile::interactive()).unwrap_err(),
        crate::TryAcquireError::Busy
    );
    drop(second);
    assert_eq!((pool.status().busy(), pool.status().weight()), (1, 4));

    // Fill to Background's default slot limit (3 of 4).
    let a = pool.try_acquire(Profile::background()).expect("slot 2");
    let b = pool.try_acquire(Profile::background()).expect("slot 3");
    assert_eq!(
        pool.try_acquire(Profile::background()).unwrap_err(),
        crate::TryAcquireError::Busy
    );
    // Interactive can still take the fourth slot.
    let c = pool
        .try_acquire(Profile::interactive())
        .expect("fourth slot");
    assert_eq!(
        pool.try_acquire(Profile::critical()).unwrap_err(),
        crate::TryAcquireError::Busy
    );

    drop((first, a, b, c));
    assert_eq!((pool.status().busy(), pool.status().weight()), (0, 0));
    #[cfg(feature = "metrics")]
    {
        let m = pool.metrics();
        assert_eq!((m.requests_in_use, m.rejected, m.full), (0, 0, 0));
    }
}

#[test]
fn try_acquire_does_not_bypass_queued_waiters_or_non_shedding_floor() {
    let (pool, mut scheduler) = pool(1);
    let held = pool.try_acquire(Profile::interactive()).expect("free");

    // Two waiters so the scheduler holds the queue and marks Interactive queued.
    let mut w1 = queued(&pool, Profile::interactive());
    let mut w2 = queued(&pool, Profile::interactive());
    tick(&mut scheduler);
    assert_ne!(pool.status().queued() & queued_bit(Priority::Interactive), 0);

    // Even once the slot is released, try_acquire at or below the queued rank returns Busy.
    drop(held);
    assert_eq!(
        pool.try_acquire(Profile::interactive()).unwrap_err(),
        crate::TryAcquireError::Busy
    );
    assert_eq!(
        pool.try_acquire(Profile::background()).unwrap_err(),
        crate::TryAcquireError::Busy
    );

    // Drain the queued waiters cleanly.
    tick(&mut scheduler);
    drop(granted(&mut w1));
    tick(&mut scheduler);
    drop(granted(&mut w2));
    tick(&mut scheduler);
    assert_eq!(pool.status().busy(), 0);

    // Non-shedding raise_floor returns Busy (not Rejected) below the floor.
    pool.raise_floor(Priority::Interactive);
    assert_eq!(
        pool.try_acquire(Profile::background()).unwrap_err(),
        crate::TryAcquireError::Busy
    );
    let ok = pool
        .try_acquire(Profile::interactive())
        .expect("at floor");
    drop(ok);
    pool.lower_floor(Priority::BestEffort);
    drop(
        pool.try_acquire(Profile::background())
            .expect("floor lowered"),
    );
}

#[test]
fn try_acquire_returns_rejected_when_shedding_or_policy_refuses() {
    let (pool, _scheduler) = pool(2);

    // Default Policy::accepts rejects Hold::OpenEnded.
    let open_ended = Profile::new(
        Access::Read,
        Hold::OpenEnded,
        Sharing::Unshared,
        Priority::Critical,
    );
    assert_eq!(
        pool.try_acquire(open_ended).unwrap_err(),
        crate::TryAcquireError::Rejected
    );

    // Shedding below Interactive rejects Background/BestEffort, admits Interactive/Critical.
    pool.shed_below(Priority::Interactive);
    assert_eq!(
        pool.try_acquire(Profile::background()).unwrap_err(),
        crate::TryAcquireError::Rejected
    );
    assert_eq!(
        pool.try_acquire(Profile::best_effort()).unwrap_err(),
        crate::TryAcquireError::Rejected
    );
    // Exclusive below the shedding floor is also Rejected.
    assert_eq!(
        pool.try_acquire(Profile::exclusive().with_priority(Priority::Background))
            .unwrap_err(),
        crate::TryAcquireError::Rejected
    );
    drop(
        pool.try_acquire(Profile::interactive())
            .expect("at shedding floor"),
    );
    #[cfg(feature = "metrics")]
    assert_eq!(pool.metrics().rejected, 4);

    pool.lower_floor(Priority::BestEffort);
    drop(
        pool.try_acquire(Profile::background())
            .expect("shedding cleared"),
    );
}

#[test]
fn try_acquire_returns_busy_for_exclusive_and_during_exclusive_drain() {
    let (pool, mut scheduler) = pool(2);

    // Exclusive jobs require the scheduler to coordinate the drain.
    assert_eq!(
        pool.try_acquire(Profile::exclusive()).unwrap_err(),
        crate::TryAcquireError::Busy
    );

    // Start an exclusive drain and hold exclusive via acquire.
    let mut excl = queued(&pool, Profile::exclusive());
    tick(&mut scheduler);
    let excl_permit = granted(&mut excl);
    assert_eq!(pool.status().exclusive(), ExclusiveState::Held);

    // Ordinary and even bypass-eligible Critical return Busy on try_acquire (bypass goes
    // through the scheduler).
    assert_eq!(
        pool.try_acquire(Profile::interactive()).unwrap_err(),
        crate::TryAcquireError::Busy
    );
    assert_eq!(
        pool.try_acquire(Profile::critical()).unwrap_err(),
        crate::TryAcquireError::Busy
    );

    drop(excl_permit);
    tick(&mut scheduler);
    drop(
        pool.try_acquire(Profile::interactive())
            .expect("exclusive ended"),
    );
}

#[test]
fn try_acquire_owned_and_dynamic_pool_work_without_cloning_on_failure() {
    let (pool, _scheduler) = Pool::slots(1).build();
    let baseline_holders = pool.holders();

    let owned = pool
        .try_acquire_owned_weighted(Profile::interactive(), 2)
        .expect("free");
    assert_eq!(pool.holders(), baseline_holders + 1);
    assert_eq!((pool.status().busy(), pool.status().weight()), (1, 2));

    // Failing try_acquire_owned does not touch the handle count.
    assert_eq!(
        pool.try_acquire_owned(Profile::interactive()).unwrap_err(),
        crate::TryAcquireError::Busy
    );
    assert_eq!(pool.holders(), baseline_holders + 1);

    let slot = thread::spawn(move || {
        let slot = owned.slot();
        drop(owned);
        slot
    })
    .join()
    .unwrap();
    assert_eq!(slot, 1);
    assert_eq!(pool.holders(), baseline_holders);
    assert_eq!((pool.status().busy(), pool.status().weight()), (0, 0));

    // DynamicPool mirrors all four try_acquire methods.
    let (dyn_pool, _dyn_scheduler) = crate::DynamicPool::builder(2).build();
    let p1 = dyn_pool
        .try_acquire(Profile::interactive())
        .expect("slot 1");
    let p2 = dyn_pool
        .try_acquire_owned_weighted(Profile::interactive(), 3)
        .expect("slot 2");
    assert_eq!(
        dyn_pool.try_acquire_weighted(Profile::interactive(), 1).unwrap_err(),
        crate::TryAcquireError::Busy
    );
    assert_eq!(
        dyn_pool
            .try_acquire_owned_weighted(Profile::interactive(), 1)
            .unwrap_err(),
        crate::TryAcquireError::Busy
    );
    drop((p1, p2));
    assert_eq!(dyn_pool.status().busy(), 0);

    // Display and core::error::Error.
    let busy: &dyn core::error::Error = &crate::TryAcquireError::Busy;
    let rejected: &dyn core::error::Error = &crate::TryAcquireError::Rejected;
    assert!(!busy.to_string().is_empty());
    assert!(!rejected.to_string().is_empty());
    assert!(busy.source().is_none());
    assert!(rejected.source().is_none());
}
