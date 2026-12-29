//! Owned permits. An [`OwnedAcquire`] and an [`OwnedPermit`] do what an `Acquire` and a `Permit`
//! do, by way of them, so what is tested here is their own: the handle they carry and where it
//! goes, and that whatever they hold is given back once, wherever they are dropped.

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
        atomic::{
            AtomicUsize,
            Ordering,
        },
        mpsc,
    },
    task::{
        RawWaker,
        RawWakerVTable,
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
    Policy,
    pool::{
        Error,
        Pool,
    },
    profile::{
        Priority,
        Profile,
    },
    scheduler::{
        Scheduler,
        still,
    },
    status::{
        ExclusiveState,
        PoolStatus,
    },
};

type Req = &'static str;
type Res = u32;

fn pool(slots: u16) -> (Pool<Req, Res>, Scheduler<Req, Res>) {
    Pool::new(slots, 32, Policy::for_slots(slots))
}

/// A tick, by a clock that stands still. A permit's caller runs its own work, so nothing is
/// dispatched.
fn tick(scheduler: &mut Scheduler<Req, Res>) {
    scheduler.tick(still(), &mut |dispatch| {
        panic!("acquires are not dispatched: {dispatch:?}")
    });
}

fn cx() -> Context<'static> {
    Context::from_waker(Waker::noop())
}

/// The permit `acquire` resolves to at this poll.
fn resolved(acquire: &mut OwnedAcquire<Req, Res>) -> OwnedPermit<Req, Res> {
    match acquire.poll(&mut cx()) {
        Poll::Ready(Ok(permit)) => permit,
        other => panic!("{other:?}"),
    }
}

/// An owned permit the fast path took at once.
fn fast(pool: &Pool<Req, Res>, profile: Profile) -> OwnedPermit<Req, Res> {
    let mut acquire = pool.acquire_owned(profile);
    assert_eq!(acquire.index(), 0, "the fast path took it");
    let permit = resolved(&mut acquire);
    assert!(!permit.queued());
    permit
}

/// An owned acquire the fast path turned to the scheduler.
fn queued(pool: &Pool<Req, Res>, profile: Profile) -> OwnedAcquire<Req, Res> {
    let mut acquire = pool.acquire_owned(profile);
    assert_ne!(acquire.index(), 0, "sent to the scheduler");
    assert!(acquire.poll(&mut cx()).is_pending(), "waiting for a grant");
    acquire
}

fn no_request_is_claimed(pool: &Pool<Req, Res>) -> bool {
    (1..=32).all(|index| !pool.shared().requests.is_claimed(index))
}

struct Counter(AtomicUsize);

impl Wake for Counter {
    fn wake(self: Arc<Self>) {
        self.0.fetch_add(1, Ordering::AcqRel);
    }
}

struct Unpark(thread::Thread);

impl Wake for Unpark {
    fn wake(self: Arc<Self>) {
        self.0.unpark();
    }
}

#[test]
fn an_owned_acquire_takes_a_slot_at_once_and_its_permit_gives_it_back() {
    let (pool, mut scheduler) = pool(2);
    let permit = fast(&pool, Profile::write());
    assert!((1..=2).contains(&permit.slot()));
    assert!(pool.shared().slots.is_claimed(permit.slot()));
    assert!(
        core::ptr::eq(permit.pool().shared(), pool.shared()),
        "the pool it was asked of"
    );
    assert_eq!(pool.status().busy(), 1);
    assert!(
        !pool.park_state().is_notified(),
        "the scheduler hears nothing of it"
    );
    assert_eq!(pool.shared().queue.len(), 0, "nothing queued");
    let other = fast(&pool, Profile::read());
    assert_ne!(other.slot(), permit.slot(), "a slot each");
    assert_eq!(
        format!("{permit:?}"),
        format!("OwnedPermit {{ slot: {}, queued: false }}", permit.slot())
    );
    let slot = permit.slot();
    drop(permit);
    assert!(!pool.shared().slots.is_claimed(slot));
    assert_eq!(pool.status().busy(), 1);
    drop(other);
    assert_eq!(pool.status(), PoolStatus::new(2), "all back");
    tick(&mut scheduler);
    assert!(scheduler.try_park(), "nothing to do");
}

/// One clone of the handle for each owned acquire, made as it is asked for. The permit takes
/// that handle as the acquire resolves, so resolving clones nothing; and an acquire that
/// resolves to no permit lets its handle go there and then.
#[test]
fn the_handle_an_owned_acquire_was_made_with_goes_into_its_permit() {
    // One slot, and at most one request waiting.
    let (pool, mut scheduler) = Pool::<Req, Res>::new(1, 1, Policy::for_slots(1));
    let before = pool.holders();
    let mut acquire = pool.acquire_owned(Profile::write());
    assert_eq!(pool.holders(), before + 1, "one clone, as it is asked for");
    let held = resolved(&mut acquire);
    assert_eq!(pool.holders(), before + 1, "moved, not cloned");
    drop(acquire);
    assert_eq!(pool.holders(), before + 1, "resolved, it held none");

    let mut waiting = queued(&pool, Profile::write());
    assert_eq!(pool.holders(), before + 2);
    let mut full = pool.acquire_owned(Profile::write());
    assert_eq!(pool.holders(), before + 3);
    assert_eq!(
        format!("{full:?}"),
        "OwnedAcquire { ready: false, index: 0, unqueued: Full }"
    );
    assert!(matches!(
        full.poll(&mut cx()),
        Poll::Ready(Err(Error::Full))
    ));
    assert_eq!(pool.holders(), before + 2, "no permit to take it: let go");
    drop(full);
    assert_eq!(pool.holders(), before + 2);

    tick(&mut scheduler);
    drop(held);
    assert_eq!(pool.holders(), before + 1);
    tick(&mut scheduler);
    let granted = resolved(&mut waiting);
    assert!(granted.queued(), "the scheduler granted it");
    assert_eq!(pool.holders(), before + 1, "moved, not cloned");
    drop(waiting);
    drop(granted);
    assert_eq!(pool.holders(), before);
    tick(&mut scheduler);
    assert_eq!(pool.status(), PoolStatus::new(1));
}

#[test]
fn an_owned_acquire_with_no_room_is_granted_by_the_scheduler_and_wakes_its_caller() {
    let (pool, mut scheduler) = pool(2);
    let counter = Arc::new(Counter(AtomicUsize::new(0)));
    let waker = Waker::from(Arc::clone(&counter));
    let held = [(); 2].map(|()| fast(&pool, Profile::write()));
    let mut acquire = pool.acquire_owned(Profile::write());
    assert!(
        acquire.poll(&mut Context::from_waker(&waker)).is_pending(),
        "no room: it waits for the scheduler"
    );
    let index = acquire.index();
    assert_eq!(
        format!("{acquire:?}"),
        format!("OwnedAcquire {{ ready: false, index: {index}, unqueued: None }}")
    );
    tick(&mut scheduler);
    let [first, second] = held;
    drop(first);
    tick(&mut scheduler);
    assert_eq!(counter.0.load(Ordering::Acquire), 1, "the caller is woken");
    let permit = resolved(&mut acquire);
    assert!(permit.queued(), "the scheduler granted it");
    assert_eq!(
        format!("{acquire:?}"),
        "OwnedAcquire { ready: false, index: 0, unqueued: None }"
    );
    drop(acquire);
    assert_eq!(pool.status().busy(), 2);
    drop(permit);
    drop(second);
    tick(&mut scheduler);
    assert_eq!(pool.status(), PoolStatus::new(2));
    assert_eq!(
        counter.0.load(Ordering::Acquire),
        1,
        "the finish wakes nobody: the caller left before the complete"
    );
    assert!(
        no_request_is_claimed(&pool),
        "the request's index is free again"
    );
}

#[test]
fn an_owned_acquire_dropped_gives_up_whatever_it_had() {
    let (pool, mut scheduler) = pool(1);
    let before = pool.holders();

    // A slot the fast path took, never polled out.
    let unpolled = pool.acquire_owned(Profile::write());
    assert_eq!(pool.status().busy(), 1);
    assert_eq!(
        format!("{unpolled:?}"),
        "OwnedAcquire { ready: true, index: 0, unqueued: None }"
    );
    drop(unpolled);
    assert_eq!(pool.status().busy(), 0, "the slot went back");

    // A place in the queue.
    let held = fast(&pool, Profile::write());
    let waiting = queued(&pool, Profile::write());
    let index = waiting.index();
    drop(waiting);
    tick(&mut scheduler);
    assert!(
        !pool.shared().requests.is_claimed(index),
        "cancelled: rejected and freed"
    );
    assert_eq!(pool.status().queued(), 0, "nothing waits");

    // A grant, never polled out.
    let granted = queued(&pool, Profile::write());
    let index = granted.index();
    tick(&mut scheduler);
    drop(held);
    tick(&mut scheduler);
    assert_eq!(pool.status().busy(), 1, "granted, held");
    drop(granted);
    assert_eq!(pool.status().busy(), 0, "completed by the drop");
    tick(&mut scheduler);
    assert!(!pool.shared().requests.is_claimed(index));

    assert_eq!(pool.status(), PoolStatus::new(1));
    assert_eq!(pool.holders(), before, "and every handle with it");
}

#[test]
#[should_panic(expected = "polled after it resolved")]
fn an_owned_acquire_that_gave_its_permit_is_not_polled_again() {
    let (pool, _scheduler) = pool(1);
    let mut acquire = pool.acquire_owned(Profile::write());
    let _permit = resolved(&mut acquire);
    let _ = acquire.poll(&mut cx());
}

#[test]
#[should_panic(expected = "polled after it resolved")]
fn an_owned_acquire_that_said_the_pool_was_full_is_not_polled_again() {
    let (pool, _scheduler) = Pool::<Req, Res>::new(1, 1, Policy::for_slots(1));
    let _held = fast(&pool, Profile::write());
    let _waiting = queued(&pool, Profile::write());
    let mut full = pool.acquire_owned(Profile::write());
    assert!(full.poll(&mut cx()).is_ready());
    let _ = full.poll(&mut cx());
}

#[test]
fn an_owned_acquire_the_scheduler_rejects_says_so_and_holds_nothing() {
    let (pool, mut scheduler) = pool(1);
    let before = pool.holders();
    // Best-effort work with no room is rejected.
    let held = fast(&pool, Profile::write());
    let mut best_effort = queued(&pool, Profile::best_effort());
    tick(&mut scheduler);
    assert!(matches!(
        best_effort.poll(&mut cx()),
        Poll::Ready(Err(Error::Rejected))
    ));
    assert_eq!(pool.holders(), before + 1, "the permit's, and no other");
    drop(best_effort);
    drop(held);
    assert_eq!(pool.status(), PoolStatus::new(1));
    assert!(no_request_is_claimed(&pool));
}

/// An exclusive permit is the one whose drop does most: it ends the exclusive state. Dropped
/// here on another thread, which a borrowed permit could reach only inside a scope.
#[test]
fn an_owned_exclusive_permit_ends_the_exclusive_state_wherever_it_drops() {
    let (pool, mut scheduler) = pool(2);
    let held = fast(&pool, Profile::write());
    let mut job = queued(&pool, Profile::exclusive());
    tick(&mut scheduler);
    assert_eq!(pool.status().exclusive(), ExclusiveState::Draining);
    drop(held);
    tick(&mut scheduler);
    let permit = resolved(&mut job);
    assert_eq!(pool.status().exclusive(), ExclusiveState::Held);
    thread::spawn(move || drop(permit)).join().unwrap();
    assert_eq!(
        pool.status().exclusive(),
        ExclusiveState::Open,
        "ended by the drop"
    );
    drop(job);
    tick(&mut scheduler);
    assert_eq!(pool.status(), PoolStatus::new(2));
}

#[test]
fn an_owned_weighted_permit_gives_its_weight_back_with_its_slot() {
    let (pool, _scheduler) = pool(4);
    let mut acquire = pool.acquire_owned_weighted(Profile::write(), 12);
    let heavy = resolved(&mut acquire);
    assert_eq!(pool.status().busy(), 1);
    assert_eq!(pool.status().weight(), 12);
    drop(heavy);
    assert_eq!(pool.status(), PoolStatus::new(4));
}

/// An owned permit may be all that holds the pool. Its slot goes back to a pool nobody else
/// will look at, and the pool goes with it.
#[test]
fn an_owned_permit_may_outlive_every_handle_and_the_scheduler() {
    let (pool, scheduler) = pool(1);
    let permit = fast(&pool, Profile::write());
    drop(scheduler);
    drop(pool);
    assert_eq!(permit.pool().holders(), 1, "kept by its permit alone");
    assert_eq!(permit.pool().status().busy(), 1);
    drop(permit);
}

/// The same, for a slot the scheduler granted, with an acquire still waiting behind it: the
/// one completes a group no scheduler will retire, and the other gives up a request no
/// scheduler will reject. Nothing is leaked, which Miri checks.
#[test]
fn owned_acquires_may_outlive_every_handle_and_the_scheduler() {
    let (pool, mut scheduler) = pool(1);
    let held = fast(&pool, Profile::write());
    let mut first = queued(&pool, Profile::write());
    let second = queued(&pool, Profile::write());
    tick(&mut scheduler);
    drop(held);
    tick(&mut scheduler);
    let granted = resolved(&mut first);
    assert!(granted.queued());
    drop(scheduler);
    drop(pool);
    drop(first);
    assert_eq!(granted.pool().holders(), 2, "the permit and the acquire");
    drop(granted);
    drop(second);
}

fn clone_panics(_: *const ()) -> RawWaker {
    panic!("a waker that cannot be cloned")
}

fn nothing(_: *const ()) {}

static CLONE_PANICS: RawWakerVTable = RawWakerVTable::new(clone_panics, nothing, nothing, nothing);

/// A poll that unwinds gives the request up as a drop would, and once: the acquire put
/// together for the poll is dropped by the unwinding, and the owned one is left with nothing
/// to give up again. A waker's clone is what can panic inside a poll.
#[test]
fn a_poll_that_panics_gives_the_request_up_once() {
    let (pool, mut scheduler) = pool(1);
    let before = pool.holders();
    let held = fast(&pool, Profile::write());
    let mut acquire = pool.acquire_owned(Profile::write());
    let index = acquire.index();
    assert_ne!(index, 0, "sent to the scheduler");
    // SAFETY: the vtable's functions read nothing through the pointer, which points at nothing.
    let waker = unsafe { Waker::from_raw(RawWaker::new(core::ptr::null(), &CLONE_PANICS)) };
    let unwound = catch_unwind(AssertUnwindSafe(|| {
        acquire.poll(&mut Context::from_waker(&waker)).is_ready()
    }));
    assert!(unwound.is_err(), "registering the waker clones it");
    assert_eq!(acquire.index(), 0, "nothing left to give up");
    assert_eq!(pool.holders(), before + 1, "its handle went with it");
    tick(&mut scheduler);
    assert!(
        !pool.shared().requests.is_claimed(index),
        "given up: rejected and freed"
    );
    drop(acquire);
    drop(held);
    tick(&mut scheduler);
    assert_eq!(pool.status(), PoolStatus::new(1));
    assert_eq!(pool.holders(), before);
    drop(fast(&pool, Profile::write()));
}

/// Owned permits taken on some threads and dropped on another, against a driver thread: never
/// more than the slots at once, and everything back at the end. No thread here borrows the
/// pool: each has a handle, and each permit carries its own to where it is dropped.
#[test]
fn owned_permits_cross_threads_and_never_hold_more_than_the_slots() {
    const SLOTS: u16 = 3;
    const CALLERS: usize = if cfg!(miri) { 3 } else { 6 };
    const ROUNDS: usize = if cfg!(miri) { 20 } else { 2_000 };
    let (pool, scheduler) = Pool::<Req, Res>::new(SLOTS, 64, Policy::for_slots(SLOTS));
    let handle = crate::driver::spawn(pool.clone(), scheduler, |_| unreachable!());
    let holding = Arc::new(AtomicUsize::new(0));
    let peak = Arc::new(AtomicUsize::new(0));
    let (give, given) = mpsc::channel::<OwnedPermit<Req, Res>>();
    let dropper = {
        let holding = Arc::clone(&holding);
        thread::spawn(move || {
            let mut dropped = 0;
            for permit in given {
                // Counted out before it is given back, and in after it was taken: the count
                // is never more than the permits out.
                holding.fetch_sub(1, Ordering::AcqRel);
                drop(permit);
                dropped += 1;
            }
            dropped
        })
    };
    let callers: Vec<_> = (0..CALLERS)
        .map(|caller| {
            let (pool, holding, peak, give) = (
                pool.clone(),
                Arc::clone(&holding),
                Arc::clone(&peak),
                give.clone(),
            );
            thread::spawn(move || {
                let waker = Waker::from(Arc::new(Unpark(thread::current())));
                let mut cx = Context::from_waker(&waker);
                let priority = [
                    Priority::Background,
                    Priority::Interactive,
                    Priority::Critical,
                ][caller % 3];
                for _ in 0..ROUNDS {
                    let mut acquire = pool.acquire_owned(Profile::write().with_priority(priority));
                    // Under Miri the clock moves with the code that runs, the driver's spin
                    // included, and the caller at background priority waits most of the test
                    // for its turn: five to ten of Miri's seconds, in six runs of this test
                    // alone, where it waits a little over the starvation timeout on a
                    // processor. So there a grant is given as long as quiescence is, below.
                    let patience = if cfg!(miri) { 600 } else { 10 };
                    let deadline = Instant::now() + Duration::from_secs(patience);
                    let permit = loop {
                        if let Poll::Ready(permit) = acquire.poll(&mut cx) {
                            break permit.expect("nothing here is rejected");
                        }
                        assert!(Instant::now() < deadline, "an acquire was never granted");
                        thread::park_timeout(Duration::from_millis(1));
                    };
                    let now = holding.fetch_add(1, Ordering::AcqRel) + 1;
                    peak.fetch_max(now, Ordering::AcqRel);
                    give.send(permit).expect("the dropper outlives the callers");
                }
            })
        })
        .collect();
    drop(give);
    for caller in callers {
        caller.join().unwrap();
    }
    assert_eq!(dropper.join().unwrap(), CALLERS * ROUNDS, "every permit");
    // Quiescent first, as for the borrowed permits: the driver retires a granted permit's
    // group on a tick after its drop.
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
    assert!(
        peak.load(Ordering::Acquire) <= usize::from(SLOTS),
        "never over"
    );
    assert!((1..=SLOTS).all(|slot| !pool.shared().slots.is_claimed(slot)));
}

/// What the owned forms are for: a permit asked for in one task and held by another, with no
/// scope to tie them. Each task awaits its permit and hands it to a task that works under it.
#[cfg(feature = "tokio")]
#[test]
fn an_owned_permit_is_moved_into_a_spawned_task() {
    const SLOTS: u16 = 2;
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_time()
        .build()
        .unwrap();
    runtime.block_on(async {
        // Room for every task to wait at once: by default a pool this small has room for
        // sixty-four requests, and keeps four of them back from interactive work.
        let (pool, scheduler) = Pool::<Req, Res>::builder(SLOTS)
            .max_requests(128)
            .spawn_tokio();
        let holding = Arc::new(AtomicUsize::new(0));
        let mut asked = Vec::new();
        for _ in 0..if cfg!(miri) { 8 } else { 64 } {
            let (pool, holding) = (pool.clone(), Arc::clone(&holding));
            asked.push(tokio::spawn(async move {
                let permit = pool
                    .acquire_owned(Profile::write())
                    .await
                    .expect("nothing here is rejected");
                tokio::spawn(async move {
                    let now = holding.fetch_add(1, Ordering::AcqRel) + 1;
                    assert!(now <= usize::from(SLOTS), "never over");
                    tokio::task::yield_now().await;
                    holding.fetch_sub(1, Ordering::AcqRel);
                    drop(permit);
                })
                .await
                .unwrap();
            }));
        }
        for asked in asked {
            asked.await.unwrap();
        }
        assert_eq!(pool.status().busy(), 0, "every slot back");
        scheduler.stop();
        scheduler.join().await.unwrap();
    });
}
