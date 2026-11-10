//! What a request costs in heap allocations, counted by the test binary's global allocator.
//! There is one allocator per binary, so it lives here under `cfg(test)` and serves every
//! test in the lib, but it counts per thread: the harness runs tests side by side, and this
//! one drives the scheduler on its own thread, so its own thread's count is the whole story.

use std::{
    alloc::{
        GlobalAlloc,
        Layout,
        System,
    },
    cell::Cell,
    time::Instant,
};

use super::*;
use crate::profile::Profile;

/// The system allocator, counting on the calling thread. A `realloc` is one allocation, of
/// the new size, and one deallocation.
struct Counting(System);

#[global_allocator]
static ALLOCATOR: Counting = Counting(System);

thread_local! {
    /// This thread's tally. Const and without a destructor, so reading it from inside the
    /// allocator neither allocates nor registers anything.
    static TALLY: Cell<Tally> = const { Cell::new(Tally::ZERO) };
}

/// Allocations, deallocations and bytes allocated, so far, on one thread.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct Tally {
    allocations: usize,
    deallocations: usize,
    bytes: usize,
}

impl Tally {
    const ZERO: Tally = Tally {
        allocations: 0,
        deallocations: 0,
        bytes: 0,
    };

    /// What happened between `before` and this.
    fn since(self, before: Tally) -> Tally {
        Tally {
            allocations: self.allocations - before.allocations,
            deallocations: self.deallocations - before.deallocations,
            bytes: self.bytes - before.bytes,
        }
    }
}

/// The calling thread's tally as it stands.
fn tally() -> Tally {
    TALLY.with(Cell::get)
}

fn count(allocations: usize, deallocations: usize, bytes: usize) {
    TALLY.with(|tally| {
        let was = tally.get();
        tally.set(Tally {
            allocations: was.allocations + allocations,
            deallocations: was.deallocations + deallocations,
            bytes: was.bytes + bytes,
        });
    });
}

// SAFETY: every call is passed on to the system allocator as it came; only the counting is
// added, and that touches nothing the allocator hands out.
unsafe impl GlobalAlloc for Counting {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        count(1, 0, layout.size());
        // SAFETY: the caller's contract, passed on.
        unsafe { self.0.alloc(layout) }
    }

    unsafe fn alloc_zeroed(&self, layout: Layout) -> *mut u8 {
        count(1, 0, layout.size());
        // SAFETY: as above.
        unsafe { self.0.alloc_zeroed(layout) }
    }

    unsafe fn dealloc(&self, ptr: *mut u8, layout: Layout) {
        count(0, 1, 0);
        // SAFETY: as above.
        unsafe { self.0.dealloc(ptr, layout) }
    }

    unsafe fn realloc(&self, ptr: *mut u8, layout: Layout, new_size: usize) -> *mut u8 {
        count(1, 1, new_size);
        // SAFETY: as above.
        unsafe { self.0.realloc(ptr, layout, new_size) }
    }
}

type P = &'static str;
type A = u32;

/// One solo write, start to finish, on this thread: submit; a pass, which departs it and
/// whose dispatch is the runner, completing it on the spot; a pass, which finishes it; and
/// the drop of the ticket, which frees the index.
fn solo(pool: &Pool<P, A>, scheduler: &mut Scheduler<P, A>, now: Instant) {
    let ticket = pool
        .submit(Submission::new(Profile::write(), "solo"))
        .unwrap();
    scheduler.pass(now, &mut |departure| pool.complete(&departure));
    scheduler.pass(now, &mut |_| unreachable!("nothing else waits"));
    assert_eq!(ticket.state(), State::Done);
    drop(ticket);
}

/// Three identical keyed reads, start to finish, on this thread: the first leads a trip and
/// the other two ride it, which the dispatch checks before completing it as `solo` does.
fn ride(pool: &Pool<P, A>, scheduler: &mut Scheduler<P, A>, now: Instant) {
    let read = Submission::new(Profile::read(), "ride").keyed(7);
    let tickets = [(); 3].map(|()| pool.submit(read).unwrap());
    scheduler.pass(now, &mut |departure| {
        assert_eq!(pool.members(&departure).count(), 3);
        pool.complete(&departure);
    });
    scheduler.pass(now, &mut |_| unreachable!("nothing else waits"));
    assert!(tickets.iter().all(|ticket| ticket.state() == State::Done));
    drop(tickets);
}

/// The numbers are the code's as it stands, not a wish. A request costs nothing on the heap:
/// a trip's members are linked through their nodes, so standing a trip, joining it and
/// handing it to a runner as a `Departure` allocate nothing, on the scheduler's side or the
/// runner's. The caller allocates nothing to submit, poll or drop, and nothing is allocated per
/// pass. Change these on purpose or not at all.
#[test]
fn a_warm_pool_allocates_nothing_per_solo_request_or_per_trip_of_three() {
    let (pool, mut scheduler) = Pool::<P, A>::new(4, 64, Policy::for_slots(4));
    let now = Instant::now();
    // Warm, so that what is counted is the steady state.
    for _ in 0..4 {
        solo(&pool, &mut scheduler, now);
        ride(&pool, &mut scheduler, now);
    }

    const REQUESTS: usize = 16;
    let before = tally();
    for _ in 0..REQUESTS {
        solo(&pool, &mut scheduler, now);
    }
    assert_eq!(
        tally().since(before),
        Tally::ZERO,
        "nothing per solo request"
    );

    const TRIPS: usize = 8;
    let before = tally();
    for _ in 0..TRIPS {
        ride(&pool, &mut scheduler, now);
    }
    assert_eq!(
        tally().since(before),
        Tally::ZERO,
        "nothing per trip of three"
    );
}

/// One lease the fast path takes, start to finish: take it, poll it out, drop it.
fn fast_lease(pool: &Pool<P, A>) {
    let mut leasing = pool.lease(Profile::write()).unwrap();
    let Poll::Ready(Some(lease)) = leasing.poll(&mut Context::from_waker(std::task::Waker::noop()))
    else {
        panic!("taken at once")
    };
    drop(lease);
}

/// One lease the scheduler grants, start to finish, with every slot held: queue it; a pass,
/// which finds no room and marks its rank; give a slot back; a pass, which grants it; poll it
/// out and drop it, which completes the trip; a pass, which retires it.
fn granted_lease(pool: &Pool<P, A>, scheduler: &mut Scheduler<P, A>, now: Instant) {
    let cx = &mut Context::from_waker(std::task::Waker::noop());
    let held = [(); 4].map(|()| {
        let mut leasing = pool.lease(Profile::write()).unwrap();
        let Poll::Ready(Some(lease)) = leasing.poll(cx) else {
            panic!("room")
        };
        lease
    });
    let mut leasing = pool.lease(Profile::write()).unwrap();
    assert!(leasing.poll(cx).is_pending());
    scheduler.pass(now, &mut |_| unreachable!("granted, not dispatched"));
    drop(held);
    scheduler.pass(now, &mut |_| unreachable!("granted, not dispatched"));
    let Poll::Ready(Some(lease)) = leasing.poll(cx) else {
        panic!("granted")
    };
    drop(lease);
    scheduler.pass(now, &mut |_| unreachable!("nothing else waits"));
}

/// A lease costs nothing on the heap either way: the fast path touches two words and a slot,
/// and the scheduler's grant travels in the request's lease word.
#[test]
fn a_warm_pool_allocates_nothing_per_lease_taken_at_once_or_granted() {
    let (pool, mut scheduler) = Pool::<P, A>::new(4, 64, Policy::for_slots(4));
    let now = Instant::now();
    for _ in 0..4 {
        fast_lease(&pool);
        granted_lease(&pool, &mut scheduler, now);
    }
    let before = tally();
    for _ in 0..16 {
        fast_lease(&pool);
    }
    assert_eq!(
        tally().since(before),
        Tally::ZERO,
        "nothing per lease taken at once"
    );
    let before = tally();
    for _ in 0..8 {
        granted_lease(&pool, &mut scheduler, now);
    }
    assert_eq!(
        tally().since(before),
        Tally::ZERO,
        "nothing per lease granted"
    );
    assert_eq!(pool.ledger(), Ledger::new(4));
}
