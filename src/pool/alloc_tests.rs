//! What a request costs in heap allocations, counted by the test binary's global allocator.
//! There is one allocator per binary, so it lives here under `cfg(test)` and serves every
//! test in the lib, but it counts per thread: the harness runs tests side by side, and this
//! one drives the scheduler on its own thread, so its own thread's count is the whole story.

use core::{
    fmt,
    task::{
        Context,
        Poll,
    },
};
use std::{
    alloc::{
        GlobalAlloc,
        Layout,
        System,
    },
    cell::Cell,
    pin::pin,
    time::Instant,
};

use super::*;
use crate::{
    node::Submission,
    policy::Policy,
    profile::{
        Priority,
        Profile,
    },
    request::State,
    scheduler::Scheduler,
    status::PoolStatus,
};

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

type Req = &'static str;
type Res = u32;

/// One unshared write, start to finish, on this thread: submit; a tick, which dispatches it and
/// whose dispatch is the runner, completing it on the spot; a tick, which finishes it; and
/// the drop of the ticket, which frees the index.
fn unshared(pool: &Pool<Req, Res>, scheduler: &mut Scheduler<Req, Res>, now: Instant) {
    let ticket = pool.submit(Submission::new(Profile::write(), "unshared"));
    scheduler.tick(now, &mut |dispatch| pool.complete(&dispatch));
    scheduler.tick(now, &mut |_| unreachable!("nothing else waits"));
    assert_eq!(ticket.state(), State::Done);
    drop(ticket);
}

/// Three identical keyed reads, start to finish, on this thread: the first leads a group and
/// the other two follow it, which the dispatch checks before completing it as `unshared` does.
fn coalesce(pool: &Pool<Req, Res>, scheduler: &mut Scheduler<Req, Res>, now: Instant) {
    let read = Submission::new(Profile::read(), "coalesce").with_key(7);
    let tickets = [(); 3].map(|()| pool.submit(read));
    scheduler.tick(now, &mut |dispatch| {
        assert_eq!(pool.members(&dispatch).count(), 3);
        pool.complete(&dispatch);
    });
    scheduler.tick(now, &mut |_| unreachable!("nothing else waits"));
    assert!(tickets.iter().all(|ticket| ticket.state() == State::Done));
    drop(tickets);
}

/// The numbers are the code's as it stands, not a wish. A request costs nothing on the heap:
/// a group's members are linked through their nodes, so standing a group, joining it and
/// handing it to a runner as a `Dispatch` allocate nothing, on the scheduler's side or the
/// runner's. The caller allocates nothing to submit, poll or drop, and nothing is allocated per
/// tick. Change these on purpose or not at all.
#[test]
fn a_warm_pool_allocates_nothing_per_unshared_request_or_per_group_of_three() {
    let (pool, mut scheduler) = Pool::<Req, Res>::new(4, 64, Policy::for_slots(4));
    let now = Instant::now();
    // Warm, so that what is counted is the steady state.
    for _ in 0..4 {
        unshared(&pool, &mut scheduler, now);
        coalesce(&pool, &mut scheduler, now);
    }

    const REQUESTS: usize = 16;
    let before = tally();
    for _ in 0..REQUESTS {
        unshared(&pool, &mut scheduler, now);
    }
    assert_eq!(
        tally().since(before),
        Tally::ZERO,
        "nothing per unshared request"
    );

    const GROUPS: usize = 8;
    let before = tally();
    for _ in 0..GROUPS {
        coalesce(&pool, &mut scheduler, now);
    }
    assert_eq!(
        tally().since(before),
        Tally::ZERO,
        "nothing per group of three"
    );
}

/// One permit the fast path takes, start to finish: take it, poll it out, drop it.
fn fast_permit(pool: &Pool<Req, Res>) {
    let mut acquire = pool.acquire(Profile::write());
    let Poll::Ready(Ok(permit)) = acquire.poll(&mut Context::from_waker(std::task::Waker::noop()))
    else {
        panic!("taken at once")
    };
    drop(permit);
}

/// One permit the scheduler grants, start to finish, with every slot held: queue for it; a tick,
/// which finds no room and marks its rank; give a slot back; a tick, which grants it; poll it
/// out and drop it, which completes the group; a tick, which retires it.
fn granted_permit(pool: &Pool<Req, Res>, scheduler: &mut Scheduler<Req, Res>, now: Instant) {
    let cx = &mut Context::from_waker(std::task::Waker::noop());
    let held = [(); 4].map(|()| {
        let mut acquire = pool.acquire(Profile::write());
        let Poll::Ready(Ok(permit)) = acquire.poll(cx) else {
            panic!("room")
        };
        permit
    });
    let mut acquire = pool.acquire(Profile::write());
    assert!(acquire.poll(cx).is_pending());
    scheduler.tick(now, &mut |_| unreachable!("granted, not dispatched"));
    drop(held);
    scheduler.tick(now, &mut |_| unreachable!("granted, not dispatched"));
    let Poll::Ready(Ok(permit)) = acquire.poll(cx) else {
        panic!("granted")
    };
    drop(permit);
    scheduler.tick(now, &mut |_| unreachable!("nothing else waits"));
}

/// A permit costs nothing on the heap either way: the fast path touches two words and a slot,
/// and the scheduler's grant travels in the request's grant word.
#[test]
fn a_warm_pool_allocates_nothing_per_permit_taken_at_once_or_granted() {
    let (pool, mut scheduler) = Pool::<Req, Res>::new(4, 64, Policy::for_slots(4));
    let now = Instant::now();
    for _ in 0..4 {
        fast_permit(&pool);
        granted_permit(&pool, &mut scheduler, now);
    }
    let before = tally();
    for _ in 0..16 {
        fast_permit(&pool);
    }
    assert_eq!(
        tally().since(before),
        Tally::ZERO,
        "nothing per permit taken at once"
    );
    let before = tally();
    for _ in 0..8 {
        granted_permit(&pool, &mut scheduler, now);
    }
    assert_eq!(
        tally().since(before),
        Tally::ZERO,
        "nothing per permit granted"
    );
    assert_eq!(pool.status(), PoolStatus::new(4));
}

/// A noop context, for futures polled by hand between ticks.
fn noop() -> Context<'static> {
    Context::from_waker(std::task::Waker::noop())
}

/// One keyed read that two callers share, start to finish, on this thread: both enter; a tick
/// grants the first the slot; it runs the work and finishes; a tick finishes the second,
/// which reads the first's response; a tick retires the group.
fn shared(pool: &Pool<Req, Res>, scheduler: &mut Scheduler<Req, Res>, now: Instant) {
    let asked = Submission::new(Profile::read(), "shared").with_key(9);
    let mut first = pin!(pool.share(asked, |_| async { 7 }));
    let mut second = pin!(pool.share(asked, |_| async { 7 }));
    scheduler.tick(now, &mut |_| unreachable!("callers run their own work"));
    assert_eq!(first.as_mut().poll(&mut noop()), Poll::Ready(Ok(7)));
    scheduler.tick(now, &mut |_| unreachable!("callers run their own work"));
    assert_eq!(second.as_mut().poll(&mut noop()), Poll::Ready(Ok(7)));
    scheduler.tick(now, &mut |_| unreachable!("nothing else waits"));
}

/// One batch of two lookups, start to finish, on this thread, as `shared` goes: the first
/// runs the work for both, and each is handed its own response.
fn batched(pool: &Pool<Req, Res>, scheduler: &mut Scheduler<Req, Res>, now: Instant) {
    let asked = Submission::new(Profile::read_batched(), "batched").with_key(11);
    let work = async |_, batch: &crate::Batch<'_, Req, Res>| batch.respond_each(|_| 7);
    let mut first = pin!(pool.batch(asked, work));
    let mut second = pin!(pool.batch(asked, work));
    scheduler.tick(now, &mut |_| unreachable!("callers run their own work"));
    assert_eq!(first.as_mut().poll(&mut noop()), Poll::Ready(Ok(7)));
    scheduler.tick(now, &mut |_| unreachable!("callers run their own work"));
    assert_eq!(second.as_mut().poll(&mut noop()), Poll::Ready(Ok(7)));
    scheduler.tick(now, &mut |_| unreachable!("nothing else waits"));
}

/// Shared and batched work costs nothing on the heap either: the futures are the callers' own,
/// and the retries they may make reuse what they hold.
#[test]
fn a_warm_pool_allocates_nothing_per_shared_or_batched_call() {
    let (pool, mut scheduler) = Pool::<Req, Res>::new(4, 64, Policy::for_slots(4));
    let now = Instant::now();
    for _ in 0..4 {
        shared(&pool, &mut scheduler, now);
        batched(&pool, &mut scheduler, now);
    }
    let before = tally();
    for _ in 0..8 {
        shared(&pool, &mut scheduler, now);
    }
    assert_eq!(
        tally().since(before),
        Tally::ZERO,
        "nothing per shared call"
    );
    let before = tally();
    for _ in 0..8 {
        batched(&pool, &mut scheduler, now);
    }
    assert_eq!(
        tally().since(before),
        Tally::ZERO,
        "nothing per batched call"
    );
    assert_eq!(pool.status(), PoolStatus::new(4));
}

type Erasing = Scheduler<crate::Erased, crate::Erased>;

/// `shared`, on a pool that erases its types, for a response `make` makes.
fn shared_erased<T>(pool: &DynamicPool, scheduler: &mut Erasing, now: Instant, make: fn() -> T)
where
    T: Clone + PartialEq + fmt::Debug + Send + Sync + 'static,
{
    let asked = Submission::new(Profile::read(), ()).with_key(9);
    let mut first = pin!(pool.share(asked, |_| async move { make() }));
    let mut second = pin!(pool.share(asked, |_| async move { make() }));
    scheduler.tick(now, &mut |_| unreachable!("callers run their own work"));
    assert_eq!(first.as_mut().poll(&mut noop()), Poll::Ready(Ok(make())));
    scheduler.tick(now, &mut |_| unreachable!("callers run their own work"));
    assert_eq!(second.as_mut().poll(&mut noop()), Poll::Ready(Ok(make())));
    scheduler.tick(now, &mut |_| unreachable!("nothing else waits"));
}

/// `batched`, on a pool that erases its types, for a response `make` makes of a question.
fn batched_erased<R>(pool: &DynamicPool, scheduler: &mut Erasing, now: Instant, make: fn(u64) -> R)
where
    R: PartialEq + fmt::Debug + Send + Sync + 'static,
{
    let asked = |id: u64| Submission::new(Profile::read_batched(), id).with_key(11);
    let work = async move |_, batch: &crate::DynamicBatch<'_, u64, R>| {
        batch.respond_each(|id| make(*id));
    };
    let mut first = pin!(pool.batch(asked(1), work));
    let mut second = pin!(pool.batch(asked(2), work));
    scheduler.tick(now, &mut |_| unreachable!("callers run their own work"));
    assert_eq!(first.as_mut().poll(&mut noop()), Poll::Ready(Ok(make(1))));
    scheduler.tick(now, &mut |_| unreachable!("callers run their own work"));
    assert_eq!(second.as_mut().poll(&mut noop()), Poll::Ready(Ok(make(2))));
    scheduler.tick(now, &mut |_| unreachable!("nothing else waits"));
}

/// Forgetting a type costs nothing for a value that lies inline, three words at a word's
/// alignment, and one allocation each time a larger one goes in, freed as it comes out. A
/// `String` lies inline whatever it holds; an empty one is used so that the only heap in
/// sight would be the pool's.
#[test]
fn a_warm_dynamic_pool_allocates_nothing_for_what_lies_inline_and_once_for_what_is_boxed() {
    let (pool, mut scheduler) = DynamicPool::builder(4).max_requests(64).unstarted();
    let now = Instant::now();
    for _ in 0..4 {
        shared_erased(&pool, &mut scheduler, now, || 7u64);
        batched_erased(&pool, &mut scheduler, now, |id| [id; 4]);
    }

    const CALLS: usize = 8;
    let before = tally();
    for _ in 0..CALLS {
        shared_erased(&pool, &mut scheduler, now, || 7u64);
        shared_erased(&pool, &mut scheduler, now, String::new);
        batched_erased(&pool, &mut scheduler, now, |id| id + 1);
        batched_erased(&pool, &mut scheduler, now, |_| String::new());
    }
    assert_eq!(
        tally().since(before),
        Tally::ZERO,
        "nothing for a number or a string"
    );

    // Four words do not lie inline. Shared, the one response in the cell is boxed, and read
    // in place by the caller that waited. Batched, each member's is.
    let before = tally();
    for _ in 0..CALLS {
        shared_erased(&pool, &mut scheduler, now, || [7u64; 4]);
    }
    assert_eq!(
        tally().since(before),
        Tally {
            allocations: CALLS,
            deallocations: CALLS,
            bytes: CALLS * size_of::<[u64; 4]>(),
        },
        "one box for each response shared"
    );
    let before = tally();
    for _ in 0..CALLS {
        batched_erased(&pool, &mut scheduler, now, |id| [id; 4]);
    }
    assert_eq!(
        tally().since(before),
        Tally {
            allocations: 2 * CALLS,
            deallocations: 2 * CALLS,
            bytes: 2 * CALLS * size_of::<[u64; 4]>(),
        },
        "one box for each member's response"
    );
    assert_eq!(pool.status(), PoolStatus::new(4));
}

#[test]
fn try_acquire_allocates_nothing_whether_it_succeeds_or_fails() {
    let (pool, _scheduler) = Pool::<Req, Res>::new(2, 16, Policy::for_slots(2));
    // Warm thread-local slab home.
    drop(pool.try_acquire(Profile::interactive()).unwrap());

    let before = tally();
    for _ in 0..16 {
        let a = pool.try_acquire(Profile::interactive()).unwrap();
        let b = pool.try_acquire_owned(Profile::interactive()).unwrap();
        assert!(pool.try_acquire(Profile::interactive()).is_err());
        assert!(pool.try_acquire_owned(Profile::interactive()).is_err());
        drop((a, b));
    }
    pool.shed_below(Priority::Interactive);
    for _ in 0..16 {
        assert!(pool.try_acquire(Profile::background()).is_err());
        assert!(pool.try_acquire_owned(Profile::background()).is_err());
    }
    assert_eq!(
        tally().since(before),
        Tally::ZERO,
        "no allocation for try_acquire or try_acquire_owned"
    );
}
