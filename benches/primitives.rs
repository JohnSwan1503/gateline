//! Microbenchmarks for the words. No harness and no dependencies:
//! `cargo bench --bench primitives --features internals`. Words after `--` pick rows: only those
//! whose name contains one of them are run, so `-- follow` runs the follow rows alone.
//!
//! Each row is one operation on one shared word, hammered by N threads at once, so the
//! contended rows are the worst case: every thread on the same cache line. Numbers are
//! medians over rounds of the span from the first worker's start to the last worker's end.
//! `ns/op` is what one thread spends per operation, and for loads it is throughput, not
//! latency, since independent loads overlap; `Mops/s` is what the word sustains in total.
//! `allocs/op` and `bytes/op` are what the whole process allocated during the median round's
//! span, by every thread, per operation: the field rows should read zero, and the pool rows
//! are what one request costs the scheduler thread.

use std::{
    alloc::{
        GlobalAlloc,
        Layout,
        System,
    },
    future::Future,
    hint::{
        black_box,
        spin_loop,
    },
    pin::pin,
    sync::{
        Arc,
        Barrier,
        Mutex,
        OnceLock,
        atomic::{
            AtomicBool,
            AtomicU64,
            AtomicUsize,
            Ordering,
        },
    },
    task::{
        Context,
        Poll,
        Wake,
        Waker,
    },
    thread,
    time::{
        Duration,
        Instant,
    },
};

use gateline::{
    Dispatch,
    DynamicPool,
    Entered,
    Limit,
    Policy,
    Pool,
    PoolStatus,
    Scheduler,
    State,
    Submission,
    Ticket,
    internals::{
        AtomicGroup,
        AtomicPoolStatus,
        AtomicRequest,
        Group,
        Request,
        Ring,
        Role,
        Slab,
        Stack,
    },
    profile::{
        Priority,
        Profile,
        Sharing,
    },
};

const ROUNDS: usize = 7;
const ITERS: usize = 50_000;

/// The system allocator, counting. Every row reads the counters on the main thread once
/// every thread of the round has arrived at the barrier, so none is still starting up, and
/// again once every one has been joined; the barrier then releases them a second time to go.
/// So a span covers the scheduler thread's allocations too: they are part of what is
/// measured. A `realloc` counts as one allocation, of the new size.
struct Counting(System);

static ALLOCATIONS: AtomicUsize = AtomicUsize::new(0);
static BYTES: AtomicUsize = AtomicUsize::new(0);

#[global_allocator]
static ALLOCATOR: Counting = Counting(System);

// SAFETY: every call is passed on to the system allocator as it came; only the counting is
// added, and that touches nothing the allocator hands out.
unsafe impl GlobalAlloc for Counting {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        ALLOCATIONS.fetch_add(1, Ordering::Relaxed);
        BYTES.fetch_add(layout.size(), Ordering::Relaxed);
        // SAFETY: the caller's contract, passed on.
        unsafe { self.0.alloc(layout) }
    }

    unsafe fn alloc_zeroed(&self, layout: Layout) -> *mut u8 {
        ALLOCATIONS.fetch_add(1, Ordering::Relaxed);
        BYTES.fetch_add(layout.size(), Ordering::Relaxed);
        // SAFETY: as above.
        unsafe { self.0.alloc_zeroed(layout) }
    }

    unsafe fn dealloc(&self, ptr: *mut u8, layout: Layout) {
        // SAFETY: as above.
        unsafe { self.0.dealloc(ptr, layout) }
    }

    unsafe fn realloc(&self, ptr: *mut u8, layout: Layout, new_size: usize) -> *mut u8 {
        ALLOCATIONS.fetch_add(1, Ordering::Relaxed);
        BYTES.fetch_add(new_size, Ordering::Relaxed);
        // SAFETY: as above.
        unsafe { self.0.realloc(ptr, layout, new_size) }
    }
}

/// The allocation counters as they stand.
#[derive(Clone, Copy)]
struct Tally {
    allocations: usize,
    bytes: usize,
}

fn tally() -> Tally {
    Tally {
        allocations: ALLOCATIONS.load(Ordering::Relaxed),
        bytes: BYTES.load(Ordering::Relaxed),
    }
}

impl Tally {
    /// What was allocated between `before` and this.
    fn since(self, before: Tally) -> Tally {
        Tally {
            allocations: self.allocations - before.allocations,
            bytes: self.bytes - before.bytes,
        }
    }
}

/// One round of a row: its wall time, and what every thread allocated during it.
struct Round {
    wall: Duration,
    allocated: Tally,
}

/// The round with the median wall time.
fn median(mut rounds: Vec<Round>) -> Round {
    rounds.sort_by_key(|round| round.wall);
    rounds.swap_remove(rounds.len() / 2)
}

/// The words the command line picked rows by; none picks every row.
static PICKED: OnceLock<Vec<String>> = OnceLock::new();

/// Is the row `name` to be run?
fn picked(name: &str) -> bool {
    let words = PICKED.get().map_or(&[][..], Vec::as_slice);
    words.is_empty() || words.iter().any(|word| name.contains(word.as_str()))
}

struct Row {
    name: &'static str,
    threads: usize,
    ns_per_op: f64,
    mops: f64,
    allocations_per_op: f64,
    bytes_per_op: f64,
}

/// Run `op` `iters` times on each of `threads` threads sharing one `state`, `ROUNDS` times,
/// and keep the median wall time. `reset` runs between rounds with the word to itself.
fn measure<S: Sync>(
    name: &'static str,
    iters: usize,
    threads: &[usize],
    fresh: impl Fn() -> S,
    reset: impl Fn(&mut S),
    op: impl Fn(&S, usize) + Sync,
) -> Vec<Row> {
    let mut rows = Vec::new();
    if !picked(name) {
        return rows;
    }
    for &count in threads {
        let mut state = fresh();
        let mut rounds = Vec::with_capacity(ROUNDS);
        for _ in 0..ROUNDS {
            reset(&mut state);
            let barrier = Barrier::new(count + 1);
            let (state, op, barrier) = (&state, &op, &barrier);
            // Each worker stamps its own span after the barrier; the round is the earliest
            // start to the latest end, so nobody's wake-up latency is counted. The barrier
            // goes twice: once so that everyone is up when the counters are read, once to go.
            let (before, spans): (Tally, Vec<(Instant, Instant)>) = thread::scope(|scope| {
                let workers: Vec<_> = (0..count)
                    .map(|_| {
                        scope.spawn(move || {
                            barrier.wait();
                            barrier.wait();
                            let start = Instant::now();
                            for i in 0..iters {
                                op(state, i);
                            }
                            (start, Instant::now())
                        })
                    })
                    .collect();
                let mut spans = Vec::with_capacity(count);
                barrier.wait();
                let before = tally();
                barrier.wait();
                spans.extend(
                    workers
                        .into_iter()
                        .map(|worker| worker.join().expect("a worker panicked")),
                );
                (before, spans)
            });
            let allocated = tally().since(before);
            let start = spans.iter().map(|span| span.0).min().unwrap();
            let end = spans.iter().map(|span| span.1).max().unwrap();
            rounds.push(Round {
                wall: end - start,
                allocated,
            });
        }
        let round = median(rounds);
        let ops = count * iters;
        rows.push(Row {
            name,
            threads: count,
            ns_per_op: round.wall.as_nanos() as f64 / iters as f64,
            mops: ops as f64 / round.wall.as_secs_f64() / 1e6,
            allocations_per_op: round.allocated.allocations as f64 / ops as f64,
            bytes_per_op: round.allocated.bytes as f64 / ops as f64,
        });
    }
    rows
}

/// One consumer pops while `count` pushers put, each at places of its own, one for every value,
/// since a place is the pusher's again only once the consumer has popped what lay there. The
/// span is the consumer's, as [`measure_ring`]'s is the consumer's.
fn measure_stack(threads: &[usize]) -> Vec<Row> {
    const NAME: &str = "Stack::push + pop (N pushers, 1 consumer)";
    let mut rows = Vec::new();
    if !picked(NAME) {
        return rows;
    }
    for &count in threads {
        let mut rounds = Vec::with_capacity(ROUNDS);
        for _ in 0..ROUNDS {
            let (stack, mut consumer) = Stack::new(count * ITERS);
            let barrier = Barrier::new(count + 1);
            let (stack, barrier) = (&stack, &barrier);
            let (before, wall) = thread::scope(|scope| {
                for pusher in 0..count {
                    scope.spawn(move || {
                        barrier.wait();
                        barrier.wait();
                        for i in 0..ITERS {
                            stack.push(pusher * ITERS + i, 1);
                        }
                    });
                }
                barrier.wait();
                let before = tally();
                barrier.wait();
                let start = Instant::now();
                let mut received = 0;
                while received < count * ITERS {
                    consumer.take_all();
                    if consumer.pop().is_some() {
                        received += 1;
                    } else {
                        spin_loop();
                    }
                }
                (before, start.elapsed())
            });
            rounds.push(Round {
                wall,
                allocated: tally().since(before),
            });
        }
        let round = median(rounds);
        let ops = count * ITERS;
        rows.push(Row {
            name: NAME,
            threads: count,
            ns_per_op: round.wall.as_nanos() as f64 / ops as f64,
            mops: ops as f64 / round.wall.as_secs_f64() / 1e6,
            allocations_per_op: round.allocated.allocations as f64 / ops as f64,
            bytes_per_op: round.allocated.bytes as f64 / ops as f64,
        });
    }
    rows
}

/// One consumer pops while `count` producers push; the span is the consumer's, from its own
/// start to the last value received, so it includes any wait for a slow producer.
fn measure_ring(threads: &[usize]) -> Vec<Row> {
    const NAME: &str = "Ring::push + pop (N producers, 1 consumer)";
    let mut rows = Vec::new();
    if !picked(NAME) {
        return rows;
    }
    for &count in threads {
        let mut rounds = Vec::with_capacity(ROUNDS);
        for _ in 0..ROUNDS {
            let (ring, mut head) = Ring::new(1 << 20);
            let barrier = Barrier::new(count + 1);
            let (ring, barrier) = (&ring, &barrier);
            let (before, wall) = thread::scope(|scope| {
                for _ in 0..count {
                    scope.spawn(move || {
                        barrier.wait();
                        barrier.wait();
                        for _ in 0..ITERS {
                            ring.push(1);
                        }
                    });
                }
                barrier.wait();
                let before = tally();
                barrier.wait();
                let start = Instant::now();
                let mut received = 0;
                while received < count * ITERS {
                    if head.pop().is_some() {
                        received += 1;
                    } else {
                        spin_loop();
                    }
                }
                (before, start.elapsed())
            });
            rounds.push(Round {
                wall,
                allocated: tally().since(before),
            });
        }
        let round = median(rounds);
        let ops = count * ITERS;
        rows.push(Row {
            name: NAME,
            threads: count,
            ns_per_op: round.wall.as_nanos() as f64 / ops as f64,
            mops: ops as f64 / round.wall.as_secs_f64() / 1e6,
            allocations_per_op: round.allocated.allocations as f64 / ops as f64,
            bytes_per_op: round.allocated.bytes as f64 / ops as f64,
        });
    }
    rows
}

/// `count` callers each submit an unshared write, wait for it to finish, and drop the ticket,
/// against one scheduler thread whose runner completes every group the moment it starts. So
/// a row is end-to-end requests per second through one scheduler, as callers see it.
///
/// The main thread holds the barrier until the counters are read, and the dispatch list and
/// the spans are made before that, so the span's allocations are the pool's own.
fn measure_pool(threads: &[usize]) -> Vec<Row> {
    const NAME: &str = "Pool: submit, schedule, complete (N callers, 1 scheduler)";
    const POOL_ITERS: usize = 5_000;
    let mut rows = Vec::new();
    if !picked(NAME) {
        return rows;
    }
    for &count in threads {
        let mut rounds = Vec::with_capacity(ROUNDS);
        for _ in 0..ROUNDS {
            let (pool, mut scheduler) = Pool::<(), ()>::new(64, 4096, Policy::for_slots(64));
            let remaining = AtomicUsize::new(count);
            let barrier = Barrier::new(count + 1);
            let mut done = Vec::with_capacity(count);
            let (pool, remaining, barrier) = (&pool, &remaining, &barrier);
            let (before, spans): (Tally, Vec<(Instant, Instant)>) = thread::scope(|scope| {
                scope.spawn(move || {
                    while remaining.load(Ordering::Acquire) > 0 {
                        scheduler.tick(Instant::now(), &mut |dispatch| done.push(dispatch));
                        for dispatch in done.drain(..) {
                            pool.complete(&dispatch);
                        }
                    }
                });
                let callers: Vec<_> = (0..count)
                    .map(|_| {
                        scope.spawn(move || {
                            barrier.wait();
                            barrier.wait();
                            let start = Instant::now();
                            for _ in 0..POOL_ITERS {
                                let ticket = loop {
                                    let ticket = pool.submit(Submission::new(Profile::write(), ()));
                                    if ticket.index() != 0 {
                                        break ticket;
                                    }
                                    spin_loop();
                                };
                                while !matches!(ticket.state(), State::Done | State::Rejected) {
                                    spin_loop();
                                }
                                drop(ticket);
                            }
                            remaining.fetch_sub(1, Ordering::AcqRel);
                            (start, Instant::now())
                        })
                    })
                    .collect();
                let mut spans = Vec::with_capacity(count);
                barrier.wait();
                let before = tally();
                barrier.wait();
                spans.extend(
                    callers
                        .into_iter()
                        .map(|caller| caller.join().expect("a caller panicked")),
                );
                (before, spans)
            });
            let allocated = tally().since(before);
            let start = spans.iter().map(|span| span.0).min().unwrap();
            let end = spans.iter().map(|span| span.1).max().unwrap();
            rounds.push(Round {
                wall: end - start,
                allocated,
            });
        }
        let round = median(rounds);
        let ops = count * POOL_ITERS;
        rows.push(Row {
            name: NAME,
            threads: count,
            ns_per_op: round.wall.as_nanos() as f64 / ops as f64,
            mops: ops as f64 / round.wall.as_secs_f64() / 1e6,
            allocations_per_op: round.allocated.allocations as f64 / ops as f64,
            bytes_per_op: round.allocated.bytes as f64 / ops as f64,
        });
    }
    rows
}

/// A waker that raises a flag on the caller's own cache line, as an executor's would
/// schedule a task.
struct Flag(AtomicBool);

impl Wake for Flag {
    fn wake(self: Arc<Self>) {
        self.0.store(true, Ordering::Release);
    }
}

/// Like `measure_pool`, but each caller waits on its waker, polling the ticket once when
/// the flag is raised, rather than spinning on the request word. That is what an executor
/// does, and it keeps the caller off the scheduler's cache lines until the scheduler is done.
fn measure_pool_woken(threads: &[usize]) -> Vec<Row> {
    const NAME: &str = "Pool: submit, schedule, complete (callers woken, not spinning)";
    const POOL_ITERS: usize = 5_000;
    let mut rows = Vec::new();
    if !picked(NAME) {
        return rows;
    }
    for &count in threads {
        let mut rounds = Vec::with_capacity(ROUNDS);
        for _ in 0..ROUNDS {
            let (pool, mut scheduler) = Pool::<(), ()>::new(64, 4096, Policy::for_slots(64));
            let remaining = AtomicUsize::new(count);
            let barrier = Barrier::new(count + 1);
            let mut done = Vec::with_capacity(count);
            // Each caller's flag, made here so that no caller allocates inside the span.
            let flags: Vec<Arc<Flag>> = (0..count)
                .map(|_| Arc::new(Flag(AtomicBool::new(false))))
                .collect();
            let (pool, remaining, barrier) = (&pool, &remaining, &barrier);
            let (before, spans): (Tally, Vec<(Instant, Instant)>) = thread::scope(|scope| {
                scope.spawn(move || {
                    while remaining.load(Ordering::Acquire) > 0 {
                        scheduler.tick(Instant::now(), &mut |dispatch| done.push(dispatch));
                        for dispatch in done.drain(..) {
                            pool.complete(&dispatch);
                        }
                    }
                });
                let callers: Vec<_> = flags
                    .into_iter()
                    .map(|flag| {
                        scope.spawn(move || {
                            let waker = Waker::from(Arc::clone(&flag));
                            let mut cx = Context::from_waker(&waker);
                            barrier.wait();
                            barrier.wait();
                            let start = Instant::now();
                            for _ in 0..POOL_ITERS {
                                let mut ticket = loop {
                                    let ticket = pool.submit(Submission::new(Profile::write(), ()));
                                    if ticket.index() != 0 {
                                        break ticket;
                                    }
                                    spin_loop();
                                };
                                flag.0.store(false, Ordering::Relaxed);
                                while ticket.poll(&mut cx).is_pending() {
                                    while !flag.0.load(Ordering::Acquire) {
                                        spin_loop();
                                    }
                                    flag.0.store(false, Ordering::Relaxed);
                                }
                                drop(ticket);
                            }
                            remaining.fetch_sub(1, Ordering::AcqRel);
                            (start, Instant::now())
                        })
                    })
                    .collect();
                let mut spans = Vec::with_capacity(count);
                barrier.wait();
                let before = tally();
                barrier.wait();
                spans.extend(
                    callers
                        .into_iter()
                        .map(|caller| caller.join().expect("a caller panicked")),
                );
                (before, spans)
            });
            let allocated = tally().since(before);
            let start = spans.iter().map(|span| span.0).min().unwrap();
            let end = spans.iter().map(|span| span.1).max().unwrap();
            rounds.push(Round {
                wall: end - start,
                allocated,
            });
        }
        let round = median(rounds);
        let ops = count * POOL_ITERS;
        rows.push(Row {
            name: NAME,
            threads: count,
            ns_per_op: round.wall.as_nanos() as f64 / ops as f64,
            mops: ops as f64 / round.wall.as_secs_f64() / 1e6,
            allocations_per_op: round.allocated.allocations as f64 / ops as f64,
            bytes_per_op: round.allocated.bytes as f64 / ops as f64,
        });
    }
    rows
}

/// What a follow row does once: take its tickets, and tick until they are all finished.
type Follows = for<'p> fn(
    &'p Pool<(), ()>,
    &mut Scheduler<(), ()>,
    &mut Vec<Ticket<'p, (), ()>>,
    &mut Vec<Dispatch>,
);

/// How many followers a follow row takes at a time.
const FOLLOWS: usize = 64;

/// Tick, complete what was dispatched, and tick again, until a tick sends nothing.
fn settle(pool: &Pool<(), ()>, scheduler: &mut Scheduler<(), ()>, done: &mut Vec<Dispatch>) {
    loop {
        scheduler.tick(Instant::now, &mut |dispatch| done.push(dispatch));
        if done.is_empty() {
            return;
        }
        for dispatch in done.drain(..) {
            pool.complete(&dispatch);
        }
    }
}

/// Sixty-four requests that share nothing, submitted and then scheduled together: what the
/// follow rows are read against, and the scheduler's own cost for a request with no other
/// thread in it.
fn submits<'p>(
    pool: &'p Pool<(), ()>,
    scheduler: &mut Scheduler<(), ()>,
    tickets: &mut Vec<Ticket<'p, (), ()>>,
    done: &mut Vec<Dispatch>,
) {
    tickets.extend((0..FOLLOWS).map(|_| pool.submit(Submission::new(Profile::write(), ()))));
    settle(pool, scheduler, done);
    tickets.clear();
}

/// Sixty-four followers of one request while it is in flight: each is attached to its group, and
/// they are finished together.
fn follows_in_flight<'p>(
    pool: &'p Pool<(), ()>,
    scheduler: &mut Scheduler<(), ()>,
    tickets: &mut Vec<Ticket<'p, (), ()>>,
    done: &mut Vec<Dispatch>,
) {
    let target = pool.submit(Submission::new(Profile::read(), ()));
    scheduler.tick(Instant::now, &mut |dispatch| done.push(dispatch));
    tickets.extend((0..FOLLOWS).map(|_| pool.follow(&target)));
    settle(pool, scheduler, done);
    tickets.clear();
}

/// Sixty-four requests, each followed once before the scheduler has seen it: the scheduler
/// comes to each request and then to its follower, in the order they were taken.
fn follows_waiting<'p>(
    pool: &'p Pool<(), ()>,
    scheduler: &mut Scheduler<(), ()>,
    tickets: &mut Vec<Ticket<'p, (), ()>>,
    done: &mut Vec<Dispatch>,
) {
    for _ in 0..FOLLOWS {
        let target = pool.submit(Submission::new(Profile::read(), ()));
        let follower = pool.follow(&target);
        tickets.extend([target, follower]);
    }
    settle(pool, scheduler, done);
    tickets.clear();
}

/// The same, with each follower promoted past its request: the scheduler comes to every follower
/// before what it follows.
fn follows_promoted<'p>(
    pool: &'p Pool<(), ()>,
    scheduler: &mut Scheduler<(), ()>,
    tickets: &mut Vec<Ticket<'p, (), ()>>,
    done: &mut Vec<Dispatch>,
) {
    for _ in 0..FOLLOWS {
        let target = pool.submit(Submission::new(Profile::read(), ()));
        let follower = pool.follow(&target);
        follower.promote(Priority::Critical);
        tickets.extend([target, follower]);
    }
    settle(pool, scheduler, done);
    tickets.clear();
}

/// One request and sixty-four followers, each of the one before, none seen by the scheduler,
/// which comes to them in the order they were taken.
fn follows_chained_in_order<'p>(
    pool: &'p Pool<(), ()>,
    scheduler: &mut Scheduler<(), ()>,
    tickets: &mut Vec<Ticket<'p, (), ()>>,
    done: &mut Vec<Dispatch>,
) {
    tickets.push(pool.submit(Submission::new(Profile::read(), ())));
    for _ in 0..FOLLOWS {
        let follower = pool.follow(tickets.last().expect("the target"));
        tickets.push(follower);
    }
    settle(pool, scheduler, done);
    tickets.clear();
}

/// The same, with the last follower promoted: the scheduler comes to the far end of the chain
/// first.
fn follows_chained<'p>(
    pool: &'p Pool<(), ()>,
    scheduler: &mut Scheduler<(), ()>,
    tickets: &mut Vec<Ticket<'p, (), ()>>,
    done: &mut Vec<Dispatch>,
) {
    tickets.push(pool.submit(Submission::new(Profile::read(), ())));
    for _ in 0..FOLLOWS {
        let follower = pool.follow(tickets.last().expect("the target"));
        tickets.push(follower);
    }
    tickets
        .last()
        .expect("the last follower")
        .promote(Priority::Critical);
    settle(pool, scheduler, done);
    tickets.clear();
}

/// The explicit followers, on one thread that takes the tickets and makes the ticks itself, so
/// a row is what a follower costs end to end with nobody else on its lines: the claim, the push,
/// the scheduler's attach and finish, and the drop. The request followed is counted in, one to
/// sixty-four followers, or one to one where each follower has a request of its own.
fn measure_follows() -> Vec<Row> {
    const BATCHES: usize = 200;
    let rows: [(&'static str, Follows); 6] = [
        ("Pool: submit, schedule, complete (ticks inline)", submits),
        (
            "Pool: follow a request in flight (ticks inline)",
            follows_in_flight,
        ),
        (
            "Pool: follow a waiting request (ticks inline)",
            follows_waiting,
        ),
        (
            "Pool: follow a waiting request, promote the follower",
            follows_promoted,
        ),
        (
            "Pool: follow a chain of 64 waiting followers (ticks inline)",
            follows_chained_in_order,
        ),
        (
            "Pool: follow a chain of 64 waiting followers, promote the last",
            follows_chained,
        ),
    ];
    rows.into_iter()
        .filter(|(name, _)| picked(name))
        .map(|(name, batch)| {
            let mut rounds = Vec::with_capacity(ROUNDS);
            for _ in 0..ROUNDS {
                let (pool, mut scheduler) = Pool::<(), ()>::new(64, 4096, Policy::for_slots(64));
                let mut tickets = Vec::with_capacity(2 * FOLLOWS);
                let mut done = Vec::with_capacity(FOLLOWS);
                // Once before the span, so the first batch is not the one that touches every
                // line for the first time.
                batch(&pool, &mut scheduler, &mut tickets, &mut done);
                let before = tally();
                let start = Instant::now();
                for _ in 0..BATCHES {
                    batch(&pool, &mut scheduler, &mut tickets, &mut done);
                }
                rounds.push(Round {
                    wall: start.elapsed(),
                    allocated: tally().since(before),
                });
            }
            let round = median(rounds);
            let ops = BATCHES * FOLLOWS;
            Row {
                name,
                threads: 1,
                ns_per_op: round.wall.as_nanos() as f64 / ops as f64,
                mops: ops as f64 / round.wall.as_secs_f64() / 1e6,
                allocations_per_op: round.allocated.allocations as f64 / ops as f64,
                bytes_per_op: round.allocated.bytes as f64 / ops as f64,
            }
        })
        .collect()
}

/// What a caller-runs row does once, with the ticks it needs made inline. It returns how many
/// operations that was.
type Calls = fn(&Pool<u64, u64>, &mut Scheduler<u64, u64>, &mut Context<'_>) -> usize;

/// How many operations a caller-runs row does at a time.
const CALLS: usize = 64;

fn tick(scheduler: &mut Scheduler<u64, u64>) {
    scheduler.tick(Instant::now, &mut |_| {
        unreachable!("callers run their own work")
    });
}

/// A permit taken with room and given back: the fast path, which meets no scheduler.
fn acquires_with_room(
    pool: &Pool<u64, u64>,
    _: &mut Scheduler<u64, u64>,
    cx: &mut Context<'_>,
) -> usize {
    for _ in 0..CALLS {
        let Poll::Ready(Ok(permit)) = pool.acquire(Profile::write()).poll(cx) else {
            panic!("room")
        };
        drop(black_box(permit));
    }
    CALLS
}

/// The same, for a permit that holds a handle to the pool: the fast path, and a clone of the
/// handle made before it and dropped after it.
fn acquires_owned_with_room(
    pool: &Pool<u64, u64>,
    _: &mut Scheduler<u64, u64>,
    cx: &mut Context<'_>,
) -> usize {
    for _ in 0..CALLS {
        let Poll::Ready(Ok(permit)) = pool.acquire_owned(Profile::write()).poll(cx) else {
            panic!("room")
        };
        drop(black_box(permit));
    }
    CALLS
}

/// One slot, held by one permit while the next acquire waits for it, over and over: each
/// give-back hands the slot to the acquire that waits, and a new one queues behind. A handover is
/// an acquire that queues, the tick that attaches it, a give-back, the tick that retires that and
/// grants the slot, and the poll that takes the grant.
fn acquires_handed_over(
    pool: &Pool<u64, u64>,
    scheduler: &mut Scheduler<u64, u64>,
    cx: &mut Context<'_>,
) -> usize {
    let Poll::Ready(Ok(mut held)) = pool.acquire(Profile::write()).poll(cx) else {
        panic!("the one slot, free")
    };
    for _ in 0..CALLS {
        let mut next = pool.acquire(Profile::write());
        assert!(next.poll(cx).is_pending());
        tick(scheduler);
        drop(held);
        tick(scheduler);
        let Poll::Ready(Ok(granted)) = next.poll(cx) else {
            panic!("handed the slot")
        };
        held = granted;
    }
    drop(held);
    tick(scheduler);
    CALLS
}

/// A caller enters with a key of its own, leads, responds and finishes: the tick that attaches it
/// and grants it the slot, and the tick that retires its group.
fn enters(
    pool: &Pool<u64, u64>,
    scheduler: &mut Scheduler<u64, u64>,
    cx: &mut Context<'_>,
) -> usize {
    enters_as(pool, scheduler, cx, true)
}

/// The same with no key: it shares nothing.
fn enters_unkeyed(
    pool: &Pool<u64, u64>,
    scheduler: &mut Scheduler<u64, u64>,
    cx: &mut Context<'_>,
) -> usize {
    enters_as(pool, scheduler, cx, false)
}

fn enters_as(
    pool: &Pool<u64, u64>,
    scheduler: &mut Scheduler<u64, u64>,
    cx: &mut Context<'_>,
    keyed: bool,
) -> usize {
    for _ in 0..CALLS {
        let asked = Submission::new(Profile::read(), 7);
        let asked = if keyed { asked.with_key(7) } else { asked };
        let mut enter = pool.enter(asked);
        tick(scheduler);
        let Poll::Ready(Entered::Leader(leader)) = enter.poll(cx) else {
            panic!("a key of its own: it leads")
        };
        let _ = leader.respond(7);
        leader.finish();
        tick(scheduler);
    }
    CALLS
}

/// The ways in where the caller runs its own work, on one thread that also makes the ticks, so
/// a row is what the path costs with nobody else on its lines and no task woken.
fn measure_callers() -> Vec<Row> {
    const BATCHES: usize = 200;
    let rows: [(&'static str, u16, Calls); 5] = [
        ("Pool: acquire with room, give back", 4, acquires_with_room),
        (
            "Pool: acquire owned with room, give back",
            4,
            acquires_owned_with_room,
        ),
        (
            "Pool: acquire handed over (ticks inline)",
            1,
            acquires_handed_over,
        ),
        ("Pool: enter, lead, finish (ticks inline)", 4, enters),
        (
            "Pool: enter with no key, lead, finish (ticks inline)",
            4,
            enters_unkeyed,
        ),
    ];
    rows.into_iter()
        .filter(|(name, ..)| picked(name))
        .map(|(name, slots, batch)| {
            let mut rounds = Vec::with_capacity(ROUNDS);
            let mut ops = 0;
            for _ in 0..ROUNDS {
                let (pool, mut scheduler) =
                    Pool::<u64, u64>::new(slots, 4096, Policy::for_slots(slots));
                let mut cx = Context::from_waker(Waker::noop());
                // Once before the span, so the first batch is not the one that touches every
                // line for the first time.
                batch(&pool, &mut scheduler, &mut cx);
                let before = tally();
                let start = Instant::now();
                ops = 0;
                for _ in 0..BATCHES {
                    ops += batch(&pool, &mut scheduler, &mut cx);
                }
                rounds.push(Round {
                    wall: start.elapsed(),
                    allocated: tally().since(before),
                });
            }
            let round = median(rounds);
            Row {
                name,
                threads: 1,
                ns_per_op: round.wall.as_nanos() as f64 / ops as f64,
                mops: ops as f64 / round.wall.as_secs_f64() / 1e6,
                allocations_per_op: round.allocated.allocations as f64 / ops as f64,
                bytes_per_op: round.allocated.bytes as f64 / ops as f64,
            }
        })
        .collect()
}

/// A caller enters, leads, responds and finishes with a driver's clock handed to the pool and
/// its scheduler asleep: the path that never meets the scheduler, alone on a thread. If
/// `joined`, a second caller enters for the same key while the first is in flight, and reads its
/// response once the first has finished.
fn enters_directly(
    pool: &Pool<u64, u64>,
    cx: &mut Context<'_>,
    keyed: bool,
    joined: bool,
) -> usize {
    for _ in 0..CALLS {
        let asked = Submission::new(Profile::read(), 7);
        let asked = if keyed { asked.with_key(7) } else { asked };
        let mut enter = pool.enter(asked);
        // At once, unless its key is with the scheduler, whose thread then attaches it.
        let leader = loop {
            match enter.poll(cx) {
                Poll::Ready(Entered::Leader(leader)) => break leader,
                Poll::Ready(_) => panic!("a key nobody else is in flight for: it leads"),
                Poll::Pending => std::hint::spin_loop(),
            }
        };
        let mut second = joined.then(|| pool.enter(asked));
        let _ = leader.respond(7);
        leader.finish();
        if let Some(second) = second.as_mut() {
            // Under a scheduler that attaches it, its turn comes with a tick on that thread:
            // the first caller's response, or a `Leader`, if the first had finished by then.
            loop {
                match second.poll(cx) {
                    Poll::Ready(Entered::Leader(leader)) => {
                        let _ = leader.respond(7);
                        leader.finish();
                    }
                    Poll::Ready(_) => {}
                    Poll::Pending => {
                        std::hint::spin_loop();
                        continue;
                    }
                }
                break;
            }
        }
    }
    CALLS * if joined { 2 } else { 1 }
}

/// The same ways in under a driver, whose thread sleeps while callers need nothing of it: a
/// row is what a path that makes no tick costs, with nobody else on its lines.
fn measure_direct() -> Vec<Row> {
    const BATCHES: usize = 200;
    // The last says whether the policy's coalesce window never closes: then a flight that
    // leaves reads no clock.
    let rows: [(&'static str, bool, bool, bool); 4] = [
        (
            "Pool: enter, lead, finish (a driver, no tick)",
            true,
            false,
            false,
        ),
        (
            "Pool: enter, lead, finish (a driver, a window that never closes)",
            true,
            false,
            true,
        ),
        (
            "Pool: enter with no key, lead, finish (a driver, no tick)",
            false,
            false,
            false,
        ),
        (
            "Pool: enter, lead, another joins, finish (a driver)",
            true,
            true,
            false,
        ),
    ];
    rows.into_iter()
        .filter(|(name, ..)| picked(name))
        .map(|(name, keyed, joined, never_closes)| {
            let mut rounds = Vec::with_capacity(ROUNDS);
            let mut ops = 0;
            for _ in 0..ROUNDS {
                let mut policy = Policy::for_slots(4);
                if never_closes {
                    policy.coalesce_window = [Duration::MAX; 4];
                }
                let (pool, scheduler) = Pool::<u64, u64>::new(4, 4096, policy);
                let handle = gateline::driver::spawn(pool.clone(), scheduler, |_| {
                    unreachable!("callers run their own work")
                });
                let mut cx = Context::from_waker(Waker::noop());
                enters_directly(&pool, &mut cx, keyed, joined);
                let before = tally();
                let start = Instant::now();
                ops = 0;
                for _ in 0..BATCHES {
                    ops += enters_directly(&pool, &mut cx, keyed, joined);
                }
                rounds.push(Round {
                    wall: start.elapsed(),
                    allocated: tally().since(before),
                });
                handle.stop();
                handle.join().expect("stopped");
            }
            let round = median(rounds);
            Row {
                name,
                threads: 1,
                ns_per_op: round.wall.as_nanos() as f64 / ops as f64,
                mops: ops as f64 / round.wall.as_secs_f64() / 1e6,
                allocations_per_op: round.allocated.allocations as f64 / ops as f64,
                bytes_per_op: round.allocated.bytes as f64 / ops as f64,
            }
        })
        .collect()
}

/// Shared work nobody else asks for, in one call, under a driver whose thread sleeps:
/// [`enters_directly`] with the entry, the response and the finish made for the caller. `share`
/// is handed the key and the work, and resolves at its first poll unless its key is with the
/// scheduler.
fn shares_alone<F: Future<Output = Result<u64, gateline::Error>>>(
    cx: &mut Context<'_>,
    share: impl Fn() -> F,
) -> usize {
    for _ in 0..CALLS {
        let mut shared = pin!(share());
        loop {
            match shared.as_mut().poll(cx) {
                Poll::Ready(response) => {
                    assert_eq!(black_box(response), Ok(7));
                    break;
                }
                Poll::Pending => std::hint::spin_loop(),
            }
        }
    }
    CALLS
}

/// What erasing a pool's types costs a caller: the same shared work through a pool that carries
/// a `u64` and through one that carries anything, each alone on a thread under a driver.
fn measure_shared() -> Vec<Row> {
    const BATCHES: usize = 200;
    let rows: [(&'static str, bool, bool); 4] = [
        ("Pool: share, alone (a driver, no tick)", false, true),
        ("DynamicPool: share, alone (a driver, no tick)", true, true),
        ("Pool: share with no key (a driver, no tick)", false, false),
        (
            "DynamicPool: share with no key (a driver, no tick)",
            true,
            false,
        ),
    ];
    rows.into_iter()
        .filter(|(name, ..)| picked(name))
        .map(|(name, erased, keyed)| {
            let mut rounds = Vec::with_capacity(ROUNDS);
            let mut ops = 0;
            for _ in 0..ROUNDS {
                let mut cx = Context::from_waker(Waker::noop());
                let asked = Submission::new(Profile::read(), ());
                let asked = if keyed { asked.with_key(7) } else { asked };
                let work = |_| async { 7u64 };
                let mut round = |batch: &mut dyn FnMut(&mut Context<'_>) -> usize| {
                    batch(&mut cx);
                    let before = tally();
                    let start = Instant::now();
                    ops = 0;
                    for _ in 0..BATCHES {
                        ops += batch(&mut cx);
                    }
                    rounds.push(Round {
                        wall: start.elapsed(),
                        allocated: tally().since(before),
                    });
                };
                let handle = if erased {
                    let (pool, scheduler) = DynamicPool::builder(4).max_requests(4096).unstarted();
                    let handle =
                        gateline::driver::spawn(Pool::from(pool.clone()), scheduler, |_| {
                            unreachable!("callers run their own work")
                        });
                    round(&mut |cx| shares_alone(cx, || pool.share(asked, work)));
                    handle
                } else {
                    let (pool, scheduler) = Pool::<(), u64>::new(4, 4096, Policy::for_slots(4));
                    let handle = gateline::driver::spawn(pool.clone(), scheduler, |_| {
                        unreachable!("callers run their own work")
                    });
                    round(&mut |cx| shares_alone(cx, || pool.share(asked, work)));
                    handle
                };
                handle.stop();
                handle.join().expect("stopped");
            }
            let round = median(rounds);
            Row {
                name,
                threads: 1,
                ns_per_op: round.wall.as_nanos() as f64 / ops as f64,
                mops: ops as f64 / round.wall.as_secs_f64() / 1e6,
                allocations_per_op: round.allocated.allocations as f64 / ops as f64,
                bytes_per_op: round.allocated.bytes as f64 / ops as f64,
            }
        })
        .collect()
}

/// What a caller pays to be told the pool is shedding its work: asked for below a floor that
/// rejects, and told so by the first poll. No request is claimed and the scheduler is not
/// met, so there is no driver here and no tick.
fn measure_shed() -> Vec<Row> {
    const BATCHES: usize = 200;
    type Asks = fn(&Pool<u64, u64>, &mut Context<'_>) -> bool;
    let rows: [(&'static str, Asks); 4] = [
        ("Pool: acquire, rejected under shedding", |pool, cx| {
            matches!(
                pool.acquire(Profile::read()).poll(cx),
                Poll::Ready(Err(gateline::Error::Rejected))
            )
        }),
        ("Pool: enter, rejected under shedding", |pool, cx| {
            let asked = Submission::new(Profile::read(), 7).with_key(7);
            matches!(pool.enter(asked).poll(cx), Poll::Ready(Entered::Rejected))
        }),
        (
            "Pool: enter with no key, rejected under shedding",
            |pool, cx| {
                let asked = Submission::new(Profile::read(), 7);
                matches!(pool.enter(asked).poll(cx), Poll::Ready(Entered::Rejected))
            },
        ),
        ("Pool: submit, rejected under shedding", |pool, cx| {
            let mut ticket = pool.submit(Submission::new(Profile::read(), 7));
            matches!(ticket.poll(cx), Poll::Ready(gateline::Outcome::Rejected))
        }),
    ];
    rows.into_iter()
        .filter(|(name, ..)| picked(name))
        .map(|(name, asks)| {
            let mut rounds = Vec::with_capacity(ROUNDS);
            for _ in 0..ROUNDS {
                let (pool, _scheduler) = Pool::<u64, u64>::new(4, 4096, Policy::for_slots(4));
                let mut cx = Context::from_waker(Waker::noop());
                pool.shed_below(Priority::Critical);
                let mut batch = || {
                    for _ in 0..CALLS {
                        assert!(black_box(asks(&pool, &mut cx)), "shed");
                    }
                };
                batch();
                let before = tally();
                let start = Instant::now();
                for _ in 0..BATCHES {
                    batch();
                }
                rounds.push(Round {
                    wall: start.elapsed(),
                    allocated: tally().since(before),
                });
            }
            let ops = BATCHES * CALLS;
            let round = median(rounds);
            Row {
                name,
                threads: 1,
                ns_per_op: round.wall.as_nanos() as f64 / ops as f64,
                mops: ops as f64 / round.wall.as_secs_f64() / 1e6,
                allocations_per_op: round.allocated.allocations as f64 / ops as f64,
                bytes_per_op: round.allocated.bytes as f64 / ops as f64,
            }
        })
        .collect()
}

/// Between rounds, leave the word as it is.
fn nothing<S>(_: &mut S) {}

fn main() {
    // Cargo passes `--bench` too; a row is picked by a word, not a flag.
    let words = std::env::args().skip(1).filter(|arg| !arg.starts_with('-'));
    PICKED.set(words.collect()).expect("set once");
    let cpus = thread::available_parallelism().map_or(1, |n| n.get());
    let mut threads = vec![1, 2, 4, 8, cpus];
    threads.retain(|&t| t <= cpus);
    threads.sort_unstable();
    threads.dedup();
    // Joins count members in a sixteen-bit field; keep a round under it.
    let group_iters = (60_000 / cpus.max(8)).max(1);

    let mut rows = Vec::new();

    rows.extend(measure(
        "AtomicU64::fetch_add (baseline)",
        ITERS,
        &threads,
        || AtomicU64::new(0),
        nothing,
        |word, _| {
            black_box(word.fetch_add(1, Ordering::AcqRel));
        },
    ));
    rows.extend(measure(
        "AtomicU64::load (baseline)",
        ITERS,
        &threads,
        || AtomicU64::new(0),
        nothing,
        |word, _| {
            black_box(word.load(Ordering::Acquire));
        },
    ));
    rows.extend(measure(
        "AtomicRequest::load",
        ITERS,
        &threads,
        || AtomicRequest::new(Request::new(Profile::read())),
        nothing,
        |request, _| {
            black_box(request.load());
        },
    ));
    rows.extend(measure(
        "AtomicRequest::promote (fetch_or)",
        ITERS,
        &threads,
        || {
            AtomicRequest::new(Request::new(
                Profile::read().with_priority(Priority::BestEffort),
            ))
        },
        nothing,
        |request, _| {
            black_box(request.promote(Priority::Interactive));
        },
    ));
    rows.extend(measure(
        "AtomicRequest::cancel (fetch_or)",
        ITERS,
        &threads,
        || AtomicRequest::new(Request::new(Profile::read())),
        nothing,
        |request, _| {
            black_box(request.cancel());
        },
    ));
    rows.extend(measure(
        "AtomicRequest attach/detach (CAS loop)",
        ITERS,
        &threads,
        || AtomicRequest::new(Request::new(Profile::read())),
        nothing,
        |request, _| loop {
            let seen = request.load();
            let next = if !seen.role().in_group() {
                seen.attached(Role::Follower, 1)
            } else {
                Request::new(seen.profile())
            };
            if request.compare_exchange(seen, next).is_ok() {
                break;
            }
        },
    ));
    rows.extend(measure(
        "AtomicGroup::join (load + fetch_add)",
        group_iters,
        &threads,
        || AtomicGroup::new(Group::new(Sharing::Any, 0)),
        |group| group.reset(Group::new(Sharing::Any, 0)),
        |group, _| {
            black_box(group.join(Sharing::Coalesce, u16::MAX, 0, u16::MAX).is_ok());
        },
    ));
    rows.extend(measure(
        "Ring::push (drained between rounds)",
        ITERS,
        &threads,
        || Ring::new(1 << 20),
        |(_, head)| while head.pop().is_some() {},
        |(ring, _), _| ring.push(1),
    ));
    rows.extend(measure_ring(&threads));
    rows.extend(measure_stack(&threads));
    rows.extend(measure(
        "Slab::claim + release",
        ITERS,
        &threads,
        || Slab::new(1024, |_| ()),
        nothing,
        |slab, _| {
            let index = slab.claim().expect("room");
            slab.release(black_box(index));
        },
    ));
    rows.extend(measure(
        "Slab::claim_within(960) + release",
        ITERS,
        &threads,
        || Slab::new(1024, |_| ()),
        nothing,
        |slab, _| {
            let index = slab.claim_within(960).expect("room");
            slab.release(black_box(index));
        },
    ));
    rows.extend(measure(
        "Slab::claim_from(1) + release (no offset)",
        ITERS,
        &threads,
        || Slab::new(1024, |_| ()),
        nothing,
        |slab, _| {
            let index = slab.claim_from(1).expect("room");
            slab.release(black_box(index));
        },
    ));
    rows.extend(measure(
        "AtomicPoolStatus::take + release",
        ITERS,
        &threads,
        || AtomicPoolStatus::new(PoolStatus::new(u16::MAX)),
        nothing,
        |pool, _| {
            if pool
                .take(Priority::Interactive, 1, Limit::slots(u16::MAX))
                .is_ok()
            {
                black_box(pool.release(1));
            }
        },
    ));
    rows.extend(measure(
        "AtomicPoolStatus::take_fast + release (weighed, under a limit)",
        ITERS,
        &threads,
        || AtomicPoolStatus::new(PoolStatus::new(u16::MAX)),
        nothing,
        |pool, _| {
            if pool
                .take_fast(Priority::Interactive, 7, Limit::new(u16::MAX, 1 << 20))
                .is_ok()
            {
                black_box(pool.release(7));
            }
        },
    ));
    rows.extend(measure(
        "AtomicPoolStatus::load + admits (rejected)",
        ITERS,
        &threads,
        || AtomicPoolStatus::new(PoolStatus::new(8).draining()),
        nothing,
        |pool, _| {
            black_box(pool.load().admits(Priority::Interactive, Limit::slots(8)));
        },
    ));

    rows.extend(measure_pool(&threads));
    rows.extend(measure_pool_woken(&threads));
    rows.extend(measure_follows());
    rows.extend(measure_callers());
    rows.extend(measure_direct());
    rows.extend(measure_shared());
    rows.extend(measure_shed());
    // Work turned away from many threads at once, each of which counts it: what a pool
    // that sheds does all day.
    rows.extend(measure(
        "Pool: submit, rejected under shedding (N callers)",
        ITERS,
        &threads,
        || {
            let (pool, scheduler) = Pool::<u64, u64>::new(4, 4096, Policy::for_slots(4));
            pool.shed_below(Priority::Critical);
            (pool, Mutex::new(scheduler))
        },
        nothing,
        |(pool, _), _| {
            let mut ticket = pool.submit(Submission::new(Profile::read(), 7));
            let mut cx = Context::from_waker(Waker::noop());
            assert!(
                matches!(
                    ticket.poll(&mut cx),
                    Poll::Ready(gateline::Outcome::Rejected)
                ),
                "shed"
            );
        },
    ));

    println!(
        "cpus {cpus}, rounds {ROUNDS}, iterations per thread {ITERS} (group joins {group_iters})"
    );
    println!();
    println!(
        "{:<64} {:>7} {:>10} {:>10} {:>10} {:>10}",
        "operation", "threads", "ns/op", "Mops/s", "allocs/op", "bytes/op"
    );
    let mut last = "";
    for row in &rows {
        if row.name != last {
            println!();
            last = row.name;
        }
        println!(
            "{:<64} {:>7} {:>10.1} {:>10.2} {:>10.3} {:>10.2}",
            row.name,
            row.threads,
            row.ns_per_op,
            row.mops,
            row.allocations_per_op,
            row.bytes_per_op
        );
    }
}
