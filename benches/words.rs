//! Microbenchmarks for the words. No harness and no dependencies:
//! `cargo bench --bench words --features internals`. Words after `--` pick rows: only those
//! whose name contains one of them are run, so `-- ride` runs the ride rows alone.
//!
//! Each row is one operation on one shared word, hammered by N threads at once, so the
//! contended rows are the worst case: every thread on the same cache line. Numbers are
//! medians over rounds of the span from the first worker's start to the last worker's end.
//! `ns/op` is what one thread spends per operation, and for loads it is throughput, not
//! latency, since independent loads overlap; `Mops/s` is what the word sustains in total.
//! `allocs/op` and `bytes/op` are what the whole process allocated during the median round's
//! span, by every thread, per operation: the lane rows should read zero, and the pool rows
//! are what one request costs the scheduler thread.

use std::{
    alloc::{
        GlobalAlloc,
        Layout,
        System,
    },
    hint::{
        black_box,
        spin_loop,
    },
    sync::{
        Arc,
        Barrier,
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
    Departure,
    Ledger,
    Limit,
    Policy,
    Pool,
    Scheduler,
    State,
    Submission,
    Ticket,
    Turn,
    internals::{
        Arena,
        AtomicLedger,
        AtomicRequest,
        AtomicTrip,
        Pile,
        Request,
        Ring,
        Role,
        Trip,
    },
    profile::{
        Grant,
        Profile,
        Sharing,
        Urgency,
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

/// One taker pops while `count` putters put, each at places of its own, one for every value,
/// since a place is the putter's again only once the taker has popped what lay there. The
/// span is the taker's, as [`measure_ring`]'s is the consumer's.
fn measure_pile(threads: &[usize]) -> Vec<Row> {
    const NAME: &str = "Pile::put + pop (N putters, 1 taker)";
    let mut rows = Vec::new();
    if !picked(NAME) {
        return rows;
    }
    for &count in threads {
        let mut rounds = Vec::with_capacity(ROUNDS);
        for _ in 0..ROUNDS {
            let (pile, mut taker) = Pile::new(count * ITERS);
            let barrier = Barrier::new(count + 1);
            let (pile, barrier) = (&pile, &barrier);
            let (before, wall) = thread::scope(|scope| {
                for putter in 0..count {
                    scope.spawn(move || {
                        barrier.wait();
                        barrier.wait();
                        for i in 0..ITERS {
                            pile.put(putter * ITERS + i, 1);
                        }
                    });
                }
                barrier.wait();
                let before = tally();
                barrier.wait();
                let start = Instant::now();
                let mut received = 0;
                while received < count * ITERS {
                    taker.take();
                    if taker.pop().is_some() {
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

/// `count` callers each submit a solo write, wait for it to finish, and drop the ticket,
/// against one scheduler thread whose runner completes every trip the moment it departs. So
/// a row is end-to-end requests per second through one scheduler, as callers see it.
///
/// The main thread holds the barrier until the counters are read, and the departure list and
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
                        scheduler.pass(Instant::now(), &mut |departure| done.push(departure));
                        for departure in done.drain(..) {
                            pool.complete(&departure);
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
                                    if let Ok(ticket) =
                                        pool.submit(Submission::new(Profile::write(), ()))
                                    {
                                        break ticket;
                                    }
                                    spin_loop();
                                };
                                while !matches!(ticket.state(), State::Done | State::Refused) {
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
                        scheduler.pass(Instant::now(), &mut |departure| done.push(departure));
                        for departure in done.drain(..) {
                            pool.complete(&departure);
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
                                    if let Ok(ticket) =
                                        pool.submit(Submission::new(Profile::write(), ()))
                                    {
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

/// What a ride row does once: take its tickets, and pass until they are all finished.
type Rides = for<'p> fn(
    &'p Pool<(), ()>,
    &mut Scheduler<(), ()>,
    &mut Vec<Ticket<'p, (), ()>>,
    &mut Vec<Departure>,
);

/// How many rides a ride row takes at a time.
const RIDES: usize = 64;

/// Pass, complete what departed, and pass again, until a pass sends nothing.
fn settle(pool: &Pool<(), ()>, scheduler: &mut Scheduler<(), ()>, done: &mut Vec<Departure>) {
    loop {
        scheduler.pass(Instant::now, &mut |departure| done.push(departure));
        if done.is_empty() {
            return;
        }
        for departure in done.drain(..) {
            pool.complete(&departure);
        }
    }
}

/// Sixty-four requests that share nothing, submitted and then scheduled together: what the
/// ride rows are read against, and the scheduler's own cost for a request with no other
/// thread in it.
fn submits<'p>(
    pool: &'p Pool<(), ()>,
    scheduler: &mut Scheduler<(), ()>,
    tickets: &mut Vec<Ticket<'p, (), ()>>,
    done: &mut Vec<Departure>,
) {
    tickets.extend((0..RIDES).map(|_| {
        pool.submit(Submission::new(Profile::write(), ()))
            .expect("room")
    }));
    settle(pool, scheduler, done);
    tickets.clear();
}

/// Sixty-four rides of one request while it is in flight: each is seated on its trip, and
/// they are finished together.
fn rides_in_flight<'p>(
    pool: &'p Pool<(), ()>,
    scheduler: &mut Scheduler<(), ()>,
    tickets: &mut Vec<Ticket<'p, (), ()>>,
    done: &mut Vec<Departure>,
) {
    let target = pool
        .submit(Submission::new(Profile::read(), ()))
        .expect("room");
    scheduler.pass(Instant::now, &mut |departure| done.push(departure));
    tickets.extend((0..RIDES).map(|_| pool.ride(&target).expect("room")));
    settle(pool, scheduler, done);
    tickets.clear();
}

/// Sixty-four requests, each ridden once before the scheduler has seen it: the scheduler
/// comes to each request and then to its ride, in the order they were taken.
fn rides_waiting<'p>(
    pool: &'p Pool<(), ()>,
    scheduler: &mut Scheduler<(), ()>,
    tickets: &mut Vec<Ticket<'p, (), ()>>,
    done: &mut Vec<Departure>,
) {
    for _ in 0..RIDES {
        let target = pool
            .submit(Submission::new(Profile::read(), ()))
            .expect("room");
        let ride = pool.ride(&target).expect("room");
        tickets.extend([target, ride]);
    }
    settle(pool, scheduler, done);
    tickets.clear();
}

/// The same, with each ride promoted past its request: the scheduler comes to every ride
/// before what it rides.
fn rides_promoted<'p>(
    pool: &'p Pool<(), ()>,
    scheduler: &mut Scheduler<(), ()>,
    tickets: &mut Vec<Ticket<'p, (), ()>>,
    done: &mut Vec<Departure>,
) {
    for _ in 0..RIDES {
        let target = pool
            .submit(Submission::new(Profile::read(), ()))
            .expect("room");
        let ride = pool.ride(&target).expect("room");
        ride.promote(Urgency::Critical);
        tickets.extend([target, ride]);
    }
    settle(pool, scheduler, done);
    tickets.clear();
}

/// One request and sixty-four rides, each of the one before, none seen by the scheduler,
/// which comes to them in the order they were taken.
fn rides_chained_in_order<'p>(
    pool: &'p Pool<(), ()>,
    scheduler: &mut Scheduler<(), ()>,
    tickets: &mut Vec<Ticket<'p, (), ()>>,
    done: &mut Vec<Departure>,
) {
    tickets.push(
        pool.submit(Submission::new(Profile::read(), ()))
            .expect("room"),
    );
    for _ in 0..RIDES {
        let ride = pool
            .ride(tickets.last().expect("the target"))
            .expect("room");
        tickets.push(ride);
    }
    settle(pool, scheduler, done);
    tickets.clear();
}

/// The same, with the last ride promoted: the scheduler comes to the far end of the chain
/// first.
fn rides_chained<'p>(
    pool: &'p Pool<(), ()>,
    scheduler: &mut Scheduler<(), ()>,
    tickets: &mut Vec<Ticket<'p, (), ()>>,
    done: &mut Vec<Departure>,
) {
    tickets.push(
        pool.submit(Submission::new(Profile::read(), ()))
            .expect("room"),
    );
    for _ in 0..RIDES {
        let ride = pool
            .ride(tickets.last().expect("the target"))
            .expect("room");
        tickets.push(ride);
    }
    tickets
        .last()
        .expect("the last ride")
        .promote(Urgency::Critical);
    settle(pool, scheduler, done);
    tickets.clear();
}

/// The explicit rides, on one thread that takes the tickets and makes the passes itself, so
/// a row is what a ride costs end to end with nobody else on its lines: the claim, the push,
/// the scheduler's seat and finish, and the drop. The request ridden is counted in, one to
/// sixty-four rides, or one to one where each ride has a request of its own.
fn measure_rides() -> Vec<Row> {
    const BATCHES: usize = 200;
    let rows: [(&'static str, Rides); 6] = [
        ("Pool: submit, schedule, complete (passes inline)", submits),
        (
            "Pool: ride a request in flight (passes inline)",
            rides_in_flight,
        ),
        (
            "Pool: ride a waiting request (passes inline)",
            rides_waiting,
        ),
        (
            "Pool: ride a waiting request, promote the ride (passes inline)",
            rides_promoted,
        ),
        (
            "Pool: ride a chain of 64 waiting rides (passes inline)",
            rides_chained_in_order,
        ),
        (
            "Pool: ride a chain of 64 waiting rides, promote the last",
            rides_chained,
        ),
    ];
    rows.into_iter()
        .filter(|(name, _)| picked(name))
        .map(|(name, batch)| {
            let mut rounds = Vec::with_capacity(ROUNDS);
            for _ in 0..ROUNDS {
                let (pool, mut scheduler) = Pool::<(), ()>::new(64, 4096, Policy::for_slots(64));
                let mut tickets = Vec::with_capacity(2 * RIDES);
                let mut done = Vec::with_capacity(RIDES);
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
            let ops = BATCHES * RIDES;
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

/// What a caller-runs row does once, with the passes it needs made inline. It returns how many
/// operations that was.
type Calls = fn(&Pool<u64, u64>, &mut Scheduler<u64, u64>, &mut Context<'_>) -> usize;

/// How many operations a caller-runs row does at a time.
const CALLS: usize = 64;

fn pass(scheduler: &mut Scheduler<u64, u64>) {
    scheduler.pass(Instant::now, &mut |_| {
        unreachable!("callers run their own work")
    });
}

/// A lease taken with room and given back: the fast path, which meets no scheduler.
fn leases_with_room(
    pool: &Pool<u64, u64>,
    _: &mut Scheduler<u64, u64>,
    cx: &mut Context<'_>,
) -> usize {
    for _ in 0..CALLS {
        let Poll::Ready(Some(lease)) = pool.lease(Profile::write()).expect("room").poll(cx) else {
            panic!("room")
        };
        drop(black_box(lease));
    }
    CALLS
}

/// One slot, held by one lease while the next waits for it, over and over: each give-back hands
/// the slot to the lease that waits, and a new one queues behind. A handover is a lease that
/// queues, the pass that admits it, a give-back, the pass that retires that and grants the
/// slot, and the poll that takes the grant.
fn leases_handed_over(
    pool: &Pool<u64, u64>,
    scheduler: &mut Scheduler<u64, u64>,
    cx: &mut Context<'_>,
) -> usize {
    let Poll::Ready(Some(mut held)) = pool.lease(Profile::write()).expect("room").poll(cx) else {
        panic!("the one slot, free")
    };
    for _ in 0..CALLS {
        let mut next = pool.lease(Profile::write()).expect("room");
        assert!(next.poll(cx).is_pending());
        pass(scheduler);
        drop(held);
        pass(scheduler);
        let Poll::Ready(Some(granted)) = next.poll(cx) else {
            panic!("handed the slot")
        };
        held = granted;
    }
    drop(held);
    pass(scheduler);
    CALLS
}

/// A caller enters with a key of its own, leads, answers and finishes: the pass that seats it
/// and grants it the slot, and the pass that retires its trip.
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
        let asked = if keyed { asked.keyed(7) } else { asked };
        let mut entering = pool.enter(asked).expect("room");
        pass(scheduler);
        let Poll::Ready(Turn::Lead(lead)) = entering.poll(cx) else {
            panic!("a key of its own: it leads")
        };
        let _ = lead.answer(7);
        lead.finish();
        pass(scheduler);
    }
    CALLS
}

/// The ways in where the caller runs its own work, on one thread that also makes the passes, so
/// a row is what the path costs with nobody else on its lines and no task woken.
fn measure_callers() -> Vec<Row> {
    const BATCHES: usize = 200;
    let rows: [(&'static str, u16, Calls); 4] = [
        ("Pool: lease with room, give back", 4, leases_with_room),
        (
            "Pool: lease handed over (passes inline)",
            1,
            leases_handed_over,
        ),
        ("Pool: enter, lead, finish (passes inline)", 4, enters),
        (
            "Pool: enter with no key, lead, finish (passes inline)",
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

/// A caller enters, leads, answers and finishes with a driver's clock handed to the pool and
/// its scheduler asleep: the path that never meets the scheduler, alone on a thread. If
/// `joined`, a second caller enters for the same key while the first flies, and reads its
/// answer once the first has finished.
fn enters_directly(
    pool: &Pool<u64, u64>,
    cx: &mut Context<'_>,
    keyed: bool,
    joined: bool,
) -> usize {
    for _ in 0..CALLS {
        let asked = Submission::new(Profile::read(), 7);
        let asked = if keyed { asked.keyed(7) } else { asked };
        let mut entering = pool.enter(asked).expect("room");
        // At once, unless its key is with the scheduler, whose thread then seats it.
        let lead = loop {
            match entering.poll(cx) {
                Poll::Ready(Turn::Lead(lead)) => break lead,
                Poll::Ready(_) => panic!("a key nobody else flies for: it leads"),
                Poll::Pending => std::hint::spin_loop(),
            }
        };
        let mut second = joined.then(|| pool.enter(asked).expect("room"));
        let _ = lead.answer(7);
        lead.finish();
        if let Some(second) = second.as_mut() {
            // Under a scheduler that seats it, its turn comes with a pass on that thread:
            // the first caller's answer, or the lead, if the first had finished by then.
            loop {
                match second.poll(cx) {
                    Poll::Ready(Turn::Lead(lead)) => {
                        let _ = lead.answer(7);
                        lead.finish();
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
/// row is what a path that makes no pass costs, with nobody else on its lines.
fn measure_direct() -> Vec<Row> {
    const BATCHES: usize = 200;
    let rows: [(&'static str, bool, bool); 3] = [
        ("Pool: enter, lead, finish (a driver, no pass)", true, false),
        (
            "Pool: enter with no key, lead, finish (a driver, no pass)",
            false,
            false,
        ),
        (
            "Pool: enter, lead, another joins, finish (a driver)",
            true,
            true,
        ),
    ];
    rows.into_iter()
        .filter(|(name, ..)| picked(name))
        .map(|(name, keyed, joined)| {
            let mut rounds = Vec::with_capacity(ROUNDS);
            let mut ops = 0;
            for _ in 0..ROUNDS {
                let (pool, scheduler) = Pool::<u64, u64>::new(4, 4096, Policy::for_slots(4));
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
    // Joins hand out tickets in a sixteen-bit lane; keep a round under it.
    let trip_iters = (60_000 / cpus.max(8)).max(1);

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
                Profile::read().with_urgency(Urgency::Opportunistic),
            ))
        },
        nothing,
        |request, _| {
            black_box(request.promote(Urgency::Interactive));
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
        "AtomicRequest seat/unseat (CAS loop)",
        ITERS,
        &threads,
        || AtomicRequest::new(Request::new(Profile::read())),
        nothing,
        |request, _| loop {
            let seen = request.load();
            let next = if !seen.role().on_trip() {
                seen.seated(Role::Rider, 1)
            } else {
                Request::new(seen.profile())
            };
            if request.compare_exchange(seen, next).is_ok() {
                break;
            }
        },
    ));
    rows.extend(measure(
        "AtomicTrip::join (load + fetch_add)",
        trip_iters,
        &threads,
        || AtomicTrip::new(Trip::new(Sharing::Any, 0)),
        |trip| trip.reset(Trip::new(Sharing::Any, 0)),
        |trip, _| {
            black_box(trip.join(Grant::Ride, u16::MAX, 0, u16::MAX).is_ok());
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
    rows.extend(measure_pile(&threads));
    rows.extend(measure(
        "Arena::claim + release",
        ITERS,
        &threads,
        || Arena::new(1024, |_| ()),
        nothing,
        |arena, _| {
            let index = arena.claim().expect("room");
            arena.release(black_box(index));
        },
    ));
    rows.extend(measure(
        "Arena::claim_from(1) + release (no offset)",
        ITERS,
        &threads,
        || Arena::new(1024, |_| ()),
        nothing,
        |arena, _| {
            let index = arena.claim_from(1).expect("room");
            arena.release(black_box(index));
        },
    ));
    rows.extend(measure(
        "AtomicLedger::take + release",
        ITERS,
        &threads,
        || AtomicLedger::new(Ledger::new(u16::MAX)),
        nothing,
        |pool, _| {
            if pool
                .take(Urgency::Interactive, 1, Limit::slots(u16::MAX))
                .is_ok()
            {
                black_box(pool.release(1));
            }
        },
    ));
    rows.extend(measure(
        "AtomicLedger::lease + release (weighed, under a mark)",
        ITERS,
        &threads,
        || AtomicLedger::new(Ledger::new(u16::MAX)),
        nothing,
        |pool, _| {
            if pool
                .lease(Urgency::Interactive, 7, Limit::new(u16::MAX, 1 << 20))
                .is_ok()
            {
                black_box(pool.release(7));
            }
        },
    ));
    rows.extend(measure(
        "AtomicLedger::load + admits (turned away)",
        ITERS,
        &threads,
        || AtomicLedger::new(Ledger::new(8).raised()),
        nothing,
        |pool, _| {
            black_box(pool.load().admits(Urgency::Interactive, Limit::slots(8)));
        },
    ));

    rows.extend(measure_pool(&threads));
    rows.extend(measure_pool_woken(&threads));
    rows.extend(measure_rides());
    rows.extend(measure_callers());
    rows.extend(measure_direct());

    println!(
        "cpus {cpus}, rounds {ROUNDS}, iterations per thread {ITERS} (trip joins {trip_iters})"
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
