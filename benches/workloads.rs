//! The workloads side by side, through the tokio driver: `cargo bench --bench workloads --features
//! tokio`. Tasks on a multi-thread runtime each take a slot, hold it across one yield, and give
//! it back, as work that awaits something under its slot does.
//!
//! The pool's three ways in, each under both tokio drivers:
//!
//! - `acquire`: `Pool::acquire`; the caller runs under the slot.
//! - `enter`: `Pool::enter` with a key of the caller's own, so every caller leads.
//! - `dispatch`: `Pool::submit`, and a runner task the dispatch closure spawns per dispatch.
//!
//! What each is read against:
//!
//! - `bare`: the loop with no primitive in it, one yield an operation: the column's floor.
//! - `semaphore`: `tokio::sync::Semaphore`, which orders nothing by priority.
//! - `baton`: a fair permit at its least, a counter and a lock-free queue of waiters: what a
//!   handover costs on this runtime with nothing else decided.
//! - `stack: flight`: what a user writes in place of `enter`: a semaphore, and a map of keys in
//!   flight behind a mutex, each a shared once-cell. `stack: flight, sharded` is the same with
//!   the map in sixty-four parts, a mutex each, as a concurrent map has.
//! - `stack: oneshot` and `stack: join`: what a user writes in place of `submit`: a semaphore, a
//!   task spawned to do the work under the permit, and its response back through a oneshot channel
//!   or the task's own handle.
//! - `spawn, join`: a task spawned to do the work and awaited, with no permit: the floor for
//!   work that a runner performs.
//!
//! And rows whose callers share: `enter, pairs`, `stack: flight, pairs` and `stack: flight,
//! sharded, pairs` are the same loops with two tasks for each key, so a caller finds its key in
//! flight about as often as not, and then waits for that flight's response in place of running
//! the work. The pool gives a caller that leads at once no group, and the scheduler gives it
//! one when the other comes to share: a counting build says how often, as `adopted`. The
//! `fours` rows have four tasks for each key, and the `herd` rows every task on one key.
//! `dispatch, pairs` is two tasks for each key under `Pool::submit`, a runner doing the work
//! once for both, read against `stack: flight, spawned, pairs`, the map of keys with the work
//! in a spawned task.
//!
//! And batched reads, the dataloader shape: every task asks for an id of its own under one
//! group key, with a profile that batches, and after one yield a runner responds to everyone who
//! joined. `batch` leaves the policy's linger at zero, so a batch is whoever came while a group
//! waited for a slot; `batch, full` lets a group linger until every task has joined or a
//! millisecond has gone. `stack: batcher` is what a user writes instead: a channel into one task
//! that takes what is waiting, and runs it under a permit in a task of its own, with a oneshot
//! back to each caller; `stack: batcher, full` waits for every task or a millisecond.
//!
//! The last column, `joined`, is operations for each time the work ran, for the rows that
//! share it: callers a flight, members a batch.
//!
//! And rows that switch a part of a pool row off: `enter, unkeyed` shares nothing, `dispatch,
//! inline` completes each group inside the dispatch closure with no runner, and `dispatch,
//! runners` hands dispatches to tasks that live as long as the pool. `dispatch, shared` is the
//! combining driver with a dispatch closure any number of callers may call at once.
//!
//! `share` and `share, pairs` are `enter` and `enter, pairs` through `Pool::share`, which takes
//! what each enter resolves to for the caller and hands each a clone of the response.
//!
//! With the `tower` feature too, `acquire, tower layer` and `enter, tower layer`: the same loops
//! through `gateline::tower::Admit` and `gateline::tower::Share` around a service that yields
//! once.
//!
//! In a build made with `--cfg gateline_baselines`, the crates a user would reach for, each in
//! the same loop: `crate: async-lock`, `crate: asyncband`, `crate: saa` and `crate: tower limit`
//! in place of `acquire`, and `crate: asyncband flight` in place of `enter`, with
//! `crate: asyncband flight, pairs`, `fours` and `herd` for callers that share a key, and
//! `crate: dataloader` in place of a batched `submit`. No other build compiles them;
//! `workloads/baselines.rs` has the rows, and what each crate does with a waiter.
//!
//! With one caller, where the scheduler sleeps between requests; with two callers for one slot;
//! and with sixteen, for a slot each and for four. `ns/op` is wall time over operations, all
//! tasks together: throughput, not latency. The median over rounds, with the least and the most;
//! `cpu` and `sys` are the process's processor time over operations, every thread together, and
//! `vcsw` how often a thread went to sleep, each for the median round. `first` is when the
//! first task ended, as a part of the round: near one where a slot given back goes to whoever
//! has waited longest, and well under it where the task that gave it back may take it again.
//!
//! Words after `--` pick rows by a part of their name, or all of it after `=`; a word like
//! `16/4` picks a column. `WORKERS`, `ROUNDS` and `OPS` in the environment change the defaults.
//!
//! Built with `--cfg gateline_probe`, against a tokio that counts, a second line gives what
//! happened per operation; see `probe`. `benches/study/counted.sh` makes that build, and
//! `benches/study/README.md` says what the rows were made to find out.
//! `benches/study/variants.py plain baselines=gateline_baselines` builds this file with and
//! without the crates and runs the two in turn.

use std::{
    collections::HashMap,
    future::{
        Future,
        poll_fn,
    },
    hint::spin_loop,
    sync::{
        Arc,
        Mutex,
        OnceLock,
        atomic::{
            AtomicBool,
            AtomicIsize,
            AtomicU64,
            AtomicUsize,
            Ordering,
        },
    },
    task::{
        Poll,
        Waker,
    },
    time::{
        Duration,
        Instant,
    },
};

use gateline::{
    Dispatch,
    Entered,
    Error,
    Outcome,
    Policy,
    Pool,
    Scheduler,
    Submission,
    driver,
    profile::{
        Access,
        Hold,
        Priority,
        Profile,
        Sharing,
    },
};
use tokio::{
    runtime::Runtime,
    sync::{
        OnceCell,
        Semaphore,
        mpsc,
        oneshot,
    },
    task::{
        JoinHandle,
        yield_now,
    },
};

/// Worker threads, unless `WORKERS` in the environment says otherwise.
const WORKERS: usize = 4;

fn workers() -> usize {
    static WORKERS_SET: OnceLock<usize> = OnceLock::new();
    *WORKERS_SET.get_or_init(|| setting("WORKERS", WORKERS as u64) as usize)
}

/// A number from the environment, or `default`.
fn setting(name: &str, default: u64) -> u64 {
    std::env::var(name)
        .ok()
        .and_then(|value| value.parse().ok())
        .unwrap_or(default)
}

/// Operations per task.
fn ops() -> u64 {
    static OPS: OnceLock<u64> = OnceLock::new();
    *OPS.get_or_init(|| setting("OPS", 20_000))
}

fn runtime() -> Runtime {
    tokio::runtime::Builder::new_multi_thread()
        .worker_threads(workers())
        .enable_time()
        .build()
        .expect("a runtime")
}

/// The process's processor time and sleeps so far, every thread together.
#[derive(Clone, Copy, Default)]
struct Usage {
    cpu: Duration,
    sys: Duration,
    /// Voluntary context switches: a thread that went to sleep.
    sleeps: u64,
}

#[cfg(target_os = "linux")]
fn usage() -> Usage {
    #[repr(C)]
    #[derive(Default)]
    struct Timeval {
        sec: i64,
        usec: i64,
    }
    #[repr(C)]
    #[derive(Default)]
    struct Rusage {
        user: Timeval,
        system: Timeval,
        /// `ru_maxrss` to `ru_nsignals`.
        other: [i64; 12],
        voluntary: i64,
        involuntary: i64,
    }
    unsafe extern "C" {
        fn getrusage(who: i32, usage: *mut Rusage) -> i32;
    }
    let mut raw = Rusage::default();
    // SAFETY: `Rusage` is the C `struct rusage` of 64-bit Linux, and zero is `RUSAGE_SELF`.
    let failed = unsafe { getrusage(0, &mut raw) } != 0;
    if failed {
        return Usage::default();
    }
    let time = |t: &Timeval| Duration::new(t.sec as u64, t.usec as u32 * 1_000);
    Usage {
        cpu: time(&raw.user) + time(&raw.system),
        sys: time(&raw.system),
        sleeps: raw.voluntary as u64,
    }
}

#[cfg(not(target_os = "linux"))]
fn usage() -> Usage {
    Usage::default()
}

/// What happened, counted: by the pool, by the runtime, and by the tasks themselves. Only in a
/// build made with `--cfg gateline_probe`, against a tokio patched to count.
#[cfg(gateline_probe)]
mod probe {
    use std::{
        future::Future,
        pin::Pin,
        sync::{
            Arc,
            atomic::{
                AtomicU64,
                AtomicUsize,
                Ordering::Relaxed,
            },
        },
        task::{
            Context,
            Poll,
            Wake,
            Waker,
        },
    };

    /// Wakes of the bench's own tasks that were polled next, and those polled on another
    /// thread than the one that woke them.
    static WOKEN: AtomicU64 = AtomicU64::new(0);
    static CROSSED: AtomicU64 = AtomicU64::new(0);

    #[derive(Clone)]
    pub struct Counts {
        pool: [u64; gateline::probe::EVENTS],
        tokio: [u64; tokio::probe::EVENTS],
        woken: u64,
        crossed: u64,
    }

    pub fn snapshot() -> Counts {
        Counts {
            pool: gateline::probe::snapshot(),
            tokio: tokio::probe::snapshot(),
            woken: WOKEN.load(Relaxed),
            crossed: CROSSED.load(Relaxed),
        }
    }

    impl Counts {
        pub fn since(&self, before: &Counts) -> Counts {
            let mut counts = self.clone();
            for (now, then) in counts.pool.iter_mut().zip(&before.pool) {
                *now -= then;
            }
            for (now, then) in counts.tokio.iter_mut().zip(&before.tokio) {
                *now -= then;
            }
            counts.woken -= before.woken;
            counts.crossed -= before.crossed;
            counts
        }

        /// Every count that is not nothing, per operation.
        pub fn print(&self, ops: u64) {
            let per = |count: u64| count as f64 / ops as f64;
            let mut line = format!(
                "    task_wake={:.3} task_wake_crossed={:.3}",
                per(self.woken),
                per(self.crossed)
            );
            let named = gateline::probe::NAMES
                .iter()
                .zip(&self.pool)
                .chain(tokio::probe::NAMES.iter().zip(&self.tokio));
            for (name, &count) in named {
                if per(count) >= 0.0005 {
                    line.push_str(&format!(" {name}={:.3}", per(count)));
                }
            }
            println!("{line}");
        }
    }

    /// The waker a probed task is polled with: it notes which thread woke it.
    struct Tracker {
        task: Waker,
        by: AtomicUsize,
    }

    impl Wake for Tracker {
        fn wake(self: Arc<Self>) {
            self.wake_by_ref();
        }

        fn wake_by_ref(self: &Arc<Self>) {
            self.by.store(tokio::probe::thread(), Relaxed);
            self.task.wake_by_ref();
        }
    }

    /// A task that counts its wakes, and those that crossed threads. The counts go to the
    /// totals when the task ends, so counting moves no shared line while it runs.
    pub struct Probed<F> {
        future: F,
        tracker: Option<(Arc<Tracker>, Waker)>,
        woken: u64,
        crossed: u64,
    }

    impl<F> Probed<F> {
        pub fn new(future: F) -> Probed<F> {
            Probed {
                future,
                tracker: None,
                woken: 0,
                crossed: 0,
            }
        }
    }

    impl<F> Drop for Probed<F> {
        fn drop(&mut self) {
            WOKEN.fetch_add(self.woken, Relaxed);
            CROSSED.fetch_add(self.crossed, Relaxed);
        }
    }

    impl<F: Future> Future for Probed<F> {
        type Output = F::Output;

        fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<F::Output> {
            // SAFETY: the future is never moved out of the pin; the rest is `Unpin`.
            let this = unsafe { self.get_unchecked_mut() };
            if let Some((tracker, _)) = &this.tracker {
                let by = tracker.by.swap(0, Relaxed);
                if by != 0 {
                    this.woken += 1;
                    if by != tokio::probe::thread() {
                        this.crossed += 1;
                    }
                }
            }
            let kept = this
                .tracker
                .as_ref()
                .is_some_and(|(tracker, _)| tracker.task.will_wake(cx.waker()));
            if !kept {
                let tracker = Arc::new(Tracker {
                    task: cx.waker().clone(),
                    by: AtomicUsize::new(0),
                });
                let waker = Waker::from(Arc::clone(&tracker));
                this.tracker = Some((tracker, waker));
            }
            let (_, waker) = this.tracker.as_ref().expect("made above");
            // SAFETY: pinned with `self`, and not moved.
            let future = unsafe { Pin::new_unchecked(&mut this.future) };
            future.poll(&mut Context::from_waker(waker))
        }
    }
}

/// Spawn a task of the bench's own: counted, in a build that counts.
fn spawn<F>(future: F) -> JoinHandle<F::Output>
where
    F: Future + Send + 'static,
    F::Output: Send + 'static,
{
    #[cfg(gateline_probe)]
    {
        tokio::spawn(probe::Probed::new(future))
    }
    #[cfg(not(gateline_probe))]
    {
        tokio::spawn(future)
    }
}

/// One round of a row.
struct Round {
    wall: Duration,
    /// When the first task ended, from the first spawn.
    first: Duration,
    cpu: Duration,
    sys: Duration,
    sleeps: u64,
    /// How many times the work ran, for a row whose callers share it: flights, groups or
    /// batches. Zero for a row that does not say.
    ran: u64,
    #[cfg(gateline_probe)]
    counts: probe::Counts,
}

/// The span of a round, begun.
struct Meter {
    usage: Usage,
    #[cfg(gateline_probe)]
    counts: probe::Counts,
    began: Instant,
}

impl Meter {
    fn begin() -> Meter {
        Meter {
            usage: usage(),
            #[cfg(gateline_probe)]
            counts: probe::snapshot(),
            began: Instant::now(),
        }
    }

    fn end(self, first: Duration) -> Round {
        let wall = self.began.elapsed();
        let after = usage();
        Round {
            wall,
            first,
            cpu: after.cpu.saturating_sub(self.usage.cpu),
            sys: after.sys.saturating_sub(self.usage.sys),
            sleeps: after.sleeps - self.usage.sleeps,
            ran: 0,
            #[cfg(gateline_probe)]
            counts: probe::snapshot().since(&self.counts),
        }
    }
}

/// Run `tasks` tasks, each made by `task` from its number, and time them from the first spawn
/// to the last one's end, noting when the first of them ended.
async fn timed<F>(tasks: u64, task: impl Fn(u64) -> F) -> Round
where
    F: Future<Output = ()> + Send + 'static,
{
    let meter = Meter::begin();
    let began = meter.began;
    let handles: Vec<_> = (0..tasks).map(|n| spawn(task(n))).collect();
    // A watcher for each task notes when it ended. A task of its own, woken once, so that
    // the tasks timed are polled as they would be with nobody watching.
    let first = Arc::new(AtomicU64::new(u64::MAX));
    let watchers: Vec<_> = handles
        .into_iter()
        .map(|handle| {
            let first = Arc::clone(&first);
            tokio::spawn(async move {
                handle.await.expect("ran");
                first.fetch_min(began.elapsed().as_nanos() as u64, Ordering::Relaxed);
            })
        })
        .collect();
    for watcher in watchers {
        watcher.await.expect("watched");
    }
    meter.end(Duration::from_nanos(first.load(Ordering::Relaxed)))
}

/// The tokio driver, of one kind or the other. The combining one's callers call `dispatch`
/// too, at once, so it is a closure any thread may call.
fn drive<Req: Send + 'static, Res: Send + 'static>(
    combining: bool,
    pool: Pool<Req, Res>,
    scheduler: Scheduler<Req, Res>,
    dispatch: impl Fn(Dispatch) + Send + Sync + 'static,
) -> driver::tokio::Handle {
    if combining {
        driver::tokio::spawn_combining(pool, scheduler, dispatch)
    } else {
        driver::tokio::spawn(pool, scheduler, dispatch)
    }
}

/// The loop with no primitive in it.
fn bare(tasks: u64, _: u16, _: bool) -> Round {
    runtime().block_on(timed(tasks, |_| async {
        for _ in 0..ops() {
            yield_now().await;
        }
    }))
}

fn semaphore(tasks: u64, slots: u16, _: bool) -> Round {
    runtime().block_on(async {
        let permits = Arc::new(Semaphore::new(usize::from(slots)));
        timed(tasks, |_| {
            let permits = Arc::clone(&permits);
            async move {
                for _ in 0..ops() {
                    let permit = permits.acquire().await.expect("open");
                    yield_now().await;
                    drop(permit);
                }
            }
        })
        .await
    })
}

/// A bounded queue of small numbers with many producers and many consumers, after Vyukov: a
/// sequence number per cell, and a compare-and-swap of the end a thread works at.
struct Fifo {
    cells: Box<[(AtomicUsize, AtomicUsize)]>,
    mask: usize,
    tail: AtomicUsize,
    head: AtomicUsize,
}

impl Fifo {
    fn new(capacity: usize) -> Fifo {
        let capacity = capacity.next_power_of_two().max(2);
        Fifo {
            cells: (0..capacity)
                .map(|seq| (AtomicUsize::new(seq), AtomicUsize::new(0)))
                .collect(),
            mask: capacity - 1,
            tail: AtomicUsize::new(0),
            head: AtomicUsize::new(0),
        }
    }

    /// Never full here: there is a cell for every task.
    fn push(&self, value: usize) {
        let mut tail = self.tail.load(Ordering::Relaxed);
        loop {
            let (seq, cell) = &self.cells[tail & self.mask];
            let seen = seq.load(Ordering::Acquire);
            if seen == tail {
                match self.tail.compare_exchange_weak(
                    tail,
                    tail + 1,
                    Ordering::Relaxed,
                    Ordering::Relaxed,
                ) {
                    Ok(_) => {
                        cell.store(value, Ordering::Relaxed);
                        seq.store(tail + 1, Ordering::Release);
                        return;
                    }
                    Err(now) => tail = now,
                }
            } else {
                spin_loop();
                tail = self.tail.load(Ordering::Relaxed);
            }
        }
    }

    fn pop(&self) -> Option<usize> {
        let mut head = self.head.load(Ordering::Relaxed);
        loop {
            let (seq, cell) = &self.cells[head & self.mask];
            let seen = seq.load(Ordering::Acquire);
            if seen == head + 1 {
                match self.head.compare_exchange_weak(
                    head,
                    head + 1,
                    Ordering::Relaxed,
                    Ordering::Relaxed,
                ) {
                    Ok(_) => {
                        let value = cell.load(Ordering::Relaxed);
                        seq.store(head + self.mask + 1, Ordering::Release);
                        return Some(value);
                    }
                    Err(now) => head = now,
                }
            } else if seen == head {
                return None;
            } else {
                head = self.head.load(Ordering::Relaxed);
            }
        }
    }
}

/// A fair permit at its least. The count of permits goes below zero by the number of waiters;
/// a waiter leaves its waker in a cell of its own and queues its number; whoever gives a permit
/// back to a count below zero takes the first waiter off the queue and hands it the permit.
/// Two atomic instructions with room, as an acquire's fast path is, and one wake a handover.
struct Baton {
    permits: AtomicIsize,
    waiting: Fifo,
    /// By task: whether it has been handed a permit, and whom to wake when it is.
    waiters: Box<[(AtomicBool, Mutex<Option<Waker>>)]>,
}

impl Baton {
    fn new(permits: u16, tasks: u64) -> Baton {
        Baton {
            permits: AtomicIsize::new(isize::from(permits as i16)),
            waiting: Fifo::new(tasks as usize),
            waiters: (0..tasks)
                .map(|_| (AtomicBool::new(false), Mutex::new(None)))
                .collect(),
        }
    }

    /// Take a permit, as the task numbered `me`.
    async fn acquire(&self, me: usize) {
        if self.permits.fetch_sub(1, Ordering::AcqRel) > 0 {
            return;
        }
        let (handed, waker) = &self.waiters[me];
        let mut queued = false;
        poll_fn(|cx| {
            if !queued {
                // The waker goes in before the number is queued, so whoever takes the number
                // finds it. An uncontended lock: nobody else looks until then.
                *waker.lock().expect("unpoisoned") = Some(cx.waker().clone());
                self.waiting.push(me);
                queued = true;
            }
            if handed.swap(false, Ordering::AcqRel) {
                Poll::Ready(())
            } else {
                Poll::Pending
            }
        })
        .await;
    }

    fn release(&self) {
        if self.permits.fetch_add(1, Ordering::AcqRel) >= 0 {
            return;
        }
        // A waiter counted itself before this: its number is queued, or about to be.
        let next = loop {
            match self.waiting.pop() {
                Some(next) => break next,
                None => spin_loop(),
            }
        };
        let (handed, waker) = &self.waiters[next];
        handed.store(true, Ordering::Release);
        let waker = waker.lock().expect("unpoisoned").take();
        if let Some(waker) = waker {
            waker.wake();
        }
    }
}

fn baton(tasks: u64, slots: u16, _: bool) -> Round {
    runtime().block_on(async {
        let permits = Arc::new(Baton::new(slots, tasks));
        timed(tasks, |task| {
            let permits = Arc::clone(&permits);
            async move {
                for _ in 0..ops() {
                    permits.acquire(task as usize).await;
                    yield_now().await;
                    permits.release();
                }
            }
        })
        .await
    })
}

/// One part of the keys in flight: each key's once-cell, behind a mutex.
type Part = Mutex<HashMap<u64, Arc<OnceCell<u64>>>>;

/// What a user writes in place of `Pool::enter`: the keys in flight in a map behind a mutex,
/// each a once-cell the first caller fills under a permit and the rest read.
struct Flights {
    permits: Semaphore,
    /// The keys in flight, in as many parts as the row asks: one, or a part by key.
    in_flight: Box<[Part]>,
}

impl Flights {
    fn new(slots: u16, parts: usize) -> Flights {
        Flights {
            permits: Semaphore::new(usize::from(slots)),
            in_flight: (0..parts).map(|_| Mutex::new(HashMap::new())).collect(),
        }
    }

    async fn lookup(&self, key: u64) -> u64 {
        self.lookup_noting(key, false, &mut 0).await
    }

    /// [`lookup`](Flights::lookup), adding one to `ran` if this caller did the work; in a
    /// task spawned for it, and awaited under the permit, if `spawned`.
    async fn lookup_noting(&self, key: u64, spawned: bool, ran: &mut u64) -> u64 {
        // By the key's high bits after a multiply, as a hash map picks a bucket.
        let part = (key.wrapping_mul(0x9E37_79B9_7F4A_7C15) >> 32) as usize % self.in_flight.len();
        let in_flight = &self.in_flight[part];
        let flight = Arc::clone(
            in_flight
                .lock()
                .expect("unpoisoned")
                .entry(key)
                .or_default(),
        );
        let response = *flight
            .get_or_init(|| async {
                let _permit = self.permits.acquire().await.expect("open");
                *ran += 1;
                if spawned {
                    return tokio::spawn(async move {
                        yield_now().await;
                        key
                    })
                    .await
                    .expect("ran");
                }
                // The work, done once for everyone waiting on the key.
                yield_now().await;
                key
            })
            .await;
        // Finished: the next caller for the key leads a flight again.
        let mut in_flight = in_flight.lock().expect("unpoisoned");
        if in_flight
            .get(&key)
            .is_some_and(|now| Arc::ptr_eq(now, &flight))
        {
            in_flight.remove(&key);
        }
        response
    }
}

fn stack_flight(tasks: u64, slots: u16, _: bool) -> Round {
    stack_flight_in(tasks, slots, 1)
}

fn stack_flight_sharded(tasks: u64, slots: u16, _: bool) -> Round {
    stack_flight_in(tasks, slots, 64)
}

fn stack_flight_in(tasks: u64, slots: u16, parts: usize) -> Round {
    runtime().block_on(async {
        let flights = Arc::new(Flights::new(slots, parts));
        timed(tasks, |task| {
            let flights = Arc::clone(&flights);
            async move {
                let key = task + 1;
                for _ in 0..ops() {
                    assert_eq!(flights.lookup(key).await, key);
                }
            }
        })
        .await
    })
}

/// The key of the task numbered `task`, with `per` tasks for each key, or with one key for
/// them all if `per` is zero.
fn shared_key(task: u64, per: u64) -> u64 {
    match per {
        0 => 1,
        per => task / per + 1,
    }
}

/// A count each task adds to once, as it ends, so counting moves no shared line while they
/// run.
#[derive(Clone, Default)]
struct Ran(Arc<AtomicU64>);

impl Ran {
    fn add(&self, ran: u64) {
        self.0.fetch_add(ran, Ordering::Relaxed);
    }

    /// `round`, with the count in it.
    fn into(self, mut round: Round) -> Round {
        round.ran = self.0.load(Ordering::Relaxed);
        round
    }
}

fn share(tasks: u64, slots: u16, combining: bool) -> Round {
    share_sharing(tasks, slots, combining, 1)
}

fn share_pairs(tasks: u64, slots: u16, combining: bool) -> Round {
    share_sharing(tasks, slots, combining, 2)
}

/// `Pool::share` in the loop of `enter`, with `per` tasks for each key: what the same enters
/// resolve to, taken by the pool, and a clone of the response for each caller.
fn share_sharing(tasks: u64, slots: u16, combining: bool, per: u64) -> Round {
    runtime().block_on(async {
        let (pool, scheduler) = Pool::<u64, u64>::new(slots, 256, Policy::for_slots(slots));
        let handle = drive(combining, pool.clone(), scheduler, |_| {
            unreachable!("callers run their own work")
        });
        let ran = Ran::default();
        let round = timed(tasks, |task| {
            let pool = pool.clone();
            let ran = ran.clone();
            async move {
                let key = shared_key(task, per);
                let mut led = 0;
                for _ in 0..ops() {
                    loop {
                        let asked = Submission::new(Profile::read(), key).with_key(key);
                        let work = |_| {
                            led += 1;
                            async move {
                                yield_now().await;
                                key
                            }
                        };
                        match pool.share(asked, work).await {
                            Ok(response) => {
                                assert_eq!(response, key);
                                break;
                            }
                            Err(Error::Full) => yield_now().await,
                            Err(Error::Rejected) => panic!("a read is not rejected"),
                        }
                    }
                }
                ran.add(led);
            }
        })
        .await;
        handle.stop();
        handle.join().await.expect("stopped");
        ran.into(round)
    })
}

fn stack_flight_pairs(tasks: u64, slots: u16, _: bool) -> Round {
    stack_flight_sharing(tasks, slots, 1, 2, false)
}

fn stack_flight_sharded_pairs(tasks: u64, slots: u16, _: bool) -> Round {
    stack_flight_sharing(tasks, slots, 64, 2, false)
}

fn stack_flight_fours(tasks: u64, slots: u16, _: bool) -> Round {
    stack_flight_sharing(tasks, slots, 1, 4, false)
}

fn stack_flight_sharded_fours(tasks: u64, slots: u16, _: bool) -> Round {
    stack_flight_sharing(tasks, slots, 64, 4, false)
}

fn stack_flight_herd(tasks: u64, slots: u16, _: bool) -> Round {
    stack_flight_sharing(tasks, slots, 1, 0, false)
}

fn stack_flight_spawned_pairs(tasks: u64, slots: u16, _: bool) -> Round {
    stack_flight_sharing(tasks, slots, 64, 2, true)
}

/// The same with `per` tasks for each key: a caller that finds its key in flight waits on the
/// key's cell, and reads what the first caller put there.
fn stack_flight_sharing(tasks: u64, slots: u16, parts: usize, per: u64, spawned: bool) -> Round {
    runtime().block_on(async {
        let flights = Arc::new(Flights::new(slots, parts));
        let ran = Ran::default();
        let round = timed(tasks, |task| {
            let flights = Arc::clone(&flights);
            let ran = ran.clone();
            async move {
                let key = shared_key(task, per);
                let mut led = 0;
                for _ in 0..ops() {
                    assert_eq!(flights.lookup_noting(key, spawned, &mut led).await, key);
                }
                ran.add(led);
            }
        })
        .await;
        ran.into(round)
    })
}

/// A task spawned to do the work and awaited, with no permit: the least that work a runner
/// performs can cost here.
fn spawn_join(tasks: u64, _: u16, _: bool) -> Round {
    runtime().block_on(timed(tasks, |task| async move {
        for _ in 0..ops() {
            let runner = tokio::spawn(async move {
                yield_now().await;
                task
            });
            assert_eq!(runner.await.expect("ran"), task);
        }
    }))
}

/// What a user writes in place of `Pool::submit`: take a permit, spawn a task to do the work
/// under it, and await the response it sends back.
fn stack_oneshot(tasks: u64, slots: u16, _: bool) -> Round {
    runtime().block_on(async {
        let permits = Arc::new(Semaphore::new(usize::from(slots)));
        timed(tasks, |task| {
            let permits = Arc::clone(&permits);
            async move {
                for _ in 0..ops() {
                    let permit = Arc::clone(&permits).acquire_owned().await.expect("open");
                    let (response, responded) = oneshot::channel();
                    tokio::spawn(async move {
                        yield_now().await;
                        let _ = response.send(task);
                        drop(permit);
                    });
                    assert_eq!(responded.await.expect("responded to"), task);
                }
            }
        })
        .await
    })
}

/// The same, with the response back through the task's own handle.
fn stack_join(tasks: u64, slots: u16, _: bool) -> Round {
    runtime().block_on(async {
        let permits = Arc::new(Semaphore::new(usize::from(slots)));
        timed(tasks, |task| {
            let permits = Arc::clone(&permits);
            async move {
                for _ in 0..ops() {
                    let permit = Arc::clone(&permits).acquire_owned().await.expect("open");
                    let runner = tokio::spawn(async move {
                        yield_now().await;
                        drop(permit);
                        task
                    });
                    assert_eq!(runner.await.expect("ran"), task);
                }
            }
        })
        .await
    })
}

/// How a `dispatch` row runs its groups.
#[derive(Clone, Copy)]
enum Runner {
    /// A task spawned per dispatch, which yields under the slot.
    Spawned,
    /// No runner: the dispatch closure responds and completes, with no yield.
    Inline,
    /// Tasks that live as long as the pool, a dispatch sent to each in turn.
    Kept,
}

fn dispatch_with(tasks: u64, slots: u16, combining: bool, runner: Runner) -> Round {
    runtime().block_on(async {
        let (pool, scheduler) = Pool::<u64, u64>::new(slots, 256, Policy::for_slots(slots));
        let run = pool.clone();
        let perform = |pool: &Pool<u64, u64>, dispatch: &Dispatch| {
            for member in pool.members(dispatch) {
                if let Some(payload) = pool.payload(member) {
                    let _ = pool.respond(member, payload);
                }
            }
            pool.complete(dispatch);
        };
        let mut kept: Vec<mpsc::UnboundedSender<Dispatch>> = Vec::new();
        if let Runner::Kept = runner {
            for _ in 0..usize::from(slots).min(workers()) {
                let (send, mut dispatches) = mpsc::unbounded_channel::<Dispatch>();
                let pool = pool.clone();
                tokio::spawn(async move {
                    while let Some(dispatch) = dispatches.recv().await {
                        yield_now().await;
                        perform(&pool, &dispatch);
                    }
                });
                kept.push(send);
            }
        }
        let turn = AtomicUsize::new(0);
        let handle = drive(
            combining,
            pool.clone(),
            scheduler,
            move |dispatch| match runner {
                Runner::Spawned => {
                    let pool = run.clone();
                    tokio::spawn(async move {
                        yield_now().await;
                        perform(&pool, &dispatch);
                    });
                }
                Runner::Inline => perform(&run, &dispatch),
                Runner::Kept => {
                    let turn = turn.fetch_add(1, Ordering::Relaxed) % kept.len();
                    let _ = kept[turn].send(dispatch);
                }
            },
        );
        let round = timed(tasks, |task| {
            let pool = pool.clone();
            async move {
                for _ in 0..ops() {
                    let ticket = loop {
                        let ticket = pool.submit(Submission::new(Profile::write(), task));
                        if ticket.index() != 0 {
                            break ticket;
                        }
                        // No request: not kept across the yield.
                        drop(ticket);
                        yield_now().await;
                    };
                    assert!(matches!(ticket.await, Outcome::Done(_)));
                }
            }
        })
        .await;
        handle.stop();
        handle.join().await.expect("stopped");
        round
    })
}

fn dispatch(tasks: u64, slots: u16, combining: bool) -> Round {
    dispatch_with(tasks, slots, combining, Runner::Spawned)
}

fn dispatch_inline(tasks: u64, slots: u16, combining: bool) -> Round {
    dispatch_with(tasks, slots, combining, Runner::Inline)
}

fn dispatch_kept(tasks: u64, slots: u16, combining: bool) -> Round {
    dispatch_with(tasks, slots, combining, Runner::Kept)
}

fn acquire(tasks: u64, slots: u16, combining: bool) -> Round {
    runtime().block_on(async {
        let (pool, scheduler) = Pool::<(), ()>::new(slots, 256, Policy::for_slots(slots));
        let handle = drive(combining, pool.clone(), scheduler, |_| {
            unreachable!("callers run their own work")
        });
        let round = timed(tasks, |_| {
            let pool = pool.clone();
            async move {
                for _ in 0..ops() {
                    let permit = loop {
                        match pool.acquire(Profile::write()).await {
                            Ok(permit) => break permit,
                            Err(Error::Full) => yield_now().await,
                            Err(Error::Rejected) => panic!("not rejected"),
                        }
                    };
                    yield_now().await;
                    drop(permit);
                }
            }
        })
        .await;
        handle.stop();
        handle.join().await.expect("stopped");
        round
    })
}

fn enter_with(tasks: u64, slots: u16, combining: bool, keyed: bool) -> Round {
    runtime().block_on(async {
        let (pool, scheduler) = Pool::<u64, u64>::new(slots, 256, Policy::for_slots(slots));
        let handle = drive(combining, pool.clone(), scheduler, |_| {
            unreachable!("callers run their own work")
        });
        let round = timed(tasks, |task| {
            let pool = pool.clone();
            async move {
                let key = task + 1;
                for _ in 0..ops() {
                    loop {
                        let asked = Submission::new(Profile::read(), key);
                        let asked = if keyed { asked.with_key(key) } else { asked };
                        match pool.enter(asked).await {
                            Entered::Leader(leader) => {
                                yield_now().await;
                                let _ = leader.respond(key);
                                leader.finish();
                                break;
                            }
                            Entered::Full => yield_now().await,
                            _ => panic!("a key of its own: it leads"),
                        }
                    }
                }
            }
        })
        .await;
        handle.stop();
        handle.join().await.expect("stopped");
        round
    })
}

fn enter(tasks: u64, slots: u16, combining: bool) -> Round {
    enter_with(tasks, slots, combining, true)
}

fn enter_pairs(tasks: u64, slots: u16, combining: bool) -> Round {
    enter_sharing(tasks, slots, combining, 2)
}

fn enter_fours(tasks: u64, slots: u16, combining: bool) -> Round {
    enter_sharing(tasks, slots, combining, 4)
}

fn enter_herd(tasks: u64, slots: u16, combining: bool) -> Round {
    enter_sharing(tasks, slots, combining, 0)
}

/// `Pool::enter` with `per` tasks for each key. A caller whose key is not in flight leads, as
/// in `enter`; one whose key is in flight is attached to that group, and reads its leader's
/// response.
fn enter_sharing(tasks: u64, slots: u16, combining: bool, per: u64) -> Round {
    runtime().block_on(async {
        let (pool, scheduler) = Pool::<u64, u64>::new(slots, 256, Policy::for_slots(slots));
        let handle = drive(combining, pool.clone(), scheduler, |_| {
            unreachable!("callers run their own work")
        });
        let ran = Ran::default();
        let round = timed(tasks, |task| {
            let pool = pool.clone();
            let ran = ran.clone();
            async move {
                let key = shared_key(task, per);
                let mut led = 0;
                for _ in 0..ops() {
                    loop {
                        match pool
                            .enter(Submission::new(Profile::read(), key).with_key(key))
                            .await
                        {
                            Entered::Leader(leader) => {
                                led += 1;
                                yield_now().await;
                                let _ = leader.respond(key);
                                leader.finish();
                                break;
                            }
                            Entered::Done(response) => {
                                assert_eq!(*response, key);
                                break;
                            }
                            Entered::Full => yield_now().await,
                            other => panic!("led or responded to: {other:?}"),
                        }
                    }
                }
                ran.add(led);
            }
        })
        .await;
        handle.stop();
        handle.join().await.expect("stopped");
        ran.into(round)
    })
}

/// `Pool::submit` with two tasks for each key: a runner does the work once for whoever has
/// joined, and a caller that finds its key in flight reads that response.
fn dispatch_pairs(tasks: u64, slots: u16, combining: bool) -> Round {
    runtime().block_on(async {
        let (pool, scheduler) = Pool::<u64, u64>::new(slots, 256, Policy::for_slots(slots));
        let run = pool.clone();
        let ran = Ran::default();
        let groups = ran.clone();
        let handle = drive(combining, pool.clone(), scheduler, move |dispatch| {
            groups.add(1);
            let pool = run.clone();
            tokio::spawn(async move {
                yield_now().await;
                // One response, in the leader's cell, which its followers read.
                if let Some(key) = pool.payload(dispatch.leader) {
                    let _ = pool.respond(dispatch.leader, key);
                }
                pool.complete(&dispatch);
            });
        });
        let round = timed(tasks, |task| {
            let pool = pool.clone();
            async move {
                let key = shared_key(task, 2);
                for _ in 0..ops() {
                    let ticket = loop {
                        let ticket =
                            pool.submit(Submission::new(Profile::read(), key).with_key(key));
                        if ticket.index() != 0 {
                            break ticket;
                        }
                        // No request: not kept across the yield.
                        drop(ticket);
                        yield_now().await;
                    };
                    match ticket.await {
                        Outcome::Done(response) => assert_eq!(*response, key),
                        other => panic!("responded to: {other:?}"),
                    }
                }
            }
        })
        .await;
        handle.stop();
        handle.join().await.expect("stopped");
        ran.into(round)
    })
}

/// What a batched read asks for: read and brief, batched with whatever shares its key,
/// and waited on.
const BATCHED: Profile = Profile::new(
    Access::Read,
    Hold::Brief,
    Sharing::Batch,
    Priority::Interactive,
);

/// The one group every batched read here belongs to.
const GROUP: u64 = 1;

/// How long a `full` row lets a batch that is not full yet linger.
const LINGER: Duration = Duration::from_millis(1);

fn batch(tasks: u64, slots: u16, combining: bool) -> Round {
    batch_with(tasks, slots, combining, false)
}

fn batch_full(tasks: u64, slots: u16, combining: bool) -> Round {
    batch_with(tasks, slots, combining, true)
}

/// Batched reads through `Pool::submit`: every task asks for an id of its own, under one group
/// key, and after one yield a runner responds to everyone who joined. With no linger, a batch is
/// whoever came while its group waited for a slot. If `full`, the policy lets a group linger until
/// every task has joined, or [`LINGER`] has gone.
fn batch_with(tasks: u64, slots: u16, combining: bool, full: bool) -> Round {
    runtime().block_on(async {
        let mut policy = Policy::for_slots(slots);
        if full {
            policy.batch_linger = LINGER;
        }
        let (pool, scheduler) = Pool::<u64, u64>::new(slots, 256, policy);
        let run = pool.clone();
        let ran = Ran::default();
        let groups = ran.clone();
        let handle = drive(combining, pool.clone(), scheduler, move |dispatch| {
            groups.add(1);
            let pool = run.clone();
            tokio::spawn(async move {
                // The one read, for everyone who joined.
                yield_now().await;
                for member in pool.members(&dispatch) {
                    if let Some(id) = pool.payload(member) {
                        let _ = pool.respond(member, id);
                    }
                }
                pool.complete(&dispatch);
            });
        });
        let round = timed(tasks, |task| {
            let pool = pool.clone();
            async move {
                let asked = Submission::new(BATCHED, task).with_key(GROUP);
                let asked = if full {
                    asked.with_max_batch_size(tasks as u16)
                } else {
                    asked
                };
                for _ in 0..ops() {
                    let ticket = loop {
                        let ticket = pool.submit(asked);
                        if ticket.index() != 0 {
                            break ticket;
                        }
                        // No request: not kept across the yield.
                        drop(ticket);
                        yield_now().await;
                    };
                    match ticket.await {
                        Outcome::Done(response) => assert_eq!(*response, task),
                        other => panic!("responded to: {other:?}"),
                    }
                }
            }
        })
        .await;
        handle.stop();
        handle.join().await.expect("stopped");
        ran.into(round)
    })
}

fn stack_batcher(tasks: u64, slots: u16, _: bool) -> Round {
    stack_batcher_with(tasks, slots, false)
}

fn stack_batcher_full(tasks: u64, slots: u16, _: bool) -> Round {
    stack_batcher_with(tasks, slots, true)
}

/// What a user writes in place of a batched `Pool::submit`: a channel into one task, which
/// takes a permit, then whatever is waiting by then, and runs that as one batch in a task of
/// its own, with a oneshot back to each caller. So a batch grows while it waits for its
/// permit, as a group does while it waits for a slot. If `full`, it waits for every task to
/// ask, or for [`LINGER`].
fn stack_batcher_with(tasks: u64, slots: u16, full: bool) -> Round {
    runtime().block_on(async {
        let (ask, mut asked) = mpsc::unbounded_channel::<(u64, oneshot::Sender<u64>)>();
        let ran = Ran::default();
        let batches = ran.clone();
        let batcher = tokio::spawn(async move {
            let permits = Arc::new(Semaphore::new(usize::from(slots)));
            let mut sent = 0;
            while let Some(first) = asked.recv().await {
                let permit = Arc::clone(&permits).acquire_owned().await.expect("open");
                let mut batch = vec![first];
                if full {
                    let mut held = std::pin::pin!(tokio::time::sleep(LINGER));
                    while batch.len() < tasks as usize {
                        let next = poll_fn(|cx| match asked.poll_recv(cx) {
                            Poll::Ready(next) => Poll::Ready(next),
                            Poll::Pending => held.as_mut().poll(cx).map(|()| None),
                        });
                        match next.await {
                            Some(next) => batch.push(next),
                            None => break,
                        }
                    }
                } else {
                    while let Ok(next) = asked.try_recv() {
                        batch.push(next);
                    }
                }
                sent += 1;
                tokio::spawn(async move {
                    // The one read, for everyone in the batch.
                    yield_now().await;
                    for (id, response) in batch {
                        let _ = response.send(id);
                    }
                    drop(permit);
                });
            }
            batches.add(sent);
        });
        let round = timed(tasks, |task| {
            let ask = ask.clone();
            async move {
                for _ in 0..ops() {
                    let (response, responded) = oneshot::channel();
                    ask.send((task, response)).expect("the batcher runs");
                    assert_eq!(responded.await.expect("responded to"), task);
                }
            }
        })
        .await;
        drop(ask);
        batcher.await.expect("ran");
        ran.into(round)
    })
}

fn enter_unkeyed(tasks: u64, slots: u16, combining: bool) -> Round {
    enter_with(tasks, slots, combining, false)
}

/// The pool as a tower layer: `gateline::tower::Admit` around a service that yields once,
/// each task with a clone of it, as `crate: tower limit` has tower's own limit around the same
/// service. An acquire, a clone of the pool's handle a request, and the service's future inside
/// the layer's.
#[cfg(feature = "tower")]
fn layered(tasks: u64, slots: u16, combining: bool) -> Round {
    use tower::{
        Service,
        ServiceExt,
    };
    runtime().block_on(async {
        let (pool, scheduler) = Pool::<(), ()>::new(slots, 256, Policy::for_slots(slots));
        let handle = drive(combining, pool.clone(), scheduler, |_| {
            unreachable!("callers run their own work")
        });
        let service = gateline::tower::Admit::new(
            tower::service_fn(|()| async {
                yield_now().await;
                Ok::<(), std::convert::Infallible>(())
            }),
            pool.clone(),
            |_: &()| Profile::write(),
        );
        let round = timed(tasks, |_| {
            let mut service = service.clone();
            async move {
                for _ in 0..ops() {
                    loop {
                        let ready = service.ready().await.expect("ready");
                        match ready.call(()).await {
                            Ok(()) => break,
                            Err(gateline::tower::Error::Full) => yield_now().await,
                            Err(other) => panic!("{other:?}"),
                        }
                    }
                }
            }
        })
        .await;
        handle.stop();
        handle.join().await.expect("stopped");
        round
    })
}

/// The pool as a tower layer that shares: `gateline::tower::Share` around a service that
/// yields once, each task with a clone of it and a key of its own, so every request leads, as
/// in the `enter` rows.
#[cfg(feature = "tower")]
fn layered_share(tasks: u64, slots: u16, combining: bool) -> Round {
    use tower::{
        Service,
        ServiceExt,
    };
    runtime().block_on(async {
        let (pool, scheduler) = Pool::<(), u64>::new(slots, 256, Policy::for_slots(slots));
        let handle = drive(combining, pool.clone(), scheduler, |_| {
            unreachable!("callers run their own work")
        });
        let service = gateline::tower::Share::new(
            tower::service_fn(|key: u64| async move {
                yield_now().await;
                Ok::<u64, std::convert::Infallible>(key)
            }),
            pool.clone(),
            |key: &u64| Submission::new(Profile::read(), ()).with_key(*key),
        );
        let round = timed(tasks, |task| {
            let mut service = service.clone();
            async move {
                let key = task + 1;
                for _ in 0..ops() {
                    loop {
                        let ready = service.ready().await.expect("ready");
                        match ready.call(key).await {
                            Ok(response) => break assert_eq!(response, key),
                            Err(gateline::tower::Error::Full) => yield_now().await,
                            Err(other) => panic!("{other:?}"),
                        }
                    }
                }
            }
        })
        .await;
        handle.stop();
        handle.join().await.expect("stopped");
        round
    })
}

/// The crates a user would reach for, in a build made with `--cfg gateline_baselines`.
#[cfg(gateline_baselines)]
#[path = "workloads/baselines.rs"]
mod baselines;

type Workload = fn(u64, u16, bool) -> Round;

/// Every row: its name, whether it runs under the combining driver, and what it runs.
const ROWS: [(&str, bool, Workload); 23] = [
    ("bare", false, bare),
    ("semaphore", false, semaphore),
    ("baton", false, baton),
    ("acquire", false, acquire),
    ("acquire, combining", true, acquire),
    ("stack: flight", false, stack_flight),
    ("stack: flight, sharded", false, stack_flight_sharded),
    ("enter", false, enter),
    ("enter, combining", true, enter),
    ("enter, unkeyed", false, enter_unkeyed),
    ("enter, unkeyed, combining", true, enter_unkeyed),
    ("spawn, join", false, spawn_join),
    ("stack: oneshot", false, stack_oneshot),
    ("stack: join", false, stack_join),
    ("dispatch", false, dispatch),
    ("dispatch, combining", true, dispatch),
    ("dispatch, inline", false, dispatch_inline),
    ("dispatch, inline, combining", true, dispatch_inline),
    ("dispatch, runners", false, dispatch_kept),
    ("dispatch, runners, combining", true, dispatch_kept),
    // Kept last, so the rows above stand where they stood in a build without them.
    ("bare, again", false, bare),
    ("semaphore, again", false, semaphore),
    ("acquire, again", false, acquire),
];

/// More rows with the `tower` feature: the pool as a tower layer.
#[cfg(feature = "tower")]
const LAYERED: [(&str, bool, Workload); 4] = [
    ("acquire, tower layer", false, layered),
    ("acquire, tower layer combining", true, layered),
    ("enter, tower layer", false, layered_share),
    ("enter, tower layer, combining", true, layered_share),
];
#[cfg(not(feature = "tower"))]
const LAYERED: [(&str, bool, Workload); 0] = [];

/// More rows in a build made with `--cfg gateline_baselines`: a crate in place of a way in.
#[cfg(gateline_baselines)]
const BASELINES: [(&str, bool, Workload); 6] = [
    ("crate: async-lock", false, baselines::async_lock),
    ("crate: asyncband", false, baselines::asyncband),
    ("crate: saa", false, baselines::saa),
    ("crate: tower limit", false, baselines::tower_limit),
    (
        "crate: asyncband flight",
        false,
        baselines::asyncband_flight,
    ),
    (
        "crate: asyncband flight, pairs",
        false,
        baselines::asyncband_flight_pairs,
    ),
];
#[cfg(not(gateline_baselines))]
const BASELINES: [(&str, bool, Workload); 0] = [];

/// Rows whose callers share, two tasks to a key. After every other row, so that each of those
/// runs where it ran in a build without these.
const PAIRS: [(&str, bool, Workload); 4] = [
    ("stack: flight, pairs", false, stack_flight_pairs),
    (
        "stack: flight, sharded, pairs",
        false,
        stack_flight_sharded_pairs,
    ),
    ("enter, pairs", false, enter_pairs),
    ("enter, pairs, combining", true, enter_pairs),
];

/// More rows whose callers share: four tasks to a key, every task on one key, two to a key
/// under `submit`, and batched reads. After the pairs, for the same reason.
const SHARED: [(&str, bool, Workload); 16] = [
    ("stack: flight, fours", false, stack_flight_fours),
    (
        "stack: flight, sharded, fours",
        false,
        stack_flight_sharded_fours,
    ),
    ("enter, fours", false, enter_fours),
    ("enter, fours, combining", true, enter_fours),
    ("stack: flight, herd", false, stack_flight_herd),
    ("enter, herd", false, enter_herd),
    ("enter, herd, combining", true, enter_herd),
    (
        "stack: flight, spawned, pairs",
        false,
        stack_flight_spawned_pairs,
    ),
    ("dispatch, pairs", false, dispatch_pairs),
    ("dispatch, pairs, combining", true, dispatch_pairs),
    ("stack: batcher", false, stack_batcher),
    ("batch", false, batch),
    ("batch, combining", true, batch),
    ("stack: batcher, full", false, stack_batcher_full),
    ("batch, full", false, batch_full),
    ("batch, full, combining", true, batch_full),
];

/// The crates in those shapes, in a build made with `--cfg gateline_baselines`.
#[cfg(gateline_baselines)]
const BASELINES_SHARED: [(&str, bool, Workload); 4] = [
    (
        "crate: asyncband flight, fours",
        false,
        baselines::asyncband_flight_fours,
    ),
    (
        "crate: asyncband flight, herd",
        false,
        baselines::asyncband_flight_herd,
    ),
    ("crate: dataloader", false, baselines::dataloader),
    ("crate: dataloader, full", false, baselines::dataloader_full),
];
#[cfg(not(gateline_baselines))]
const BASELINES_SHARED: [(&str, bool, Workload); 0] = [];

/// `Pool::share`, the pool's own single-flight, in the loops of `enter` and `enter, pairs`.
/// After every other row, so that each of those runs where it ran in a build without these.
const HELPERS: [(&str, bool, Workload); 2] = [
    ("share", false, share),
    ("share, pairs", false, share_pairs),
];

/// The median over rounds of the time `workload` takes, per operation, with the spread.
fn measure(name: &str, tasks: u64, slots: u16, combining: bool, workload: Workload, rounds: usize) {
    let mut rounds: Vec<Round> = (0..rounds)
        .map(|_| workload(tasks, slots, combining))
        .collect();
    rounds.sort_unstable_by_key(|round| round.wall);
    let total = tasks * ops();
    let per = |time: Duration| time.as_nanos() as f64 / total as f64;
    let median = &rounds[rounds.len() / 2];
    let joined = match median.ran {
        0 => String::from("-"),
        ran => format!("{:.2}", total as f64 / ran as f64),
    };
    println!(
        "{name:<30} {tasks:>5} {slots:>5} {:>8.1} {:>8.1} {:>8.1} {:>8.1} {:>7.1} {:>7.3} {:>6.2} \
         {joined:>6}",
        per(median.wall),
        per(rounds[0].wall),
        per(rounds[rounds.len() - 1].wall),
        per(median.cpu),
        per(median.sys),
        median.sleeps as f64 / total as f64,
        median.first.as_secs_f64() / median.wall.as_secs_f64(),
    );
    #[cfg(gateline_probe)]
    median.counts.print(total);
}

fn main() {
    // Cargo passes `--bench` too; a row is picked by a word, not a flag.
    let words: Vec<String> = std::env::args()
        .skip(1)
        .filter(|arg| !arg.starts_with('-'))
        .collect();
    let (columns, names): (Vec<&String>, Vec<&String>) =
        words.iter().partition(|word| word.contains('/'));
    let picked = |name: &str| {
        names.is_empty()
            || names.iter().any(|word| match word.strip_prefix('=') {
                Some(whole) => name == whole,
                None => name.contains(word.as_str()),
            })
    };
    let rounds = setting("ROUNDS", 5) as usize;
    println!(
        "workers {}, ops per task {}, rounds {rounds}\n",
        workers(),
        ops()
    );
    println!(
        "{:<30} {:>5} {:>5} {:>8} {:>8} {:>8} {:>8} {:>7} {:>7} {:>6} {:>6}",
        "workload",
        "tasks",
        "slots",
        "ns/op",
        "least",
        "most",
        "cpu",
        "sys",
        "vcsw",
        "first",
        "joined"
    );
    // One caller, so the scheduler sleeps between requests; two for one slot; then a slot per
    // task and a quarter as many, under load.
    for (tasks, slots) in [(1, 1), (2, 1), (16, 16), (16, 4)] {
        let column = format!("{tasks}/{slots}");
        if !columns.is_empty() && !columns.iter().any(|word| **word == column) {
            continue;
        }
        let rows = ROWS
            .into_iter()
            .chain(LAYERED)
            .chain(BASELINES)
            .chain(PAIRS)
            .chain(SHARED)
            .chain(BASELINES_SHARED)
            .chain(HELPERS);
        for (name, combining, workload) in rows {
            if picked(name) {
                measure(name, tasks, slots, combining, workload, rounds);
            }
        }
        println!();
    }
}
