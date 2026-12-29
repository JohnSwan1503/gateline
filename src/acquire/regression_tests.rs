//! Regression tests for acquires: each pins a bug found by adversarial review, with the fix it
//! led to, or a behaviour at an edge that review found surprising and that is kept on purpose.
//! Stress tests on real threads among them; `GATELINE_ROUNDS` raises the ignored ones' rounds.

use core::task::{
    Context,
    Poll,
};
use std::{
    sync::{
        Arc,
        atomic::{
            AtomicBool,
            AtomicUsize,
            Ordering::SeqCst,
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
    pool::Pool,
    profile::{
        Access,
        Hold,
        Priority,
        Profile,
        Sharing,
    },
    scheduler::{
        Dispatch,
        Scheduler,
    },
    status::{
        ExclusiveState,
        PoolStatus,
    },
};

type Req = u64;
type Res = u64;

/// Wakes a parked thread and says that it did.
struct Flagged {
    thread: thread::Thread,
    woken: AtomicBool,
}

impl Wake for Flagged {
    fn wake(self: Arc<Self>) {
        self.wake_by_ref();
    }

    fn wake_by_ref(self: &Arc<Self>) {
        self.woken.store(true, SeqCst);
        self.thread.unpark();
    }
}

#[derive(Default)]
struct Stats {
    /// A poll came back pending, no wake came for `QUIET`, and the next poll was ready.
    lost_caller_wakes: AtomicUsize,
    granted: AtomicUsize,
    fast: AtomicUsize,
    rejected: AtomicUsize,
    dropped_waiting: AtomicUsize,
    exclusive: AtomicUsize,
    bypass: AtomicUsize,
    dispatched: AtomicUsize,
    full: AtomicUsize,
}

/// Who holds what, checked as each holder starts.
struct Occupancy {
    slot: Vec<AtomicBool>,
    ordinary: AtomicUsize,
    bypass: AtomicUsize,
    exclusive: AtomicUsize,
    peak_ordinary: AtomicUsize,
    slots: usize,
    bypass_slots: usize,
}

impl Occupancy {
    fn new(slots: u16, bypass_slots: u8) -> Occupancy {
        Occupancy {
            slot: (0..=slots).map(|_| AtomicBool::new(false)).collect(),
            ordinary: AtomicUsize::new(0),
            bypass: AtomicUsize::new(0),
            exclusive: AtomicUsize::new(0),
            peak_ordinary: AtomicUsize::new(0),
            slots: usize::from(slots),
            bypass_slots: usize::from(bypass_slots),
        }
    }

    fn enter(&self, slot: u16, exclusive: bool, bypass: bool) {
        assert!(
            !self.slot[usize::from(slot)].swap(true, SeqCst),
            "slot {slot} handed to two holders at once"
        );
        if exclusive {
            assert_eq!(
                self.exclusive.fetch_add(1, SeqCst),
                0,
                "two exclusive holders"
            );
            assert_eq!(
                self.ordinary.load(SeqCst),
                0,
                "an exclusive holder beside ordinary work (drain timeout is for ever)"
            );
        } else if bypass {
            let now = self.bypass.fetch_add(1, SeqCst) + 1;
            assert!(
                now <= self.bypass_slots,
                "{now} bypass holders of {} bypass slots",
                self.bypass_slots
            );
        } else {
            let now = self.ordinary.fetch_add(1, SeqCst) + 1;
            self.peak_ordinary.fetch_max(now, SeqCst);
            assert!(
                now <= self.slots,
                "{now} ordinary holders of {} slots",
                self.slots
            );
            assert_eq!(
                self.exclusive.load(SeqCst),
                0,
                "ordinary work beside an exclusive holder"
            );
        }
    }

    fn leave(&self, slot: u16, exclusive: bool, bypass: bool) {
        if exclusive {
            self.exclusive.fetch_sub(1, SeqCst);
        } else if bypass {
            self.bypass.fetch_sub(1, SeqCst);
        } else {
            self.ordinary.fetch_sub(1, SeqCst);
        }
        self.slot[usize::from(slot)].store(false, SeqCst);
    }
}

const QUIET: Duration = Duration::from_millis(if cfg!(miri) { 5_000 } else { 500 });
const HANG: Duration = Duration::from_secs(if cfg!(miri) { 600 } else { 30 });

/// Poll until ready. A pending poll followed by `QUIET` with no wake, after which the next poll
/// is ready, counts as a lost caller wake. Nothing ready for `HANG` fails the test.
fn wait<T>(
    flag: &Arc<Flagged>,
    cx: &mut Context<'_>,
    stats: &Stats,
    mut poll: impl FnMut(&mut Context<'_>) -> Poll<T>,
) -> T {
    let deadline = Instant::now() + HANG;
    loop {
        flag.woken.store(false, SeqCst);
        if let Poll::Ready(value) = poll(cx) {
            return value;
        }
        let since = Instant::now();
        while !flag.woken.load(SeqCst) && since.elapsed() < QUIET {
            thread::park_timeout(QUIET);
        }
        if !flag.woken.load(SeqCst)
            && let Poll::Ready(value) = poll(cx)
        {
            // A wake that is only late lands soon; give it a moment before calling it lost.
            thread::sleep(Duration::from_millis(50));
            if !flag.woken.load(SeqCst) {
                stats.lost_caller_wakes.fetch_add(1, SeqCst);
            }
            return value;
        }
        assert!(
            Instant::now() < deadline,
            "nothing ready for {HANG:?}: a lost notification or a hang"
        );
    }
}

fn exclusive_profile(priority: Priority) -> Profile {
    Profile::new(Access::Exclusive, Hold::Brief, Sharing::Unshared, priority)
}

struct Rng(u64);

impl Rng {
    fn next(&mut self) -> u64 {
        // xorshift64*
        self.0 ^= self.0 >> 12;
        self.0 ^= self.0 << 25;
        self.0 ^= self.0 >> 27;
        self.0.wrapping_mul(0x2545_F491_4F6C_DD1D)
    }
}

/// Fast and granted permits at every priority, exclusive permits, brief critical permits that may
/// bypass the exclusive state, dispatched submits (exclusive ones too), and acquires dropped
/// before their first poll and while waiting, from many threads against the std driver. Checks: no
/// slot index held twice; never more ordinary holders than slots; an exclusive holder alone but
/// for work in bypass slots; no caller wake lost; no hang; and everything back, marks cleared, at
/// the end.
fn stress(slots: u16, threads: usize, iters: usize, seed: u64) -> Arc<Stats> {
    let requests = 64;
    let policy = Policy::for_slots(slots);
    let bypass_slots = policy.bypass_slots;
    let (pool, scheduler) = Pool::<Req, Res>::new(slots, requests, policy);
    let occupancy = Arc::new(Occupancy::new(slots, bypass_slots));
    let stats = Arc::new(Stats::default());
    let handle = {
        let (runner, occupancy, stats) = (pool.clone(), Arc::clone(&occupancy), Arc::clone(&stats));
        crate::driver::spawn(pool.clone(), scheduler, move |dispatch| {
            occupancy.enter(dispatch.slot, dispatch.exclusive, dispatch.bypass);
            for member in runner.members(&dispatch) {
                if let Some(payload) = runner.payload(member) {
                    let _ = runner.respond(member, payload + 1);
                }
            }
            occupancy.leave(dispatch.slot, dispatch.exclusive, dispatch.bypass);
            stats.dispatched.fetch_add(1, SeqCst);
            runner.complete(&dispatch);
        })
    };
    let priorities = [
        Priority::BestEffort,
        Priority::Background,
        Priority::Interactive,
        Priority::Critical,
    ];
    thread::scope(|scope| {
        for caller in 0..threads {
            let (pool, occupancy, stats) = (&pool, &occupancy, &stats);
            scope.spawn(move || {
                let flag = Arc::new(Flagged {
                    thread: thread::current(),
                    woken: AtomicBool::new(false),
                });
                let waker = Waker::from(Arc::clone(&flag));
                let mut cx = Context::from_waker(&waker);
                let mut rng = Rng(seed ^ (caller as u64 + 1).wrapping_mul(0x9E37_79B9_7F4A_7C15));
                for i in 0..iters {
                    let roll = rng.next() % 100;
                    let priority = priorities[(rng.next() % 4) as usize];
                    let profile = if rng.next() % 100 < 4 {
                        exclusive_profile(priority.max(Priority::Background))
                    } else {
                        Profile::write().with_priority(priority)
                    };
                    if (75..85).contains(&roll) {
                        // Dispatched, the ordinary way.
                        let payload = (caller as u64) << 32 | i as u64;
                        let mut ticket = loop {
                            let ticket = pool.submit(Submission::new(profile, payload));
                            if ticket.index() != 0 {
                                break ticket;
                            }
                            stats.full.fetch_add(1, SeqCst);
                            thread::yield_now();
                        };
                        match wait(&flag, &mut cx, stats, |cx| ticket.poll(cx)) {
                            Outcome::Done(response) => assert_eq!(*response, payload + 1),
                            Outcome::Rejected => {
                                stats.rejected.fetch_add(1, SeqCst);
                            }
                            Outcome::NoResponse => panic!("each dispatched member has a response"),
                            Outcome::Closed => panic!("the scheduler has not gone"),
                            Outcome::Full => panic!("the pool had room"),
                        }
                        continue;
                    }
                    let mut acquire = loop {
                        let acquire = pool.acquire(profile);
                        if !acquire.is_full() {
                            break acquire;
                        }
                        stats.full.fetch_add(1, SeqCst);
                        thread::yield_now();
                    };
                    if (85..92).contains(&roll) {
                        // Given up before the first poll.
                        drop(acquire);
                        stats.dropped_waiting.fetch_add(1, SeqCst);
                        continue;
                    }
                    if (92..100).contains(&roll) {
                        // Polled once, then given up whatever it said.
                        match acquire.poll(&mut cx) {
                            Poll::Ready(Ok(permit)) => {
                                occupancy.enter(permit.slot(), permit.exclusive(), permit.bypass());
                                occupancy.leave(permit.slot(), permit.exclusive(), permit.bypass());
                                drop(permit);
                            }
                            Poll::Ready(Err(_)) => {}
                            Poll::Pending => {
                                stats.dropped_waiting.fetch_add(1, SeqCst);
                            }
                        }
                        drop(acquire);
                        continue;
                    }
                    let permit = wait(&flag, &mut cx, stats, |cx| acquire.poll(cx));
                    drop(acquire);
                    let Ok(permit) = permit else {
                        stats.rejected.fetch_add(1, SeqCst);
                        continue;
                    };
                    if !permit.queued() {
                        stats.fast.fetch_add(1, SeqCst);
                    } else {
                        stats.granted.fetch_add(1, SeqCst);
                    }
                    if permit.exclusive() {
                        stats.exclusive.fetch_add(1, SeqCst);
                    }
                    if permit.bypass() {
                        stats.bypass.fetch_add(1, SeqCst);
                    }
                    occupancy.enter(permit.slot(), permit.exclusive(), permit.bypass());
                    if rng.next().is_multiple_of(4) {
                        thread::yield_now();
                    }
                    occupancy.leave(permit.slot(), permit.exclusive(), permit.bypass());
                    drop(permit);
                }
            });
        }
    });
    // Quiescent: the driver retires what callers completed and clears its marks.
    let deadline = Instant::now() + HANG;
    while pool.status() != PoolStatus::new(slots)
        || (1..=requests).any(|index| pool.shared().requests.is_claimed(index))
    {
        assert!(
            Instant::now() < deadline,
            "never settled: {:?}, requests claimed {:?}",
            pool.status(),
            (1..=requests)
                .filter(|&index| pool.shared().requests.is_claimed(index))
                .collect::<Vec<_>>()
        );
        thread::sleep(Duration::from_millis(1));
    }
    handle.stop();
    handle.join().unwrap();
    assert!((1..=slots).all(|slot| !pool.shared().slots.is_claimed(slot)));
    assert_eq!(
        pool.status(),
        PoolStatus::new(slots),
        "counts, exclusive state and marks all back"
    );
    assert_eq!(
        stats.lost_caller_wakes.load(SeqCst),
        0,
        "a caller wake was lost"
    );
    eprintln!(
        "slots {slots} threads {threads}: fast {} granted {} rejected {} dropped {} exclusive {} \
         bypass {} dispatched {} full {} lost {} peak {}",
        stats.fast.load(SeqCst),
        stats.granted.load(SeqCst),
        stats.rejected.load(SeqCst),
        stats.dropped_waiting.load(SeqCst),
        stats.exclusive.load(SeqCst),
        stats.bypass.load(SeqCst),
        stats.dispatched.load(SeqCst),
        stats.full.load(SeqCst),
        stats.lost_caller_wakes.load(SeqCst),
        occupancy.peak_ordinary.load(SeqCst),
    );
    stats
}

#[test]
fn stress_mixed_std_driver_two_slots() {
    let (threads, iters) = if cfg!(miri) { (3, 25) } else { (8, 3_000) };
    stress(2, threads, iters, 0x5EED_0001);
}

#[test]
fn stress_mixed_std_driver_one_slot() {
    let (threads, iters) = if cfg!(miri) { (3, 25) } else { (6, 3_000) };
    stress(1, threads, iters, 0x5EED_0002);
}

#[test]
fn stress_mixed_std_driver_eight_slots() {
    let (threads, iters) = if cfg!(miri) { (3, 25) } else { (12, 3_000) };
    stress(8, threads, iters, 0x5EED_0003);
}

/// Many seeds, for a longer hunt; run explicitly.
#[test]
#[ignore]
fn stress_many_seeds() {
    let rounds: u64 = std::env::var("GATELINE_ROUNDS")
        .ok()
        .and_then(|s| s.parse().ok())
        .unwrap_or(20);
    for seed in 0..rounds {
        for slots in [1, 2, 3, 8] {
            stress(slots, 10, 2_000, 0xA5A5_0000 + seed);
        }
    }
}

fn tick(scheduler: &mut Scheduler<Req, Res>) -> Vec<Dispatch> {
    let mut dispatches = Vec::new();
    scheduler.tick(Instant::now(), &mut |dispatch| dispatches.push(dispatch));
    dispatches
}

fn cx() -> Context<'static> {
    Context::from_waker(Waker::noop())
}

fn fast<'a>(pool: &'a Pool<Req, Res>, profile: Profile) -> Permit<'a, Req, Res> {
    let mut acquire = pool.acquire(profile);
    assert_eq!(acquire.index(), 0, "the fast path took it");
    match acquire.poll(&mut cx()) {
        Poll::Ready(Ok(permit)) => permit,
        other => panic!("{other:?}"),
    }
}

/// An exclusive acquire given up while the pool drains for it: the scheduler starts the drain,
/// waits for the drain, dispatches it to nobody and completes it, ending the exclusive state;
/// ordinary acquires then take the fast path again.
#[test]
fn an_exclusive_acquire_dropped_while_draining_ends_the_exclusive_state() {
    let (pool, mut scheduler) = Pool::<Req, Res>::new(2, 8, Policy::for_slots(2));
    let held = fast(&pool, Profile::write());
    let mut job = pool.acquire(exclusive_profile(Priority::Interactive));
    assert!(job.poll(&mut cx()).is_pending());
    assert!(tick(&mut scheduler).is_empty());
    assert_eq!(pool.status().exclusive(), ExclusiveState::Draining);
    drop(job);
    drop(held);
    assert!(
        tick(&mut scheduler).is_empty(),
        "granted to nobody: completed by the scheduler"
    );
    assert_eq!(pool.status().exclusive(), ExclusiveState::Open, "ended");
    tick(&mut scheduler);
    assert_eq!(pool.status(), PoolStatus::new(2));
    let again = fast(&pool, Profile::write());
    drop(again);
    assert!((1..=8).all(|index| !pool.shared().requests.is_claimed(index)));
}

/// A queued exclusive acquire that is forgotten: once granted, nobody completes it, and exclusive
/// stays held for ever. Every ordinary acquire after it waits for ever. (A forgotten ticket for a
/// dispatched exclusive job does not do this: its runner completes it.)
#[test]
fn a_forgotten_exclusive_acquire_holds_exclusive_for_ever() {
    let (pool, mut scheduler) = Pool::<Req, Res>::new(2, 8, Policy::for_slots(2));
    let mut job = pool.acquire(exclusive_profile(Priority::Interactive));
    assert!(job.poll(&mut cx()).is_pending());
    core::mem::forget(job);
    assert!(
        tick(&mut scheduler).is_empty(),
        "granted, to a caller that will never poll"
    );
    assert_eq!(pool.status().exclusive(), ExclusiveState::Held);
    let mut next = pool.acquire(Profile::write());
    assert!(next.poll(&mut cx()).is_pending());
    for _ in 0..3 {
        tick(&mut scheduler);
    }
    assert!(
        next.poll(&mut cx()).is_pending(),
        "never granted: exclusive is held"
    );
    assert_eq!(pool.status().exclusive(), ExclusiveState::Held);
    // Compare: a forgotten ticket for a dispatched exclusive job.
    let (pool2, mut scheduler2) = Pool::<Req, Res>::new(2, 8, Policy::for_slots(2));
    let ticket = pool2.submit(Submission::new(exclusive_profile(Priority::Interactive), 1));
    core::mem::forget(ticket);
    let dispatches = tick(&mut scheduler2);
    assert_eq!(dispatches.len(), 1);
    pool2.complete(&dispatches[0]);
    tick(&mut scheduler2);
    assert_eq!(
        pool2.status().exclusive(),
        ExclusiveState::Open,
        "the runner ended it"
    );
    drop(next);
}

/// The onset window, as documented: a request pushed and not yet popped is passed by a fast
/// acquire at the same priority, and by any number of them until the scheduler's next tick.
#[test]
fn the_onset_window_lets_fast_acquires_pass_a_pushed_request() {
    let (pool, mut scheduler) = Pool::<Req, Res>::new(1, 8, Policy::for_slots(1));
    let held = fast(&pool, Profile::write());
    let mut ticket = pool.submit(Submission::new(Profile::write(), 1));
    drop(held);
    // The scheduler has not popped the ticket: a caller cycling fast permits keeps passing it.
    for _ in 0..100 {
        drop(fast(&pool, Profile::write()));
    }
    let barging = fast(&pool, Profile::write());
    let dispatches = tick(&mut scheduler);
    assert!(dispatches.is_empty(), "the ticket finds the slot taken");
    assert_eq!(
        pool.status().queued(),
        crate::status::queued_bit(Priority::Interactive)
    );
    assert!(
        pool.acquire(Profile::write()).index() != 0,
        "from now on, no passing"
    );
    drop(barging);
    let dispatches = tick(&mut scheduler);
    assert_eq!(dispatches.len(), 1);
    pool.complete(&dispatches[0]);
    tick(&mut scheduler);
    assert!(matches!(
        ticket.poll(&mut cx()),
        Poll::Ready(Outcome::NoResponse)
    ));
}

/// An acquire caught between its `fetch_add` and its undo (emulated by holding the count it added)
/// is a slot nobody holds, as far as anyone else can tell. The scheduler now looks twice before it
/// rejects best-effort work, which covers an acquire's add and undo in flight for a moment; one
/// stopped between them for the whole tick, as here, still rejects it.
#[test]
fn best_effort_work_is_rejected_while_an_acquires_add_is_in_flight() {
    let (pool, mut scheduler) = Pool::<Req, Res>::new(4, 8, Policy::for_slots(4));
    // Best-effort may hold two of the four.
    let held = fast(&pool, Profile::write());
    let mut ticket = pool.submit(Submission::new(
        Profile::write().with_priority(Priority::BestEffort),
        1,
    ));
    // The acquire's add, not yet undone (emulated by an add that stays, for this one tick).
    let in_flight =
        pool.shared()
            .status
            .take(Priority::Critical, 1, crate::status::Limit::slots(u16::MAX));
    assert!(in_flight.is_ok());
    assert!(tick(&mut scheduler).is_empty());
    assert!(
        matches!(ticket.poll(&mut cx()), Poll::Ready(Outcome::Rejected)),
        "rejected for a count held across both looks"
    );
    // The undo.
    let undone = pool.shared().status.release(1);
    assert!(!undone.awaited(), "and nobody is told: nothing waits");
    drop(held);
}

/// Callers taking and dropping permits against a driver that is then stopped, with a diagnosis
/// of any request index left claimed after `stop` and `join`: a granted permit completed by its
/// caller after the driver's last retire, so never finished and never freed.
#[test]
fn stress_leaves_no_index_claimed_but_by_a_late_complete() {
    const SLOTS: u16 = 3;
    let (pool, scheduler) = Pool::<Req, Res>::new(SLOTS, 64, Policy::for_slots(SLOTS));
    let handle = crate::driver::spawn(pool.clone(), scheduler, |_| unreachable!());
    thread::scope(|scope| {
        for caller in 0..if cfg!(miri) { 4usize } else { 8 } {
            let pool = &pool;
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
                for i in 0..if cfg!(miri) { 20 } else { 2_000 } {
                    let mut acquire = pool.acquire(Profile::write().with_priority(priority));
                    let permit = loop {
                        if let Poll::Ready(permit) = acquire.poll(&mut cx) {
                            break permit.expect("nothing here is rejected");
                        }
                        thread::park_timeout(Duration::from_millis(1));
                    };
                    if i % 7 == 0 {
                        thread::yield_now();
                    }
                    drop(permit);
                }
            });
        }
    });
    handle.stop();
    handle.join().unwrap();
    let left: Vec<_> = (1..=64)
        .filter(|&index| pool.shared().requests.is_claimed(index))
        .map(|index| {
            let node = pool.shared().requests.get(index);
            (
                index,
                node.state(),
                node.readers().load(),
                node.grant().granted(index).is_some(),
            )
        })
        .collect();
    for &(index, state, readers, granted) in &left {
        eprintln!("left claimed: {index} {state:?} {readers:?} granted {granted}");
        assert_eq!(state, crate::request::State::Scheduled, "in a group");
        assert_eq!(readers.count, 0, "its caller left");
        assert!(
            !readers.finished,
            "never finished: the group was never retired"
        );
        assert!(
            granted,
            "a granted permit, completed by its caller after the last retire"
        );
    }
    eprintln!("left claimed after stop: {}", left.len());
}

/// The driver's `stop` returns after a tick that sent nothing, and that tick may have retired
/// before a caller's last `complete` landed: the granted permit's request index is then left
/// claimed for good. Repeats a small contended run and counts the indices stranded.
#[test]
#[ignore]
fn driver_stop_strands_a_caller_completed_group() {
    let rounds: usize = std::env::var("GATELINE_ROUNDS")
        .ok()
        .and_then(|s| s.parse().ok())
        .unwrap_or(300);
    let mut stranded_runs = 0;
    for _ in 0..rounds {
        let (pool, scheduler) = Pool::<Req, Res>::new(1, 16, Policy::for_slots(1));
        let handle = crate::driver::spawn(pool.clone(), scheduler, |_| unreachable!());
        thread::scope(|scope| {
            for _ in 0..4 {
                let pool = &pool;
                scope.spawn(move || {
                    struct Unpark(thread::Thread);
                    impl Wake for Unpark {
                        fn wake(self: Arc<Self>) {
                            self.0.unpark();
                        }
                    }
                    let waker = Waker::from(Arc::new(Unpark(thread::current())));
                    let mut cx = Context::from_waker(&waker);
                    for _ in 0..20 {
                        let mut acquire = pool.acquire(Profile::write());
                        let permit = loop {
                            if let Poll::Ready(permit) = acquire.poll(&mut cx) {
                                break permit.unwrap();
                            }
                            thread::park_timeout(Duration::from_millis(1));
                        };
                        let until = Instant::now() + Duration::from_micros(3);
                        while Instant::now() < until {
                            core::hint::spin_loop();
                        }
                        drop(permit);
                    }
                });
            }
        });
        handle.stop();
        handle.join().unwrap();
        let left: Vec<_> = (1..=16)
            .filter(|&index| pool.shared().requests.is_claimed(index))
            .collect();
        if !left.is_empty() {
            stranded_runs += 1;
            for &index in &left {
                let node = pool.shared().requests.get(index);
                eprintln!(
                    "stranded {index}: {:?} {:?} granted {}",
                    node.state(),
                    node.readers().load(),
                    node.grant().granted(index).is_some()
                );
            }
        }
    }
    eprintln!("runs with a request left claimed after stop: {stranded_runs} of {rounds}");
    assert_eq!(stranded_runs, 0, "stop stranded caller-completed groups");
}

/// A fast-path give-back must not notify, and wake, a parked scheduler just because some rank is
/// marked: only if the slot could serve what waits. Here a background acquire waits at its limit
/// (six of eight) while one thread cycles interactive fast permits between six and seven busy,
/// which can never admit it. Prints the cost per fast permit and the scheduler ticks per permit,
/// without and with the background acquire waiting; run explicitly, for timing. The assertion is
/// `a_give_back_that_cannot_serve_a_waiting_rank_wakes_nobody`.
#[test]
#[ignore]
fn fast_path_cost_while_a_lower_rank_waits() {
    for waiting in [false, true, false, true] {
        let (per, woke, n) = cost_while_a_lower_rank_waits(waiting, 200_000);
        eprintln!(
            "background waiting: {waiting:5}  {per:?} per fast permit, {woke} scheduler ticks \
             for {n} permits"
        );
    }
}

/// While a background acquire waits at its share, interactive give-backs that leave the count at
/// or over that share cannot serve it, so they notify nobody and the scheduler stays parked.
#[test]
fn a_give_back_that_cannot_serve_a_waiting_rank_wakes_nobody() {
    let n = if cfg!(miri) { 50 } else { 20_000 };
    let (_, woke, _) = cost_while_a_lower_rank_waits(true, n);
    assert!(
        woke <= 2,
        "{woke} scheduler ticks for {n} give-backs that could serve nothing"
    );
}

/// One run of the above: `n` interactive fast permits taken and given back, six of eight slots
/// held, and a background acquire waiting at its limit of six if `waiting`. Returns the time per
/// permit, how many scheduler ticks they caused, and `n`.
fn cost_while_a_lower_rank_waits(waiting: bool, n: u32) -> (Duration, usize, u32) {
    {
        let mut policy = Policy::for_slots(8);
        policy.starvation_timeout = Duration::from_secs(3600);
        let (pool, mut scheduler) = Pool::<Req, Res>::new(8, 64, policy);
        let ticks = Arc::new(AtomicUsize::new(0));
        let stop = Arc::new(AtomicBool::new(false));
        let driver = {
            let (ticks, stop) = (Arc::clone(&ticks), Arc::clone(&stop));
            let ready = Arc::new(std::sync::Barrier::new(2));
            let thread = {
                let ready = Arc::clone(&ready);
                thread::spawn(move || {
                    ready.wait();
                    loop {
                        scheduler.tick(Instant::now(), &mut |_| unreachable!());
                        ticks.fetch_add(1, SeqCst);
                        if stop.load(SeqCst) {
                            return;
                        }
                        if scheduler.try_park() {
                            thread::park();
                        }
                    }
                })
            };
            let wake = thread.thread().clone();
            pool.on_notify(move || wake.unpark());
            ready.wait();
            thread
        };
        let held: Vec<_> = (0..6).map(|_| fast(&pool, Profile::write())).collect();
        let background = waiting.then(|| {
            let mut acquire = pool.acquire(Profile::write().with_priority(Priority::Background));
            assert!(acquire.poll(&mut cx()).is_pending());
            let deadline = Instant::now() + Duration::from_secs(5);
            while pool.status().queued() == 0 {
                assert!(Instant::now() < deadline);
                thread::yield_now();
            }
            acquire
        });
        thread::sleep(Duration::from_millis(10));
        let before = ticks.load(SeqCst);
        let start = Instant::now();
        for _ in 0..n {
            drop(fast(&pool, Profile::write()));
        }
        let per = start.elapsed() / n;
        let woke = ticks.load(SeqCst) - before;
        drop(background);
        drop(held);
        stop.store(true, SeqCst);
        driver.thread().unpark();
        driver.join().unwrap();
        (per, woke, n)
    }
}
