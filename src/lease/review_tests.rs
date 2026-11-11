//! The adversarial review's regression tests for leases (review_*), kept with the fixes they
//! led to. Where a fix changed the outcome a test pinned, the test now pins the fixed one, and
//! says so. The review's tokio starvation test lives on, rebuilt, as
//! `driver::tokio::tests::a_lessee_that_never_yields_does_not_hold_up_the_scheduler`.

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
    Full,
    Outcome,
    Policy,
    Submission,
    ledger::{
        Fence,
        Ledger,
    },
    profile::{
        Hold,
        Sharing,
    },
    scheduler::Scheduler,
};

type P = u64;
type A = u64;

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
    refused: AtomicUsize,
    dropped_waiting: AtomicUsize,
    exclusive: AtomicUsize,
    passing: AtomicUsize,
    dispatched: AtomicUsize,
    full: AtomicUsize,
}

/// Who holds what, checked as each holder starts.
struct Occupancy {
    slot: Vec<AtomicBool>,
    ordinary: AtomicUsize,
    passing: AtomicUsize,
    exclusive: AtomicUsize,
    peak_ordinary: AtomicUsize,
    slots: usize,
    beside: usize,
}

impl Occupancy {
    fn new(slots: u16, beside: u8) -> Occupancy {
        Occupancy {
            slot: (0..=slots).map(|_| AtomicBool::new(false)).collect(),
            ordinary: AtomicUsize::new(0),
            passing: AtomicUsize::new(0),
            exclusive: AtomicUsize::new(0),
            peak_ordinary: AtomicUsize::new(0),
            slots: usize::from(slots),
            beside: usize::from(beside),
        }
    }

    fn enter(&self, slot: u16, exclusive: bool, passing: bool) {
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
                "an exclusive holder beside ordinary work (patience is for ever)"
            );
        } else if passing {
            let now = self.passing.fetch_add(1, SeqCst) + 1;
            assert!(
                now <= self.beside,
                "{now} passing holders, beside {}",
                self.beside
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

    fn leave(&self, slot: u16, exclusive: bool, passing: bool) {
        if exclusive {
            self.exclusive.fetch_sub(1, SeqCst);
        } else if passing {
            self.passing.fetch_sub(1, SeqCst);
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
            "nothing ready for {HANG:?}: a lost ring or a hang"
        );
    }
}

fn exclusive_profile(urgency: Urgency) -> Profile {
    Profile::new(Effect::Exclusive, Hold::Brief, Sharing::Singular, urgency)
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

/// Fast and granted leases at every urgency, exclusive leases, brief critical leases that may
/// pass the fence, dispatched submits (exclusive ones too), and leasings dropped before their
/// first poll and while waiting, from many threads against the std driver. Checks: no slot
/// index held twice; never more ordinary holders than slots; an exclusive holder alone but for
/// passing work; no caller wake lost; no hang; and everything back, marks cleared, at the end.
fn stress(slots: u16, threads: usize, iters: usize, seed: u64) -> Arc<Stats> {
    let requests = 64;
    let policy = Policy::for_slots(slots);
    let beside = policy.beside;
    let (pool, scheduler) = Pool::<P, A>::new(slots, requests, policy);
    let occupancy = Arc::new(Occupancy::new(slots, beside));
    let stats = Arc::new(Stats::default());
    let handle = {
        let (runner, occupancy, stats) = (pool.clone(), Arc::clone(&occupancy), Arc::clone(&stats));
        crate::driver::spawn(pool.clone(), scheduler, move |departure| {
            occupancy.enter(departure.slot, departure.exclusive, departure.passing);
            for member in runner.members(&departure) {
                if let Some(payload) = runner.payload(member) {
                    let _ = runner.answer(member, payload + 1);
                }
            }
            occupancy.leave(departure.slot, departure.exclusive, departure.passing);
            stats.dispatched.fetch_add(1, SeqCst);
            runner.complete(&departure);
        })
    };
    let urgencies = [
        Urgency::Opportunistic,
        Urgency::Deferred,
        Urgency::Interactive,
        Urgency::Critical,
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
                    let urgency = urgencies[(rng.next() % 4) as usize];
                    let profile = if rng.next() % 100 < 4 {
                        exclusive_profile(urgency.max(Urgency::Deferred))
                    } else {
                        Profile::write().with_urgency(urgency)
                    };
                    if (75..85).contains(&roll) {
                        // Dispatched, the ordinary way.
                        let payload = (caller as u64) << 32 | i as u64;
                        let mut ticket = loop {
                            match pool.submit(Submission::new(profile, payload)) {
                                Ok(ticket) => break ticket,
                                Err(_) => {
                                    stats.full.fetch_add(1, SeqCst);
                                    thread::yield_now();
                                }
                            }
                        };
                        match wait(&flag, &mut cx, stats, |cx| ticket.poll(cx)) {
                            Outcome::Done(answer) => assert_eq!(*answer, payload + 1),
                            Outcome::Refused => {
                                stats.refused.fetch_add(1, SeqCst);
                            }
                            Outcome::Unanswered => panic!("every dispatched member is answered"),
                        }
                        continue;
                    }
                    let mut leasing = loop {
                        match pool.lease(profile) {
                            Ok(leasing) => break leasing,
                            Err(Full) => {
                                stats.full.fetch_add(1, SeqCst);
                                thread::yield_now();
                            }
                        }
                    };
                    if (85..92).contains(&roll) {
                        // Given up before the first poll.
                        drop(leasing);
                        stats.dropped_waiting.fetch_add(1, SeqCst);
                        continue;
                    }
                    if (92..100).contains(&roll) {
                        // Polled once, then given up whatever it said.
                        match leasing.poll(&mut cx) {
                            Poll::Ready(Some(lease)) => {
                                occupancy.enter(lease.slot, lease.exclusive(), lease.passing());
                                occupancy.leave(lease.slot, lease.exclusive(), lease.passing());
                                drop(lease);
                            }
                            Poll::Ready(None) => {}
                            Poll::Pending => {
                                stats.dropped_waiting.fetch_add(1, SeqCst);
                            }
                        }
                        drop(leasing);
                        continue;
                    }
                    let lease = wait(&flag, &mut cx, stats, |cx| leasing.poll(cx));
                    drop(leasing);
                    let Some(lease) = lease else {
                        stats.refused.fetch_add(1, SeqCst);
                        continue;
                    };
                    if !lease.queued() {
                        stats.fast.fetch_add(1, SeqCst);
                    } else {
                        stats.granted.fetch_add(1, SeqCst);
                    }
                    if lease.exclusive() {
                        stats.exclusive.fetch_add(1, SeqCst);
                    }
                    if lease.passing() {
                        stats.passing.fetch_add(1, SeqCst);
                    }
                    occupancy.enter(lease.slot, lease.exclusive(), lease.passing());
                    if rng.next().is_multiple_of(4) {
                        thread::yield_now();
                    }
                    occupancy.leave(lease.slot, lease.exclusive(), lease.passing());
                    drop(lease);
                }
            });
        }
    });
    // Quiescent: the driver retires what callers completed and clears its marks.
    let deadline = Instant::now() + HANG;
    while pool.ledger() != Ledger::new(slots)
        || (1..=requests).any(|index| pool.shared().requests.is_claimed(index))
    {
        assert!(
            Instant::now() < deadline,
            "never settled: {:?}, requests claimed {:?}",
            pool.ledger(),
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
        pool.ledger(),
        Ledger::new(slots),
        "counts, fence and marks all back"
    );
    assert_eq!(
        stats.lost_caller_wakes.load(SeqCst),
        0,
        "a caller wake was lost"
    );
    eprintln!(
        "slots {slots} threads {threads}: fast {} granted {} refused {} dropped {} exclusive {} \
         passing {} dispatched {} full {} lost {} peak {}",
        stats.fast.load(SeqCst),
        stats.granted.load(SeqCst),
        stats.refused.load(SeqCst),
        stats.dropped_waiting.load(SeqCst),
        stats.exclusive.load(SeqCst),
        stats.passing.load(SeqCst),
        stats.dispatched.load(SeqCst),
        stats.full.load(SeqCst),
        stats.lost_caller_wakes.load(SeqCst),
        occupancy.peak_ordinary.load(SeqCst),
    );
    stats
}

#[test]
fn review_stress_mixed_std_driver_two_slots() {
    let (threads, iters) = if cfg!(miri) { (3, 25) } else { (8, 3_000) };
    stress(2, threads, iters, 0x5EED_0001);
}

#[test]
fn review_stress_mixed_std_driver_one_slot() {
    let (threads, iters) = if cfg!(miri) { (3, 25) } else { (6, 3_000) };
    stress(1, threads, iters, 0x5EED_0002);
}

#[test]
fn review_stress_mixed_std_driver_eight_slots() {
    let (threads, iters) = if cfg!(miri) { (3, 25) } else { (12, 3_000) };
    stress(8, threads, iters, 0x5EED_0003);
}

/// Many seeds, for a longer hunt; run explicitly.
#[test]
#[ignore]
fn review_stress_many_seeds() {
    let rounds: u64 = std::env::var("REVIEW_ROUNDS")
        .ok()
        .and_then(|s| s.parse().ok())
        .unwrap_or(20);
    for seed in 0..rounds {
        for slots in [1, 2, 3, 8] {
            stress(slots, 10, 2_000, 0xA5A5_0000 + seed);
        }
    }
}

fn pass(scheduler: &mut Scheduler<P, A>) -> Vec<Departure> {
    let mut departures = Vec::new();
    scheduler.pass(Instant::now(), &mut |departure| departures.push(departure));
    departures
}

fn cx() -> Context<'static> {
    Context::from_waker(Waker::noop())
}

fn fast<'a>(pool: &'a Pool<P, A>, profile: Profile) -> Lease<'a, P, A> {
    let mut leasing = pool.lease(profile).unwrap();
    assert_eq!(leasing.index(), 0, "the fast path took it");
    match leasing.poll(&mut cx()) {
        Poll::Ready(Some(lease)) => lease,
        other => panic!("{other:?}"),
    }
}

/// An exclusive lease given up while its fence drains: the scheduler raises the fence, waits
/// for the drain, departs it to nobody and completes it, lowering the fence; ordinary leases
/// then take the fast path again.
#[test]
fn review_an_exclusive_leasing_dropped_while_draining_lowers_the_fence() {
    let (pool, mut scheduler) = Pool::<P, A>::new(2, 8, Policy::for_slots(2));
    let held = fast(&pool, Profile::write());
    let mut job = pool.lease(exclusive_profile(Urgency::Interactive)).unwrap();
    assert!(job.poll(&mut cx()).is_pending());
    assert!(pass(&mut scheduler).is_empty());
    assert_eq!(pool.ledger().fence(), Fence::Raised);
    drop(job);
    drop(held);
    assert!(
        pass(&mut scheduler).is_empty(),
        "granted to nobody: completed by the scheduler"
    );
    assert_eq!(pool.ledger().fence(), Fence::Open, "lowered");
    pass(&mut scheduler);
    assert_eq!(pool.ledger(), Ledger::new(2));
    let again = fast(&pool, Profile::write());
    drop(again);
    assert!((1..=8).all(|index| !pool.shared().requests.is_claimed(index)));
}

/// A queued exclusive leasing that is forgotten: once granted, nobody completes it, and the
/// fence stays held for ever. Every ordinary lease after it waits for ever. (A forgotten
/// ticket for a dispatched exclusive job does not do this: its runner completes it.)
#[test]
fn review_a_forgotten_exclusive_leasing_holds_the_fence_for_ever() {
    let (pool, mut scheduler) = Pool::<P, A>::new(2, 8, Policy::for_slots(2));
    let mut job = pool.lease(exclusive_profile(Urgency::Interactive)).unwrap();
    assert!(job.poll(&mut cx()).is_pending());
    core::mem::forget(job);
    assert!(
        pass(&mut scheduler).is_empty(),
        "granted, to a caller that will never poll"
    );
    assert_eq!(pool.ledger().fence(), Fence::Held);
    let mut next = pool.lease(Profile::write()).unwrap();
    assert!(next.poll(&mut cx()).is_pending());
    for _ in 0..3 {
        pass(&mut scheduler);
    }
    assert!(
        next.poll(&mut cx()).is_pending(),
        "never granted: the fence is held"
    );
    assert_eq!(pool.ledger().fence(), Fence::Held);
    // Compare: a forgotten ticket for a dispatched exclusive job.
    let (pool2, mut scheduler2) = Pool::<P, A>::new(2, 8, Policy::for_slots(2));
    let ticket = pool2
        .submit(Submission::new(exclusive_profile(Urgency::Interactive), 1))
        .unwrap();
    core::mem::forget(ticket);
    let departures = pass(&mut scheduler2);
    assert_eq!(departures.len(), 1);
    pool2.complete(&departures[0]);
    pass(&mut scheduler2);
    assert_eq!(pool2.ledger().fence(), Fence::Open, "the runner lowered it");
    drop(next);
}

/// The onset window, as documented: a request pushed and not yet popped is passed by a fast
/// lease at the same urgency, and by any number of them until the scheduler's next pass.
#[test]
fn review_the_onset_window_lets_fast_leases_pass_a_pushed_request() {
    let (pool, mut scheduler) = Pool::<P, A>::new(1, 8, Policy::for_slots(1));
    let held = fast(&pool, Profile::write());
    let mut ticket = pool.submit(Submission::new(Profile::write(), 1)).unwrap();
    drop(held);
    // The scheduler has not popped the ticket: a caller cycling fast leases keeps passing it.
    for _ in 0..100 {
        drop(fast(&pool, Profile::write()));
    }
    let barging = fast(&pool, Profile::write());
    let departures = pass(&mut scheduler);
    assert!(departures.is_empty(), "the ticket finds the slot taken");
    assert_eq!(
        pool.ledger().queued(),
        crate::ledger::queued_bit(Urgency::Interactive)
    );
    assert!(
        pool.lease(Profile::write()).unwrap().index() != 0,
        "from now on, no passing"
    );
    drop(barging);
    let departures = pass(&mut scheduler);
    assert_eq!(departures.len(), 1);
    pool.complete(&departures[0]);
    pass(&mut scheduler);
    assert!(matches!(
        ticket.poll(&mut cx()),
        Poll::Ready(Outcome::Unanswered)
    ));
}

/// A lessee caught between its `fetch_add` and its undo (emulated by holding the count it
/// added) is a slot nobody holds, as far as anyone else can tell. The scheduler now looks twice
/// before it turns opportunistic work away, which covers a lessee's add and undo in flight for a
/// moment; one stopped between them for the whole pass, as here, still turns it away.
#[test]
fn review_opportunistic_work_is_refused_while_a_lessees_add_is_in_flight() {
    let (pool, mut scheduler) = Pool::<P, A>::new(4, 8, Policy::for_slots(4));
    // Opportunistic may hold two of the four.
    let held = fast(&pool, Profile::write());
    let mut ticket = pool
        .submit(Submission::new(
            Profile::write().with_urgency(Urgency::Opportunistic),
            1,
        ))
        .unwrap();
    // The lessee's add, not yet undone (emulated by an add that stays, for this one pass).
    let in_flight =
        pool.shared()
            .ledger
            .take(Urgency::Critical, 1, crate::ledger::Limit::slots(u16::MAX));
    assert!(in_flight.is_ok());
    assert!(pass(&mut scheduler).is_empty());
    assert!(
        matches!(ticket.poll(&mut cx()), Poll::Ready(Outcome::Refused)),
        "refused for a count held across both looks"
    );
    // The undo.
    let undone = pool.shared().ledger.release(1);
    assert!(!undone.awaited(), "and nobody is told: nothing waits");
    drop(held);
}

/// The prototype's own stress test, with the final assertion replaced by a diagnosis of any
/// request index left claimed after `stop` and `join`: a granted lease completed by its caller
/// after the driver's last retire, so never finished and never freed.
#[test]
fn review_prototype_stress_diagnosed() {
    const SLOTS: u16 = 3;
    let (pool, scheduler) = Pool::<P, A>::new(SLOTS, 64, Policy::for_slots(SLOTS));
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
                let urgency =
                    [Urgency::Deferred, Urgency::Interactive, Urgency::Critical][caller % 3];
                for i in 0..if cfg!(miri) { 20 } else { 2_000 } {
                    let mut leasing = pool.lease(Profile::write().with_urgency(urgency)).unwrap();
                    let lease = loop {
                        if let Poll::Ready(lease) = leasing.poll(&mut cx) {
                            break lease.expect("nothing here is refused");
                        }
                        thread::park_timeout(Duration::from_millis(1));
                    };
                    if i % 7 == 0 {
                        thread::yield_now();
                    }
                    drop(lease);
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
                node.lease().granted(index).is_some(),
            )
        })
        .collect();
    for &(index, state, readers, granted) in &left {
        eprintln!("left claimed: {index} {state:?} {readers:?} granted {granted}");
        assert_eq!(state, State::Seated, "on a trip");
        assert_eq!(readers.count, 0, "its caller left");
        assert!(
            !readers.finished,
            "never finished: the trip was never retired"
        );
        assert!(
            granted,
            "a granted lease, completed by its caller after the last retire"
        );
    }
    eprintln!("left claimed after stop: {}", left.len());
}

/// The driver's `stop` returns after a pass that sent nothing, and that pass may have retired
/// before a caller's last `complete` landed: the granted lease's request index is then left
/// claimed for good. Repeats a small contended run and counts the indices stranded.
#[test]
#[ignore]
fn review_driver_stop_strands_a_caller_completed_trip() {
    let rounds: usize = std::env::var("REVIEW_ROUNDS")
        .ok()
        .and_then(|s| s.parse().ok())
        .unwrap_or(300);
    let mut stranded_runs = 0;
    for _ in 0..rounds {
        let (pool, scheduler) = Pool::<P, A>::new(1, 16, Policy::for_slots(1));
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
                        let mut leasing = pool.lease(Profile::write()).unwrap();
                        let lease = loop {
                            if let Poll::Ready(lease) = leasing.poll(&mut cx) {
                                break lease.unwrap();
                            }
                            thread::park_timeout(Duration::from_millis(1));
                        };
                        let until = Instant::now() + Duration::from_micros(3);
                        while Instant::now() < until {
                            core::hint::spin_loop();
                        }
                        drop(lease);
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
                    node.lease().granted(index).is_some()
                );
            }
        }
    }
    eprintln!("runs with a request left claimed after stop: {stranded_runs} of {rounds}");
    assert_eq!(stranded_runs, 0, "stop stranded caller-completed trips");
}

/// The review found every fast-path give-back ringing, and waking a parked scheduler, while any
/// rank was marked, whether or not the slot could serve what waits. Here a deferred lease waits
/// at its limit (six of eight) while one thread cycles interactive fast leases between six and
/// seven busy, which can never admit it. Prints the cost per fast lease and the scheduler passes
/// per lease, without and with the deferred lease waiting; run explicitly, for timing. The
/// assertion is `review_a_give_back_that_cannot_serve_a_waiting_rank_wakes_nobody`.
#[test]
#[ignore]
fn review_fast_path_cost_while_a_lower_rank_waits() {
    for waiting in [false, true, false, true] {
        let (per, woke, n) = cost_while_a_lower_rank_waits(waiting, 200_000);
        eprintln!(
            "deferred waiting: {waiting:5}  {per:?} per fast lease, {woke} scheduler passes \
             for {n} leases"
        );
    }
}

/// While a deferred lease waits at its share, interactive give-backs that leave the count at
/// or over that share cannot serve it, so they ring nobody and the scheduler stays parked.
#[test]
fn review_a_give_back_that_cannot_serve_a_waiting_rank_wakes_nobody() {
    let n = if cfg!(miri) { 50 } else { 20_000 };
    let (_, woke, _) = cost_while_a_lower_rank_waits(true, n);
    assert!(
        woke <= 2,
        "{woke} scheduler passes for {n} give-backs that could serve nothing"
    );
}

/// One run of the above: `n` interactive fast leases taken and given back, six of eight slots
/// held, and a deferred lease waiting at its limit of six if `waiting`. Returns the time per
/// lease, how many scheduler passes they caused, and `n`.
fn cost_while_a_lower_rank_waits(waiting: bool, n: u32) -> (Duration, usize, u32) {
    {
        let mut policy = Policy::for_slots(8);
        policy.patience = Duration::from_secs(3600);
        let (pool, mut scheduler) = Pool::<P, A>::new(8, 64, policy);
        let passes = Arc::new(AtomicUsize::new(0));
        let stop = Arc::new(AtomicBool::new(false));
        let driver = {
            let (passes, stop) = (Arc::clone(&passes), Arc::clone(&stop));
            let ready = Arc::new(std::sync::Barrier::new(2));
            let thread = {
                let ready = Arc::clone(&ready);
                thread::spawn(move || {
                    ready.wait();
                    loop {
                        scheduler.pass(Instant::now(), &mut |_| unreachable!());
                        passes.fetch_add(1, SeqCst);
                        if stop.load(SeqCst) {
                            return;
                        }
                        if scheduler.park() {
                            thread::park();
                        }
                    }
                })
            };
            let wake = thread.thread().clone();
            pool.on_ring(move || wake.unpark());
            ready.wait();
            thread
        };
        let held: Vec<_> = (0..6).map(|_| fast(&pool, Profile::write())).collect();
        let deferred = waiting.then(|| {
            let mut leasing = pool
                .lease(Profile::write().with_urgency(Urgency::Deferred))
                .unwrap();
            assert!(leasing.poll(&mut cx()).is_pending());
            let deadline = Instant::now() + Duration::from_secs(5);
            while pool.ledger().queued() == 0 {
                assert!(Instant::now() < deadline);
                thread::yield_now();
            }
            leasing
        });
        thread::sleep(Duration::from_millis(10));
        let before = passes.load(SeqCst);
        let start = Instant::now();
        for _ in 0..n {
            drop(fast(&pool, Profile::write()));
        }
        let per = start.elapsed() / n;
        let woke = passes.load(SeqCst) - before;
        drop(deferred);
        drop(held);
        stop.store(true, SeqCst);
        driver.thread().unpark();
        driver.join().unwrap();
        (per, woke, n)
    }
}
