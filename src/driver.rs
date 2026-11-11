//! Drivers: the loop around the scheduler, for whichever runtime hosts it.
//!
//! The core is sans-io. It never sleeps, never spawns, and never reads a clock it was not
//! handed. [`Scheduler::pass`] does one round of work by the clock it is given, read only if
//! the pass has something timed to decide, and says when it next has something timed to do;
//! [`Scheduler::park`] says whether the thread may sleep; [`Pool::on_ring`] is how a producer
//! wakes it. A driver is the thin loop around those three: it decides when to call `pass` and
//! how to wait, and nothing else. Both drivers hand `pass` the function `Instant::now`, so an
//! idle pass, or one that admits and sends unkeyed, untimed work, reads no clock.
//!
//! This module is the `std::thread` driver: it spins on the bell, then yields, then parks; see
//! [`spawn`]. The `tokio` module is the task one, behind the `tokio` feature: it never spins,
//! and yields to the runtime by its cooperative budget.
//!
//! The dispatch closure runs on the scheduler thread, inside `pass`. It must be cheap: hand
//! the departure to a runner (a channel send, a task spawn) and return. A trip performed
//! there would stall every other caller's admission. The runner performs it, answers its
//! members, and calls [`Pool::complete`].

#[cfg(test)]
mod tests;
#[cfg(feature = "tokio")]
pub mod tokio;

use std::{
    hint::spin_loop,
    sync::{
        Arc,
        Barrier,
        atomic::{
            AtomicBool,
            AtomicU64,
            Ordering,
        },
    },
    thread::{
        self,
        JoinHandle,
    },
    time::{
        Duration,
        Instant,
    },
};

use crate::{
    pool::Pool,
    scheduler::{
        Departure,
        Scheduler,
    },
};

/// ## Handle
///
/// The scheduler thread, from outside. [`stop`] asks it to finish; [`join`] waits for it;
/// [`spin_up_to`] bounds how long it spins before it sleeps.
///
/// [`stop`]: Handle::stop
/// [`join`]: Handle::join
/// [`spin_up_to`]: Handle::spin_up_to
pub struct Handle {
    control: Arc<Control>,
    thread: JoinHandle<()>,
}

/// What the host says to the thread: stop, and how long it may spin.
struct Control {
    stop: AtomicBool,
    /// The spin's ceiling, in nanoseconds. Zero parks at once.
    ceiling: AtomicU64,
    /// When the last ring that had to unpark the thread came, in nanoseconds since `epoch`:
    /// stamped by that producer just before its unpark, so the thread learns the gap it slept
    /// through without its own wake-up time in it.
    rung_at: AtomicU64,
    epoch: Instant,
}

impl Control {
    fn since_epoch(&self, at: Instant) -> u64 {
        nanos(at.saturating_duration_since(self.epoch))
    }
}

/// Spawn a thread that drives `scheduler` until told to [`stop`](Handle::stop).
///
/// The thread passes, then waits for the next ring, or for the deadline the pass named,
/// whichever comes first. It waits by spinning on the bell for a couple of microseconds, then
/// yielding between looks at it, and only then sleeping, so a caller that comes back soon, as
/// a closed loop does, finds it awake and pays no wake. How long it waits awake adapts to how
/// soon rings come, up to a ceiling of 50 microseconds unless [`Handle::spin_up_to`] says
/// otherwise. The pool's ring is wired to
/// the thread's `unpark` before its first pass, so no ring is lost. Keep a clone of `pool` to
/// submit with; this one is only used to wire the ring.
pub fn spawn<P, A>(
    pool: Pool<P, A>,
    scheduler: Scheduler<P, A>,
    dispatch: impl FnMut(Departure) + Send + 'static,
) -> Handle
where
    P: Send + 'static,
    A: Send + 'static,
{
    let control = Arc::new(Control {
        stop: AtomicBool::new(false),
        ceiling: AtomicU64::new(nanos(Spin::CEILING)),
        rung_at: AtomicU64::new(0),
        epoch: Instant::now(),
    });
    let ready = Arc::new(Barrier::new(2));
    let thread = {
        let (control, ready) = (Arc::clone(&control), Arc::clone(&ready));
        thread::Builder::new()
            .name("pool-scheduler".into())
            .spawn(move || {
                ready.wait();
                serve(scheduler, &control, dispatch);
            })
            .expect("failed to spawn the scheduler thread")
    };
    let wake = thread.thread().clone();
    let stamp = Arc::clone(&control);
    pool.on_ring(move || {
        // Only the ring that found the thread parked comes here, and it is about to make a
        // futex call: one clock read and one store beside it are nothing.
        stamp
            .rung_at
            .store(stamp.since_epoch(Instant::now()), Ordering::Relaxed);
        wake.unpark();
    });
    ready.wait();
    Handle { control, thread }
}

/// The loop. A pass, then a wait if nothing rang during it, until a pass after `stop` sends
/// nothing. The pass reads the clock only if it has something timed to decide.
fn serve<P, A>(
    mut scheduler: Scheduler<P, A>,
    control: &Control,
    mut dispatch: impl FnMut(Departure),
) {
    let mut spin = Spin::new();
    loop {
        let passed = scheduler.pass(Instant::now, &mut dispatch);
        if control.stop.load(Ordering::Acquire) && passed.departed == 0 {
            return;
        }
        if scheduler.rung() {
            // Rung during the pass: look again at once.
            continue;
        }
        let ceiling = Duration::from_nanos(control.ceiling.load(Ordering::Relaxed));
        let idle = Instant::now();
        if spin.wait(&scheduler, &control.stop, ceiling, idle, passed.next) {
            continue;
        }
        if scheduler.park() {
            match passed.next {
                Some(deadline) => {
                    thread::park_timeout(deadline.saturating_duration_since(Instant::now()));
                }
                None => thread::park(),
            }
            // The gap the spin would have had to cover: up to the ring that woke the thread,
            // if one did since it went idle; otherwise, a deadline, a stop or a spurious wake,
            // the whole wait, which is longer.
            let rung = control.rung_at.load(Ordering::Relaxed);
            let idle_at = control.since_epoch(idle);
            let gap = if rung >= idle_at {
                Duration::from_nanos(rung - idle_at)
            } else {
                idle.elapsed()
            };
            // The ceiling as it is now: one set while the thread slept counts from this wake.
            let ceiling = Duration::from_nanos(control.ceiling.load(Ordering::Relaxed));
            spin.woke(ceiling, gap);
        }
    }
}

/// ## Spin
///
/// How the thread waits once a pass has found nothing more to do: it spins on the bell, then
/// yields between looks at it, and only then parks. A park costs the next caller a wake, a
/// futex call on its side and a scheduling delay on this one, some microseconds each on bare
/// metal and more under a hypervisor. A spin that sees the ring in time costs neither: it
/// reads the bell without writing it, so a producer's ring finds it quiet, not parked, and
/// wakes nobody.
///
/// How long to spin adapts, between a floor and a ceiling. After a park, a ring that came
/// soon, within the ceiling, says a longer spin would have caught it for less than the park
/// cost, so the next spin goes to twice that gap; a ring that came later halves it, down to
/// the floor. The gap is the ring's own stamp less the moment the thread went idle, so the
/// thread's wake-up time, which a spin would not have paid, is not counted in it. A spin that
/// catches its ring leaves it as it is. So a closed loop, whose callers come back in a
/// microsecond or less, never parks; a caller whose own wake takes some microseconds, as a
/// task on a runtime whose worker slept, is waited for; a lull costs one spin to the ceiling
/// and then halves; and a trickle with gaps beyond the ceiling spins only the floor each
/// time, which is what catches the burst behind it.
///
/// What it costs: while rings come within the ceiling, one core, as a polling loop would; idle,
/// one spin to the ceiling and then nothing. [`Handle::spin_up_to`] trades latency for that
/// core; a ceiling of zero parks as soon as a pass finds nothing, with no spin and no yield.
struct Spin {
    budget: Duration,
}

impl Spin {
    /// Always spin this long, if the ceiling allows: a caller in a closed loop is back within
    /// it.
    const FLOOR: Duration = Duration::from_micros(2);
    /// Spin at most this long unless told otherwise: a little over twice what a futex wake
    /// costs under a hypervisor here (13-15 us), so a caller that itself waits for a wake of
    /// that size is waited for. Past it, a spin burns more than a park and a wake would cost.
    const CEILING: Duration = Duration::from_micros(50);
    /// Yields at least, after the spin hints and before the park: a few hundred nanoseconds
    /// each when nothing else wants the core, and a turn for whatever does.
    const YIELDS: u32 = 4;
    /// Spin hints between looks at the clock: about a hundred nanoseconds on this machine,
    /// half a microsecond where a hint is x86's `pause`.
    const CHECK: u32 = 16;

    fn new() -> Spin {
        Spin {
            budget: Spin::CEILING,
        }
    }
    /// Wait for a ring without parking, until the budget, the ceiling or the deadline runs
    /// out. `true` if the thread should pass again now: a ring, the deadline, or a stop.
    ///
    /// Spin hints only for the floor, which is what a closed loop needs; past it, a yield
    /// between looks. A yield with nobody else to run costs a few hundred nanoseconds and
    /// spins on; with somebody, it hands them the core, so a spinning scheduler does not
    /// starve the callers and runners it is waiting for when the machine is oversubscribed.
    fn wait<P, A>(
        &mut self,
        scheduler: &Scheduler<P, A>,
        stop: &AtomicBool,
        ceiling: Duration,
        idle: Instant,
        next: Option<Instant>,
    ) -> bool {
        if ceiling.is_zero() {
            return false;
        }
        let budget = self.budget.min(ceiling);
        let (eager, until) = (idle + budget.min(Spin::FLOOR), idle + budget);
        // Past the floor, the deadline, or a stop: `Some(true)` to pass again now,
        // `Some(false)` to stop waiting this way, `None` to go on.
        let look = |phase_end: Instant| {
            if stop.load(Ordering::Relaxed) {
                return Some(true);
            }
            let now = Instant::now();
            if next.is_some_and(|next| now >= next) {
                return Some(true);
            }
            (now >= phase_end).then_some(false)
        };
        loop {
            for _ in 0..Spin::CHECK {
                if scheduler.rung() {
                    return true;
                }
                spin_loop();
            }
            match look(eager) {
                Some(true) => return true,
                Some(false) => break,
                None => {}
            }
        }
        let mut yields = 0;
        loop {
            thread::yield_now();
            yields += 1;
            if scheduler.rung() {
                return true;
            }
            match look(until) {
                Some(true) => return true,
                Some(false) if yields >= Spin::YIELDS => return false,
                _ => {}
            }
        }
    }

    /// The thread parked, and the next ring (or deadline, or stop) came `gap` after the pass
    /// that went idle.
    fn woke(&mut self, ceiling: Duration, gap: Duration) {
        let floor = Spin::FLOOR.min(ceiling);
        self.budget = if gap < ceiling {
            (gap * 2).clamp(floor, ceiling)
        } else {
            (self.budget / 2).clamp(floor, ceiling.max(floor))
        };
    }
}

/// A duration in whole nanoseconds, saturating.
fn nanos(duration: Duration) -> u64 {
    u64::try_from(duration.as_nanos()).unwrap_or(u64::MAX)
}

impl Handle {
    /// Ask the thread to stop. It returns at the end of the first pass after this that sends
    /// nothing. Requests still waiting stay waiting. One store and one unpark; call it from
    /// anywhere.
    pub fn stop(&self) {
        self.control.stop.store(true, Ordering::Release);
        self.thread.thread().unpark();
    }

    /// Spin at most `ceiling` before sleeping, from the thread's next wait on; `Duration::ZERO`
    /// parks as soon as a pass finds nothing, with no spin and no yield. The default is 50
    /// microseconds. A lower ceiling gives back the core a busy pool's thread spins on, and
    /// costs a caller that comes back later than it a wake. A ceiling past a second counts as
    /// a second: no spin is that long. One store; call it from anywhere.
    pub fn spin_up_to(&self, ceiling: Duration) {
        let ceiling = ceiling.min(Duration::from_secs(1));
        self.control
            .ceiling
            .store(nanos(ceiling), Ordering::Relaxed);
    }

    /// Wait for the thread to return. Call [`stop`](Handle::stop) first, or this waits as
    /// long as callers keep it busy and forever after.
    pub fn join(self) -> thread::Result<()> {
        self.thread.join()
    }
}

#[cfg(all(test, loom))]
mod loom_tests {
    use std::{
        sync::{
            Arc,
            atomic::AtomicUsize,
        },
        task::{
            Wake,
            Waker,
        },
    };

    use loom::{
        sync::{
            Arc as Shared,
            atomic::AtomicBool,
        },
        thread,
    };

    use crate::{
        queue::AtomicBell,
        sync::Ordering,
        waker::SharedWaker,
    };

    struct Counter(AtomicUsize);

    impl Wake for Counter {
        fn wake(self: Arc<Self>) {
            self.0.fetch_add(1, Ordering::AcqRel);
        }
    }

    /// The tokio driver's wait on a ring alone, with no stop to wake the task regardless: two
    /// producers push and ring after the task's last look, and the task registers its waker,
    /// then parks the bell. If it sleeps having missed a push, a producer's wake reached it.
    /// `register_first: false` is the wait the other way round, which must fail, or the model
    /// could not tell.
    fn a_ring_alone_wakes_the_task(register_first: bool) {
        loom::model(move || {
            let bell = Shared::new(AtomicBell::new());
            let slot = Shared::new(SharedWaker::new());
            let pushed = Shared::new(loom::sync::atomic::AtomicUsize::new(0));
            let counter = Arc::new(Counter(AtomicUsize::new(0)));
            let waker = Waker::from(Arc::clone(&counter));
            bell.looking();
            let producers: Vec<_> = (0..2)
                .map(|_| {
                    let (bell, slot, pushed) = (
                        Shared::clone(&bell),
                        Shared::clone(&slot),
                        Shared::clone(&pushed),
                    );
                    thread::spawn(move || {
                        pushed.fetch_add(1, Ordering::Release);
                        if bell.ring() {
                            slot.wake();
                        }
                    })
                })
                .collect();
            // What the task's last pass took.
            let seen = pushed.load(Ordering::Acquire);
            let slept = if register_first {
                slot.register(&waker);
                bell.park()
            } else {
                let slept = bell.park();
                slot.register(&waker);
                slept
            };
            for producer in producers {
                producer.join().unwrap();
            }
            let woken = counter.0.load(Ordering::Acquire);
            assert!(
                !slept || seen == 2 || woken >= 1,
                "it slept having taken {seen} of 2 pushes, and nobody woke it"
            );
        });
    }

    #[test]
    fn loom_a_ring_alone_wakes_a_registered_task() {
        a_ring_alone_wakes_the_task(true);
    }

    #[test]
    #[should_panic(expected = "nobody woke it")]
    fn loom_a_task_that_parks_before_it_registers_can_sleep_through_a_ring() {
        a_ring_alone_wakes_the_task(false);
    }

    #[test]
    fn loom_a_waiting_task_is_woken_by_a_ring_or_a_stop() {
        loom::model(|| {
            let bell = Shared::new(AtomicBell::new());
            let slot = Shared::new(SharedWaker::new());
            let stop = Shared::new(AtomicBool::new(false));
            let counter = Arc::new(Counter(AtomicUsize::new(0)));
            let waker = Waker::from(Arc::clone(&counter));
            // The task has passed: it looked, and found nothing more to do.
            bell.looking();
            let producer = {
                let (bell, slot) = (Shared::clone(&bell), Shared::clone(&slot));
                thread::spawn(move || {
                    if bell.ring() {
                        slot.wake();
                    }
                })
            };
            let host = {
                let (stop, slot) = (Shared::clone(&stop), Shared::clone(&slot));
                thread::spawn(move || {
                    stop.store(true, Ordering::Release);
                    slot.wake();
                })
            };
            slot.register(&waker);
            let slept = !stop.load(Ordering::Acquire) && bell.park();
            producer.join().unwrap();
            host.join().unwrap();
            let woken = counter.0.load(Ordering::Acquire);
            assert!(!slept || woken >= 1, "it slept, and nobody woke it");
        });
    }
}

/// The tokio driver's two tasks, as a protocol: two hosts share one scheduler under a lock,
/// and a host passes, registers its waker and parks the bell only while it holds the lock, then
/// lets go; a host that finds the lock held looks again. Loom has no tokio, so the hosts are
/// threads and the pass is a look at what producers pushed, but the bell and the waker slots are
/// the shipped ones. See `driver::tokio` for the LIFO slot this protocol is for, which loom
/// cannot see.
#[cfg(all(test, loom))]
mod loom_two_hosts {
    use std::{
        sync::{
            Arc as StdArc,
            atomic::AtomicBool as StdBool,
        },
        task::{
            Wake,
            Waker,
        },
    };

    use loom::{
        sync::{
            Arc,
            Mutex,
            atomic::{
                AtomicUsize,
                Ordering,
            },
        },
        thread,
    };

    use crate::{
        queue::AtomicBell,
        waker::SharedWaker,
    };

    struct Flag(StdBool);

    impl Wake for Flag {
        fn wake(self: StdArc<Self>) {
            self.0.store(true, std::sync::atomic::Ordering::Release);
        }
    }

    struct Hosts {
        lock: Mutex<()>,
        bell: AtomicBell,
        wakers: [SharedWaker; 2],
        keeper: AtomicUsize,
        /// What producers pushed.
        pushed: AtomicUsize,
    }

    impl Hosts {
        fn wake(&self, which: usize) -> bool {
            self.wakers[which].take().map(Waker::wake).is_some()
        }
    }

    /// One host's turn, as `driver::tokio::step` and the loop around it: with the lock, a pass
    /// (a look at what was pushed), its waker registered, then the bell parked; without it, a
    /// yield and another try. Returns what its last pass saw, and whether it went to sleep.
    fn host(hosts: &Hosts, me: usize, waker: &Waker) -> (usize, bool) {
        let mut tries = 0;
        loop {
            let Ok(held) = hosts.lock.try_lock() else {
                tries += 1;
                if tries > 2 {
                    // The holder passes after this, and parks only if nothing rang since.
                    return (usize::MAX, false);
                }
                thread::yield_now();
                continue;
            };
            hosts.bell.looking();
            let seen = hosts.pushed.load(Ordering::Acquire);
            hosts.keeper.store(me, Ordering::Relaxed);
            hosts.wakers[me].register(waker);
            let sleep = hosts.bell.park();
            drop(held);
            if sleep {
                return (seen, true);
            }
            tries += 1;
            if tries > 2 {
                return (seen, false);
            }
        }
    }

    /// A producer pushes and rings while both hosts take a turn; the ring wakes both hosts, as a
    /// ring from a task that runs on does, or only the keeper, as any other. If every host that
    /// passed went to sleep without seeing the push, a host was woken.
    fn model(both: bool) {
        loom::model(move || {
            let hosts = Arc::new(Hosts {
                lock: Mutex::new(()),
                bell: AtomicBell::new(),
                wakers: [SharedWaker::new(), SharedWaker::new()],
                keeper: AtomicUsize::new(0),
                pushed: AtomicUsize::new(0),
            });
            let flags = [0, 1].map(|_| StdArc::new(Flag(StdBool::new(false))));
            let producer = {
                let hosts = Arc::clone(&hosts);
                thread::spawn(move || {
                    hosts.pushed.fetch_add(1, Ordering::Release);
                    if hosts.bell.ring() {
                        let keeper = hosts.keeper.load(Ordering::Relaxed);
                        if both {
                            hosts.wake(keeper);
                            hosts.wake(1 - keeper);
                        } else if !hosts.wake(keeper) {
                            hosts.wake(1 - keeper);
                        }
                    }
                })
            };
            let twin = {
                let (hosts, waker) = (Arc::clone(&hosts), Waker::from(StdArc::clone(&flags[1])));
                thread::spawn(move || host(&hosts, 1, &waker))
            };
            let first = host(&hosts, 0, &Waker::from(StdArc::clone(&flags[0])));
            let second = twin.join().unwrap();
            producer.join().unwrap();
            let woken = flags
                .iter()
                .any(|flag| flag.0.load(std::sync::atomic::Ordering::Acquire));
            let outcomes = [first, second];
            // A host that gave up its turn while the other held the lock, or that is still
            // passing, is not asleep; the protocol is about hosts that sleep.
            let asleep = outcomes.iter().filter(|(_, sleep)| *sleep).count();
            let awake = outcomes.iter().any(|(_, sleep)| !*sleep);
            let saw = outcomes.iter().any(|&(seen, sleep)| sleep && seen == 1);
            assert!(
                awake || asleep == 0 || saw || woken,
                "both hosts asleep, neither saw the push, and nobody was woken: {outcomes:?}"
            );
        });
    }

    #[test]
    fn loom_two_hosts_never_both_sleep_through_a_ring_that_wakes_both() {
        model(true);
    }

    #[test]
    fn loom_two_hosts_never_both_sleep_through_a_ring_that_wakes_one() {
        model(false);
    }
}
