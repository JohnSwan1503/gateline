//! Scheduler drivers for OS threads and (with the `tokio` feature) Tokio runtimes.
//!
//! The core [`Scheduler`] is sans-IO: it never sleeps, spawns, or reads a clock unless handed
//! one. A driver is a thin loop around [`Scheduler::tick`], [`Scheduler::try_park`], and
//! [`Pool::on_notify`], passing `Instant::now` lazily as the [`Clock`](crate::Clock).
//!
//! - [`spawn`] runs the scheduler on a dedicated OS thread with adaptive short spinning before
//!   parking.
//! - With the `tokio` feature, `driver::tokio::spawn` and `driver::tokio::spawn_combining` run
//!   the scheduler as a cooperative Tokio task (never spinning).
//!
//! In runner-driven pools, the `dispatch` callback runs inside `tick` and should offload work
//! quickly (for example, via a channel or task spawn) rather than executing it inline.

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
        Dispatch,
        Scheduler,
    },
};

/// Handle to a scheduler thread started by [`spawn`].
///
/// Use [`Handle::stop`] and [`Handle::join`] for clean shutdown, or [`Handle::spin_up_to`] to
/// tune the idle spin ceiling. Dropping the handle detaches the thread.
pub struct Handle {
    control: Arc<Control>,
    thread: JoinHandle<()>,
}

/// What the host says to the thread: stop, and how long it may spin.
struct Control {
    stop: AtomicBool,
    /// The spin's ceiling, in nanoseconds. Zero parks at once.
    ceiling: AtomicU64,
    /// When the last notification that had to unpark the thread came, in nanoseconds since `epoch`:
    /// stamped by that producer just before its unpark, so the thread learns the gap it slept
    /// through without its own wake-up time in it.
    notified_at: AtomicU64,
    epoch: Instant,
}

impl Control {
    fn since_epoch(&self, at: Instant) -> u64 {
        nanos(at.saturating_duration_since(self.epoch))
    }
}

/// Spawns a dedicated OS thread that drives `scheduler` until [`Handle::stop`] is called.
///
/// Wires [`Pool::on_notify`] before the thread's first tick so no notification is lost. Between
/// ticks, the thread briefly spins and yields (adaptively up to 50 µs by default; tunable via
/// [`Handle::spin_up_to`]) before parking until the next notification or timed deadline.
///
/// Keep a cloned [`Pool`] handle for callers; the `pool` passed here is only used to register
/// notification and clock callbacks.
pub fn spawn<Req, Res>(
    pool: Pool<Req, Res>,
    scheduler: Scheduler<Req, Res>,
    dispatch: impl FnMut(Dispatch) + Send + 'static,
) -> Handle
where
    Req: Send + 'static,
    Res: Send + 'static,
{
    let control = Arc::new(Control {
        stop: AtomicBool::new(false),
        ceiling: AtomicU64::new(nanos(Spin::CEILING)),
        notified_at: AtomicU64::new(0),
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
    pool.hand_clock(Instant::now);
    pool.on_notify(move || {
        // Only the notification that found the thread parked comes here, and it is about to make a
        // futex call: one clock read and one store beside it are nothing.
        stamp
            .notified_at
            .store(stamp.since_epoch(Instant::now()), Ordering::Relaxed);
        wake.unpark();
    });
    ready.wait();
    Handle { control, thread }
}

/// The loop. A tick, then a wait if no notification came during it, until a tick after `stop` sends
/// nothing. The tick reads the clock only if it has something timed to decide.
fn serve<Req, Res>(
    mut scheduler: Scheduler<Req, Res>,
    control: &Control,
    mut dispatch: impl FnMut(Dispatch),
) {
    let mut spin = Spin::new();
    loop {
        let tick = scheduler.tick(Instant::now, &mut dispatch);
        if control.stop.load(Ordering::Acquire) && tick.dispatched == 0 {
            return;
        }
        if scheduler.notified() {
            // Notified during the tick: look again at once.
            continue;
        }
        let ceiling = Duration::from_nanos(control.ceiling.load(Ordering::Relaxed));
        let idle = Instant::now();
        if spin.wait(&scheduler, &control.stop, ceiling, idle, tick.wake_at) {
            continue;
        }
        if scheduler.try_park() {
            match tick.wake_at {
                Some(deadline) => {
                    thread::park_timeout(deadline.saturating_duration_since(Instant::now()));
                }
                None => thread::park(),
            }
            // The gap the spin would have had to cover: up to the notification that woke the
            // thread, if one did since it went idle; otherwise, a deadline, a stop or a spurious
            // wake, the whole wait, which is longer.
            let notified_at = control.notified_at.load(Ordering::Relaxed);
            let idle_at = control.since_epoch(idle);
            let gap = if notified_at >= idle_at {
                Duration::from_nanos(notified_at - idle_at)
            } else {
                idle.elapsed()
            };
            // The ceiling as it is now: one set while the thread slept counts from this wake.
            let ceiling = Duration::from_nanos(control.ceiling.load(Ordering::Relaxed));
            spin.woke(ceiling, gap);
        }
    }
}

/// How the thread waits once a tick has found nothing more to do: it spins on the park state, then
/// yields between looks at it, and only then parks. A park costs the next caller a wake, a futex
/// call on its side and a scheduling delay on this one, some microseconds each on bare metal and
/// more under a hypervisor. A spin that sees the notification in time costs neither: it reads the
/// park state without writing it, so a producer's notification finds it idle, not parked, and
/// wakes nobody.
///
/// How long to spin adapts, between a floor and a ceiling. After a park, a notification that came
/// soon, within the ceiling, says a longer spin would have caught it for less than the park
/// cost, so the next spin goes to twice that gap; a notification that came later halves it, down to
/// the floor. The gap is the notification's own stamp less the moment the thread went idle, so the
/// thread's wake-up time, which a spin would not have paid, is not counted in it. A spin that
/// catches its notification leaves it as it is. So a closed loop, whose callers come back in a
/// microsecond or less, never parks; a caller whose own wake takes some microseconds, as a
/// task on a runtime whose worker slept, is waited for; a lull costs one spin to the ceiling
/// and then halves; and a trickle with gaps beyond the ceiling spins only the floor each
/// time, which is what catches the burst behind it.
///
/// What it costs: while notifications come within the ceiling, one core, as a polling loop would;
/// idle, one spin to the ceiling and then nothing. [`Handle::spin_up_to`] trades latency for that
/// core; a ceiling of zero parks as soon as a tick finds nothing, with no spin and no yield.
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
    /// Wait for a notification without parking, until the budget, the ceiling or the deadline runs
    /// out. `true` if the thread should tick again now: a notification, the deadline, or a stop.
    ///
    /// Spin hints only for the floor, which is what a closed loop needs; past it, a yield
    /// between looks. A yield with nobody else to run costs a few hundred nanoseconds and
    /// spins on; with somebody, it hands them the core, so a spinning scheduler does not
    /// starve the callers and runners it is waiting for when the machine is oversubscribed.
    fn wait<Req, Res>(
        &mut self,
        scheduler: &Scheduler<Req, Res>,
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
        // Past the floor, the deadline, or a stop: `Some(true)` to tick again now,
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
                if scheduler.notified() {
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
            if scheduler.notified() {
                return true;
            }
            match look(until) {
                Some(true) => return true,
                Some(false) if yields >= Spin::YIELDS => return false,
                _ => {}
            }
        }
    }

    /// The thread parked, and the next notification (or deadline, or stop) came `gap` after the
    /// tick that went idle.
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
    /// Signals the scheduler thread to exit once the next tick dispatches no further work.
    ///
    /// Safe to call from any thread. Requests still waiting remain queued until the pool is
    /// dropped.
    pub fn stop(&self) {
        self.control.stop.store(true, Ordering::Release);
        self.thread.thread().unpark();
    }

    /// Sets the maximum adaptive idle spin duration before parking (default 50 µs, clamped to
    /// 1 s).
    ///
    /// Pass `Duration::ZERO` to park immediately after every idle tick with no spinning or
    /// yielding. Takes effect on the thread's next idle cycle.
    pub fn spin_up_to(&self, ceiling: Duration) {
        let ceiling = ceiling.min(Duration::from_secs(1));
        self.control
            .ceiling
            .store(nanos(ceiling), Ordering::Relaxed);
    }

    /// Waits for the scheduler thread to exit. Call [`Handle::stop`] first.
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
        queue::AtomicParkState,
        sync::Ordering,
        waker::SharedWaker,
    };

    struct Counter(AtomicUsize);

    impl Wake for Counter {
        fn wake(self: Arc<Self>) {
            self.0.fetch_add(1, Ordering::AcqRel);
        }
    }

    /// The tokio driver's wait on a notification alone, with no stop to wake the task regardless:
    /// two producers push and notify after the task's last look, and the task registers its waker,
    /// then parks the scheduler. If it sleeps having missed a push, a producer's wake reached it.
    /// `register_first: false` is the wait the other way round, which must fail, or the model
    /// could not tell.
    fn a_notify_alone_wakes_the_task(register_first: bool) {
        loom::model(move || {
            let park_state = Shared::new(AtomicParkState::new());
            let slot = Shared::new(SharedWaker::new());
            let pushed = Shared::new(loom::sync::atomic::AtomicUsize::new(0));
            let counter = Arc::new(Counter(AtomicUsize::new(0)));
            let waker = Waker::from(Arc::clone(&counter));
            park_state.begin_tick();
            let producers: Vec<_> = (0..2)
                .map(|_| {
                    let (park_state, slot, pushed) = (
                        Shared::clone(&park_state),
                        Shared::clone(&slot),
                        Shared::clone(&pushed),
                    );
                    thread::spawn(move || {
                        pushed.fetch_add(1, Ordering::Release);
                        if park_state.notify() {
                            slot.wake();
                        }
                    })
                })
                .collect();
            // What the task's last tick took.
            let seen = pushed.load(Ordering::Acquire);
            let slept = if register_first {
                slot.register(&waker);
                park_state.park()
            } else {
                let slept = park_state.park();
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
    fn loom_a_notification_alone_wakes_a_registered_task() {
        a_notify_alone_wakes_the_task(true);
    }

    #[test]
    #[should_panic(expected = "nobody woke it")]
    fn loom_a_task_that_parks_before_it_registers_can_sleep_through_a_notification() {
        a_notify_alone_wakes_the_task(false);
    }

    #[test]
    fn loom_a_waiting_task_is_woken_by_a_notification_or_a_stop() {
        loom::model(|| {
            let park_state = Shared::new(AtomicParkState::new());
            let slot = Shared::new(SharedWaker::new());
            let stop = Shared::new(AtomicBool::new(false));
            let counter = Arc::new(Counter(AtomicUsize::new(0)));
            let waker = Waker::from(Arc::clone(&counter));
            // The task has ticked: it looked, and found nothing more to do.
            park_state.begin_tick();
            let producer = {
                let (park_state, slot) = (Shared::clone(&park_state), Shared::clone(&slot));
                thread::spawn(move || {
                    if park_state.notify() {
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
            let slept = !stop.load(Ordering::Acquire) && park_state.park();
            producer.join().unwrap();
            host.join().unwrap();
            let woken = counter.0.load(Ordering::Acquire);
            assert!(!slept || woken >= 1, "it slept, and nobody woke it");
        });
    }
}

/// The combining driver's handshake, as a protocol; see `driver::tokio::combine`. A producer whose
/// notification finds the scheduler parked takes the scheduler's lock if it can, ticks, and parks
/// the scheduler again for the driver, who sleeps on; if it cannot, or a second park fails, it
/// wakes the driver. Loom has no tokio, so the driver is a thread taking one turn and a tick is a
/// look at what producers pushed, but the park state and the waker slot are the shipped ones.
#[cfg(all(test, loom))]
mod loom_combining {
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
        queue::AtomicParkState,
        waker::SharedWaker,
    };

    struct Flag(StdBool);

    impl Wake for Flag {
        fn wake(self: StdArc<Self>) {
            self.0.store(true, std::sync::atomic::Ordering::Release);
        }
    }

    struct Host {
        /// The scheduler: what its last tick saw of `pushed`.
        seen: Mutex<usize>,
        park_state: AtomicParkState,
        waker: SharedWaker,
        pushed: AtomicUsize,
    }

    impl Host {
        /// A tick, by whoever holds the lock: look, then take what was pushed.
        fn tick(&self, seen: &mut usize) {
            self.park_state.begin_tick();
            *seen = self.pushed.load(Ordering::Acquire);
        }

        /// A producer: push, notify, and if the notification found the scheduler parked, combine,
        /// with `ticks` to spend.
        fn produce(&self, ticks: usize) {
            self.pushed.fetch_add(1, Ordering::Release);
            if !self.park_state.notify() {
                return;
            }
            let Ok(mut seen) = self.seen.try_lock() else {
                self.waker.wake();
                return;
            };
            for _ in 0..ticks {
                self.tick(&mut seen);
                if self.park_state.park() {
                    return;
                }
            }
            self.park_state.notify();
            drop(seen);
            self.waker.wake();
        }

        /// The driver's turn: a tick under the lock, its waker registered, then the scheduler
        /// parked under the lock. `true` if it went to sleep.
        fn drive(&self, waker: &Waker) -> bool {
            self.tick(&mut self.seen.lock().unwrap());
            self.waker.register(waker);
            let _held = self.seen.lock().unwrap();
            self.park_state.park()
        }
    }

    /// Two producers push while the driver takes its turn. If the driver ends asleep, whether
    /// nobody woke it or it was woken and parked again, then a tick, its own or a producer's, saw
    /// both pushes, and the park state is left parked, so the next notification finds a scheduler
    /// to wake or to stand in for.
    fn model(ticks: usize) {
        loom::model(move || {
            let host = Arc::new(Host {
                seen: Mutex::new(0),
                park_state: AtomicParkState::new(),
                waker: SharedWaker::new(),
                pushed: AtomicUsize::new(0),
            });
            let flag = StdArc::new(Flag(StdBool::new(false)));
            let producers: Vec<_> = (0..2)
                .map(|_| {
                    let host = Arc::clone(&host);
                    thread::spawn(move || host.produce(ticks))
                })
                .collect();
            let waker = Waker::from(StdArc::clone(&flag));
            let slept = host.drive(&waker);
            for producer in producers {
                producer.join().unwrap();
            }
            let woken = flag.0.load(std::sync::atomic::Ordering::Acquire);
            // A driver that is woken polls its wait again: it registers and parks, and ticks only
            // if the park fails. So a producer that wakes it must leave the park state notified.
            let asleep = slept
                && (!woken || {
                    host.waker.register(&waker);
                    let _held = host.seen.lock().unwrap();
                    host.park_state.park()
                });
            let seen = *host.seen.lock().unwrap();
            assert!(
                !asleep || seen == 2,
                "asleep, woken {woken}, and the last tick saw {seen} of 2 pushes"
            );
            assert!(
                !asleep || host.park_state.is_parked(),
                "asleep, and the park state does not say so"
            );
        });
    }

    #[test]
    fn loom_a_notifier_with_one_tick_strands_no_push() {
        model(1);
    }

    #[test]
    fn loom_a_notifier_with_two_ticks_strands_no_push() {
        model(2);
    }
}
