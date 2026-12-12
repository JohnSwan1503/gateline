//! Tokio task drivers for [`Scheduler`], enabled by the `tokio` feature.
//!
//! Runs the scheduler as a single cooperative Tokio task. Between ticks it waits on the pool's
//! waker slot and a single reusable [`Sleep`] when a timed deadline is pending. Each tick and
//! dispatched group consumes Tokio's cooperative budget so sustained bursts still yield to other
//! tasks on single-threaded runtimes.
//!
//! # Combining
//!
//! [`spawn_combining`] (used by [`Builder::spawn_tokio`](crate::Builder::spawn_tokio)) lets a
//! caller or releaser whose notification finds the scheduler parked run a bounded burst of
//! inline ticks on its own thread instead of waking the scheduler task:
//!
//! - Contended permits and flight handoffs settle in one task hop rather than round-tripping
//!   through the background scheduler task.
//! - Uncontended [`Pool::submit`] calls dispatch directly on the caller's thread without taking
//!   the scheduler lock, requiring `dispatch: Fn + Sync`.
//! - If an inline tick produces a deadline earlier than any currently armed timer, the
//!   background task wakes only to arm its [`Sleep`] without running a duplicate tick.
//! - If the scheduler is already running or notifications persist past the inline tick budget,
//!   control hands back to the background Tokio task.
//!
//! Note that Tokio's timer wheel has ~1 ms granularity, so sub-millisecond batch lingers or
//! timeouts resolve on the next timer wheel tick.

#[cfg(test)]
mod tests;

use std::{
    future::poll_fn,
    pin::pin,
    sync::{
        Arc,
        Mutex,
        PoisonError,
        atomic::{
            AtomicBool,
            Ordering,
        },
    },
    task::Poll,
    time::{
        Duration,
        Instant,
    },
};

use tokio::{
    task::{
        JoinError,
        JoinHandle,
        consume_budget,
    },
    time::Sleep,
};

use crate::{
    pool::Pool,
    scheduler::{
        Dispatch,
        Scheduler,
    },
    waker::SharedWaker,
};

/// The units of cooperative budget tokio gives a task each time it polls it.
const BUDGET: usize = 128;

/// The task's stop flag and the waker its notification wakes, under one `Arc`. Many wake it, each
/// producer whose notification finds the scheduler parked and the host's stop, at once if they
/// like: so a [`SharedWaker`], whose wakes take the waker out before they wake it, not the request
/// slots' [`UniqueWaker`](crate::waker::UniqueWaker), which wakes in place and is held while it
/// does.
struct Wake {
    stop: AtomicBool,
    waker: SharedWaker,
}

/// Held by the task: when it ends, however it ends (a stop, an abort, its runtime shutting down),
/// it takes its waker back out of the slot. The pool keeps what its notification calls, and that
/// keeps the slot, as long as the pool lives; a waker left in it would keep the finished task's
/// memory, and the runtime's handle, alive that long too.
struct Unregister<'a>(&'a SharedWaker);

impl Drop for Unregister<'_> {
    fn drop(&mut self) {
        // A wake under way takes it instead, and wakes nothing that still runs.
        drop(self.0.take());
    }
}

/// Handle to a scheduler task started by [`spawn`] or [`spawn_combining`].
///
/// Use [`Handle::stop`] and [`Handle::join`] for clean shutdown. Dropping the handle detaches
/// the task until the runtime shuts down.
pub struct Handle {
    wake: Arc<Wake>,
    task: JoinHandle<()>,
}

/// Spawns a Tokio task on the current runtime that drives `scheduler` until [`Handle::stop`] is
/// called.
///
/// `dispatch` runs exclusively inside the scheduler task (so `FnMut` is sufficient) and should
/// offload work quickly rather than blocking the task. Wires [`Pool::on_notify`] before spawning
/// so no notification is lost.
///
/// # Panics
///
/// Panics if called outside a Tokio runtime, or if the policy uses any timer (non-zero
/// `batch_linger`, finite `starvation_timeout`, or finite `drain_timeout`) on a runtime built
/// without `enable_time`.
pub fn spawn<Req, Res>(
    pool: Pool<Req, Res>,
    scheduler: Scheduler<Req, Res>,
    dispatch: impl FnMut(Dispatch) + Send + 'static,
) -> Handle
where
    Req: Send + 'static,
    Res: Send + 'static,
{
    let (wake, timer) = wire(&scheduler);
    let for_notify = Arc::clone(&wake);
    pool.hand_clock(Instant::now);
    pool.on_notify(move || wake_driver(&for_notify.waker));
    let access = Own {
        scheduler,
        dispatch,
        timers: TimerState::default(),
    };
    let task = tokio::spawn(serve(access, Arc::clone(&wake), timer));
    Handle { wake, task }
}

/// Spawns a Tokio task like [`spawn`], with flat combining so callers and releasers tick the
/// scheduler inline when it is parked; see [combining](self#combining).
///
/// Because `dispatch` may execute concurrently on any submitting or releasing thread as well as
/// on the scheduler task, it must be `Fn + Sync` and fast. Do not capture an owned [`Pool`]
/// handle inside `dispatch` if you expect the pool to be dropped later: the pool retains
/// `dispatch` for direct calls, creating a reference cycle. Use
/// [`Builder::spawn_tokio_combining_with`](crate::Builder::spawn_tokio_combining_with) (which
/// lends `&Pool` to the callback) or forward dispatches over a channel instead.
///
/// # Panics
///
/// Panics under the same conditions as [`spawn`].
pub fn spawn_combining<Req, Res>(
    pool: Pool<Req, Res>,
    scheduler: Scheduler<Req, Res>,
    dispatch: impl Fn(Dispatch) + Send + Sync + 'static,
) -> Handle
where
    Req: Send + 'static,
    Res: Send + 'static,
{
    let (wake, timer) = wire(&scheduler);
    let dispatch = Arc::new(dispatch);
    let for_ticks = Arc::clone(&dispatch);
    let access = Arc::new(Mutex::new(Some(Own {
        scheduler,
        dispatch: move |work| for_ticks(work),
        timers: TimerState::default(),
    })));
    let (for_notify, notifiers) = (Arc::clone(&wake), Arc::clone(&access));
    pool.hand_clock(Instant::now);
    pool.on_notify_as(move |_notifier| combine(&notifiers, &for_notify.waker, COMBINE));
    // A caller that forms its own dispatch dispatches it too, with no lock: the scheduler
    // has no part in it.
    pool.on_direct(move |work| dispatch(work));
    let task = tokio::spawn(serve(Shared(access), Arc::clone(&wake), timer));
    Handle { wake, task }
}

/// What both drivers start from: the stop flag and waker slot, and the one timer, if the
/// policy times anything. The timer is made now, so a runtime without one says so to whoever
/// spawns, while there is still someone to tell, and not by killing the task later with
/// requests in flight.
fn wire<Req, Res>(scheduler: &Scheduler<Req, Res>) -> (Arc<Wake>, Option<Sleep>) {
    let timer = scheduler
        .times_anything()
        .then(|| tokio::time::sleep(Duration::MAX));
    let wake = Arc::new(Wake {
        stop: AtomicBool::new(false),
        waker: SharedWaker::new(),
    });
    (wake, timer)
}

/// Wake the driver's task.
#[inline]
fn wake_driver(waker: &SharedWaker) {
    #[cfg(gateline_probe)]
    crate::probe::driver_woken();
    waker.wake();
}

/// The most ticks a notifier runs before it hands back to the task, so a caller is kept from
/// its own work for a bounded time however fast others push.
const COMBINE: usize = 4;

/// Timer deadlines shared between the task and combiners under the scheduler lock.
#[derive(Default)]
struct TimerState {
    /// Deadline the task's [`Sleep`] is currently armed and polling for while parked, if any.
    armed: Option<Instant>,
    /// Deadline returned by the most recent tick (task or combiner), if any.
    wanted: Option<Instant>,
}

/// A notification found the scheduler parked, so this thread owns its wake, and spends it here: it
/// ticks in the task's place. After a tick it parks the scheduler again, as the task would have,
/// and if that holds, the task sleeps on and the next notification to find the scheduler parked
/// does the same. If the park fails, a notification came during the tick, and it ticks again.
///
/// It hands back to the task, by waking it, in three cases:
/// - The task (or a departing combiner) holds the lock: this notification found the scheduler
///   parked and owes the wake.
/// - The parked tick named a deadline earlier than any deadline the task's timer is already
///   armed for: `wanted` is recorded under the lock and the task is woken without notifying the
///   scheduler, so the task arms its [`Sleep`] in place without running a duplicate tick.
/// - The tick budget `limit` is spent while notifications keep arriving: the scheduler is
///   notified again before waking the task so the task ticks and takes over.
///
/// Once the task has ended there is no scheduler to tick with, and nobody to wake.
fn combine<Req, Res, D>(
    access: &Mutex<Option<Own<Req, Res, D>>>,
    waker: &SharedWaker,
    limit: usize,
) where
    D: FnMut(Dispatch),
{
    let Ok(mut held) = access.try_lock() else {
        probe!(CombineBusy);
        wake_driver(waker);
        return;
    };
    let Some(Own {
        scheduler,
        dispatch,
        timers,
    }) = &mut *held
    else {
        return;
    };
    for _ in 0..limit {
        probe!(TickCaller);
        let tick = scheduler.tick(Instant::now, dispatch);
        timers.wanted = tick.wake_at;
        if scheduler.try_park() {
            let need_timer = match tick.wake_at {
                Some(deadline) => !timers.armed.is_some_and(|armed| armed <= deadline),
                None => false,
            };
            drop(held);
            if need_timer {
                wake_driver(waker);
            }
            return;
        }
    }
    scheduler.notify();
    drop(held);
    wake_driver(waker);
}

/// The scheduler, its dispatch, and the timer state: what a tick needs.
struct Own<Req, Res, D> {
    scheduler: Scheduler<Req, Res>,
    dispatch: D,
    timers: TimerState,
}

/// The same behind a lock, for a driver whose notifiers may tick. Held by the task, which
/// empties it as it ends.
struct Shared<Req, Res, D>(Arc<Mutex<Option<Own<Req, Res, D>>>>);

impl<Req, Res, D> Drop for Shared<Req, Res, D> {
    /// The pool keeps what its notification calls as long as it lives, that keeps this lock, and
    /// the scheduler behind the lock keeps the pool: left there, neither would ever be freed, nor
    /// anything a request still held. So the task takes the scheduler out when it ends, however it
    /// ends, as it takes its waker out of the slot. A notifier that comes after finds nothing to
    /// tick with.
    fn drop(&mut self) {
        // Whatever state a tick that panicked left it in: it is dropped, not ticked with.
        let own = self.0.lock().unwrap_or_else(PoisonError::into_inner).take();
        drop(own);
    }
}

/// Where the task finds its scheduler: its own, or one it shares with notifiers. The task's loop
/// is the same either way, and the one that shares nothing takes no lock.
trait SchedulerAccess<Req, Res> {
    fn with<R>(
        &mut self,
        turn: impl FnOnce(&mut Scheduler<Req, Res>, &mut dyn FnMut(Dispatch), &mut TimerState) -> R,
    ) -> R;
}

impl<Req, Res, D: FnMut(Dispatch)> SchedulerAccess<Req, Res> for Own<Req, Res, D> {
    #[inline]
    fn with<R>(
        &mut self,
        turn: impl FnOnce(&mut Scheduler<Req, Res>, &mut dyn FnMut(Dispatch), &mut TimerState) -> R,
    ) -> R {
        turn(&mut self.scheduler, &mut self.dispatch, &mut self.timers)
    }
}

impl<Req, Res, D: FnMut(Dispatch)> SchedulerAccess<Req, Res> for Shared<Req, Res, D> {
    /// A tick that panicked under the lock left the scheduler half way through one, which no
    /// later tick repairs; see [`Scheduler::tick`]. So the poison is passed on, and ends the
    /// task.
    #[inline]
    fn with<R>(
        &mut self,
        turn: impl FnOnce(&mut Scheduler<Req, Res>, &mut dyn FnMut(Dispatch), &mut TimerState) -> R,
    ) -> R {
        let mut held = self.0.lock().expect("a tick panicked on another thread");
        let Own {
            scheduler,
            dispatch,
            timers,
        } = held.as_mut().expect("the task's, until it ends");
        turn(scheduler, dispatch, timers)
    }
}

/// What the task should do after locking the scheduler inside `poll_fn`.
enum Park {
    Tick,
    SleepForever,
    SleepUntil(Instant),
}

/// The loop. A tick, then a wait if no notification came during it, until a tick after `stop` sends
/// nothing. The tick reads the clock only if it has something timed to decide.
///
/// The wait registers the task's waker before it parks the scheduler, and looks at the stop flag
/// between the two. A producer whose notification finds the scheduler parked finds it parked after
/// the waker was in, so its wake finds the waker, or crosses the registration and has the
/// registrar wake itself; a notification before the park makes the park fail and the task tick
/// again. A stop stores its flag, then wakes, so the wait either sees the flag or is woken.
async fn serve<Req, Res>(
    mut access: impl SchedulerAccess<Req, Res>,
    wake: Arc<Wake>,
    timer: Option<Sleep>,
) {
    let _unregister = Unregister(&wake.waker);
    let mut timer = pin!(timer);
    // The deadline `timer` is currently reset to (not yet elapsed), so it is reset only when
    // the target deadline moves.
    let mut timer_deadline: Option<Instant> = None;
    loop {
        let (spent, notified, stopped) = access.with(|scheduler, dispatch, timers| {
            // While ticking, `timer` is not being polled.
            timers.armed = None;
            let mut spent = 0usize;
            loop {
                probe!(TickDriver);
                let tick = scheduler.tick(Instant::now, dispatch);
                timers.wanted = tick.wake_at;
                if wake.stop.load(Ordering::Acquire) && tick.dispatched == 0 {
                    return (spent, false, true);
                }
                spent += 1 + tick.dispatched;
                let notified = scheduler.notified();
                if !notified || spent >= BUDGET {
                    return (spent, notified, false);
                }
            }
        });
        if stopped {
            return;
        }
        // A unit of the task's budget for each tick and each group sent: a task that keeps
        // finding work yields when its budget runs out. Charged a budget's worth at most per
        // batch, so even a burst that sent thousands yields once.
        for _ in 0..spent.min(BUDGET) {
            consume_budget().await;
        }
        if notified {
            // Notified during the tick (or budget exhausted while notified): tick again, with
            // no need to register or park first.
            continue;
        }
        poll_fn(|cx| {
            wake.waker.register(cx.waker());
            if wake.stop.load(Ordering::Acquire) {
                return Poll::Ready(());
            }
            let park = access.with(|scheduler, _, timers| {
                if !scheduler.try_park() {
                    timers.armed = None;
                    return Park::Tick;
                }
                debug_assert!(
                    timers.wanted.is_none() || timer.is_some(),
                    "a deadline from a policy that times nothing"
                );
                match timers.wanted {
                    None => {
                        timers.armed = None;
                        Park::SleepForever
                    }
                    Some(wanted) => {
                        let deadline = match timers.armed {
                            Some(armed) if armed <= wanted => armed,
                            _ => {
                                timers.armed = Some(wanted);
                                wanted
                            }
                        };
                        Park::SleepUntil(deadline)
                    }
                }
            });
            match park {
                Park::Tick => Poll::Ready(()),
                Park::SleepForever => Poll::Pending,
                Park::SleepUntil(deadline) => match timer.as_mut().as_pin_mut() {
                    Some(mut sleep) => {
                        if timer_deadline != Some(deadline) {
                            sleep.as_mut().reset(deadline.into());
                            timer_deadline = Some(deadline);
                        }
                        match sleep.poll(cx) {
                            Poll::Ready(()) => {
                                timer_deadline = None;
                                Poll::Ready(())
                            }
                            Poll::Pending => Poll::Pending,
                        }
                    }
                    None => Poll::Pending,
                },
            }
        })
        .await;
        #[cfg(gateline_probe)]
        crate::probe::driver_resumed();
    }
}

impl Handle {
    /// Signals the scheduler task to exit once the next tick dispatches no further work.
    ///
    /// Safe to call from any thread. Requests still waiting remain queued until the pool is
    /// dropped.
    pub fn stop(&self) {
        self.wake.stop.store(true, Ordering::Release);
        self.wake.waker.wake();
    }

    /// Waits for the scheduler task to finish. Call [`Handle::stop`] first.
    pub async fn join(self) -> Result<(), JoinError> {
        self.task.await
    }
}
