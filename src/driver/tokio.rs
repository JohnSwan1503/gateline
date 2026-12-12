//! The tokio driver: the scheduler as one task on the runtime.
//!
//! The task does what the thread driver does, with the sleep swapped out. Between ticks it waits
//! on the pool's own waker slot, a `SharedWaker`: it registers its waker, then parks the
//! scheduler, so the producer whose notification finds the scheduler parked wakes it, a `fetch_or`
//! and a `fetch_and` and the waker's wake, from any thread, so callers on plain threads and
//! runners on other runtimes wake it just the same. When the scheduler has something timed to do
//! it waits on one reusable [`Sleep`] as well. The task never blocks and never performs a group:
//! the dispatch closure runs inside it, and should hand the dispatch on (a channel send,
//! `tokio::spawn`) and return.
//!
//! It is a good citizen of the runtime. Each tick spends a unit of the task's cooperative
//! budget, and so does each group it sends, so a task that keeps finding work, as under a
//! flood from other threads, yields to the runtime after its budget as tokio's own resources
//! do, and a current-thread runtime's other tasks still run. A tick is bounded too; see
//! [`Scheduler::tick`].
//!
//! ## Combining
//!
//! [`spawn_combining`] lets the caller whose notification finds the scheduler asleep do the
//! scheduler's work itself, there and then, rather than wake the task and wait for it: a tick
//! or a few on the caller's own thread, after which it puts the scheduler back to sleep and
//! carries on. A request that would have cost a wake of the task and a wake back costs neither.
//! Only that one notification does it. While the task is awake nobody else ticks, so under load the
//! scheduler is one task, as it is without combining, and nobody queues for it.
//!
//! Under it a submission that leaves nothing to decide makes no tick at all: with room, and
//! nothing waiting at its priority or above, its caller takes the slot and calls the dispatch
//! closure itself, whoever else is calling it; see [`Pool::submit`]. So the closure is one any
//! number of threads may call at once, `Fn` and `Sync`, and takes no lock of the driver's.
//! The runner that completes such a submission finishes its request, which otherwise only the
//! scheduler does, so a request index has finishers on different threads, one after another.
//! One that finds the last still waking the caller of the same index waits for nobody: it
//! leaves word for that one to wake again, and goes; see `UniqueWaker`.
//!
//! And only a caller that would wait anyway: one that submits, follows, promotes, queues for a
//! permit or enters, and a runner that completes a group and returns. A caller with work of its
//! own to get on with, one giving a permit back or finishing a group it led, wakes the task and
//! goes: dropping a permit never runs anybody else's tick.
//!
//! Tokio's timer ticks once a millisecond, and a deadline resolves to the tick after it. So a
//! batch linger or a starvation timeout under a millisecond lands on the next tick, up to a
//! millisecond late. If that matters, the `tokio-hrtime` crate's sleep can stand in for [`Sleep`];
//! the loop does not care what it awaits.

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

/// The scheduler task, from outside. [`stop`] asks it to finish; [`join`] waits for it.
///
/// [`stop`]: Handle::stop
/// [`join`]: Handle::join
pub struct Handle {
    wake: Arc<Wake>,
    task: JoinHandle<()>,
}

/// Spawn a task on the current runtime that drives `scheduler` until told to
/// [`stop`](Handle::stop). Call it from inside the runtime, as `tokio::spawn` requires.
///
/// The task ticks, then waits if the scheduler says it may: for the next notification, or for the
/// deadline the tick named, whichever comes first. The pool's notification is wired before the
/// task exists, so no notification is lost. Keep a clone of `pool` to submit with; this one is
/// only used to wire the notification.
///
/// `dispatch` runs in the task, and nowhere else.
///
/// ## Panics
///
/// Here and now, rather than at the first deadline, if the scheduler's policy times anything (a
/// batch linger, background work's starvation timeout, the drain timeout: every policy but one
/// with no linger and both timeouts `Duration::MAX`) and the runtime has no timer: build it with
/// `enable_time`.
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

/// As [`spawn`], and the caller whose notification finds the scheduler asleep ticks in its place;
/// see [combining](self#combining).
///
/// So `dispatch` runs in the task, or on a thread that submits or completes a group, and on
/// several of them at once: a caller whose submission leaves nothing to decide calls it with
/// no tick and no lock, while others do the same and while a tick calls it too. That is why
/// it is `Fn` and `Sync`, where [`spawn`] takes any `FnMut`: what it keeps between calls it
/// keeps as anything shared between threads is kept. A [`Dispatch`] handed over by its own
/// caller names no group. If the closure needs the runtime, to spawn a runner say, every
/// thread that submits must be inside it; and whatever it does, a caller waits for. If it
/// panics on a caller's thread, the panic unwinds through that caller's [`Pool::submit`] and
/// leaves the scheduler as it was, but the dispatch is not taken back: unless the closure
/// passed it on first, its slot stays taken.
///
/// With callers that run their own work, [`Pool::acquire`] and [`Pool::enter`], it is never
/// called at all, and this is the driver to use.
///
/// The pool keeps `dispatch` for as long as the pool lives, since a caller may call it at any
/// time. So a `dispatch` that owns a handle to the pool, as one that responds and completes
/// there and then does, keeps the pool that keeps it: neither is freed when the last handle
/// outside it goes, nor anything a request still held. A pool that lasts as long as its
/// process loses nothing by that. For one that is made and dropped again, make it with
/// [`Builder::spawn_tokio_combining_with`](crate::Builder::spawn_tokio_combining_with), whose
/// `dispatch` is lent the pool and owns no handle; or have `dispatch` send each dispatch to a
/// runner that owns the handle, over a channel say, and end the runner with the pool; or use
/// [`spawn`], whose task owns its dispatch and drops it as it ends.
///
/// A tick a caller runs spends none of the task's cooperative budget, and the task may wait
/// for a caller to finish a tick, a few at most, before its own. When the task ends it takes
/// the scheduler with it, and no caller ticks after that.
///
/// ## Panics
///
/// As [`spawn`].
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
    /// Ask the task to stop. It returns at the end of the first tick after this that sends
    /// nothing. Requests still waiting stay waiting. One store and one wake; call it from
    /// anywhere.
    pub fn stop(&self) {
        self.wake.stop.store(true, Ordering::Release);
        self.wake.waker.wake();
    }

    /// Wait for the task to return. Call [`stop`](Handle::stop) first, or this waits as long
    /// as callers keep it busy and forever after.
    pub async fn join(self) -> Result<(), JoinError> {
        self.task.await
    }
}
