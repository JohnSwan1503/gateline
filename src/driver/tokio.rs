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

#[cfg(all(test, not(loom)))]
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
    pool::{
        Notifier,
        Pool,
    },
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
#[must_use = "the handle is what stops the scheduler: dropped, the scheduler runs on"]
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
    })));
    let (for_notify, notifiers) = (Arc::clone(&wake), Arc::clone(&access));
    pool.hand_clock(Instant::now);
    pool.on_notify_as(move |notifier| match notifier {
        Notifier::Waits => combine(&notifiers, &for_notify.waker),
        // It has work of its own to get on with: the task's wake is cheaper to it than a tick.
        Notifier::RunsOn => wake_driver(&for_notify.waker),
    });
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

/// A notification found the scheduler parked, so this thread owns its wake, and spends it here: it
/// ticks in the task's place. After a tick it parks the scheduler again, as the task would have,
/// and if that holds, the task sleeps on and the next notification to find the scheduler parked
/// does the same. If the park fails, a notification came during the tick, and it ticks again.
///
/// It hands back to the task, by waking it, in three cases. The task holds the lock: it is on its
/// way to sleep or already up, and either way this notification found the scheduler parked and
/// owes the wake. A tick named a deadline: the task holds the timer. Or the ticks are spent. In
/// the last two the ticks here have looked at the park state, so the scheduler is notified again
/// first: a task woken to an idle park state would park at once and not tick.
///
/// And a tick that panics here, by its dispatch, wakes the task as it unwinds
/// ([`WakeIfUnwound`]): the scheduler is the task's to drop, and the pool closes when it does.
///
/// Once the task has ended there is no scheduler to tick with, and nobody to wake.
fn combine<Req, Res, D>(access: &Mutex<Option<Own<Req, Res, D>>>, waker: &SharedWaker)
where
    D: FnMut(Dispatch),
{
    // Before the lock, so that it goes after it: the task finds the lock poisoned.
    let _unwound = WakeIfUnwound(waker);
    let Ok(mut held) = access.try_lock() else {
        probe!(CombineBusy);
        wake_driver(waker);
        return;
    };
    let Some(Own {
        scheduler,
        dispatch,
    }) = &mut *held
    else {
        return;
    };
    for _ in 0..COMBINE {
        probe!(TickCaller);
        if scheduler.tick(Instant::now, dispatch).wake_at.is_some() {
            break;
        }
        if scheduler.try_park() {
            return;
        }
    }
    scheduler.notify();
    drop(held);
    wake_driver(waker);
}

/// The scheduler and its dispatch: what a tick needs.
/// Wakes the task if a caller's tick unwinds, by a dispatch that panicked. The scheduler is
/// left as one that is in a tick, so no later notification would wake the task, which may
/// be asleep; and the scheduler is the task's to drop, which is what closes the pool. Woken,
/// the task finds the lock poisoned and ends, as [`Shared`]'s `with` says.
struct WakeIfUnwound<'a>(&'a SharedWaker);

impl Drop for WakeIfUnwound<'_> {
    #[inline]
    fn drop(&mut self) {
        if std::thread::panicking() {
            self.0.wake();
        }
    }
}

struct Own<Req, Res, D> {
    scheduler: Scheduler<Req, Res>,
    dispatch: D,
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
        turn: impl FnOnce(&mut Scheduler<Req, Res>, &mut dyn FnMut(Dispatch)) -> R,
    ) -> R;
}

impl<Req, Res, D: FnMut(Dispatch)> SchedulerAccess<Req, Res> for Own<Req, Res, D> {
    #[inline]
    fn with<R>(
        &mut self,
        turn: impl FnOnce(&mut Scheduler<Req, Res>, &mut dyn FnMut(Dispatch)) -> R,
    ) -> R {
        turn(&mut self.scheduler, &mut self.dispatch)
    }
}

impl<Req, Res, D: FnMut(Dispatch)> SchedulerAccess<Req, Res> for Shared<Req, Res, D> {
    /// A tick that panicked under the lock left the scheduler half way through one, which no
    /// later tick repairs; see [`Scheduler::tick`]. So the poison is passed on, and ends the
    /// task.
    #[inline]
    fn with<R>(
        &mut self,
        turn: impl FnOnce(&mut Scheduler<Req, Res>, &mut dyn FnMut(Dispatch)) -> R,
    ) -> R {
        let mut held = self.0.lock().expect("a tick panicked on another thread");
        let Own {
            scheduler,
            dispatch,
        } = held.as_mut().expect("the task's, until it ends");
        turn(scheduler, dispatch)
    }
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
    // The deadline the timer is set to, so it is reset only when the deadline moves.
    let mut armed: Option<Instant> = None;
    loop {
        let (tick, notified) = access.with(|scheduler, dispatch| {
            probe!(TickDriver);
            let tick = scheduler.tick(Instant::now, dispatch);
            (tick, scheduler.notified())
        });
        if wake.stop.load(Ordering::Acquire) && tick.dispatched == 0 {
            return;
        }
        // A unit of the task's budget for the tick and one for each group sent: a task that
        // keeps finding work yields when its budget runs out. A tick is charged a budget's
        // worth at most, so even a tick that sent thousands yields once, not once a hundred.
        for _ in 0..=tick.dispatched.min(BUDGET) {
            consume_budget().await;
        }
        if notified {
            // Notified during the tick, by a caller or by a runner's complete: tick again, with
            // no need to register or park first.
            continue;
        }
        debug_assert!(
            tick.wake_at.is_none() || timer.is_some(),
            "a deadline from a policy that times nothing"
        );
        poll_fn(|cx| {
            wake.waker.register(cx.waker());
            if wake.stop.load(Ordering::Acquire)
                || !access.with(|scheduler, _| scheduler.try_park())
            {
                return Poll::Ready(());
            }
            match (tick.wake_at, timer.as_mut().as_pin_mut()) {
                (Some(deadline), Some(mut sleep)) => {
                    if armed != Some(deadline) {
                        sleep.as_mut().reset(deadline.into());
                        armed = Some(deadline);
                    }
                    sleep.poll(cx)
                }
                _ => Poll::Pending,
            }
        })
        .await;
        #[cfg(gateline_probe)]
        crate::probe::driver_resumed();
    }
}

impl Handle {
    /// Ask the task to stop. It returns at the end of the first tick after this that sends
    /// nothing, and the scheduler goes with it, which closes the pool: requests still waiting
    /// are told so, and so is whoever asks after, [`Error::Closed`](crate::Error::Closed);
    /// what holds a slot keeps it, and ends as ever. See [`Scheduler`]. One store and one
    /// wake; call it from anywhere.
    ///
    /// A task that never hears this, because its runtime shut down first, closes the pool
    /// as it is dropped.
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
