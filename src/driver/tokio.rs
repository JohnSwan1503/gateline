//! The tokio driver: the scheduler as one task on the runtime.
//!
//! The task does what the thread driver does, with the sleep swapped out. Between passes it
//! waits on the pool's own waker slot, a `SharedWaker`: it registers its waker, then parks
//! the bell, so the producer whose ring finds the bell parked wakes it, a `fetch_or` and a
//! `fetch_and` and the waker's wake, from any thread, so callers on plain threads and runners
//! on other runtimes wake it just the same. When the scheduler has something timed to do it
//! waits on one reusable [`Sleep`] as well. The task never blocks and never performs a trip:
//! the dispatch closure runs inside it, and should hand the departure on (a channel send,
//! `tokio::spawn`) and return.
//!
//! It is a good citizen of the runtime. Each pass spends a unit of the task's cooperative
//! budget, and so does each trip it sends, so a task that keeps finding work, as under a
//! flood from other threads, yields to the runtime after its budget as tokio's own resources
//! do, and a current-thread runtime's other tasks still run. A pass is bounded too; see
//! [`Scheduler::pass`].
//!
//! Tokio's timer ticks once a millisecond, and a deadline resolves to the tick after it. So a
//! batch hold or a patience under a millisecond lands on the next tick, up to a millisecond
//! late. If that matters, the `tokio-hrtime` crate's sleep can stand in for [`Sleep`]; the
//! loop does not care what it awaits.

#[cfg(test)]
mod tests;

use std::{
    future::poll_fn,
    pin::pin,
    sync::{
        Arc,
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
        Departure,
        Scheduler,
    },
    waker::SharedWaker,
};

/// The units of cooperative budget tokio gives a task each time it polls it.
const BUDGET: usize = 128;

/// The task's stop flag and the waker its ring wakes, under one `Arc`. Many wake it, each
/// producer whose ring finds the bell parked and the host's stop, at once if they like: so a
/// [`SharedWaker`], whose wakes take the waker out before they wake it, not the request
/// slots' [`AtomicWaker`](crate::waker::AtomicWaker), which wakes in place and asks one
/// finisher at a time.
struct Wake {
    stop: AtomicBool,
    waker: SharedWaker,
}

/// Held by the task: when it ends, however it ends (a stop, an abort, its runtime shutting
/// down), it takes its waker back out of the slot. The pool keeps the ring, and the ring keeps
/// the slot, as long as the pool lives; a waker left in it would keep the finished task's
/// memory, and the runtime's handle, alive that long too.
struct Unregister<'a>(&'a SharedWaker);

impl Drop for Unregister<'_> {
    fn drop(&mut self) {
        // A wake under way takes it instead, and wakes nothing that still runs.
        drop(self.0.take());
    }
}

/// ## Handle
///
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
/// The task passes, then waits if the scheduler says it may: for the next ring, or for the
/// deadline the pass named, whichever comes first. The pool's ring is wired before the task
/// exists, so no ring is lost. Keep a clone of `pool` to submit with; this one is only used to
/// wire the ring.
///
/// ## Panics
///
/// Here and now, rather than at the first deadline, if the scheduler's policy times anything
/// (a batch hold, deferred work's patience, the fence's: every policy but one with no hold and
/// both patiences `Duration::MAX`) and the runtime has no timer: build it with `enable_time`.
pub fn spawn<P, A>(
    pool: Pool<P, A>,
    scheduler: Scheduler<P, A>,
    dispatch: impl FnMut(Departure) + Send + 'static,
) -> Handle
where
    P: Send + 'static,
    A: Send + 'static,
{
    // Made now, so a runtime without a timer says so to whoever spawns, while there is still
    // someone to tell, and not by killing the task later with requests in flight.
    let timer = scheduler
        .times_anything()
        .then(|| tokio::time::sleep(Duration::MAX));
    let wake = Arc::new(Wake {
        stop: AtomicBool::new(false),
        waker: SharedWaker::new(),
    });
    let ring = Arc::clone(&wake);
    pool.on_ring(move || ring.waker.wake());
    let host = Arc::new(std::sync::Mutex::new(Host {
        scheduler,
        dispatch: Box::new(dispatch),
    }));
    if crate::pool::fc_budget() != 0 {
        // MEASUREMENT PROTOTYPE: ringers try the scheduler's lock and pass themselves.
        let shared_host = Arc::clone(&host);
        pool.on_combine(move |repark| {
            let Ok(mut held) = shared_host.try_lock() else {
                return (false, false, false);
            };
            let Host {
                scheduler,
                dispatch,
            } = &mut *held;
            let passed = scheduler.pass(Instant::now, &mut **dispatch);
            let timed = passed.next.is_some();
            // A pass with a deadline is the driver's to follow, since it holds the timer.
            let reparked = repark && !timed && scheduler.park();
            (true, timed, reparked)
        });
    }
    let task = tokio::spawn(serve(host, Arc::clone(&wake), timer));
    Handle { wake, task }
}

/// The scheduler and its dispatch, behind a lock so that a ringer may pass in the task's
/// place; see `fc_budget`.
struct Host<P, A> {
    scheduler: Scheduler<P, A>,
    dispatch: Box<dyn FnMut(Departure) + Send>,
}

/// The loop. A pass, then a wait if nothing rang during it, until a pass after `stop` sends
/// nothing. The pass reads the clock only if it has something timed to decide.
///
/// The wait registers the task's waker before it parks the bell, and looks at the stop flag
/// between the two. A producer whose ring finds the bell parked parked it after the waker was
/// in, so its wake finds the waker, or crosses the registration and has the registrar wake
/// itself; a ring before the park makes the park fail and the task pass again. A stop stores
/// its flag, then wakes, so the wait either sees the flag or is woken.
async fn serve<P, A>(
    host: Arc<std::sync::Mutex<Host<P, A>>>,
    wake: Arc<Wake>,
    timer: Option<Sleep>,
) {
    let _unregister = Unregister(&wake.waker);
    let mut timer = pin!(timer);
    // The deadline the timer is set to, so it is reset only when the deadline moves.
    let mut armed: Option<Instant> = None;
    loop {
        let (passed, rung) = {
            let mut held = host.lock().unwrap();
            let Host {
                scheduler,
                dispatch,
            } = &mut *held;
            let passed = scheduler.pass(Instant::now, &mut **dispatch);
            (passed, scheduler.rung())
        };
        if wake.stop.load(Ordering::Acquire) && passed.departed == 0 {
            return;
        }
        // A unit of the task's budget for the pass and one for each trip sent: a task that
        // keeps finding work yields when its budget runs out. A pass is charged a budget's
        // worth at most, so even a pass that sent thousands yields once, not once a hundred.
        for _ in 0..=passed.departed.min(BUDGET) {
            consume_budget().await;
        }
        if rung {
            // Rung during the pass, by a caller or by a runner's complete: pass again, with
            // no need to register or park first.
            continue;
        }
        debug_assert!(
            passed.next.is_none() || timer.is_some(),
            "a deadline from a policy that times nothing"
        );
        poll_fn(|cx| {
            wake.waker.register(cx.waker());
            if wake.stop.load(Ordering::Acquire) || !host.lock().unwrap().scheduler.park() {
                return Poll::Ready(());
            }
            match (passed.next, timer.as_mut().as_pin_mut()) {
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
    }
}

impl Handle {
    /// Ask the task to stop. It returns at the end of the first pass after this that sends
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
