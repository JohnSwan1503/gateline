//! Counters for the cost study, compiled in only under `--cfg gateline_probe`: what the scheduler
//! and the drivers did, per thread, so counting moves no shared line. Not an API.

use std::{
    cell::Cell,
    sync::{
        Mutex,
        atomic::{
            AtomicU64,
            AtomicUsize,
            Ordering::Relaxed,
        },
    },
};

/// The events counted.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(usize)]
#[allow(missing_docs)]
pub enum Event {
    /// A `Scheduler::tick`.
    Tick,
    /// A tick that retired, attached and sent nothing.
    TickIdle,
    /// A tick made by the driver's own task or thread.
    TickDriver,
    /// A tick made by a caller in the driver's place.
    TickCaller,
    Retired,
    Attached,
    Dispatched,
    Notify,
    /// A notification that found the scheduler parked.
    NotifyParked,
    /// A wake of the driver's task.
    DriverWake,
    /// A wake of the driver's task that was polled on another thread.
    DriverWakeCrossed,
    /// The driver's task resumed from its wait.
    DriverResumed,
    /// A caller's waker woken by the scheduler: a finish.
    WakeFinish,
    /// A caller's waker woken by the scheduler: a grant.
    WakeGrant,
    AcquireFast,
    AcquireQueued,
    /// A caller found the scheduler's lock taken, and woke the task instead.
    CombineBusy,
    /// A request decided on its caller's own thread, with no tick.
    Direct,
    /// A dispatch its caller formed, given a group by the scheduler: for an explicit follower of
    /// it, or as a flight lost after somebody joined.
    Adopted,
    /// A request that joined its key's flight on its caller's own thread, with no tick.
    Joined,
}

/// How many events there are.
pub const EVENTS: usize = 20;

/// Their names, by index.
pub const NAMES: [&str; EVENTS] = [
    "tick",
    "tick_idle",
    "tick_driver",
    "tick_caller",
    "retired",
    "attached",
    "dispatched",
    "notify",
    "notify_parked",
    "driver_wake",
    "driver_wake_crossed",
    "driver_resumed",
    "wake_finish",
    "wake_grant",
    "acquire_fast",
    "acquire_queued",
    "combine_busy",
    "direct",
    "adopted",
    "joined",
];

#[repr(align(128))]
struct Local([AtomicU64; EVENTS]);

static ALL: Mutex<Vec<&'static Local>> = Mutex::new(Vec::new());
static NEXT: AtomicUsize = AtomicUsize::new(1);
/// The thread that last woke the driver's task.
static DRIVER_WAKER: AtomicUsize = AtomicUsize::new(0);

thread_local! {
    static LOCAL: &'static Local = {
        let local: &'static Local =
            Box::leak(Box::new(Local(std::array::from_fn(|_| AtomicU64::new(0)))));
        ALL.lock().unwrap().push(local);
        local
    };
    static ORDINAL: Cell<usize> = const { Cell::new(0) };
}

/// Count one `event` on this thread.
#[inline]
pub fn count(event: Event) {
    let _ = LOCAL.try_with(|local| {
        let cell = &local.0[event as usize];
        cell.store(cell.load(Relaxed) + 1, Relaxed);
    });
}

/// This thread's count of `event`.
pub fn local(event: Event) -> u64 {
    LOCAL
        .try_with(|local| local.0[event as usize].load(Relaxed))
        .unwrap_or(0)
}

/// Every thread's counts, summed.
pub fn snapshot() -> [u64; EVENTS] {
    let mut sum = [0; EVENTS];
    for local in ALL.lock().unwrap().iter() {
        for (total, cell) in sum.iter_mut().zip(&local.0) {
            *total += cell.load(Relaxed);
        }
    }
    sum
}

/// A small number for this thread, never zero.
#[inline]
pub fn thread() -> usize {
    ORDINAL.with(|ordinal| {
        let mut n = ordinal.get();
        if n == 0 {
            n = NEXT.fetch_add(1, Relaxed);
            ordinal.set(n);
        }
        n
    })
}

/// This thread wakes the driver's task.
pub fn driver_woken() {
    count(Event::DriverWake);
    DRIVER_WAKER.store(thread(), Relaxed);
}

/// The driver's task resumed on this thread.
pub fn driver_resumed() {
    count(Event::DriverResumed);
    let waker = DRIVER_WAKER.swap(0, Relaxed);
    if waker != 0 && waker != thread() {
        count(Event::DriverWakeCrossed);
    }
}
