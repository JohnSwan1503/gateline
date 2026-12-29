//! The pool: what callers hold, what runners call back, and what the scheduler shares with
//! them.
//!
//! A caller [`submit`]s a payload and gets a [`Ticket`]. That is one slab claim, a few relaxed
//! stores, one handoff, one push and one notification, and no reference count and no clock:
//! wait-free. A request that finds no room while the scheduler sleeps notifies nobody: it marks its
//! rank, and whoever gives back a slot that rank may take notifies the scheduler for it; see
//! `submit`. The scheduler thread forms groups and takes slots, and hands each group to a runner as
//! a [`Dispatch`]. Under a driver that lets a caller call its dispatch, a submission that shares
//! nothing and finds room, with nothing waiting at its priority or above, skips the push and the
//! tick: its caller takes the slot and hands the dispatch over itself; see `submit`. The runner
//! walks its [`members`], takes each one's [`payload`], performs the group, [`respond`]s to each,
//! and calls [`complete`], which finishes and wakes the members it was sent with, gives the slot
//! back and puts the group where the scheduler retires it, and notifies the scheduler only if
//! something waits for the slot: wait-free too. The caller polls the ticket, which registers a
//! waker and reads the word, until it reads done or rejected, and gets its response as a
//! [`Response`]: a reference into the cell, which stays put. A follower reads its leader's cell the
//! same way, so a response is never copied and `Res` need not be `Clone`; it must be `Sync`, since
//! readers on different threads hold a reference to it each, at once. Dropping a ticket
//! cancels what is not finished. Every ticket and every response is a reader of the cell it
//! reads, counted on the request, and whoever is last out of a finished request empties its
//! cells and frees its index; see [`readers`](crate::readers). The last reader out of a
//! finished request leaves with one load rather than a `fetch_sub`, since nobody can add once it
//! is alone, and a ticket that has seen its request finished has nothing left to cancel.
//!
//! A ticket's waker stays registered across its polls, and whoever finishes the request wakes
//! it in place, by reference, so a ticket polled again by the same task registers nothing, and
//! the finish takes no reference to the task. Whoever frees the index takes the waker out and
//! drops it.
//!
//! The payload and response cells are [`Handoff`]s, one of each per request index, kept with the
//! request's node on a cache line of its own. Nobody waits on them: the request word says
//! whose turn it is.
//!
//! [`Dispatch`]: crate::Dispatch
//! [`Handoff`]: crate::handoff::Handoff
//!
//! [`submit`]: Pool::submit
//! [`members`]: Pool::members
//! [`payload`]: Pool::payload
//! [`respond`]: Pool::respond
//! [`complete`]: Pool::complete
//!
//! ```
//! use std::{
//!     task::{
//!         Context,
//!         Poll,
//!         Waker,
//!     },
//!     time::Instant,
//! };
//!
//! use gateline::{
//!     Outcome,
//!     Policy,
//!     Pool,
//!     Submission,
//!     profile::Profile,
//! };
//!
//! let (pool, mut scheduler) = Pool::<&str, u32>::new(4, 64, Policy::for_slots(4));
//!
//! // Two callers submit identical reads; the second follows the first.
//! let mut a = pool.submit(Submission::new(Profile::read(), "row 7").with_key(7));
//! let mut b = pool.submit(Submission::new(Profile::read(), "row 7").with_key(7));
//!
//! // The scheduler's tick attaches both to one group and sends it.
//! let mut dispatches = Vec::new();
//! scheduler.tick(Instant::now(), &mut |dispatch| dispatches.push(dispatch));
//! assert_eq!(dispatches.len(), 1);
//! let members: Vec<u16> = pool.members(&dispatches[0]).collect();
//! assert_eq!(members, [a.index(), b.index()]);
//!
//! // The runner takes the leader's payload, performs the group, responds, and says so.
//! let leader = dispatches[0].leader;
//! assert_eq!(pool.payload(leader), Some("row 7"));
//! assert_eq!(pool.respond(leader, 42), Ok(()));
//! pool.complete(&dispatches[0]);
//!
//! // The next tick finishes both callers; the follower reads the leader's response in place.
//! scheduler.tick(Instant::now(), &mut |_| unreachable!());
//! let mut cx = Context::from_waker(Waker::noop());
//! let Poll::Ready(Outcome::Done(response)) = a.poll(&mut cx) else {
//!     panic!("responded to")
//! };
//! let Poll::Ready(Outcome::Done(shared)) = b.poll(&mut cx) else {
//!     panic!("the follower too")
//! };
//! assert_eq!((*response, *shared), (42, 42));
//! assert!(
//!     std::ptr::eq(&*response, &*shared),
//!     "one value, read by both"
//! );
//! ```

#[cfg(feature = "tokio")]
mod driven;
mod dynamic;
mod error;
mod finish;
mod floor;
mod permits;
mod response;
mod runner;
mod shared;
mod submit;
mod ticket;

#[cfg(all(test, not(loom)))]
mod alloc_tests;
#[cfg(all(test, not(loom)))]
mod closed_tests;
#[cfg(all(test, not(loom)))]
mod dynamic_tests;
#[cfg(all(test, not(loom)))]
mod headroom_tests;
#[cfg(all(test, not(loom), feature = "metrics"))]
mod metrics_tests;
#[cfg(all(test, not(loom)))]
mod shed_tests;
#[cfg(all(test, not(loom)))]
mod tests;
#[cfg(all(test, not(loom)))]
mod weight_tests;

use std::{
    sync::{
        Arc,
        Mutex,
        OnceLock,
    },
    time::{
        Duration,
        Instant,
    },
};

pub use dynamic::DynamicPool;
pub use error::{
    Error,
    TryAcquireError,
};
use finish::groups_for;
pub(crate) use finish::{
    DIRECT,
    DONE,
    LEADER_LOST,
    LED,
    complete,
    finish,
    leader_lost,
    leave,
    release,
    sent_with,
};
pub use response::{
    Outcome,
    Response,
};
pub(crate) use shared::Notifier;
pub use shared::Shared;
#[cfg(feature = "tower")]
pub(crate) use ticket::RawTicket;
pub use ticket::Ticket;

use crate::{
    acquire,
    acquire::PublishedPolicy,
    cache_padded::CachePadded,
    flights::Flights,
    group::{
        AtomicGroup,
        Group,
    },
    metrics::Metrics,
    policy::Policy,
    profile::Sharing,
    queue::{
        AtomicParkState,
        Queue,
        Stack,
    },
    record::Records,
    scheduler::Scheduler,
    slab::Slab,
    status::{
        AtomicPoolStatus,
        PoolStatus,
    },
};

/// The callers' and runners' handle. Clone it freely; it is an `Arc`. `Req` is what a caller
/// hands the runner and `Res` what the runner hands back; followers read their leader's in place.
pub struct Pool<Req = (), Res = ()> {
    shared: Arc<Shared<Req, Res>>,
}

/// What crosses threads, pinned, since otherwise only the field types say. A payload is handed
/// over whole, so it need only be `Send`, as a `Cell` is. A response is `Send` to get to its
/// readers and `Sync` to be read, which [`Ticket::poll`] asks for.
const _: () = {
    const fn crosses<T: Send + Sync>() {}
    const fn moves<T: Send>() {}
    type Payload = core::cell::Cell<u8>;
    crosses::<Pool<Payload, u64>>();
    crosses::<Ticket<'static, Payload, u64>>();
    crosses::<Response<'static, Payload, u64>>();
    crosses::<Outcome<'static, Payload, u64>>();
    moves::<Scheduler<Payload, u64>>();
};

impl<Req, Res> Clone for Pool<Req, Res> {
    fn clone(&self) -> Pool<Req, Res> {
        Pool {
            shared: Arc::clone(&self.shared),
        }
    }
}

impl<Req, Res> Pool<Req, Res> {
    /// A pool of `slots` slots with at most `requests` requests in flight at once, and the
    /// scheduler to drive it.
    ///
    /// Nothing drives the scheduler yet, and it is the caller's to keep and to tick, as after
    /// [`Builder::unstarted`](crate::Builder::unstarted): dropping it closes the pool. For a
    /// pool that runs by itself, start from [`Pool::builder`] and finish with a `spawn`.
    ///
    /// Everything the pool will ever use is allocated here. A request is in flight from its
    /// submission until it is finished and its ticket and every response read from it are dropped;
    /// a follower is one, and so is an acquire or an entry that waits for the scheduler. With
    /// `requests` of them in flight, the next is told the pool is full the first time it is polled:
    /// [`Outcome::Full`] for a submission or a follower, [`Entered::Full`](crate::Entered::Full)
    /// for an entry, and [`Error::Full`](crate::Error::Full) for an acquire.
    pub fn new(slots: u16, requests: u16, policy: Policy) -> (Pool<Req, Res>, Scheduler<Req, Res>) {
        let (queue, consumer) = Queue::new(2 * requests as usize);
        let groups = groups_for(requests, slots);
        let (retired, retired_head) = Stack::new(3 * (usize::from(groups) + 1));
        let shared = Arc::new(Shared {
            requests: Records::new(requests),
            groups: Slab::new(groups, |_| {
                AtomicGroup::new(Group::new(Sharing::Unshared, 0))
            }),
            // Spread over up to sixteen lines, so the threads that acquire slots without the
            // scheduler each claim and release on a line of their own.
            slots: Slab::spread(slots, usize::from(slots).div_ceil(16), |_| ()),
            status: AtomicPoolStatus::new(PoolStatus::new(slots)),
            queue,
            retired,
            park_state: CachePadded(AtomicParkState::new()),
            epoch: Instant::now(),
            published: {
                let published = PublishedPolicy::new(policy.every_limit(), policy.accepts);
                published.publish_reject_below_floor(policy.reject_below_floor);
                published
            },
            metrics: Box::new(Metrics::new()),
            shed_floor: core::sync::atomic::AtomicU8::new(0),
            heads: (0..=groups)
                .map(|_| core::sync::atomic::AtomicU64::new(0))
                .collect(),
            flights: Flights::for_requests(requests),
            sole_waiter: CachePadded(acquire::SoleWaiter::new()),
            line: CachePadded(acquire::Line::new(usize::from(requests))),
            tight: CachePadded(core::sync::atomic::AtomicBool::new(false)),
            wake: OnceLock::new(),
            direct: OnceLock::new(),
            clock: OnceLock::new(),
            tomb: Mutex::new(None),
        });
        shared
            .published
            .publish_coalesce_windows(policy.coalesce_windows());
        shared
            .published
            .publish_lingers(policy.batch_linger != Duration::ZERO);
        shared
            .published
            .publish_request_limits(policy.resolved_request_limits(requests));
        let scheduler = Scheduler::new(Arc::clone(&shared), policy, consumer, retired_head);
        (Pool { shared }, scheduler)
    }

    /// How to wake the scheduler when it is parked. Set once, before anything is submitted;
    /// `thread::unpark` on the scheduler's handle, say. It runs on the thread whose notification
    /// found the scheduler parked: a caller's, a runner's, or a permit's as it is given back.
    pub fn on_notify(&self, wake: impl Fn() + Send + Sync + 'static) {
        let _ = self.shared.wake.set(Box::new(move |_| wake()));
    }

    /// The clock the driver ticks by: handing it over lets callers form dispatches of their own,
    /// with no tick, and join one another's; see
    /// [`dispatch_direct`](crate::acquire::dispatch_direct) and
    /// [`enter_flight`](crate::acquire::enter_flight). A flight notes when it left by this clock, a
    /// caller that joins it reads this clock, and the scheduler reads the note by the one its ticks
    /// are given, so they must be one clock. Set once, by a driver, before anything is submitted. A
    /// scheduler nobody has handed a clock for decides everything in its ticks.
    pub(crate) fn hand_clock(&self, clock: fn() -> Instant) {
        let _ = self.shared.clock.set(clock);
    }

    /// The pool as it stands: how many slots are busy, the floor, the exclusive state. One load.
    pub fn status(&self) -> PoolStatus {
        self.shared.status.load()
    }

    /// The pool as it stands and what it has done so far: its status, how much of its room
    /// for requests is in use, how many groups wait at each priority, and running totals of
    /// what was coalesced, batched, rejected and turned away for want of room. For a
    /// dashboard or a log line; see [`PoolMetrics`](crate::PoolMetrics).
    ///
    /// Only in a build with the `metrics` feature. A build without it keeps no counter and
    /// counts nothing.
    ///
    /// Counting costs the paths that succeed nothing: a permit taken with room and work that
    /// leads at once count nothing, and the scheduler counts in fields of its own and
    /// stores them at the end of a tick that moved one. Reading is a load of each counter and
    /// one for every sixty-four requests the pool has room for, a few dozen in a pool of the
    /// default size: cheap enough for every scrape, and not for every request.
    ///
    /// ```
    /// use gateline::{
    ///     Pool,
    ///     profile::{
    ///         Priority,
    ///         Profile,
    ///     },
    /// };
    /// # use std::task::{Context, Waker};
    /// # let mut cx = Context::from_waker(Waker::noop());
    ///
    /// let (pool, mut scheduler) = Pool::slots(1).unstarted();
    /// let held = pool.acquire(Profile::interactive());
    /// // No room: this one waits, and a tick sees it wait.
    /// let mut waiting = pool.acquire(Profile::background());
    /// assert!(waiting.poll(&mut cx).is_pending());
    /// scheduler.tick(std::time::Instant::now(), &mut |_| unreachable!());
    ///
    /// let metrics = pool.metrics();
    /// assert_eq!(metrics.status.busy(), 1);
    /// assert_eq!(metrics.requests_in_use, 1);
    /// assert_eq!(metrics.waiting_for(Priority::Background), 1);
    /// assert_eq!(metrics.total_waiting(), 1);
    /// assert_eq!((metrics.rejected, metrics.full), (0, 0));
    /// # drop(held);
    /// ```
    #[cfg(feature = "metrics")]
    pub fn metrics(&self) -> crate::PoolMetrics {
        let shared = &*self.shared;
        let counted = shared.metrics.read();
        let mut waiting = counted.waiting;
        // An acquire that waits alone waits in no group, where no tick counts it.
        if let Some(priority) = shared.sole_waiter.waits_at() {
            waiting[priority.index()] = waiting[priority.index()].saturating_add(1);
        }
        crate::PoolMetrics {
            status: shared.status.load(),
            max_requests: shared.requests.capacity(),
            requests_in_use: shared.requests.in_use(),
            waiting,
            coalesced: counted.coalesced,
            batched: counted.batched,
            rejected: counted.rejected,
            full: counted.full,
            starvation_promotions: counted.starvation_promotions,
            exclusive_drains: counted.exclusive_drains,
            drain_timeouts: counted.drain_timeouts,
        }
    }

    #[cfg(test)]
    pub(crate) fn group(&self, group: u16) -> Group {
        self.shared.groups.get(group).load()
    }

    #[cfg(test)]
    pub(crate) fn park_state(&self) -> &AtomicParkState {
        &self.shared.park_state
    }

    /// How many hold the pool: its handles, the scheduler, and whatever holds a handle of its
    /// own.
    #[cfg(test)]
    pub(crate) fn holders(&self) -> usize {
        Arc::strong_count(&self.shared)
    }

    pub(crate) fn shared(&self) -> &Shared<Req, Res> {
        &self.shared
    }
}
