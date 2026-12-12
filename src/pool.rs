//! Pool handles ([`Pool`], [`DynamicPool`]), request lifecycle types ([`Ticket`], [`Response`],
//! [`Outcome`], [`Error`], [`TryAcquireError`]), and the shared lock-free state behind them.
//!
//! ## Runner-driven request lifecycle
//!
//! 1. **Submit ([`Pool::submit`]):** Claims a request record from the slab, writes the payload
//!    into its [`Handoff`] cell, pushes the entry into its priority ring, and notifies the
//!    scheduler (skipping notification if slots are full while the scheduler is parked, after
//!    marking its priority rank in the status word). Under a combining driver, unshared work with
//!    room dispatches directly on the caller's thread.
//! 2. **Dispatch:** The scheduler groups requests, takes a slot, and hands a [`Dispatch`] to the
//!    runner.
//! 3. **Execute & complete:** The runner iterates [`Pool::members`], takes payloads via
//!    [`Pool::payload`], writes results via [`Pool::respond`], and calls [`Pool::complete`], which
//!    finishes and wakes the dispatched members, releases the slot, pushes the group for
//!    retirement, and notifies the scheduler only if waiters can use the freed slot.
//! 4. **Read in place:** Polling a [`Ticket`] resolves to an [`Outcome`]. [`Response`] borrows
//!    directly from the request's response cell; coalesced followers borrow from their leader's
//!    cell, so `Res` does not need to be `Clone` (it must be `Sync` for concurrent readers). The
//!    last reader out of a finished request clears its cells, drops its waker, and frees the
//!    request index.
//!
//! Dropping an unfinished [`Ticket`] cancels the request. A ticket's waker stays registered across
//! polls by the same task and is woken in place by reference, avoiding waker clones on the hot
//! path. Each request's node, payload [`Handoff`], and response [`Handoff`] sit on their own
//! cache line.
//!
//! [`Handoff`]: crate::handoff::Handoff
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
//! // Two callers request the same user row; the second coalesces onto the first.
//! let mut first = pool.submit(Submission::new(Profile::read(), "users:7").with_key(7));
//! let mut second = pool.submit(Submission::new(Profile::read(), "users:7").with_key(7));
//!
//! // One tick groups both requests and dispatches a single run.
//! let mut dispatches = Vec::new();
//! scheduler.tick(Instant::now(), &mut |dispatch| dispatches.push(dispatch));
//! assert_eq!(dispatches.len(), 1);
//! let members: Vec<u16> = pool.members(&dispatches[0]).collect();
//! assert_eq!(members, [first.index(), second.index()]);
//!
//! // The worker runs the leader's query once, writes the result, and completes the dispatch.
//! let leader = dispatches[0].leader;
//! assert_eq!(pool.payload(leader), Some("users:7"));
//! assert_eq!(pool.respond(leader, 42), Ok(()));
//! pool.complete(&dispatches[0]);
//!
//! // Both tickets read the same response in place without cloning.
//! scheduler.tick(Instant::now(), &mut |_| unreachable!());
//! let mut cx = Context::from_waker(Waker::noop());
//! let Poll::Ready(Outcome::Done(res_a)) = first.poll(&mut cx) else {
//!     panic!("expected response")
//! };
//! let Poll::Ready(Outcome::Done(res_b)) = second.poll(&mut cx) else {
//!     panic!("expected coalesced response")
//! };
//! assert_eq!((*res_a, *res_b), (42, 42));
//! assert!(std::ptr::eq(&*res_a, &*res_b));
//! ```

#[cfg(test)]
mod alloc_tests;
#[cfg(all(test, not(loom)))]
mod dynamic_tests;
#[cfg(all(test, not(loom)))]
mod headroom_tests;
#[cfg(all(test, not(loom), feature = "metrics"))]
mod metrics_tests;
#[cfg(all(test, not(loom)))]
mod shed_tests;
#[cfg(test)]
mod tests;
#[cfg(test)]
mod weight_tests;

use core::{
    fmt,
    future::Future,
    iter,
    marker::PhantomData,
    mem::ManuallyDrop,
    ops::Deref,
    pin::Pin,
    ptr::NonNull,
    task::{
        Context,
        Poll,
    },
};
use std::{
    sync::{
        Arc,
        OnceLock,
    },
    time::{
        Duration,
        Instant,
    },
};

use crate::{
    acquire::{
        self,
        Acquire,
        OwnedAcquire,
        OwnedPermit,
        Permit,
        PublishedPolicy,
    },
    cache_padded::CachePadded,
    enter::Enter,
    erased::Erased,
    flights::Flights,
    group::{
        AtomicGroup,
        Group,
    },
    metrics::Metrics,
    node::Submission,
    policy::Policy,
    profile::{
        Access,
        Priority,
        Profile,
        Sharing,
    },
    queue::{
        AtomicParkState,
        Entry,
        Queue,
        Stack,
    },
    record::Records,
    request::State,
    scheduler::{
        Dispatch,
        Scheduler,
    },
    slab::Slab,
    status::{
        AtomicPoolStatus,
        ExclusiveState,
        PoolStatus,
    },
};

/// What every party holds a reference to.
///
/// The two words that move, the pool status and the park state, have a cache line each, so the
/// scheduler's look at the park state on every tick and the callers' notifications do not take the
/// pool status's line, nor any other field's, from whoever reads it next. Everything else here is
/// written once, so the lines it shares stay in every reader's cache.
pub struct Shared<Req, Res> {
    /// Each request index's node, response cell and payload cell, on a line of their own.
    pub(crate) requests: Records<Req, Res>,
    pub(crate) groups: Slab<AtomicGroup>,
    pub(crate) slots: Slab<()>,
    pub(crate) status: AtomicPoolStatus,
    pub(crate) queue: Queue,
    /// What has ended, for the scheduler to retire; see [`Shared::retire`].
    pub(crate) retired: Arc<Stack>,
    pub(crate) park_state: CachePadded<AtomicParkState>,
    pub(crate) epoch: Instant,
    /// The scheduler's limits and `accepts`, for permits taken without it.
    pub(crate) published: PublishedPolicy,
    /// What the pool counts of itself, for `Pool::metrics`: no protocol reads it. In an
    /// allocation of its own, made with the pool: the counters are twenty-five cache lines,
    /// and a field so aligned is laid out ahead of every word here that a caller reads on its
    /// way in, which put those words three kilobytes on, across a page, and cost a caller
    /// that leads its own flight a nanosecond and a half. Whoever counts was off the fast
    /// path already, and pays one load of this pointer. In a build without the `metrics`
    /// feature there is nothing in the box, which is then no allocation, and nobody loads it.
    pub(crate) metrics: Box<Metrics>,
    /// The floor below which work is rejected, where under the pool status's floor alone it
    /// waits: a priority's discriminant, as the floor's field there is. Never above that
    /// floor for long: see [`Shared::is_shed`]. Written by whoever raises or lowers the
    /// floor, and by nobody else, so the line it is on stays in every reader's cache.
    pub(crate) shed_floor: core::sync::atomic::AtomicU8,
    /// By group index: the first member of the group as it started, whose cell its followers
    /// read; the last; and whether it went to a runner that finishes them itself
    /// ([`sent_with`]). Written by the scheduler before the group's word says it has
    /// started, so whoever moves that word and finds it started reads this group's.
    pub(crate) heads: Box<[core::sync::atomic::AtomicU64]>,
    /// The keys in flight in groups no scheduler formed, and who joined each; see
    /// [`flights`](crate::flights).
    pub(crate) flights: Flights,
    /// The acquire that waits as the sole waiter, if one does; see [`acquire`]. A line of its
    /// own: it moves at every handover when two callers share a slot, and whoever gives a
    /// slot back reads it, so it must not ride on a line that moves for other reasons.
    pub(crate) sole_waiter: CachePadded<acquire::SoleWaiter>,
    /// Did the scheduler's last tick leave the pool with no room for interactive work? A hint, for
    /// a submission to go by before it looks at anything that moves ([`Shared::push_submitted`]):
    /// the scheduler stores it when it changes, as a tick ends, and a submission that reads it
    /// wrong only notifies the scheduler where it need not have, or looks where it need not have. A
    /// line of its own, so that a pool that fills and empties takes no line from whoever reads the
    /// published policy.
    pub(crate) tight: CachePadded<core::sync::atomic::AtomicBool>,
    wake: OnceLock<Box<dyn Fn(Notifier) + Send + Sync>>,
    /// A driver's dispatch, for a thread that submits to call itself; see
    /// [`Pool::on_direct`].
    direct: OnceLock<Box<dyn Fn(Dispatch) + Send + Sync>>,
    /// The clock the driver ticks by, once it has handed it over; see [`Pool::hand_clock`].
    pub(crate) clock: OnceLock<fn() -> Instant>,
}

/// What a submission asked for, less its payload, which is in its cell by the time the
/// request is pushed.
#[derive(Debug, Clone, Copy)]
pub(crate) struct RequestMeta {
    profile: Profile,
    key: u64,
    max_batch_size: u16,
    max_batch_weight: u16,
}

/// What the thread that notifies the scheduler does next, for a driver that would have it do the
/// scheduler's work: worth it for a notifier that only waits for what it notified for, not for one
/// with work of its own to get on with.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Notifier {
    /// The notifier waits next: a submission, a follower, a promotion, a queued acquire or an
    /// entry, whose caller awaits what it notified for; or a runner, which returns.
    Waits,
    /// The notifier runs on: a caller that gives a permit back, or finishes or loses a group it
    /// led.
    RunsOn,
}

impl<Req, Res> Shared<Req, Res> {
    /// Nanoseconds since the pool began.
    pub(crate) fn nanos(&self, now: Instant) -> u64 {
        now.saturating_duration_since(self.epoch).as_nanos() as u64
    }

    /// The moment `nanos` nanoseconds after the pool began, if an `Instant` can hold it. `u64::MAX`
    /// is never: it is where a duration of `Duration::MAX`, a starvation timeout that never runs
    /// out, saturates to, so it names no moment for a driver to wake at.
    pub(crate) fn at(&self, nanos: u64) -> Option<Instant> {
        if nanos == u64::MAX {
            return None;
        }
        self.epoch.checked_add(Duration::from_nanos(nanos))
    }

    /// Put `entry` on the stack of what has ended, for the scheduler to retire: a group's index,
    /// or with [`DIRECT`] its leader's, and the marks that say whose word it is.
    ///
    /// A [`Stack`] wants a place for each entry that nobody else puts at while the entry lies
    /// there. There are three rows of them, a place for every index in each, and whoever puts at
    /// one is alone in it. The first row is a runner's, by the group it completes: of all the
    /// completions of one group only the first to record the group over puts there, and the
    /// scheduler has popped it before the index names another group. The second is a leader's, by
    /// the group it ends or leaves, [`LED`] or [`LEADER_LOST`]: a group has one leader at a time,
    /// and the next is given the lead by the tick that popped the last one's entry. The third is
    /// for a dispatch its caller formed, by its leader: its grant word lets one side end it, once.
    /// So a runner's `complete` of a dispatch it was never handed, which safe code can write, lands
    /// in the first row whatever group it names, and never under a leader's own entry for that
    /// group.
    ///
    /// Inlined where it is called: left to the compiler, an entry that leads at once and ends
    /// read 86.3 ns against 84.7 before there was a stack, and 84.9 with this, in builds with
    /// functions and blocks aligned. It puts nothing on the stack, and ends beside a call that
    /// does.
    #[inline(always)]
    pub(crate) fn retire(&self, entry: u32) {
        let row = if entry & DIRECT != 0 {
            2
        } else if entry & (LED | LEADER_LOST) != 0 {
            1
        } else {
            0
        };
        // A group index is at least as large as any request's: see `Pool::new`.
        let places = usize::from(self.groups.capacity()) + 1;
        self.retired
            .push(row * places + usize::from(entry as u16), entry);
    }

    /// Queue the request at `index` for the scheduler, at `priority`: one push and one
    /// notification. By whoever holds the index, whose reset wrote the generation the entry
    /// carries.
    #[inline]
    pub(crate) fn push(&self, index: u16, priority: Priority) {
        let entry = Entry {
            index,
            generation: self.requests.get(index).generation(),
        };
        self.queue.push(priority, entry);
        self.notify();
    }

    /// Queue the submission at `index` for the scheduler: one push, and one notification unless the
    /// scheduler has nothing to decide for it until a slot comes back. By whoever holds
    /// the index.
    ///
    /// With room for its priority the scheduler has a dispatch to make, and is notified for it: one
    /// load says so, of the line every take moves. With no room, a tick could only attach the
    /// request to a group and leave the group waiting, if it is work the scheduler simply holds
    /// until a slot comes ([`waits_unseen`](Shared::waits_unseen)). Then the request marks its rank
    /// in the pool status, as the scheduler marks the rank of a group it leaves waiting, and does
    /// not notify the scheduler ([`acquire::push_quietly`]): whoever gives back a slot that lets
    /// the rank through notifies it, as for any marked rank, and the tick that notification brings
    /// pops the request, attaches it and sends it off, all in one.
    ///
    /// And a request that batches, while the policy lets batches linger to grow, has nothing to
    /// notify the scheduler for if a batch is open for its key with a place to spare
    /// ([`joined_open_batch`](Shared::joined_open_batch)): the tick that sends the batch off
    /// attaches it first.
    #[inline]
    pub(crate) fn push_submitted(&self, index: u16, asked: &RequestMeta, owed: bool) {
        let (profile, key) = (asked.profile, asked.key);
        let priority = profile.priority();
        // Whether a batch may be open for it: the policy lets batches linger, and the scheduler's
        // last tick left one open, for some key.
        let batches = key != 0
            && profile.sharing() == Sharing::Batch
            && self.published.lingers()
            && self.published.open_batches();
        // A take this caller undid owes the scheduler a notification, which only a push that
        // notifies settles. And a pool the last tick left with room has a dispatch to make, as far
        // as anyone can say without looking: push and notify, and read no word that moves. Unless a
        // batch is open: a batch lingers to grow while there is room.
        if owed || (!batches && !self.tight.load(core::sync::atomic::Ordering::Relaxed)) {
            self.push(index, priority);
            return;
        }
        let entry = Entry {
            index,
            generation: self.requests.get(index).generation(),
        };
        let limit = self.published.limit(priority);
        let quiet = acquire::push_quietly(
            acquire::Inbox {
                queue: &self.queue,
                park_state: &self.park_state,
                status: &self.status,
            },
            priority,
            entry,
            limit,
            |seen| self.waits_unseen(index, seen, profile, key),
            || batches && self.joined_open_batch(asked),
        );
        if !quiet {
            self.notify();
        }
    }

    /// Does the request `asked` describes, pushed a moment ago, have a place in an open batch
    /// for its key, with more places left? Then the scheduler would only attach it to
    /// that batch, which it lets linger to grow, and nobody need notify the scheduler.
    ///
    /// Only work the scheduler would simply attach: work the policy takes, that is not
    /// exclusive, and that caps the batch's weight no further than the batch is capped,
    /// which the word does not say. The word says the rest
    /// ([`Flights::join_batch`](crate::flights::Flights::join_batch)). And only under a
    /// driver, whose tick comes when the batch's linger is up.
    #[cold]
    #[inline(never)]
    fn joined_open_batch(&self, asked: &RequestMeta) -> bool {
        let profile = asked.profile;
        self.published.lingers()
            && asked.max_batch_weight == u16::MAX
            && !matches!(profile.access(), Access::Exclusive)
            && self.clock.get().is_some()
            && self.published.accepts(profile)
            && self.flights.join_batch(
                asked.key,
                profile.priority().index() as u8,
                asked.max_batch_size,
            ) == crate::flights::BatchJoin::Joined
    }

    /// May a submission of `profile` and `key` that found no room, in the pool `seen`, wait
    /// for a slot without the scheduler having seen it?
    ///
    /// Only work the scheduler would do nothing for but hold it until a slot comes, so that a tick
    /// now and a tick then decide the same: interactive or critical, since background work is timed
    /// and best-effort work with no room is rejected; not exclusive, which starts the drain as it
    /// is attached; work the policy takes, since a rejection is owed at once; nothing that
    /// coalesces unless it already leads a waiting flight (whose followers join in `flights` and
    /// whose priority has not been moved up); and nothing that batches while the policy lets
    /// batches linger to grow, since the linger counts from the tick that attaches the first of
    /// them. Only under a driver: a scheduler ticked by hand hears of everything. And only with
    /// the exclusive state open: what bypasses it is the scheduler's to decide.
    ///
    /// The order the scheduler attaches in is the order of the rings, as before. And nothing
    /// passes the request meanwhile that would not have: an acquire finds the rank marked, and
    /// goes to the scheduler behind it.
    #[cold]
    #[inline(never)]
    fn waits_unseen(&self, index: u16, seen: PoolStatus, profile: Profile, key: u64) -> bool {
        let shares = key != 0 && profile.sharing() != Sharing::Unshared;
        let shares_ok = !shares
            || (profile.sharing() == Sharing::Batch && !self.published.lingers())
            || (self.requests.get(index).grant().leads_waiting_flight()
                && !acquire::moved_up(&self.flights, key, profile.priority()));
        profile.priority() >= Priority::Interactive
            && !matches!(profile.access(), Access::Exclusive)
            && shares_ok
            && seen.exclusive() == ExclusiveState::Open
            && self.clock.get().is_some()
            && self.published.accepts(profile)
    }

    /// Claim a request for work at `priority`, among those its priority may use: the pool's
    /// first so many, by the policy's request limits, the rest being kept for more urgent
    /// work. One load of the limit, which only a change of policy writes, and the claim.
    #[inline(always)]
    pub(crate) fn claim_request(&self, priority: Priority) -> Option<u16> {
        self.requests
            .claim_within(self.published.request_limit(priority))
    }

    /// Does the shed floor lie above `priority`? One load, of a byte that only raising and
    /// lowering the floor write. Not yet that the pool sheds it: the pool status's floor says
    /// whether work at `priority` is held back at all, and this whether what is held back is
    /// rejected. Whoever has that word in hand asks this of it; see [`Shared::is_shed`] for
    /// whoever has not.
    #[inline(always)]
    pub(crate) fn sheds(&self, priority: Priority) -> bool {
        self.shed_floor.load(core::sync::atomic::Ordering::Relaxed) & !priority.discriminant() != 0
    }

    /// Is the pool shedding work at `priority`: would the scheduler reject it, were it sent
    /// there? For a caller about to claim a request, which then claims none.
    ///
    /// One load of the shed floor's byte, and nothing more while that is down, as it nearly
    /// always is. With it up, the pool status's floor is asked too. The two are raised and
    /// lowered by two writes, so a floor raised and one lowered at the same moment may leave
    /// the byte up over a floor that is down; work is shed only where both say so, and the
    /// next lowering clears the byte.
    #[inline(always)]
    pub(crate) fn is_shed(&self, priority: Priority) -> bool {
        self.sheds(priority) && self.below_floor(priority)
    }

    /// [`is_shed`](Shared::is_shed)'s second look. Out of line: a caller of a pool that sheds
    /// nothing goes nowhere near it.
    #[cold]
    #[inline(never)]
    fn below_floor(&self, priority: Priority) -> bool {
        priority < self.status.load().floor()
    }

    /// Notify the scheduler, and wake it if this notification is the one that should: the one that
    /// finds it parked. What waking it means is the driver's to say; see [`Pool::on_notify`].
    #[inline]
    pub(crate) fn notify(&self) {
        self.notify_as(Notifier::Waits);
    }

    /// [`notify`](Shared::notify), saying what the notifier does next.
    #[inline]
    pub(crate) fn notify_as(&self, notifier: Notifier) {
        probe!(Notify);
        if self.park_state.notify()
            && let Some(wake) = self.wake.get()
        {
            probe!(NotifyParked);
            wake(notifier);
        }
    }
}

/// Cloneable handle (`Arc`-backed) to a fixed-slot admission pool.
///
/// `Req` is the payload type carried into the pool (for [`submit`](Pool::submit) and
/// [`batch`](Pool::batch)) and `Res` is the response type returned from it. Both default to `()`
/// for permit-only pools built with [`Pool::slots`]. Coalesced followers borrow their leader's
/// `Res` in place through [`Response`], so `Res` does not need to be `Clone`.
///
/// Create a pool with [`Pool::builder`] (or [`Pool::new`] for full manual control). For a single
/// pool shared across heterogeneous request and response types, use [`DynamicPool`].
///
/// - **Permits:** [`acquire`](Pool::acquire), [`try_acquire`](Pool::try_acquire),
///   [`acquire_owned`](Pool::acquire_owned), [`try_acquire_owned`](Pool::try_acquire_owned).
/// - **Caller-driven sharing & batching:** [`share`](Pool::share), [`try_share`](Pool::try_share),
///   [`batch`](Pool::batch), [`try_batch`](Pool::try_batch), [`enter`](Pool::enter).
/// - **Runner-driven dispatch:** [`submit`](Pool::submit), [`follow`](Pool::follow),
///   [`job`](Pool::job).
pub struct Pool<Req = (), Res = ()> {
    shared: Arc<Shared<Req, Res>>,
}

/// Cloneable handle to a single pool shared across heterogeneous payload and response types.
///
/// Where [`Pool<Req, Res>`](Pool) fixes one payload and response type for the whole pool,
/// `DynamicPool` erases types per call through [`Erased`]. Health checks, `u64` counts, `User`
/// lookups, batched `Vec` queries, and exclusive migrations all compete in one admission order
/// over the same slots.
///
/// [`share`](DynamicPool::share), [`try_share`](DynamicPool::try_share),
/// [`batch`](DynamicPool::batch), and [`try_batch`](DynamicPool::try_batch) namespace keys by the
/// call's type, so distinct types never coalesce or batch together even with the same key. Values
/// up to three words (aligned to at most a word — primitives, `String`, `Vec`, `Arc`) are stored
/// inline with zero allocation; larger or over-aligned values are boxed.
///
/// ```
/// use gateline::{
///     DynamicPool,
///     Submission,
///     profile::Profile,
/// };
/// # fn block_on<F: std::future::Future>(future: F) -> F::Output {
/// #     use std::{pin::pin, sync::Arc, task::{Context, Poll, Wake, Waker}, thread};
/// #     struct Unpark(thread::Thread);
/// #     impl Wake for Unpark {
/// #         fn wake(self: Arc<Self>) {
/// #             self.0.unpark();
/// #         }
/// #     }
/// #     let waker = Waker::from(Arc::new(Unpark(thread::current())));
/// #     let mut cx = Context::from_waker(&waker);
/// #     let mut future = pin!(future);
/// #     loop {
/// #         if let Poll::Ready(output) = future.as_mut().poll(&mut cx) {
/// #             return output;
/// #         }
/// #         thread::park();
/// #     }
/// # }
///
/// let (pool, scheduler) = DynamicPool::builder(4).spawn();
/// let read = Submission::from(Profile::read()).with_key(42);
///
/// // Two different return types sharing the same 4 slots and even the same numeric key:
/// // keys are namespaced by type, so they never collide.
/// let order_count = pool.share(read, |_slot| async { 17_u64 });
/// let user_name = pool.share(read, |_slot| async { String::from("Ada") });
/// assert_eq!(block_on(order_count).unwrap(), 17);
/// assert_eq!(block_on(user_name).unwrap(), "Ada");
///
/// scheduler.stop();
/// scheduler.join().unwrap();
/// ```
#[derive(Clone)]
pub struct DynamicPool {
    inner: Pool<Erased, Erased>,
}

impl From<DynamicPool> for Pool<Erased, Erased> {
    /// Unwraps the underlying [`Pool<Erased, Erased>`](Pool), for APIs that accept any [`Pool`]
    /// without inspecting payloads (such as Tower's `AdmitLayer`).
    fn from(pool: DynamicPool) -> Pool<Erased, Erased> {
        pool.inner
    }
}

impl fmt::Debug for DynamicPool {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("DynamicPool")
            .field("status", &self.status())
            .finish()
    }
}

impl DynamicPool {
    /// The dynamic pool that `inner` is.
    pub(crate) fn from_pool(inner: Pool<Erased, Erased>) -> DynamicPool {
        DynamicPool { inner }
    }

    /// The pool underneath, whose payloads and responses are erased.
    pub(crate) fn inner(&self) -> &Pool<Erased, Erased> {
        &self.inner
    }

    /// Acquires a permit for one slot under `profile`. See [`Pool::acquire`].
    #[inline]
    pub fn acquire(&self, profile: Profile) -> Acquire<'_, Erased, Erased> {
        self.inner.acquire(profile)
    }

    /// Acquires a permit for one slot with `weight` charged against weight limits. See
    /// [`Pool::acquire_weighted`].
    #[inline]
    pub fn acquire_weighted(&self, profile: Profile, weight: u16) -> Acquire<'_, Erased, Erased> {
        self.inner.acquire_weighted(profile, weight)
    }

    /// Acquires an owned permit for one slot under `profile`. See [`Pool::acquire_owned`].
    pub fn acquire_owned(&self, profile: Profile) -> OwnedAcquire<Erased, Erased> {
        self.inner.acquire_owned(profile)
    }

    /// Acquires an owned permit for one slot with `weight` charged against weight limits. See
    /// [`Pool::acquire_owned_weighted`].
    pub fn acquire_owned_weighted(
        &self,
        profile: Profile,
        weight: u16,
    ) -> OwnedAcquire<Erased, Erased> {
        self.inner.acquire_owned_weighted(profile, weight)
    }

    /// Tries to acquire a slot immediately without queueing. See [`Pool::try_acquire`].
    #[inline]
    pub fn try_acquire(
        &self,
        profile: Profile,
    ) -> Result<Permit<'_, Erased, Erased>, TryAcquireError> {
        self.inner.try_acquire(profile)
    }

    /// Tries to acquire a weighted slot immediately without queueing. See
    /// [`Pool::try_acquire_weighted`].
    #[inline]
    pub fn try_acquire_weighted(
        &self,
        profile: Profile,
        weight: u16,
    ) -> Result<Permit<'_, Erased, Erased>, TryAcquireError> {
        self.inner.try_acquire_weighted(profile, weight)
    }

    /// Tries to acquire an owned permit immediately without queueing. See
    /// [`Pool::try_acquire_owned`].
    #[inline]
    pub fn try_acquire_owned(
        &self,
        profile: Profile,
    ) -> Result<OwnedPermit<Erased, Erased>, TryAcquireError> {
        self.inner.try_acquire_owned(profile)
    }

    /// Tries to acquire a weighted owned permit immediately without queueing. See
    /// [`Pool::try_acquire_owned_weighted`].
    #[inline]
    pub fn try_acquire_owned_weighted(
        &self,
        profile: Profile,
        weight: u16,
    ) -> Result<OwnedPermit<Erased, Erased>, TryAcquireError> {
        self.inner.try_acquire_owned_weighted(profile, weight)
    }

    /// Returns a snapshot of the pool's current status. See [`Pool::status`].
    pub fn status(&self) -> PoolStatus {
        self.inner.status()
    }

    /// Returns a snapshot of pool status and cumulative counters. See [`Pool::metrics`].
    #[cfg(feature = "metrics")]
    pub fn metrics(&self) -> crate::PoolMetrics {
        self.inner.metrics()
    }

    /// Raises the admission floor to `floor`, holding lower-priority work in the queue. See
    /// [`Pool::raise_floor`].
    pub fn raise_floor(&self, floor: Priority) -> PoolStatus {
        self.inner.raise_floor(floor)
    }

    /// Raises the admission floor to `floor` and rejects lower-priority work immediately instead
    /// of queueing it. See [`Pool::shed_below`].
    pub fn shed_below(&self, floor: Priority) -> PoolStatus {
        self.inner.shed_below(floor)
    }

    /// Lowers the admission floor to `floor`, admitting priorities at or above it again. See
    /// [`Pool::lower_floor`].
    pub fn lower_floor(&self, floor: Priority) -> PoolStatus {
        self.inner.lower_floor(floor)
    }
}

/// Why an admission request did not succeed without running.
///
/// Returned by [`Pool::acquire`], [`Pool::share`], [`Pool::batch`], and the same methods on
/// [`DynamicPool`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Error {
    /// No slot was free and the request table had no room to queue another request. Configure the
    /// table capacity with [`Builder::max_requests`](crate::Builder::max_requests).
    Full,
    /// Refused by the pool: best-effort work finding no free slot, a profile rejected by
    /// [`Policy::accepts`](crate::Policy::accepts), or a priority below a shedding floor
    /// ([`Pool::shed_below`]).
    Rejected,
}

impl fmt::Display for Error {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Error::Full => "no slot free, and no room to wait for one",
            Error::Rejected => "rejected by the pool",
        })
    }
}

impl std::error::Error for Error {}

/// Why [`Pool::try_acquire`] or [`Pool::try_acquire_owned`] did not immediately return a slot.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TryAcquireError {
    /// No slot could be taken immediately on the fast path: the pool is at its slot or weight
    /// limit for this priority, waiters are queued at or above this priority, a non-shedding
    /// floor is raised, an exclusive drain is active, or the profile requires the scheduler
    /// (such as [`Access::Exclusive`] or a drain bypass). Retry later or use [`Pool::acquire`].
    Busy,
    /// Refused by the pool: the priority is below a shedding floor ([`Pool::shed_below`]) or
    /// [`Policy::accepts`] returns `false`.
    Rejected,
}

impl fmt::Display for TryAcquireError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            TryAcquireError::Busy => "no slot available immediately",
            TryAcquireError::Rejected => "rejected by the pool",
        })
    }
}

impl core::error::Error for TryAcquireError {}

/// Result of awaiting a [`Ticket`].
pub enum Outcome<'a, Req, Res> {
    /// The group ran and produced a response, borrowed in place from the pool.
    Done(Response<'a, Req, Res>),
    /// The group completed without writing a response for this request.
    NoResponse,
    /// Rejected before entering a group (by [`Policy::accepts`], best-effort backpressure, or
    /// [`Pool::shed_below`]); the payload was dropped.
    Rejected,
    /// The request table had no free record for this request; its payload was dropped at
    /// submission and this outcome is returned on the first poll.
    Full,
}

impl<'a, Req, Res> Clone for Outcome<'a, Req, Res> {
    /// Clones the outcome by incrementing the response's reader count; does not require
    /// `Res: Clone`.
    ///
    /// # Panics
    ///
    /// Panics if the underlying response already has `2^30` active readers.
    fn clone(&self) -> Outcome<'a, Req, Res> {
        match self {
            Outcome::Done(response) => Outcome::Done(response.clone()),
            Outcome::NoResponse => Outcome::NoResponse,
            Outcome::Rejected => Outcome::Rejected,
            Outcome::Full => Outcome::Full,
        }
    }
}

// Written out rather than derived: a derive would ask the same of `Req`, which no outcome holds.
impl<Req, Res: fmt::Debug> fmt::Debug for Outcome<'_, Req, Res> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Outcome::Done(response) => f.debug_tuple("Done").field(response).finish(),
            Outcome::NoResponse => f.write_str("NoResponse"),
            Outcome::Rejected => f.write_str("Rejected"),
            Outcome::Full => f.write_str("Full"),
        }
    }
}

impl<Req, Res: PartialEq> PartialEq for Outcome<'_, Req, Res> {
    fn eq(&self, other: &Outcome<'_, Req, Res>) -> bool {
        match (self, other) {
            (Outcome::Done(a), Outcome::Done(b)) => a == b,
            (Outcome::NoResponse, Outcome::NoResponse) => true,
            (Outcome::Rejected, Outcome::Rejected) => true,
            (Outcome::Full, Outcome::Full) => true,
            _ => false,
        }
    }
}

impl<Req, Res: Eq> Eq for Outcome<'_, Req, Res> {}

/// A reference-counted handle to a response stored in place inside a [`Pool`].
///
/// Dereferences to `&Res` without cloning. Multiple coalesced callers share the same underlying
/// cell; [`Clone`] increments the reader count without requiring `Res: Clone`, and dropping the
/// last reader drops the response and releases its request record back to the pool. Use
/// [`Response::try_unwrap`] to take ownership of `Res` when no other readers remain.
pub struct Response<'a, Req, Res> {
    /// The value, in its cell. A pointer rather than a reference, so that no reference into the
    /// cell is an argument of a call that frees it, as `try_unwrap` does.
    value: NonNull<Res>,
    shared: &'a Shared<Req, Res>,
    /// The request whose cell holds the value, and this response's claim: the ticket's own, or
    /// its leader's.
    index: u16,
    _value: PhantomData<&'a Res>,
}

// SAFETY: a response is a shared reference to the value, held as a pointer, and one to what
// every party shares. `Deref` hands out nothing more.
unsafe impl<'a, Req, Res> Send for Response<'a, Req, Res>
where
    &'a Res: Send,
    &'a Shared<Req, Res>: Send,
{
}

// SAFETY: as for `Send`.
unsafe impl<'a, Req, Res> Sync for Response<'a, Req, Res>
where
    &'a Res: Sync,
    &'a Shared<Req, Res>: Sync,
{
}

/// A future representing a submitted request on a [`Pool`].
///
/// Await or poll it for an [`Outcome`] (requires `Res: Sync`; see [`Ticket::poll`]). Dropping
/// the ticket before completion cancels the request if it has not yet finished.
///
/// Borrows the [`Pool`] rather than cloning an [`Arc`], avoiding extra atomic reference-count
/// traffic per request.
pub struct Ticket<'a, Req, Res> {
    pool: &'a Pool<Req, Res>,
    /// The request, and what the ticket has seen of it.
    held: RawTicket,
}

/// What a [`Ticket`] holds beside its borrow of the pool, in one word, as a
/// [`RawPermit`](crate::acquire::RawPermit) is a permit's: the ticket is then a pointer and a
/// word, and comes back from a submission, and is moved to wherever it is awaited, in two
/// registers.
///
/// The request's index, or zero if the pool took none; what the ticket has seen of the
/// request, which says what dropping it owes; and, for a ticket of no request, the profile
/// that was asked for.
///
/// It is also a ticket with its borrow taken off, for a holder that owns its pool handle and
/// so cannot also borrow it. The request stays claimed until the ticket is put back together,
/// by [`Ticket::from_raw`], and dropped.
#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) struct RawTicket(u64);

impl RawTicket {
    /// The ticket has seen its request finished: a poll returned ready.
    const FINISHED: u64 = 1 << 16;
    /// There is no request: the pool had no room for one.
    const FULL: u64 = 1 << 17;
    /// There is no request: the pool was shedding work of its priority.
    const REJECTED: u64 = 1 << 18;
    /// Where the profile of a ticket of no request is kept, by its bits.
    const PROFILE: u32 = 32;

    /// The ticket of the request at `index`, which has seen nothing final of it.
    #[inline(always)]
    const fn live(index: u16) -> RawTicket {
        RawTicket(index as u64)
    }

    /// A ticket of no request, for want of room or because the pool shed it: `why`.
    #[inline(always)]
    const fn none(why: u64, profile: Profile) -> RawTicket {
        RawTicket(why | (profile.to_bits() as u64) << Self::PROFILE)
    }

    /// The request, or zero if the pool took none.
    #[inline(always)]
    const fn index(self) -> u16 {
        self.0 as u16
    }

    /// What the ticket has seen of its request.
    #[inline]
    fn phase(self) -> TicketPhase {
        if self.0 & (Self::FULL | Self::REJECTED) != 0 {
            // SAFETY: only `none` sets either mark, and it writes a profile's own bits here.
            let profile = unsafe { Profile::from_bits_unchecked((self.0 >> Self::PROFILE) as u32) };
            if self.0 & Self::FULL != 0 {
                TicketPhase::Full(profile)
            } else {
                TicketPhase::Rejected(profile)
            }
        } else if self.0 & Self::FINISHED != 0 {
            TicketPhase::Finished
        } else {
            TicketPhase::Live
        }
    }

    /// Has the ticket seen nothing final of a request it holds?
    #[inline(always)]
    const fn is_live(self) -> bool {
        self.0 >> 16 == 0
    }

    /// The word itself, which is never zero: a ticket names a request, or says why it names
    /// none. So zero is free to mean no ticket, to whoever keeps one or none in a word.
    #[cfg(feature = "tower")]
    #[inline(always)]
    pub(crate) const fn word(self) -> u64 {
        self.0
    }

    /// The ticket whose [`word`](RawTicket::word) this is, or none for zero.
    #[cfg(feature = "tower")]
    #[inline(always)]
    pub(crate) const fn of_word(word: u64) -> Option<RawTicket> {
        if word == 0 {
            None
        } else {
            Some(RawTicket(word))
        }
    }
}

/// What a ticket has seen of its request.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum TicketPhase {
    /// Nothing final yet: dropping it cancels and leaves.
    Live,
    /// Finished: a poll returned ready. Dropping it leaves, with no cancel, since a finished
    /// request has nothing left to cancel.
    Finished,
    /// There is no request: the pool had no room for one, when this profile was submitted.
    /// Dropping it owes nothing.
    Full(Profile),
    /// There is no request: the pool was shedding work of this profile's priority when it
    /// was submitted. Dropping it owes nothing.
    Rejected(Profile),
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

/// The pool, for a dispatch the pool itself keeps: a pointer to what its handles share, which
/// keeps nothing alive, where a [`Pool`] would make a ring of the two and neither would be
/// freed. And which counts nothing: a handle that was counted for each dispatch, as a weak
/// one upgraded would be, writes the count's line twice a dispatch from every thread that
/// dispatches.
#[cfg(feature = "tokio")]
pub(crate) struct LentPool<Req, Res> {
    shared: *const Shared<Req, Res>,
}

// SAFETY: `LentPool::pool` yields a borrowed `Pool` (`Arc<Shared>`) whose lifetime is guaranteed
// by the caller, and `&Pool` can be cloned into an owned `Pool` that may drop `Shared` on any
// thread; `Shared<Req, Res>: Send + Sync` is the exact bound `Arc<Shared<Req, Res>>` requires.
#[cfg(feature = "tokio")]
unsafe impl<Req, Res> Send for LentPool<Req, Res> where Shared<Req, Res>: Send + Sync {}
// SAFETY: as for `Send`.
#[cfg(feature = "tokio")]
unsafe impl<Req, Res> Sync for LentPool<Req, Res> where Shared<Req, Res>: Send + Sync {}

#[cfg(feature = "tokio")]
impl<Req, Res> LentPool<Req, Res> {
    /// The pool, as a handle that was not counted, and so is never dropped as one.
    ///
    /// ## Safety
    ///
    /// Something holds the pool for as long as what this returns is used: a handle, or the
    /// scheduler.
    pub(crate) unsafe fn pool(&self) -> ManuallyDrop<Pool<Req, Res>> {
        // SAFETY: the pointer is `Arc::as_ptr`'s of a handle to the pool, which by the
        // caller's promise is still alive. The handle made of it here adds nothing to the
        // count, and takes nothing from it: it is not dropped.
        let shared = unsafe { Arc::from_raw(self.shared) };
        ManuallyDrop::new(Pool { shared })
    }
}

impl<Req, Res> Pool<Req, Res> {
    /// Creates a pool of `slots` slots and a request table of `requests` entries, returning the
    /// pool handle and its [`Scheduler`].
    ///
    /// Pre-allocates all internal tables up front; steady-state operations do not allocate. A
    /// request occupies a table entry from submission (or a contended acquire/enter) until it
    /// finishes and its handle and all [`Response`] references are dropped. When all `requests`
    /// entries are occupied, additional queued calls resolve on their first poll to
    /// [`Outcome::Full`], [`Entered::Full`](crate::Entered::Full), or [`Error::Full`].
    ///
    /// Prefer [`Pool::builder`] for sensible defaults and driver startup.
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
            tight: CachePadded(core::sync::atomic::AtomicBool::new(false)),
            wake: OnceLock::new(),
            direct: OnceLock::new(),
            clock: OnceLock::new(),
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

    /// Enters caller-driven shared or batched work into the pool.
    ///
    /// Awaiting the returned [`Enter`] yields an [`Entered`](crate::Entered): the first caller for
    /// a key becomes [`Entered::Leader`](crate::Entered::Leader) holding a slot, runs the work,
    /// writes responses, and calls [`Leader::finish`](crate::Leader::finish); coalesced followers
    /// resolve to [`Entered::Done`](crate::Entered::Done) borrowing the leader's response in
    /// place. For the common closure-based APIs, prefer [`Pool::share`], [`Pool::try_share`],
    /// [`Pool::batch`], or [`Pool::try_batch`].
    ///
    /// Under a driver, uncontended coalescing work skips the scheduler through a per-key atomic
    /// flight word, and callers arriving within [`Policy::coalesce_window`] join directly (so the
    /// leader's [`members`](crate::Leader::members) yields only itself). Batching work gathers in
    /// the scheduler, joining lingering batches quietly while capacity remains. Entered and
    /// [submitted](Pool::submit) requests for the same key can share a group; whichever led it
    /// runs it.
    ///
    /// If a leader drops before calling `finish`, [`Policy::on_leader_lost`] determines whether
    /// another entered member takes over the slot or followers receive
    /// [`Entered::NoResponse`](crate::Entered::NoResponse). If the priority is being shed or the
    /// request table is full, the payload is dropped immediately and the first poll returns
    /// [`Entered::Rejected`](crate::Entered::Rejected) or [`Entered::Full`](crate::Entered::Full).
    ///
    /// ```
    /// use std::{
    ///     task::{
    ///         Context,
    ///         Poll,
    ///         Waker,
    ///     },
    ///     time::Instant,
    /// };
    ///
    /// use gateline::{
    ///     Entered,
    ///     Policy,
    ///     Pool,
    ///     Submission,
    ///     profile::Profile,
    /// };
    ///
    /// let (pool, mut scheduler) = Pool::<&str, String>::new(1, 8, Policy::for_slots(1));
    /// let mut cx = Context::from_waker(Waker::noop());
    ///
    /// // Two callers request the same user row; the first leads and the second coalesces.
    /// let lookup = || Submission::new(Profile::read(), "users:7").with_key(7);
    /// let mut first = pool.enter(lookup());
    /// let mut second = pool.enter(lookup());
    /// scheduler.tick(Instant::now(), &mut |_| {
    ///     unreachable!("caller-driven work is not dispatched")
    /// });
    ///
    /// let Poll::Ready(Entered::Leader(leader)) = first.poll(&mut cx) else {
    ///     panic!("first caller leads")
    /// };
    /// assert!(second.poll(&mut cx).is_pending());
    ///
    /// // The leader runs the query once under its slot and publishes the response.
    /// assert_eq!(leader.members().count(), 2);
    /// let key = leader.payload().expect("leader payload");
    /// leader.respond(format!("row({key})")).unwrap();
    /// leader.finish();
    ///
    /// // The follower borrows the leader's response in place.
    /// scheduler.tick(Instant::now(), &mut |_| unreachable!());
    /// let Poll::Ready(Entered::Done(response)) = second.poll(&mut cx) else {
    ///     panic!("expected coalesced response")
    /// };
    /// assert_eq!(*response, "row(users:7)");
    /// ```
    pub fn enter(&self, submission: Submission<Req>) -> Enter<'_, Req, Res> {
        let shared = &*self.shared;
        if shared.is_shed(submission.profile.priority()) {
            return Enter::new(Ticket::rejected(self, submission.profile));
        }
        let Some(index) = shared.claim_request(submission.profile.priority()) else {
            return Enter::new(Ticket::full(self, submission.profile));
        };
        let record = shared.requests.record(index);
        let node = &record.node;
        node.reset_as(&submission, 0, true);
        // SAFETY: the claimer of an index is its payload cell's one giver.
        let put = unsafe { record.payload.put_owned(submission.payload) };
        debug_assert!(put.is_ok(), "empty, and nobody else has the index");
        // Work that coalesces by its key takes its place in the key's flight: it leads it, or
        // joins the one in the air, and the scheduler hears of it only if it must wait for a
        // slot; see `enter_flight`. Work that shares nothing leads at once with room and nothing
        // waiting at its priority or above; see `dispatch_direct`.
        let (profile, key, weight) = (submission.profile, submission.key, submission.weight);
        let settled = if key != 0 && profile.sharing().coalesces() {
            acquire::enter_flight(shared, index, profile, key, weight)
        } else if !acquire::shares(profile, key) {
            acquire::dispatch_direct(shared, index, profile, weight, false).map(drop)
        } else {
            // Work that only batches has no flight; `push_submitted` joins an open lingering
            // batch quietly or marks its rank while slots are full.
            Err(false)
        };
        if let Err(owed) = settled {
            shared.push_submitted(
                index,
                &RequestMeta {
                    profile,
                    key,
                    max_batch_size: submission.max_batch_size,
                    max_batch_weight: submission.max_batch_weight,
                },
                owed,
            );
        }
        Enter::new(Ticket::live(self, index))
    }

    /// Registers the callback used to wake a parked scheduler.
    ///
    /// Call once during driver setup before submitting work (for example, unparking the scheduler
    /// thread). The callback runs on whichever thread's notification finds the scheduler parked.
    pub fn on_notify(&self, wake: impl Fn() + Send + Sync + 'static) {
        let _ = self.shared.wake.set(Box::new(move |_| wake()));
    }

    /// As [`on_notify`](Pool::on_notify), for a driver that wakes the scheduler differently by
    /// what the notifier does next.
    #[cfg(feature = "tokio")]
    pub(crate) fn on_notify_as(&self, wake: impl Fn(Notifier) + Send + Sync + 'static) {
        let _ = self.shared.wake.set(Box::new(wake));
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

    /// How a thread that submits hands a dispatch it formed itself to the driver's dispatch,
    /// whatever other threads are doing the same. Set once, by a driver whose dispatch may
    /// run on callers' threads. Without it every submission goes through the scheduler.
    #[cfg(feature = "tokio")]
    pub(crate) fn on_direct(&self, dispatch: impl Fn(Dispatch) + Send + Sync + 'static) {
        let _ = self.shared.direct.set(Box::new(dispatch));
    }

    /// Submits a request for runner-driven execution and returns a [`Ticket`] for its [`Outcome`].
    ///
    /// Wait-free: claims a request record, stores the payload, pushes to the priority ring, and
    /// notifies the scheduler when needed. Does not read the clock — starvation timeouts and batch
    /// lingers start when the scheduler tick attaches the request.
    ///
    /// - **Quiet queueing:** Under a driver, if slots are full while the scheduler is parked,
    ///   interactive/critical work that only needs to wait marks its priority rank and skips
    ///   waking the scheduler until a slot opens. Likewise, batched submissions arriving for an
    ///   open lingering batch with room left join via its key word without waking the scheduler
    ///   until the batch fills or its linger expires.
    /// - **Direct dispatch:** Under a combining driver (`driver::tokio::spawn_combining`),
    ///   unshared submissions with available capacity and no higher-or-equal waiters take a slot
    ///   and invoke the dispatch closure directly on the caller's thread (`Dispatch::group == 0`).
    /// - **Immediate rejection or full table:** If the pool is shedding this priority
    ///   ([`Pool::shed_below`]) or the request table is full, the payload is dropped immediately
    ///   and the ticket resolves on its first poll to [`Outcome::Rejected`] or [`Outcome::Full`].
    pub fn submit(&self, submission: Submission<Req>) -> Ticket<'_, Req, Res> {
        let shared = &self.shared;
        if shared.is_shed(submission.profile.priority()) {
            return Ticket::rejected(self, submission.profile);
        }
        let Some(index) = shared.claim_request(submission.profile.priority()) else {
            return Ticket::full(self, submission.profile);
        };
        let record = shared.requests.record(index);
        let node = &record.node;
        node.reset(&submission, 0);
        debug_assert!(
            !record.response.is_full(),
            "a released index leaves its cells empty"
        );
        // SAFETY: the claimer of an index is its payload cell's one giver: only `submit` and
        // `enter` put into a payload cell, each for the index it claimed, which nobody else
        // holds.
        let put = unsafe { record.payload.put_owned(submission.payload) };
        debug_assert!(put.is_ok(), "empty, and nobody else has the index");
        // Work that shares nothing, with room and nothing waiting at its priority or above,
        // is dispatched here and now, if the driver lets its dispatch run on this thread; see
        // `dispatch_direct`.
        let profile = submission.profile;
        let mut owed = false;
        if (submission.key == 0 || profile.sharing() == Sharing::Unshared)
            && let Some(dispatch) = shared.direct.get()
        {
            match acquire::dispatch_direct(shared, index, profile, submission.weight, true) {
                Ok(slot) => {
                    dispatch(Dispatch {
                        group: 0,
                        slot,
                        leader: index,
                        last: index,
                        exclusive: false,
                        bypass: false,
                    });
                    return Ticket::live(self, index);
                }
                Err(owes) => owed = owes,
            }
        }
        shared.push_submitted(
            index,
            &RequestMeta {
                profile,
                key: submission.key,
                max_batch_size: submission.max_batch_size,
                max_batch_weight: submission.max_batch_weight,
            },
            owed,
        );
        Ticket::live(self, index)
    }

    /// Acquires a slot permit under `profile`, ordered by priority, weight, and exclusive drains.
    ///
    /// Enters the queue at call time (not first poll), so FIFO order within a priority matches
    /// call order. Awaiting the returned [`Acquire`] yields a [`Permit`](crate::Permit) or an
    /// [`Error`]. For a non-blocking attempt, see [`Pool::try_acquire`].
    ///
    /// - **Fast path:** If the status word admits `profile` and no higher-or-equal priority is
    ///   marked queued, the slot is taken inline in two atomics (`fetch_add` on the status word,
    ///   `fetch_or` on the slot bitmap) without claiming a request record or touching the
    ///   scheduler. Exclusive requests and calls during an active drain always go through the
    ///   scheduler.
    /// - **Single waiter:** Under a driver whose scheduler is parked with nothing else queued, a
    ///   single interactive or critical waiter parks in a dedicated atomic slot and receives the
    ///   next released slot directly without a scheduler tick.
    /// - **Contended queueing:** Additional waiters queue in their priority ring (quietly while
    ///   slots remain full) and are granted slots in priority order. Returns [`Error::Full`] if
    ///   the request table is full, or [`Error::Rejected`] if the priority is shed
    ///   ([`Pool::shed_below`]), best-effort with no free slot, or refused by [`Policy::accepts`].
    ///
    /// Fast-path admission uses the policy published by the last scheduler tick; edits through
    /// [`Scheduler::policy_mut`] take effect on the next tick.
    ///
    /// ```
    /// use std::{
    ///     task::{
    ///         Context,
    ///         Poll,
    ///         Waker,
    ///     },
    ///     time::Instant,
    /// };
    ///
    /// use gateline::{
    ///     Policy,
    ///     Pool,
    ///     profile::Profile,
    /// };
    ///
    /// let (pool, mut scheduler) = Pool::<(), ()>::new(1, 8, Policy::for_slots(1));
    /// let mut cx = Context::from_waker(Waker::noop());
    ///
    /// // Free slot: taken immediately on the fast path without ticking the scheduler.
    /// let Poll::Ready(Ok(conn)) = pool.acquire(Profile::interactive()).poll(&mut cx) else {
    ///     panic!("slot free")
    /// };
    /// assert_eq!(conn.slot(), 1);
    ///
    /// // Saturated: the next caller queues until `conn` is dropped.
    /// let mut next = pool.acquire(Profile::interactive());
    /// assert!(next.poll(&mut cx).is_pending());
    /// scheduler.tick(Instant::now(), &mut |_| {
    ///     unreachable!("acquires are not dispatched")
    /// });
    ///
    /// drop(conn);
    /// scheduler.tick(Instant::now(), &mut |_| unreachable!());
    /// let Poll::Ready(Ok(granted)) = next.poll(&mut cx) else {
    ///     panic!("expected permit after release")
    /// };
    /// assert_eq!(granted.slot(), 1);
    /// ```
    #[inline(always)]
    pub fn acquire(&self, profile: Profile) -> Acquire<'_, Req, Res> {
        self.acquire_weighted(profile, 1)
    }

    /// Acquires a slot permit with `weight` charged against per-priority weight limits.
    ///
    /// Slot count and `weight` are updated together in one atomic add on the fast path and
    /// released together when the [`Permit`](crate::Permit) drops. See [`Pool::acquire`] for
    /// ordering, fast-path, and error semantics.
    ///
    /// ```
    /// use std::task::{
    ///     Context,
    ///     Poll,
    ///     Waker,
    /// };
    ///
    /// use gateline::{
    ///     Policy,
    ///     Pool,
    ///     profile::Profile,
    /// };
    ///
    /// // 4 connection slots, with a concurrency weight cap of 10.
    /// let policy = Policy {
    ///     weight_limits: [10; 4],
    ///     ..Policy::for_slots(4)
    /// };
    /// let (pool, _scheduler) = Pool::<(), ()>::new(4, 8, policy);
    /// let mut cx = Context::from_waker(Waker::noop());
    ///
    /// // A heavy export (weight 12) is admitted while in-flight weight is below 10.
    /// let Poll::Ready(Ok(export)) = pool.acquire_weighted(Profile::interactive(), 12).poll(&mut cx)
    /// else {
    ///     panic!("pool was idle")
    /// };
    /// assert_eq!(pool.status().weight(), 12);
    ///
    /// // 3 slots remain free, but in-flight weight exceeds 10, so the next query waits.
    /// let mut query = pool.acquire(Profile::interactive());
    /// assert!(query.poll(&mut cx).is_pending());
    /// drop(query);
    ///
    /// drop(export);
    /// assert_eq!(pool.status().weight(), 0);
    /// assert!(pool.acquire(Profile::interactive()).poll(&mut cx).is_ready());
    /// ```
    // Always inline, as `acquire` is: what is left here is the take that finds room, a
    // `fetch_add` and a `fetch_or` and what decides them, and in the caller it is compiled with
    // the profile it was asked for and the poll and the drop that follow, in registers.
    // Everything else an acquire may do is a call from here.
    #[inline(always)]
    pub fn acquire_weighted(&self, profile: Profile, weight: u16) -> Acquire<'_, Req, Res> {
        match acquire::take(&self.shared, profile, weight) {
            Ok(slot) => {
                probe!(AcquireFast);
                Acquire::ready(self, slot, weight)
            }
            Err(failed) => self.acquire_queued(profile, weight, failed),
        }
    }

    /// An acquire the fast path took no slot for: it waits as the sole waiter or with the
    /// scheduler, or is told the pool is full or shedding. Out of line, so that the take
    /// before it is all a caller with room compiles in.
    #[inline(never)]
    fn acquire_queued(
        &self,
        profile: Profile,
        weight: u16,
        failed: acquire::TakeFailed,
    ) -> Acquire<'_, Req, Res> {
        let shared = &*self.shared;
        if failed.rejected {
            return self.acquire_rejected(failed.owed);
        }
        let owed = failed.owed;
        probe!(AcquireQueued);
        let Some(index) = shared.claim_request(profile.priority()) else {
            // The notification the fast path's undo owed, with no submission to make it; the caller
            // runs on with the error.
            if owed {
                shared.notify_as(Notifier::RunsOn);
            }
            return Acquire::full(self);
        };
        let node = shared.requests.get(index);
        node.reset_as(&Submission::new(profile, ()).with_weight(weight), 0, true);
        node.grant().want_slot();
        debug_assert!(
            !shared.requests.record(index).response.is_full()
                && !shared.requests.record(index).payload.is_full(),
            "a released index leaves its cells empty"
        );
        match acquire::wait_as_sole_waiter(shared, index, profile, weight, owed) {
            acquire::Wait::SoleWaiter => {}
            acquire::Wait::Took(slot) => {
                // Nobody ever saw the request: finished, then out, which frees the index.
                node.readers().finish();
                leave(shared, index);
                return Acquire::ready(self, slot, weight);
            }
            acquire::Wait::Queue { owed } => shared.push_submitted(
                index,
                &RequestMeta {
                    profile,
                    key: 0,
                    max_batch_size: u16::MAX,
                    max_batch_weight: u16::MAX,
                },
                owed,
            ),
        }
        Acquire::queued(self, index)
    }

    /// An acquire the pool is shedding: it claims no request and is never sent to the
    /// scheduler, which would only reject it. The notification the fast path's undo owed is
    /// made here, with no submission to make it.
    #[cold]
    #[inline(never)]
    fn acquire_rejected(&self, owed: bool) -> Acquire<'_, Req, Res> {
        if owed {
            self.shared.notify_as(Notifier::RunsOn);
        }
        Acquire::rejected(self)
    }

    /// Acquires a slot as an [`OwnedPermit`], which owns a clone of the pool handle instead of
    /// borrowing it.
    ///
    /// Because [`OwnedPermit`] has no lifetime parameter, it can be moved into spawned tasks or
    /// stored alongside the resource it guards. This clones the pool handle once on call and
    /// drops it when the permit is released; prefer [`Pool::acquire`] when a borrow works to
    /// avoid those reference-count updates.
    ///
    /// ```
    /// use std::{
    ///     task::{
    ///         Context,
    ///         Poll,
    ///         Waker,
    ///     },
    ///     thread,
    /// };
    ///
    /// use gateline::{
    ///     Pool,
    ///     profile::Profile,
    /// };
    ///
    /// let (pool, _scheduler) = Pool::slots(2).build();
    /// let mut cx = Context::from_waker(Waker::noop());
    ///
    /// let Poll::Ready(Ok(permit)) = pool.acquire_owned(Profile::write()).poll(&mut cx) else {
    ///     panic!("pool was idle")
    /// };
    /// assert_eq!(pool.status().busy(), 1);
    ///
    /// // Move the owned permit into a background worker; dropping it frees the slot.
    /// let worker = thread::spawn(move || {
    ///     let slot = permit.slot();
    ///     drop(permit);
    ///     slot
    /// });
    /// assert!((1..=2).contains(&worker.join().unwrap()));
    /// assert_eq!(pool.status().busy(), 0);
    /// ```
    pub fn acquire_owned(&self, profile: Profile) -> OwnedAcquire<Req, Res> {
        self.acquire_owned_weighted(profile, 1)
    }

    /// Acquires an [`OwnedPermit`] for one slot with `weight` charged against weight limits.
    ///
    /// Combines [`Pool::acquire_owned`] with the weight accounting of [`Pool::acquire_weighted`].
    pub fn acquire_owned_weighted(&self, profile: Profile, weight: u16) -> OwnedAcquire<Req, Res> {
        OwnedAcquire::new(self.clone(), profile, weight)
    }

    /// Tries to acquire a slot immediately on the lock-free fast path without queueing or
    /// claiming a request record.
    ///
    /// Returns [`TryAcquireError::Rejected`] if the pool is shedding this priority
    /// ([`Pool::shed_below`]) or [`Policy::accepts`] rejects `profile`. Returns
    /// [`TryAcquireError::Busy`] when no slot can be taken immediately — because slot or weight
    /// limits are reached, waiters are queued at or above this priority, a non-shedding floor is
    /// raised, an exclusive drain is active, or `profile` requires the scheduler (such as
    /// [`Access::Exclusive`] or a drain bypass).
    ///
    /// For the queueing counterpart, see [`Pool::acquire`].
    ///
    /// ```
    /// use gateline::{
    ///     Pool,
    ///     TryAcquireError,
    ///     profile::{
    ///         Priority,
    ///         Profile,
    ///     },
    /// };
    ///
    /// let (pool, _scheduler) = Pool::slots(1).build();
    ///
    /// let permit = pool.try_acquire(Profile::interactive()).expect("slot free");
    /// assert_eq!(permit.slot(), 1);
    /// assert_eq!(
    ///     pool.try_acquire(Profile::interactive()).unwrap_err(),
    ///     TryAcquireError::Busy
    /// );
    ///
    /// drop(permit);
    /// pool.shed_below(Priority::Interactive);
    /// assert_eq!(
    ///     pool.try_acquire(Profile::background()).unwrap_err(),
    ///     TryAcquireError::Rejected
    /// );
    /// ```
    #[inline(always)]
    pub fn try_acquire(&self, profile: Profile) -> Result<Permit<'_, Req, Res>, TryAcquireError> {
        self.try_acquire_weighted(profile, 1)
    }

    /// Tries to acquire a slot with `weight` charged against weight limits immediately without
    /// queueing.
    ///
    /// See [`Pool::try_acquire`] for error conditions and [`Pool::acquire_weighted`] for the
    /// queueing counterpart and weight accounting.
    #[inline(always)]
    pub fn try_acquire_weighted(
        &self,
        profile: Profile,
        weight: u16,
    ) -> Result<Permit<'_, Req, Res>, TryAcquireError> {
        match acquire::take(&self.shared, profile, weight) {
            Ok(slot) => {
                probe!(AcquireFast);
                Ok(Permit::fast(&self.shared, slot, weight))
            }
            Err(failed) => Err(self.try_acquire_failed(profile, failed)),
        }
    }

    /// Tries to acquire an [`OwnedPermit`] immediately without queueing.
    ///
    /// Only clones the pool handle if a slot is actually acquired; failed calls do not touch the
    /// handle's reference count. See [`Pool::try_acquire`] for error conditions and
    /// [`Pool::acquire_owned`] for the queueing counterpart.
    #[inline(always)]
    pub fn try_acquire_owned(
        &self,
        profile: Profile,
    ) -> Result<OwnedPermit<Req, Res>, TryAcquireError> {
        self.try_acquire_owned_weighted(profile, 1)
    }

    /// Tries to acquire an [`OwnedPermit`] with `weight` charged against weight limits
    /// immediately without queueing.
    ///
    /// Only clones the pool handle if a slot is actually acquired; failed calls do not touch the
    /// handle's reference count. See [`Pool::try_acquire`] for error conditions and
    /// [`Pool::acquire_owned_weighted`] for the queueing counterpart.
    #[inline(always)]
    pub fn try_acquire_owned_weighted(
        &self,
        profile: Profile,
        weight: u16,
    ) -> Result<OwnedPermit<Req, Res>, TryAcquireError> {
        match acquire::take(&self.shared, profile, weight) {
            Ok(slot) => {
                probe!(AcquireFast);
                Ok(OwnedPermit::fast(self.clone(), slot, weight))
            }
            Err(failed) => Err(self.try_acquire_failed(profile, failed)),
        }
    }

    /// Slow path for [`try_acquire_weighted`](Pool::try_acquire_weighted) and
    /// [`try_acquire_owned_weighted`](Pool::try_acquire_owned_weighted): settles any
    /// notification owed by the fast-path undo, then classifies why no slot was taken.
    #[inline(never)]
    fn try_acquire_failed(&self, profile: Profile, failed: acquire::TakeFailed) -> TryAcquireError {
        if failed.owed {
            self.shared.notify_as(Notifier::RunsOn);
        }
        if failed.rejected || !self.shared.published.accepts(profile) {
            self.shared.metrics.rejected();
            TryAcquireError::Rejected
        } else {
            TryAcquireError::Busy
        }
    }

    /// Creates a follower [`Ticket`] that resolves to the same response as `of`, without
    /// carrying a payload or adding weight.
    ///
    /// The follower inherits `of`'s [`Profile`]. The scheduler attaches it to `of`'s group if
    /// that group is still active, or finishes it immediately if `of` has already completed;
    /// following another follower resolves to the same underlying response even if the
    /// intermediate ticket is dropped. If `of` was rejected, shed, or rejected by policy, the
    /// follower resolves to [`Outcome::Rejected`]; if `of` hit the request limit or the pool
    /// has no free request record, it resolves to [`Outcome::Full`].
    ///
    /// # Panics
    ///
    /// Panics if `of` belongs to a different pool, or if the underlying response already has
    /// `2^30` active readers.
    pub fn follow(&self, of: &Ticket<'_, Req, Res>) -> Ticket<'_, Req, Res> {
        let shared = &self.shared;
        assert!(
            Arc::ptr_eq(shared, &of.pool.shared),
            "a ticket from another pool"
        );
        if of.index() == 0 {
            // The pool had no room for `of`, or was shedding it, and `of` has no response to
            // come: nor has this, for the same reason.
            return if of.is_rejected() {
                Ticket::rejected(self, of.profile())
            } else {
                Ticket::full(self, of.profile())
            };
        }
        let requests = &shared.requests;
        let of_node = requests.get(of.index());
        let word = of_node.word().load();
        // `of` holds a claim on the cell it reads until `of` is released, so that cell cannot be
        // released under this add. But the scheduler moves an explicit follower's claim when it
        // decides it: as it attaches it, before the attach, which this load acquires, or as it
        // rejects it, which leaves it off a group for good. So a leader is read only of an `of` on
        // a group, and an `of` off one is the target itself, which the scheduler resolves when it
        // attaches the follower. A keyed `of` gets its claim and its leader just after it is
        // attached, and the scheduler adds that claim before it finishes the leader, so an add that
        // finds that leader lands before the finish or after the claim, and the leader is not
        // released under it either way.
        let target = match of_node.leader() {
            leader if leader != 0 && word.role().in_group() => leader,
            _ => of.index(),
        };
        requests.get(target).readers().add();
        let Some(index) = shared.claim_request(word.profile().priority()) else {
            // Not the last out: `of` still reads it.
            requests.get(target).readers().leave();
            return Ticket::full(self, word.profile());
        };
        let profile = word.profile();
        let node = requests.get(index);
        node.reset(&Submission::new(profile, ()).with_weight(0), target);
        debug_assert!(
            !requests.payload(index).is_full() && !requests.response(index).is_full(),
            "a released index leaves its cells empty"
        );
        shared.push(index, profile.priority());
        Ticket::live(self, index)
    }

    /// Iterates over the request indices in `dispatch`, leader first, in join order without
    /// allocating.
    ///
    /// Call this before [`Pool::complete`]: while the dispatch is in flight, every member index
    /// remains live and linked. After [`Pool::complete`], member indices may be released and
    /// reused. Followers that join after dispatch are linked past [`Dispatch::last`] and are
    /// excluded from this walk.
    pub fn members(&self, dispatch: &Dispatch) -> impl Iterator<Item = u16> + use<'_, Req, Res> {
        let (requests, last) = (&self.shared.requests, dispatch.last);
        iter::successors(Some(dispatch.leader), move |&member| {
            (member != last).then(|| requests.get(member).next())
        })
    }

    /// Takes the payload submitted with the request at `index`.
    ///
    /// Returns `None` if the payload was already taken, had no payload (such as a follower), or
    /// belongs to a caller-led group entered through [`Pool::enter`].
    pub fn payload(&self, index: u16) -> Option<Req> {
        self.shared.requests.payload(index).take()
    }

    /// Stores `response` for the request at `index` before calling [`Pool::complete`].
    ///
    /// Returns `Err(response)` if a response has already been written for `index`.
    pub fn respond(&self, index: u16, response: Res) -> Result<(), Res> {
        self.shared.requests.response(index).put(response)
    }

    /// Marks a runner-dispatched group complete, finishes its members, wakes waiting callers,
    /// and releases its slot back to the pool.
    ///
    /// Call this once for each [`Dispatch`] handed to a runner's dispatch closure, after
    /// writing any responses with [`Pool::respond`]. The scheduler is notified only when work
    /// now has room to proceed or late followers need to be finished. Groups led directly by a
    /// caller via [`Pool::enter`] are unaffected; only their leader can end them.
    ///
    /// Calling `complete` with a forged or already-retired [`Dispatch`] is safe (never
    /// undefined behavior) but corrupts pool accounting and may release another dispatch's slot
    /// early.
    ///
    /// # Panics
    ///
    /// Panics if `dispatch` names a slot of zero, a slot or group index out of bounds for this
    /// pool, or an invalid leader index on a direct dispatch.
    pub fn complete(&self, dispatch: &Dispatch) {
        conclude(&self.shared, dispatch, 0, Notifier::Waits);
    }

    /// Returns a snapshot of the pool's current status: busy slots, in-flight weight, admission
    /// floor, and exclusive drain state.
    pub fn status(&self) -> PoolStatus {
        self.shared.status.load()
    }

    /// Returns a snapshot of pool status, queue depths, request table occupancy, and cumulative
    /// counters. See [`PoolMetrics`](crate::PoolMetrics).
    ///
    /// Available only with the `metrics` feature. Uncontended fast paths do not update counters,
    /// and the scheduler flushes its own counters at the end of each tick. Reading scans the
    /// request-table bitset (one word per 64 request records), making this cheap for periodic
    /// scrapes rather than per-request calls.
    ///
    /// ```
    /// use std::{
    ///     task::{
    ///         Context,
    ///         Waker,
    ///     },
    ///     time::Instant,
    /// };
    ///
    /// use gateline::{
    ///     Pool,
    ///     profile::{
    ///         Priority,
    ///         Profile,
    ///     },
    /// };
    ///
    /// let (pool, mut scheduler) = Pool::slots(1).build();
    /// let mut cx = Context::from_waker(Waker::noop());
    ///
    /// let _held = pool.try_acquire(Profile::interactive()).expect("slot free");
    /// let mut waiting = pool.acquire(Profile::background());
    /// assert!(waiting.poll(&mut cx).is_pending());
    /// scheduler.tick(Instant::now(), &mut |_| unreachable!());
    ///
    /// let metrics = pool.metrics();
    /// assert_eq!(metrics.status.busy(), 1);
    /// assert_eq!(metrics.requests_in_use, 1);
    /// assert_eq!(metrics.waiting_for(Priority::Background), 1);
    /// assert_eq!(metrics.total_waiting(), 1);
    /// assert_eq!((metrics.rejected, metrics.full), (0, 0));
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

    /// Raises the admission floor to at least `floor` and returns the previous [`PoolStatus`].
    ///
    /// Work below the floor is held in the queue until [`Pool::lower_floor`] brings it back down
    /// (except [`Priority::BestEffort`], which is rejected whenever it cannot run immediately).
    /// Work already holding a slot continues to completion, and [`Priority::Critical`] is never
    /// blocked. Never lowers the floor.
    ///
    /// If [`Policy::reject_below_floor`] is enabled on the pool, this delegates to
    /// [`Pool::shed_below`] instead of queueing lower-priority work.
    pub fn raise_floor(&self, floor: Priority) -> PoolStatus {
        if self.shared.published.reject_below_floor() {
            return self.shed_below(floor);
        }
        self.shared.status.raise_floor(floor)
    }

    /// Raises the admission floor to at least `floor`, rejects all work below it until
    /// [`Pool::lower_floor`] is called, and returns the previous [`PoolStatus`].
    ///
    /// Unlike [`Pool::raise_floor`], lower-priority work is rejected rather than queued: new
    /// arrivals fail immediately ([`Error::Rejected`], [`TryAcquireError::Rejected`],
    /// [`Outcome::Rejected`], or [`Entered::Rejected`](crate::Entered::Rejected)) without
    /// claiming a request record, and already-queued groups, lingering batches, waiting
    /// leaders, and unstarted exclusive drains below `floor` are rejected on the next scheduler
    /// tick. Work already holding a slot continues to completion, and [`Priority::Critical`] is
    /// never shed. Never lowers the floor.
    ///
    /// If called concurrently with [`Pool::lower_floor`], the floor may settle as raised without
    /// shedding (behaving like [`Pool::raise_floor`]) until raised or lowered again.
    pub fn shed_below(&self, floor: Priority) -> PoolStatus {
        self.shared
            .shed_floor
            .fetch_or(floor.discriminant(), core::sync::atomic::Ordering::Release);
        let prior = self.shared.status.raise_floor(floor);
        self.shared.notify();
        prior
    }

    /// Lowers the admission and shedding floors to at most `floor`, notifies the scheduler to
    /// resume queued work, and returns the previous [`PoolStatus`].
    ///
    /// Never raises either floor. Pass [`Priority::BestEffort`] to lift the floor completely.
    pub fn lower_floor(&self, floor: Priority) -> PoolStatus {
        // The floor first, and then the byte that says what is below it is rejected, where
        // `shed_below` writes the byte first: so the byte is never left up over a floor that
        // came down, to turn the next floor raised into one that sheds.
        let prior = self.shared.status.lower_floor(floor);
        self.shared
            .shed_floor
            .fetch_and(floor.discriminant(), core::sync::atomic::Ordering::Release);
        self.shared.notify();
        prior
    }

    #[cfg(test)]
    pub(crate) fn group(&self, group: u16) -> Group {
        self.shared.groups.get(group).load()
    }

    #[cfg(test)]
    pub(crate) fn park_state(&self) -> &AtomicParkState {
        &self.shared.park_state
    }

    /// The pool, for a dispatch it keeps; see [`LentPool`].
    #[cfg(feature = "tokio")]
    pub(crate) fn lend(&self) -> LentPool<Req, Res> {
        LentPool {
            shared: Arc::as_ptr(&self.shared),
        }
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

/// The mark, on an entry of what has ended, for a group whose leader went away before finishing
/// it: the scheduler retries it or ends it, by the policy. Above the group index's sixteen
/// bits.
pub(crate) const LEADER_LOST: u32 = 1 << 16;

/// The mark for a direct dispatch whose end is the scheduler's to make: one it gave a group for a
/// request that follows it by name, or a flight lost with requests that had joined it. The entry
/// names its leader, a request, where any other names a group. Beside [`LED`] if its caller led it,
/// and [`LEADER_LOST`] if that caller went away.
pub(crate) const DIRECT: u32 = 1 << 18;

/// The mark for a group completed from its caller's side: by the caller that ran it, or for it
/// by the scheduler. A runner's [`Pool::complete`] puts none. The scheduler
/// retires a group only on its own side's word, so a `complete` of a dispatch no runner was
/// handed, which is a bug but one safe code can write, never finishes the members of a group a
/// caller leads: their payloads may be lent to it; see [`enter`](crate::enter).
pub(crate) const LED: u32 = 1 << 17;

/// The caller leading `group` went away mid-flight. One put and one notification; the scheduler
/// does the rest on its next tick.
pub(crate) fn leader_lost<Req, Res>(shared: &Shared<Req, Res>, group: u16, notifier: Notifier) {
    shared.retire(u32::from(group) | LEADER_LOST);
    shared.notify_as(notifier);
}

/// A runner, or a permit's caller, or the scheduler for an acquire whose caller gave up, is done
/// with a group: close it, record it over, give the slot back, put it where the scheduler
/// finds it to retire, notify. The slot's index goes back before its count, so a take the
/// count admits finds an index, as a permit taken without the scheduler counts on. An ordinary
/// slot goes back with the weight it was taken with, the group's, which the word its finish
/// returns still holds: nothing adds weight to a group once it has started.
pub(crate) fn complete<Req, Res>(
    shared: &Shared<Req, Res>,
    dispatch: &Dispatch,
    notifier: Notifier,
) {
    conclude(shared, dispatch, LED, notifier);
}

/// What [`complete`] and a runner's [`Pool::complete`] both do, with the mark that says which
/// side it is from: [`LED`], or none.
///
/// A runner finishes the members it was sent with itself, and wakes them, if nobody can
/// still join the group by its key: [`finish_sent`]. Then the scheduler has only the group to
/// retire, whenever it next ticks, and is notified only for what cannot wait for that.
fn conclude<Req, Res>(
    shared: &Shared<Req, Res>,
    dispatch: &Dispatch,
    side: u32,
    notifier: Notifier,
) {
    if dispatch.group == 0 {
        // A dispatch its caller formed, with no group: its grant word says who ends it.
        acquire::end_direct(shared, dispatch, side != LED, false, notifier);
        return;
    }
    let group = shared.groups.get(dispatch.group);
    group.close();
    let (prior, late) = group.end();
    if side != LED && prior.progress().over() {
        // A runner's second `complete` of a group, or one that comes after the group's leader
        // ended it: over already. Whoever recorded that gave the slot back, and may still lie
        // where this would be put. A bug in whoever called, which a build that checks says.
        debug_assert!(false, "a group is completed once");
        return;
    }
    if side != LED && prior.progress().started() {
        // Read after the moves above found the group started, so it is this group's.
        let sent =
            shared.heads[usize::from(dispatch.group)].load(core::sync::atomic::Ordering::Relaxed);
        if sent & RUNS != 0 {
            finish_sent(shared, dispatch, sent, prior.weight(), late, notifier);
            return;
        }
    }
    shared.slots.release(dispatch.slot);
    if dispatch.exclusive {
        shared.status.end_exclusive();
    } else if dispatch.bypass {
        shared.status.release_bypass();
    } else {
        shared.status.release(prior.weight());
    }
    shared.retire(u32::from(dispatch.group) | side);
    shared.notify_as(notifier);
}

/// The mark, on an entry of what has ended, for a group whose runner finished the members it
/// was sent with: the scheduler finishes whoever joined after, and nobody else.
pub(crate) const DONE: u32 = 1 << 19;

/// In a group's word of [`Shared::heads`]: it went to a runner, which finishes the members it
/// was sent with as it completes the group.
pub(crate) const RUNS: u64 = 1 << 32;

/// What [`Shared::heads`] holds for a group sent with `leader` the first to join and `last` the
/// last.
#[inline]
pub(crate) const fn sent_with(leader: u16, last: u16, runs: bool) -> u64 {
    leader as u64 | (last as u64) << 16 | if runs { RUNS } else { 0 }
}

/// How many groups a pool of `requests` requests and `slots` slots keeps.
///
/// A group whose runner has finished its members stands until a tick retires it, while the
/// indices its members held may lead groups again: so a pool keeps more groups than
/// requests. Of the groups the scheduler has yet to retire, those that held a slot when it
/// last took what had ended are no more than slots, since a runner gives the slot back only
/// once it has put its group where the next take finds it. Any other started since, in the
/// tick that took, once that tick had attached all it attaches: so nothing attached since leads
/// from an index such a group's members freed, and those groups and the ones that stand each
/// have a leader of their own. A group for every request, then, and one more for every slot.
/// A pool so large that group indices would run out keeps one for each request, and its
/// scheduler finishes every member itself, as it always did.
pub(crate) fn groups_for(requests: u16, slots: u16) -> u16 {
    requests.checked_add(slots).unwrap_or(requests)
}

/// How many of a group's members whoever completes it wakes after the slot is back; the rest
/// it wakes as it finishes them.
const WAKES: usize = 16;

/// A runner is done with a group nobody can still join by its key: finish the members it was sent
/// with, `sent`, each by the one move that finishes a request; put the group where the scheduler
/// finds it to retire; give the slot back; wake the members; and notify the scheduler only if it
/// has something to do now.
///
/// The members are the pool's own record of the dispatch, not the caller's: a `Dispatch`
/// is plain data that safe code can write. They are finished before the group is put, so the
/// scheduler never retires a group a member still sits on. The slot goes back after the put,
/// which is what bounds the groups that stand with their members gone ([`groups_for`]). And
/// the members are woken after the slot is back, since a waker may take a while, and before
/// the notification, so that under a driver whose wake runs the scheduler next it is the scheduler
/// that runs next, with the slot to give away. A request is finished once its reader word
/// says so; the wake may come after its index has been freed and claimed again, as it may
/// for any finisher taken off its processor between the two, and then wakes the claimer for
/// nothing.
///
/// The notification is owed for what a permit given back owes it for ([`acquire::owed`]): a rank
/// marked that the slot lets through, an active exclusive state, an acquire that waits as the sole
/// waiter. And for a follower attached after the group left, which only the scheduler finishes:
/// `late`, read in the word this group's end returned. Otherwise the group waits where it lies for
/// the next tick, whatever brings it, and until then holds its index and its key, and nothing else.
#[inline]
fn finish_sent<Req, Res>(
    shared: &Shared<Req, Res>,
    dispatch: &Dispatch,
    sent: u64,
    weight: u16,
    late: bool,
    notifier: Notifier,
) {
    let (leader, last) = (sent as u16, (sent >> 16) as u16);
    let mut wakes = [0_u16; WAKES];
    let mut waking = 0;
    let mut member = leader;
    loop {
        let node = shared.requests.get(member);
        // Read first: finishing it may free its index, and a claim clears the link.
        let next = node.next();
        if node.readers().finish().deserted() {
            release(shared, member);
        } else if waking < WAKES {
            wakes[waking] = member;
            waking += 1;
        } else {
            probe!(WakeFinish);
            node.wake();
        }
        if member == last {
            break;
        }
        member = next;
    }
    shared.retire(u32::from(dispatch.group) | DONE);
    shared.slots.release(dispatch.slot);
    let owed = if dispatch.exclusive {
        shared.status.end_exclusive();
        true
    } else if dispatch.bypass {
        shared.status.release_bypass();
        true
    } else {
        acquire::owed(shared, shared.status.release(weight), weight)
    };
    for &member in &wakes[..waking] {
        probe!(WakeFinish);
        shared.requests.get(member).wake();
    }
    if owed || late {
        shared.notify_as(notifier);
    }
}

#[cfg(feature = "tower")]
impl<'a, Req, Res> Ticket<'a, Req, Res> {
    /// Take the borrow off. Nothing is cancelled or left: whoever has the raw ticket owes it.
    #[inline]
    pub(crate) fn into_raw(self) -> RawTicket {
        let raw = self.held;
        core::mem::forget(self);
        raw
    }

    /// Put the borrow back on.
    ///
    /// ## Safety
    ///
    /// `raw` came from [`into_raw`](Ticket::into_raw) on a ticket of `pool`, and is put back
    /// together once: the request it names has one poller, and is left once.
    #[inline]
    pub(crate) unsafe fn from_raw(
        pool: &'a Pool<Req, Res>,
        raw: RawTicket,
    ) -> Ticket<'a, Req, Res> {
        Ticket { pool, held: raw }
    }
}

impl<'a, Req, Res> Ticket<'a, Req, Res> {
    /// The ticket of the request at `index`, which the caller has claimed.
    #[inline]
    fn live(pool: &'a Pool<Req, Res>, index: u16) -> Ticket<'a, Req, Res> {
        Ticket {
            pool,
            held: RawTicket::live(index),
        }
    }

    /// A ticket for no request: the pool had no room for one, when `profile` was asked for.
    #[cold]
    fn full(pool: &'a Pool<Req, Res>, profile: Profile) -> Ticket<'a, Req, Res> {
        pool.shared.metrics.full();
        Ticket {
            pool,
            held: RawTicket::none(RawTicket::FULL, profile),
        }
    }

    /// A ticket for no request: the pool was shedding work of `profile`'s priority when it
    /// was asked for. The scheduler never hears of it.
    #[cold]
    fn rejected(pool: &'a Pool<Req, Res>, profile: Profile) -> Ticket<'a, Req, Res> {
        pool.shared.metrics.rejected();
        Ticket {
            pool,
            held: RawTicket::none(RawTicket::REJECTED, profile),
        }
    }

    /// Was the request rejected before it was claimed, which the first poll is yet to say?
    pub(crate) fn is_rejected(&self) -> bool {
        self.held.0 & RawTicket::REJECTED != 0
    }

    #[inline]
    pub(crate) fn pool(&self) -> &'a Pool<Req, Res> {
        self.pool
    }

    fn shared(&self) -> &'a Shared<Req, Res> {
        &self.pool.shared
    }

    /// Returns the request's 1-based index (`1..=max_requests`), as passed to
    /// [`Pool::members`], [`Pool::payload`], and [`Pool::respond`].
    ///
    /// Returns `0` if no request record was claimed because the pool was full or shedding this
    /// priority. Once the request finishes and all readers drop, the pool reuses the index.
    #[inline]
    pub fn index(&self) -> u16 {
        self.held.index()
    }

    #[cfg(test)]
    pub(crate) fn request(&self) -> crate::request::Request {
        self.shared().requests.get(self.index()).word().load()
    }

    /// Returns the request's current [`Profile`], reflecting any priority promotions since
    /// submission.
    pub fn profile(&self) -> Profile {
        if let TicketPhase::Full(profile) | TicketPhase::Rejected(profile) = self.held.phase() {
            return profile;
        }
        self.shared()
            .requests
            .get(self.index())
            .word()
            .load()
            .profile()
    }

    /// Returns the request's current lifecycle [`State`].
    ///
    /// [`State::Done`] and [`State::Rejected`] are terminal states; [`State::Queued`] and
    /// [`State::Scheduled`] are point-in-time snapshots. Tickets that failed to claim a record
    /// (full or shed) report [`State::Rejected`].
    pub fn state(&self) -> State {
        if self.index() == 0 {
            return State::Rejected;
        }
        self.shared().requests.get(self.index()).state()
    }

    /// Raises the request's priority to at least `priority`, re-enqueueing it and notifying the
    /// scheduler if this call increased its priority.
    ///
    /// Does nothing if the request is already at or above `priority`, has already finished, or
    /// never claimed a request record.
    pub fn promote(&self, priority: Priority) {
        if !self.held.is_live() {
            return;
        }
        let shared = self.shared();
        let node = shared.requests.get(self.index());
        let prior = node.word().promote(priority);
        if prior.profile().priority() < priority {
            shared.push(self.index(), priority);
        }
    }

    /// Polls the ticket for its [`Outcome`], registering `cx.waker()` if the request has not
    /// yet finished.
    ///
    /// When the request finishes, returns [`Outcome::Done`] holding a [`Response`] reader handle
    /// to the response cell (the ticket's own or its leader's), or [`Outcome::NoResponse`] if
    /// the runner did not store one. Polling again returns another handle. Tickets that failed
    /// to claim a record resolve immediately to [`Outcome::Full`] or [`Outcome::Rejected`].
    ///
    /// Because multiple readers on different threads can dereference the same response cell
    /// concurrently, `Res` must be `Sync`:
    ///
    /// ```compile_fail,E0277
    /// use std::{
    ///     cell::Cell,
    ///     task::{
    ///         Context,
    ///         Waker,
    ///     },
    /// };
    ///
    /// use gateline::{
    ///     Policy,
    ///     Pool,
    ///     Submission,
    ///     profile::Profile,
    /// };
    ///
    /// let (pool, _scheduler) = Pool::<(), Cell<u64>>::new(1, 4, Policy::for_slots(1));
    /// let mut ticket = pool.submit(Submission::new(Profile::read(), ()));
    /// let _ = ticket.poll(&mut Context::from_waker(Waker::noop()));
    /// ```
    ///
    /// # Panics
    ///
    /// Panics if the underlying response already has `2^30` active readers.
    pub fn poll(&mut self, cx: &mut Context<'_>) -> Poll<Outcome<'a, Req, Res>>
    where
        Res: Sync,
    {
        if self.index() == 0 {
            return Poll::Ready(if self.is_rejected() {
                Outcome::Rejected
            } else {
                Outcome::Full
            });
        }
        let shared = self.shared();
        let node = shared.requests.get(self.index());
        // SAFETY: the ticket is the request's one poller: it holds the index until it is
        // dropped, and polling takes `&mut self`, so its own registrations come one after
        // another. What wrote the slot before them, the index's last release, freed the index
        // after it did, and the slab claim this ticket's index came from acquired that.
        unsafe { node.register(cx.waker()) };
        match node.state() {
            State::Done => {
                self.held.0 |= RawTicket::FINISHED;
                let at = match node.leader() {
                    0 => self.index(),
                    leader => leader,
                };
                // SAFETY: the ticket holds its own index, which holds a claim on `at` until it
                // is released, and the response handed out holds one of its own, so the cell
                // stays full and untaken while the response lives. The leader was written before
                // the finish, which `state` acquired.
                Poll::Ready(match unsafe { shared.requests.response(at).peek() } {
                    Some(value) => {
                        shared.requests.get(at).readers().add();
                        Outcome::Done(Response {
                            value: NonNull::from(value),
                            shared,
                            index: at,
                            _value: PhantomData,
                        })
                    }
                    None => Outcome::NoResponse,
                })
            }
            State::Rejected => {
                self.held.0 |= RawTicket::FINISHED;
                Poll::Ready(Outcome::Rejected)
            }
            State::Queued | State::Scheduled => Poll::Pending,
        }
    }
}

impl<'a, Req, Res: Sync> Future for Ticket<'a, Req, Res> {
    type Output = Outcome<'a, Req, Res>;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Outcome<'a, Req, Res>> {
        Ticket::poll(self.get_mut(), cx)
    }
}

impl<Req, Res> Drop for Ticket<'_, Req, Res> {
    /// Cancels the request if it has not yet finished, then releases this ticket's reader claim.
    fn drop(&mut self) {
        let index = self.index();
        if index == 0 {
            // No request, and so nothing to cancel or to leave.
            return;
        }
        let shared = self.shared();
        if self.held.is_live() {
            shared.requests.get(index).word().cancel();
        }
        leave(shared, index);
    }
}

impl<'a, Req, Res> Response<'a, Req, Res> {
    /// The response in the cell of the finished request at `index`, which the caller has
    /// read as full: read on the strength of a claim on that cell which the caller hands
    /// over to it, so that no reader is counted in and none out. No load.
    ///
    /// ## Safety
    ///
    /// The caller holds one claim on the cell at `index`, of a finished request, has read
    /// that cell as full since it held the claim, and gives the claim up to the response
    /// returned: it leaves that cell no more on its own account.
    #[inline]
    pub(crate) unsafe fn claimed(shared: &'a Shared<Req, Res>, index: u16) -> Self
    where
        Res: Sync,
    {
        // SAFETY: full, by the caller's word, and its claim keeps the cell so and untaken;
        // the response holds that claim from here.
        let value = unsafe { shared.requests.response(index).full() };
        Response {
            value: NonNull::from(value),
            shared,
            index,
            _value: PhantomData,
        }
    }
}

impl<Req, Res> Response<'_, Req, Res> {
    /// Moves the response value out of the pool if this is the sole remaining reader of a
    /// finished request, releasing its request record immediately.
    ///
    /// Returns `Err(self)` if another [`Response`], live [`Ticket`], or follower still holds a
    /// reader claim on the cell (awaiting a [`Ticket`] consumes it).
    pub fn try_unwrap(self) -> Result<Res, Self> {
        // Out of `self` first: the release below frees the index, and the next claimer's runner
        // may fill the cell before this returns, so nothing may be borrowed from the cell here.
        // The value is a pointer for the same reason: a reference in a by-value argument is
        // protected for the whole call, this one's or a caller's that moved the response.
        let this = ManuallyDrop::new(self);
        let (shared, index) = (this.shared, this.index);
        if !shared.requests.get(index).readers().load().last_out() {
            return Err(ManuallyDrop::into_inner(this));
        }
        // The one claim is ours, so nobody can add, and the request is finished, so nothing
        // more goes in: the cell is ours to take.
        let value = shared
            .requests
            .response(index)
            .take()
            .expect("full: this response read it");
        // Last out with no write, as `AtomicReaders::leave_frees` is.
        release(shared, index);
        Ok(value)
    }
}

impl<Req, Res> Deref for Response<'_, Req, Res> {
    type Target = Res;

    #[inline]
    fn deref(&self) -> &Res {
        // SAFETY: the response's claim keeps the cell full and untaken while the response lives,
        // and the borrow ends with the response's.
        unsafe { self.value.as_ref() }
    }
}

impl<'a, Req, Res> Clone for Response<'a, Req, Res> {
    /// Clones this handle by incrementing the response cell's reader count; does not require
    /// `Res: Clone`.
    ///
    /// # Panics
    ///
    /// Panics if the underlying response already has `2^30` active readers.
    fn clone(&self) -> Response<'a, Req, Res> {
        self.shared.requests.get(self.index).readers().add();
        Response { ..*self }
    }
}

impl<Req, Res> Drop for Response<'_, Req, Res> {
    /// Releases this reader claim; if it was the last reader of a finished request, drops the
    /// response value and frees the request record.
    fn drop(&mut self) {
        leave(self.shared, self.index);
    }
}

impl<Req, Res: fmt::Debug> fmt::Debug for Response<'_, Req, Res> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        fmt::Debug::fmt(&**self, f)
    }
}

impl<Req, Res: PartialEq> PartialEq for Response<'_, Req, Res> {
    fn eq(&self, other: &Response<'_, Req, Res>) -> bool {
        **self == **other
    }
}

impl<Req, Res: Eq> Eq for Response<'_, Req, Res> {}

/// The request's group is over, or it never had one: whoever decides that is done with it. One
/// `fetch_or` on the reader word, the only move that finishes a request. If nobody was
/// reading, the request is released here, its waker with it; otherwise its caller is woken in
/// place, by reference, and whoever is last out releases it, waker and all. The wake holds the
/// waker slot while the waker's `wake_by_ref` runs; see `UniqueWaker`.
///
/// By the scheduler, of every request it attaches; and by whoever ends a direct dispatch nobody
/// joined, of its one request. One finisher a request either way.
pub(crate) fn finish<Req, Res>(shared: &Shared<Req, Res>, index: u16) {
    let node = shared.requests.get(index);
    if node.readers().finish().deserted() {
        release(shared, index);
    } else {
        probe!(WakeFinish);
        node.wake();
    }
}

/// One reader out of `index`, by the holder of one claim on it: one load if that settles it,
/// as it does for the last reader of a finished request, and one `fetch_sub` otherwise; see
/// [`AtomicReaders::leave_frees`](crate::readers::AtomicReaders::leave_frees). If it was the
/// last out of a finished request, this releases it.
#[inline]
pub(crate) fn leave<Req, Res>(shared: &Shared<Req, Res>, index: u16) {
    if shared.requests.get(index).readers().leave_frees() {
        release(shared, index);
    }
}

/// The last reader is out of a finished request, or the scheduler finished it with nobody
/// reading: drop the payload no runner took and the response no caller took, leave the leader's
/// cell if the request read it, take the waker out, and free the index, last; then drop the
/// waker, so a waker's drop that panics cannot keep the index. If that leave was the last out
/// of the leader, release the leader the same way. An empty cell costs a load, and the leave a
/// load if the request was its leader's last reader. All of it is on the request's record,
/// which the releaser has just read, so it moves no line.
///
/// The waker is taken out here so it is not kept past its request: a task that registered at
/// the index and went away is not held alive by the pool, and a request finished before its
/// first poll does not wake the task the index served before. One case keeps it: the finish's
/// wake still holding the slot, which it does for the length of the waker's `wake_by_ref`, when
/// the last reader, who saw the finish without waiting for the wake, gets here. The take then
/// leaves the waker, and the index's next claimer replaces it with its first registration, or
/// keeps it if it wakes the same task, and the next release takes it; until a claim comes, it
/// stays, one waker per index at most, as long as the pool.
///
/// Exactly once, whoever calls it. The reader word reads finished with nobody reading after
/// exactly one move, a [`leave`] that was the last out or a finish that found nobody, and only
/// that move's maker calls this; so each thing here is done once, with no flag to say by
/// whom. Nothing else touches the cells by then: the finish comes after the runner is done,
/// if there was one, and no reader is left.
///
/// A loop, not a call back through `leave`, so the stack is the same however long the chain
/// of leaders. The scheduler keeps a chain to one link, bar a race (see its `resolve_target`), but
/// nothing here leans on that. The leader is read before the index is freed, since a claim
/// resets it.
#[inline]
pub(crate) fn release<Req, Res>(shared: &Shared<Req, Res>, mut index: u16) {
    loop {
        let record = shared.requests.record(index);
        record.payload.clear();
        record.response.clear();
        let leader = record.node.leader();
        let last_out = leader != 0 && shared.requests.get(leader).readers().leave_frees();
        // SAFETY: the last claim is out, so nobody polls the index, and the next claimer's
        // registrations come after the release below, which its claim acquires.
        let waker = unsafe { record.node.take_waker() };
        shared.requests.release(index);
        drop(waker);
        if !last_out {
            return;
        }
        index = leader;
    }
}
