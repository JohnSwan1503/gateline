//! Fluent builders for configuring and spawning [`Pool`] and [`DynamicPool`] instances.

use core::{
    marker::PhantomData,
    time::Duration,
};

use crate::{
    driver,
    erased::Erased,
    policy::Policy,
    pool::{
        DynamicPool,
        Pool,
    },
    profile::Priority,
    scheduler::{
        Dispatch,
        Scheduler,
    },
};

/// Configures a [`Pool`] before building or spawning its scheduler.
///
/// Created by [`Pool::builder`] or [`Pool::slots`]. Every policy knob has a sensible default, so
/// a pool can be constructed in a single call:
///
/// ```
/// use gateline::{
///     Pool,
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
/// // 8 database connection slots, with the scheduler on a dedicated thread.
/// let (pool, scheduler) = Pool::slots(8).spawn();
///
/// let permit = block_on(pool.acquire(Profile::read())).expect("slot free");
/// assert!((1..=8).contains(&permit.slot()));
/// drop(permit);
///
/// scheduler.stop();
/// scheduler.join().unwrap();
/// ```
///
/// Common settings have dedicated builder methods; less common [`Policy`] fields can be adjusted
/// via [`Builder::policy`]:
///
/// ```
/// use std::time::Duration;
///
/// use gateline::{
///     Pool,
///     profile::Priority,
/// };
///
/// let (pool, scheduler) = Pool::<u64, String>::builder(8)
///     .max_requests(1_000)
///     .slot_limit(Priority::Background, 6)
///     .batch_linger(Duration::from_millis(1))
///     .policy(|policy| policy.bypass_slots = 2)
///     .build();
/// assert_eq!(scheduler.policy().slot_limits, [4, 6, 8, 8]);
/// assert_eq!(pool.status().slots(), 8);
/// ```
///
/// # Finishing
///
/// - [`Builder::spawn`] (or `Builder::spawn_tokio` with the `tokio` feature) starts the
///   scheduler for caller-driven pools ([`Pool::acquire`], [`Pool::share`], [`Pool::batch`],
///   [`Pool::enter`]).
/// - [`Builder::spawn_with`] (or `Builder::spawn_tokio_with` /
///   `Builder::spawn_tokio_combining_with` with the `tokio` feature) starts the scheduler with a
///   dispatch callback for runner-driven pools ([`Pool::submit`]).
/// - [`Builder::build`] returns `(Pool, Scheduler)` without spawning a driver, for manual
///   ticking or custom [`driver`] integration.
#[must_use = "a builder makes nothing until `build` or one of the `spawn` methods is called"]
pub struct Builder<Req = (), Res = ()> {
    slots: u16,
    /// `None` until set: the default is worked out from the slots.
    max_requests: Option<u16>,
    policy: Policy,
    _carries: PhantomData<fn(Req) -> Res>,
}

/// Requests in flight for each slot, when nobody says: the README's eight slots and 256.
const REQUESTS_PER_SLOT: u16 = 32;

/// And at least this many, however few the slots.
const MIN_REQUESTS: u16 = 64;

impl<Req, Res> Pool<Req, Res> {
    /// Returns a [`Builder`] for a pool with `slots` concurrency slots.
    ///
    /// For a permit-only pool that carries no payloads or responses, see [`Pool::slots`].
    pub fn builder(slots: u16) -> Builder<Req, Res> {
        Builder {
            slots,
            max_requests: None,
            policy: Policy::for_slots(slots),
            _carries: PhantomData,
        }
    }
}

impl Pool<(), ()> {
    /// Returns a [`Builder`] for a permit-only pool (`Pool<(), ()>`) with `slots` concurrency
    /// slots, avoiding explicit type parameters.
    ///
    /// ```
    /// use gateline::Pool;
    ///
    /// let (pool, _scheduler) = Pool::slots(8).max_requests(1_000).build();
    /// assert_eq!(pool.status().slots(), 8);
    /// ```
    pub fn slots(slots: u16) -> Builder<(), ()> {
        Pool::builder(slots)
    }
}

impl<Req, Res> Builder<Req, Res> {
    /// Sets the maximum number of live requests the pool can track at once (both running and
    /// queued), bounding the queue.
    ///
    /// Once full, additional requests fail immediately with [`Error::Full`](crate::Error::Full),
    /// [`Entered::Full`](crate::Entered::Full), or [`Outcome::Full`](crate::Outcome::Full).
    /// Defaults to `32 * slots` with a minimum of `64`. A request holds its record until its
    /// caller drops its [`Response`](crate::Response), so size this with headroom.
    pub fn max_requests(mut self, requests: u16) -> Builder<Req, Res> {
        self.max_requests = Some(requests);
        self
    }

    /// Caps admission for `priority` to at most `slots` concurrent busy slots, reserving the
    /// remainder for higher priorities.
    ///
    /// Defaults to 50% of slots for [`Priority::BestEffort`], 75% for [`Priority::Background`],
    /// and 100% for [`Priority::Interactive`] and [`Priority::Critical`].
    pub fn slot_limit(mut self, priority: Priority, slots: u16) -> Builder<Req, Res> {
        self.policy.slot_limits[priority.index()] = slots;
        self
    }

    /// Caps admission for `priority` while total in-flight weight is at or above `weight`.
    ///
    /// Weight is set per request via [`Pool::acquire_weighted`] or
    /// [`Submission::with_weight`](crate::Submission::with_weight). Checked before adding the
    /// incoming request's weight, so a single heavy request can still enter while in-flight
    /// weight is below `weight`. Defaults to unbounded (`u32::MAX`).
    pub fn weight_limit(mut self, priority: Priority, weight: u32) -> Builder<Req, Res> {
        self.policy.weight_limits[priority.index()] = weight;
        self
    }

    /// Sets how long [`Priority::Background`] work waits behind [`Priority::Interactive`] work
    /// before being promoted ahead of it.
    ///
    /// Defaults to 100 ms.
    pub fn starvation_timeout(mut self, starvation_timeout: Duration) -> Builder<Req, Res> {
        self.policy.starvation_timeout = starvation_timeout;
        self
    }

    /// Sets the in-flight coalescing window for all four priorities.
    ///
    /// After a keyed coalescing request starts running, callers arriving with the same key
    /// within `window` share its response rather than starting a new run. `Duration::ZERO`
    /// coalesces only callers already waiting when the run starts. Defaults to 1 ms.
    pub fn coalesce_window(mut self, window: Duration) -> Builder<Req, Res> {
        self.policy.coalesce_window = [window; 4];
        self
    }

    /// Sets how long a non-full batch waits for additional callers before dispatching.
    ///
    /// Defaults to `Duration::ZERO` (batches only group requests that accumulated while waiting
    /// for a slot).
    pub fn batch_linger(mut self, linger: Duration) -> Builder<Req, Res> {
        self.policy.batch_linger = linger;
        self
    }

    /// Caps `priority` to the first `requests` entries of the request table, reserving the rest
    /// as headroom for higher priorities.
    ///
    /// Defaults to a priority-scaled prefix of `max_requests`; see [`Policy::request_limits`].
    pub fn request_limit(mut self, priority: Priority, requests: u16) -> Builder<Req, Res> {
        self.policy.request_limits[priority.index()] = Some(requests);
        self
    }

    /// Controls whether [`Pool::raise_floor`] rejects lower-priority work immediately (like
    /// [`Pool::shed_below`]) instead of queueing it.
    ///
    /// Defaults to `false`; see [`Policy::reject_below_floor`].
    pub fn reject_below_floor(mut self, reject: bool) -> Builder<Req, Res> {
        self.policy.reject_below_floor = reject;
        self
    }

    /// Mutates the underlying [`Policy`] directly for settings without dedicated builder methods.
    pub fn policy(mut self, change: impl FnOnce(&mut Policy)) -> Builder<Req, Res> {
        change(&mut self.policy);
        self
    }

    /// Builds the [`Pool`] and [`Scheduler`] without starting a driver thread or task.
    ///
    /// Pass the scheduler to [`driver::spawn`] (or a Tokio driver), or call [`Scheduler::tick`]
    /// manually in tests.
    pub fn build(self) -> (Pool<Req, Res>, Scheduler<Req, Res>) {
        let max_requests = self.max_requests.unwrap_or_else(|| {
            self.slots
                .saturating_mul(REQUESTS_PER_SLOT)
                .max(MIN_REQUESTS)
        });
        Pool::new(self.slots, max_requests, self.policy)
    }
}

impl<Req, Res> Builder<Req, Res>
where
    Req: Send + 'static,
    Res: Send + 'static,
{
    /// Builds the pool and runs its scheduler on a dedicated OS thread, for caller-driven pools
    /// ([`Pool::acquire`], [`Pool::share`], [`Pool::batch`], [`Pool::enter`]).
    ///
    /// Any requests sent via [`Pool::submit`] complete immediately with
    /// [`Outcome::NoResponse`](crate::Outcome::NoResponse). Call [`driver::Handle::stop`] and
    /// [`driver::Handle::join`] to shut down cleanly; dropping the handle detaches the thread.
    pub fn spawn(self) -> (Pool<Req, Res>, driver::Handle) {
        self.spawn_with(complete_without_response)
    }

    /// Builds the pool and runs its scheduler on a dedicated OS thread with a `dispatch`
    /// callback for runner-driven work ([`Pool::submit`]).
    ///
    /// `dispatch` is invoked on the scheduler thread for each admitted [`Dispatch`]. It should
    /// hand the work off (for example, to a worker thread pool or channel) and return quickly
    /// without blocking the scheduler loop. Workers typically wrap the dispatch with
    /// [`Pool::job`] to iterate payloads, store responses, and release the slot on drop.
    pub fn spawn_with(
        self,
        mut dispatch: impl FnMut(&Pool<Req, Res>, Dispatch) + Send + 'static,
    ) -> (Pool<Req, Res>, driver::Handle) {
        let (pool, scheduler) = self.build();
        let handed = pool.clone();
        let handle = driver::spawn(pool.clone(), scheduler, move |work| {
            dispatch(&handed, work);
        });
        (pool, handle)
    }

    /// Builds the pool and runs its scheduler on the current Tokio runtime using
    /// [`driver::tokio::spawn_combining`], for caller-driven pools ([`Pool::acquire`],
    /// [`Pool::share`], [`Pool::batch`], [`Pool::enter`]).
    ///
    /// When the scheduler is parked, callers and permit releasers tick it inline instead of
    /// waking the background task; the Tokio task handles deadlines and contention. Any requests
    /// sent via [`Pool::submit`] complete with [`Outcome::NoResponse`](crate::Outcome::NoResponse).
    /// Call [`driver::tokio::Handle::stop`] and [`driver::tokio::Handle::join`] to shut down
    /// cleanly; dropping the handle leaves the task running until the runtime exits.
    ///
    /// # Panics
    ///
    /// Panics if called outside a Tokio runtime, or on a runtime built without `enable_time`.
    #[cfg(feature = "tokio")]
    pub fn spawn_tokio(self) -> (Pool<Req, Res>, driver::tokio::Handle) {
        self.spawn_tokio_combining_with(complete_without_response)
    }

    /// Builds the pool and runs its scheduler on the current Tokio runtime via
    /// [`driver::tokio::spawn`], invoking `dispatch` on the scheduler task for each
    /// [`Pool::submit`] group.
    ///
    /// `dispatch` should offload work (for example, via `tokio::spawn` or a channel) rather than
    /// blocking the scheduler task. For lower-latency inline ticking under
    /// [`driver::tokio::spawn_combining`], see [`Builder::spawn_tokio_combining_with`].
    ///
    /// ```
    /// use gateline::{
    ///     Outcome,
    ///     Pool,
    ///     Submission,
    ///     profile::Profile,
    /// };
    ///
    /// # tokio::runtime::Builder::new_current_thread().enable_time().build().unwrap().block_on(async {
    /// let (pool, scheduler) = Pool::<u64, String>::builder(8).spawn_tokio_with(|pool, dispatch| {
    ///     let pool = pool.clone();
    ///     tokio::spawn(async move {
    ///         let job = pool.job(dispatch);
    ///         for member in job.members() {
    ///             if let Some(user_id) = member.payload() {
    ///                 let _ = member.respond(format!("user-{user_id}"));
    ///             }
    ///         }
    ///     });
    /// });
    ///
    /// let ticket = pool.submit(Submission::new(Profile::read(), 42));
    /// let Outcome::Done(response) = ticket.await else {
    ///     panic!("expected response")
    /// };
    /// assert_eq!(*response, "user-42");
    /// drop(response);
    ///
    /// scheduler.stop();
    /// scheduler.join().await.unwrap();
    /// # });
    /// ```
    ///
    /// # Panics
    ///
    /// Panics if called outside a Tokio runtime, or on a runtime built without `enable_time`.
    #[cfg(feature = "tokio")]
    pub fn spawn_tokio_with(
        self,
        mut dispatch: impl FnMut(&Pool<Req, Res>, Dispatch) + Send + 'static,
    ) -> (Pool<Req, Res>, driver::tokio::Handle) {
        let (pool, scheduler) = self.build();
        let handed = pool.clone();
        let handle = driver::tokio::spawn(pool.clone(), scheduler, move |work| {
            dispatch(&handed, work);
        });
        (pool, handle)
    }

    /// Builds the pool and runs its scheduler on the current Tokio runtime via
    /// [`driver::tokio::spawn_combining`], invoking `dispatch` either on the scheduler task or
    /// inline on a calling thread when the scheduler is idle.
    ///
    /// Because `dispatch` can run on any submitting or completing thread, it must be `Fn + Sync`
    /// and fast (callers wait for it to return before proceeding). Do not capture a cloned
    /// [`Pool`] inside `dispatch`: the pool retains the closure for inline combining, so
    /// capturing a pool handle creates an `Arc` cycle; use the `&Pool` passed as the first
    /// argument instead.
    ///
    /// ```
    /// use gateline::{
    ///     Outcome,
    ///     Pool,
    ///     Submission,
    ///     profile::Profile,
    /// };
    ///
    /// # tokio::runtime::Builder::new_current_thread().enable_time().build().unwrap().block_on(async {
    /// let (pool, scheduler) =
    ///     Pool::<u64, String>::builder(4).spawn_tokio_combining_with(|pool, dispatch| {
    ///         let job = pool.job(dispatch);
    ///         for member in job.members() {
    ///             if let Some(user_id) = member.payload() {
    ///                 let _ = member.respond(format!("user-{user_id}"));
    ///             }
    ///         }
    ///     });
    ///
    /// let ticket = pool.submit(Submission::new(Profile::read(), 42));
    /// let Outcome::Done(response) = ticket.await else {
    ///     panic!("expected response")
    /// };
    /// assert_eq!(*response, "user-42");
    /// drop(response);
    ///
    /// scheduler.stop();
    /// scheduler.join().await.unwrap();
    /// # });
    /// ```
    ///
    /// # Panics
    ///
    /// Panics if called outside a Tokio runtime, or on a runtime built without `enable_time`.
    #[cfg(feature = "tokio")]
    pub fn spawn_tokio_combining_with(
        self,
        dispatch: impl Fn(&Pool<Req, Res>, Dispatch) + Send + Sync + 'static,
    ) -> (Pool<Req, Res>, driver::tokio::Handle) {
        let (pool, scheduler) = self.build();
        let lent = pool.lend();
        let handle = driver::tokio::spawn_combining(pool.clone(), scheduler, move |work| {
            // SAFETY: whoever calls this holds the pool for the length of the call. The
            // closure is kept in two places. The pool keeps it, and calls it only in
            // `Pool::submit`, for the caller whose handle that was called on. And the driver
            // keeps it beside the scheduler, where only a tick calls it: the scheduler holds
            // the pool, and the driver drops the two together.
            let pool = unsafe { lent.pool() };
            dispatch(&pool, work);
        });
        (pool, handle)
    }
}

/// Configures a [`DynamicPool`] before building or spawning its scheduler.
///
/// Created by [`DynamicPool::builder`]. Exposes the same configuration methods and defaults as
/// [`Builder`], finishing with [`DynamicBuilder::build`], [`DynamicBuilder::spawn`], or (with
/// the `tokio` feature) `DynamicBuilder::spawn_tokio`.
#[must_use = "a builder makes nothing until `build` or one of the `spawn` methods is called"]
pub struct DynamicBuilder {
    inner: Builder<Erased, Erased>,
}

impl DynamicPool {
    /// Returns a [`DynamicBuilder`] for a dynamic pool with `slots` concurrency slots.
    ///
    /// ```
    /// use gateline::DynamicPool;
    ///
    /// let (pool, scheduler) = DynamicPool::builder(8).max_requests(1_000).spawn();
    /// assert_eq!(pool.status().slots(), 8);
    ///
    /// scheduler.stop();
    /// scheduler.join().unwrap();
    /// ```
    pub fn builder(slots: u16) -> DynamicBuilder {
        DynamicBuilder {
            inner: Pool::builder(slots),
        }
    }
}

impl DynamicBuilder {
    /// Sets the maximum number of live requests the pool can track at once. See
    /// [`Builder::max_requests`].
    pub fn max_requests(self, requests: u16) -> DynamicBuilder {
        self.with(|builder| builder.max_requests(requests))
    }

    /// Caps admission for `priority` to at most `slots` concurrent busy slots. See
    /// [`Builder::slot_limit`].
    pub fn slot_limit(self, priority: Priority, slots: u16) -> DynamicBuilder {
        self.with(|builder| builder.slot_limit(priority, slots))
    }

    /// Caps admission for `priority` while total in-flight weight is at or above `weight`. See
    /// [`Builder::weight_limit`].
    pub fn weight_limit(self, priority: Priority, weight: u32) -> DynamicBuilder {
        self.with(|builder| builder.weight_limit(priority, weight))
    }

    /// Sets how long background work waits before starvation promotion. See
    /// [`Builder::starvation_timeout`].
    pub fn starvation_timeout(self, starvation_timeout: Duration) -> DynamicBuilder {
        self.with(|builder| builder.starvation_timeout(starvation_timeout))
    }

    /// Sets the in-flight coalescing window for all priorities. See [`Builder::coalesce_window`].
    pub fn coalesce_window(self, window: Duration) -> DynamicBuilder {
        self.with(|builder| builder.coalesce_window(window))
    }

    /// Sets how long a non-full batch waits for additional callers before dispatching. See
    /// [`Builder::batch_linger`].
    pub fn batch_linger(self, linger: Duration) -> DynamicBuilder {
        self.with(|builder| builder.batch_linger(linger))
    }

    /// Caps `priority` to the first `requests` entries of the request table. See
    /// [`Builder::request_limit`].
    pub fn request_limit(self, priority: Priority, requests: u16) -> DynamicBuilder {
        self.with(|builder| builder.request_limit(priority, requests))
    }

    /// Controls whether [`DynamicPool::raise_floor`] rejects lower-priority work immediately.
    /// See [`Builder::reject_below_floor`].
    pub fn reject_below_floor(self, reject: bool) -> DynamicBuilder {
        self.with(|builder| builder.reject_below_floor(reject))
    }

    /// Mutates the underlying [`Policy`] directly. See [`Builder::policy`].
    pub fn policy(self, change: impl FnOnce(&mut Policy)) -> DynamicBuilder {
        self.with(|builder| builder.policy(change))
    }

    /// Builds the [`DynamicPool`] and its [`Scheduler`] without starting a driver. See
    /// [`Builder::build`].
    pub fn build(self) -> (DynamicPool, Scheduler<Erased, Erased>) {
        let (pool, scheduler) = self.inner.build();
        (DynamicPool::from_pool(pool), scheduler)
    }

    /// Builds the [`DynamicPool`] and runs its scheduler on a dedicated OS thread. See
    /// [`Builder::spawn`].
    pub fn spawn(self) -> (DynamicPool, driver::Handle) {
        let (pool, handle) = self.inner.spawn();
        (DynamicPool::from_pool(pool), handle)
    }

    /// Builds the [`DynamicPool`] and runs its scheduler on the current Tokio runtime using
    /// [`driver::tokio::spawn_combining`]. See [`Builder::spawn_tokio`].
    ///
    /// # Panics
    ///
    /// Panics if called outside a Tokio runtime, or on a runtime built without `enable_time`.
    #[cfg(feature = "tokio")]
    pub fn spawn_tokio(self) -> (DynamicPool, driver::tokio::Handle) {
        let (pool, handle) = self.inner.spawn_tokio();
        (DynamicPool::from_pool(pool), handle)
    }

    /// The same, with one setting of the builder underneath made.
    fn with(
        self,
        set: impl FnOnce(Builder<Erased, Erased>) -> Builder<Erased, Erased>,
    ) -> DynamicBuilder {
        DynamicBuilder {
            inner: set(self.inner),
        }
    }
}

/// What a pool with no runner does with submitted work: ends it at once, with no response, so
/// its caller reads [`Outcome::NoResponse`](crate::Outcome::NoResponse) and its slot goes
/// back.
fn complete_without_response<Req, Res>(pool: &Pool<Req, Res>, dispatch: Dispatch) {
    pool.complete(&dispatch);
}

#[cfg(all(test, not(loom)))]
mod tests {
    use std::{
        future::Future,
        pin::pin,
        sync::{
            Arc,
            mpsc,
        },
        task::{
            Context,
            Poll,
            Wake,
            Waker,
        },
        thread,
    };

    use super::*;
    use crate::{
        Outcome,
        Submission,
        policy::LeaderLost,
        profile::Profile,
    };

    fn block_on<F: Future>(future: F) -> F::Output {
        struct Unpark(thread::Thread);
        impl Wake for Unpark {
            fn wake(self: Arc<Self>) {
                self.0.unpark();
            }
        }
        let waker = Waker::from(Arc::new(Unpark(thread::current())));
        let mut cx = Context::from_waker(&waker);
        let mut future = pin!(future);
        loop {
            if let Poll::Ready(output) = future.as_mut().poll(&mut cx) {
                return output;
            }
            thread::park();
        }
    }

    #[test]
    fn the_defaults_are_the_policy_for_its_slots_and_max_requests_by_the_slot() {
        let (pool, scheduler) = Pool::<(), ()>::builder(8).build();
        let policy = scheduler.policy();
        let default = Policy::for_slots(8);
        assert_eq!(policy.slot_limits, default.slot_limits);
        assert_eq!(policy.weight_limits, default.weight_limits);
        assert_eq!(policy.starvation_timeout, default.starvation_timeout);
        assert_eq!(policy.coalesce_window, default.coalesce_window);
        assert_eq!(policy.batch_linger, default.batch_linger);
        assert_eq!(policy.request_limits, [None; 4]);
        assert!(!policy.reject_below_floor);
        assert_eq!(pool.status().slots(), 8);
        // Room for 256, all of it for critical work, and less of it the less urgent the work:
        // what is kept back is room a flood of lesser work cannot take.
        let build = || Pool::<(), ()>::builder(8).build().0;
        assert_eq!(room(&pool, Priority::Critical), 256);
        assert_eq!(room(&build(), Priority::Interactive), 240);
        assert_eq!(room(&build(), Priority::Background), 192);
        assert_eq!(room(&build(), Priority::BestEffort), 128);
        // Never too little to be useful, and never past what an index can name.
        let least = || Pool::<(), ()>::builder(1).build().0;
        assert_eq!(room(&least(), Priority::Critical), 64);
        assert_eq!(room(&least(), Priority::Interactive), 60);
        // Not under Miri, where filling a pool takes time by the square of its size: forty
        // seconds for 2,048 requests, and so half a day for these 65,535.
        if !cfg!(miri) {
            assert_eq!(
                room(
                    &Pool::<(), ()>::builder(4_000).build().0,
                    Priority::Critical
                ),
                u16::MAX
            );
        }
        // A pool with room for fewer than eight keeps none of it back.
        for priority in Priority::ALL {
            assert_eq!(
                room(
                    &Pool::<(), ()>::builder(8).max_requests(3).build().0,
                    priority
                ),
                3
            );
        }
    }

    #[test]
    fn a_priority_s_share_of_the_room_is_as_set() {
        let build = || {
            Pool::<(), ()>::builder(8)
                .max_requests(100)
                .request_limit(Priority::Interactive, 10)
                .request_limit(Priority::Background, 1_000)
                .request_limit(Priority::BestEffort, 0)
                .build()
        };
        let (pool, scheduler) = build();
        assert_eq!(
            scheduler.policy().request_limits,
            [Some(0), Some(1_000), Some(10), None]
        );
        assert_eq!(
            scheduler.policy().resolved_request_limits(100),
            [0, 100, 10, 100],
            "as set, and no more than the room"
        );
        assert_eq!(room(&pool, Priority::Interactive), 10);
        assert_eq!(room(&build().0, Priority::Background), 100);
        assert_eq!(room(&build().0, Priority::BestEffort), 0);
        assert_eq!(room(&build().0, Priority::Critical), 100);
        // A pool that erases its types takes the setting too.
        let (dynamic, scheduler) = DynamicPool::builder(8)
            .request_limit(Priority::Interactive, 10)
            .build();
        assert_eq!(scheduler.policy().request_limits[2], Some(10));
        let held: Vec<_> = (0..11)
            .map(|_| dynamic.acquire_weighted(Profile::write(), 1))
            .collect();
        drop(held);
    }

    /// How many requests at `priority` a pool nothing has been submitted to takes before it
    /// says it is full.
    fn room(pool: &Pool<(), ()>, priority: Priority) -> u16 {
        let mut held = Vec::new();
        loop {
            let asked = Submission::new(Profile::write().with_priority(priority), ());
            let ticket = pool.submit(asked);
            // A ticket for no request: the pool had no room for one.
            if ticket.index() == 0 {
                break;
            }
            held.push(ticket);
        }
        u16::try_from(held.len()).expect("a pool's requests are counted in sixteen bits")
    }

    #[test]
    fn a_pool_made_by_its_slots_carries_nothing_and_needs_no_type_named() {
        let (pool, scheduler) = Pool::slots(3).build();
        let _: &Pool<(), ()> = &pool;
        assert_eq!(pool.status().slots(), 3);
        assert_eq!(
            scheduler.policy().slot_limits,
            Policy::for_slots(3).slot_limits
        );
        let mut cx = Context::from_waker(Waker::noop());
        // A priority says what is asked, where a whole profile is not needed.
        let asked: Submission<()> = Priority::Critical.into();
        assert_eq!(asked.profile, Profile::critical());
        assert!(pool.acquire(asked.profile).poll(&mut cx).is_ready());
    }

    #[test]
    fn each_setting_lands_in_its_field() {
        let (_pool, scheduler) = Pool::<(), ()>::builder(8)
            .slot_limit(Priority::Background, 2)
            .slot_limit(Priority::Interactive, 6)
            .weight_limit(Priority::BestEffort, 10)
            .starvation_timeout(Duration::from_millis(7))
            .coalesce_window(Duration::from_millis(3))
            .batch_linger(Duration::from_millis(5))
            .policy(|policy| {
                policy.bypass_slots = 2;
                policy.on_leader_lost = |_| LeaderLost::Abort;
            })
            .build();
        let policy = scheduler.policy();
        assert_eq!(policy.slot_limits, [4, 2, 6, 8]);
        assert_eq!(policy.weight_limits, [10, u32::MAX, u32::MAX, u32::MAX]);
        assert_eq!(policy.starvation_timeout, Duration::from_millis(7));
        assert_eq!(policy.coalesce_window, [Duration::from_millis(3); 4]);
        assert_eq!(policy.batch_linger, Duration::from_millis(5));
        assert_eq!(policy.bypass_slots, 2);
        assert_eq!((policy.on_leader_lost)(Profile::read()), LeaderLost::Abort);
    }

    #[test]
    fn a_spawned_pool_gives_a_permit_and_gives_a_submission_no_response() {
        let (pool, scheduler) = Pool::<u8, u8>::builder(1).spawn();
        let permit = block_on(pool.acquire(Profile::write())).expect("not rejected");
        assert_eq!(permit.slot(), 1);
        // Behind the permit, so through the scheduler: nothing performs it, and it is ended.
        let ticket = pool.submit(Submission::new(Profile::write(), 7));
        drop(permit);
        assert_eq!(block_on(ticket), Outcome::NoResponse);
        // The slot came back.
        assert!(block_on(pool.acquire(Profile::write())).is_ok());
        scheduler.stop();
        scheduler.join().unwrap();
    }

    #[test]
    fn a_dispatch_is_handed_the_pool_it_is_called_for() {
        let (send, dispatches) = mpsc::channel();
        let (pool, scheduler) = Pool::<u8, u8>::builder(2).spawn_with(move |pool, dispatch| {
            let _ = send.send((pool.clone(), dispatch));
        });
        let runner = thread::spawn(move || {
            for (pool, dispatch) in dispatches {
                for member in pool.members(&dispatch) {
                    if let Some(asked) = pool.payload(member) {
                        let _ = pool.respond(member, asked + 1);
                    }
                }
                pool.complete(&dispatch);
            }
        });
        let ticket = pool.submit(Submission::new(Profile::write(), 7));
        let Outcome::Done(response) = block_on(ticket) else {
            panic!("responded to")
        };
        assert_eq!(*response, 8);
        drop(response);
        scheduler.stop();
        scheduler.join().unwrap();
        runner.join().unwrap();
    }

    #[cfg(feature = "tokio")]
    #[test]
    fn a_pool_spawned_on_tokio_gives_a_permit_and_runs_what_is_submitted() {
        let runtime = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(2)
            .enable_time()
            .build()
            .unwrap();
        runtime.block_on(async {
            let (pool, scheduler) = Pool::<(), ()>::builder(1).spawn_tokio();
            let permit = pool.acquire(Profile::write()).await.expect("not rejected");
            let ticket = pool.submit(Submission::new(Profile::write(), ()));
            drop(permit);
            assert_eq!(ticket.await, Outcome::NoResponse);
            scheduler.stop();
            scheduler.join().await.unwrap();

            let (pool, scheduler) =
                Pool::<u8, u8>::builder(2).spawn_tokio_with(|pool, dispatch| {
                    let pool = pool.clone();
                    tokio::spawn(async move {
                        for member in pool.members(&dispatch) {
                            if let Some(asked) = pool.payload(member) {
                                let _ = pool.respond(member, asked + 1);
                            }
                        }
                        pool.complete(&dispatch);
                    });
                });
            let ticket = pool.submit(Submission::new(Profile::write(), 7));
            let Outcome::Done(response) = ticket.await else {
                panic!("responded to")
            };
            assert_eq!(*response, 8);
            drop(response);
            scheduler.stop();
            scheduler.join().await.unwrap();
        });
    }
}
