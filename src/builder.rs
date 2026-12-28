//! The short way to make a pool; see [`Pool::builder`].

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

/// A pool being set up, from [`Pool::builder`]. Every setting has a default, so the shortest
/// use is one line:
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
/// // Eight things at once. The scheduler runs on a thread of its own.
/// let (pool, scheduler) = Pool::<(), ()>::builder(8).spawn();
///
/// let permit = block_on(pool.acquire(Profile::read())).expect("a slot");
/// assert!((1..=8).contains(&permit.slot()));
/// drop(permit);
///
/// scheduler.stop();
/// scheduler.join().unwrap();
/// ```
///
/// The settings most pools touch have a method each. Everything else is a field of the
/// [`Policy`], which [`policy`](Builder::policy) hands over to change.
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
///     // As many as 1,000 callers may be waiting or working at once.
///     .max_requests(1_000)
///     // Background work stops being let in once six of the eight slots are busy.
///     .slot_limit(Priority::Background, 6)
///     // A batch waits up to a millisecond for more to join it.
///     .batch_linger(Duration::from_millis(1))
///     // Two slots, not one, for urgent work while an exclusive job has the pool.
///     .policy(|policy| policy.bypass_slots = 2)
///     .unstarted();
/// assert_eq!(scheduler.policy().slot_limits, [4, 6, 8, 8]);
/// assert_eq!(pool.status().slots(), 8);
/// ```
///
/// ## Finishing
///
/// A pool gives out slots only while its scheduler runs, so most pools finish with a `spawn`:
///
/// - [`spawn`](Builder::spawn) and [`spawn_tokio`](Builder::spawn_tokio) start the scheduler,
///   on a thread or a tokio task, for a pool whose callers do their own work under
///   [`Pool::acquire`] and [`Pool::enter`].
/// - [`spawn_with`](Builder::spawn_with) and [`spawn_tokio_with`](Builder::spawn_tokio_with)
///   do the same for a pool that work is [submitted](Pool::submit) to, and take the function
///   that hands each piece of work to whatever performs it.
/// - [`unstarted`](Builder::unstarted) starts nothing, and returns the scheduler to drive by
///   hand or to give to a [`driver`]. Whoever takes it has to keep it and tick it: a pool
///   whose scheduler is dropped is closed, and one whose scheduler nobody ticks never serves
///   a caller that has to wait.
#[must_use = "a builder makes nothing until one of the `spawn` methods or `unstarted` is called"]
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
    /// Start setting up a pool of `slots` slots: the most work that runs at once. See
    /// [`Builder`] for the settings, all optional, and for the ways to finish.
    ///
    /// A pool nothing is submitted to carries nothing, so its types are `()`:
    /// [`Pool::slots`] says so for it.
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
    /// [`Pool::builder`] for a pool that carries nothing: one whose callers only take permits
    /// ([`Pool::acquire`]), as they would of a semaphore, so there is no type to name.
    ///
    /// ```
    /// use gateline::Pool;
    ///
    /// // The scheduler runs on a thread of its own until the handle stops it.
    /// let (pool, scheduler) = Pool::slots(8).max_requests(1_000).spawn();
    /// assert_eq!(pool.status().slots(), 8);
    ///
    /// scheduler.stop();
    /// scheduler.join().unwrap();
    /// ```
    pub fn slots(slots: u16) -> Builder<(), ()> {
        Pool::builder(slots)
    }
}

impl<Req, Res> Builder<Req, Res> {
    /// How many requests the pool has room for at once, counting those that hold a slot and
    /// those that wait for one. Past it, a caller is told the pool is full at once rather
    /// than queued: [`Outcome::Full`](crate::Outcome::Full),
    /// [`Entered::Full`](crate::Entered::Full) or
    /// [`Error::Full`](crate::Error::Full), by which way it came. This is what
    /// bounds the queue.
    ///
    /// By default thirty-two for each slot, and at least sixty-four. A request keeps its
    /// place until its caller has dropped its response, so leave room to spare.
    pub fn max_requests(mut self, requests: u16) -> Builder<Req, Res> {
        self.max_requests = Some(requests);
        self
    }

    /// Let work at `priority` in only while fewer than `slots` of the pool's slots are busy,
    /// which keeps the rest free for work that is more urgent.
    ///
    /// By default best-effort work stops at half the slots, background work at three
    /// quarters, and interactive and critical work use them all.
    pub fn slot_limit(mut self, priority: Priority, slots: u16) -> Builder<Req, Res> {
        self.policy.slot_limits[priority.index()] = slots;
        self
    }

    /// Let work at `priority` in only while the work that holds slots weighs less than
    /// `weight` in all, by the weights its callers gave it
    /// ([`Submission::with_weight`](crate::Submission::with_weight),
    /// [`Pool::acquire_weighted`]). The work let in is not itself counted against the limit, so
    /// the total can pass it by one piece of work.
    ///
    /// By default weight limits nothing.
    pub fn weight_limit(mut self, priority: Priority, weight: u32) -> Builder<Req, Res> {
        self.policy.weight_limits[priority.index()] = weight;
        self
    }

    /// How long background work can be kept waiting by a steady stream of interactive work.
    /// Once it has waited this long it goes first. By default a tenth of a second.
    pub fn starvation_timeout(mut self, starvation_timeout: Duration) -> Builder<Req, Res> {
        self.policy.starvation_timeout = starvation_timeout;
        self
    }

    /// How long after shared work has started a caller asking for the same thing may still
    /// be handed its response, rather than start the work again. The response can then be this
    /// much older than the question. Zero shares only among callers that were waiting when
    /// the work began. By default a millisecond.
    ///
    /// `Duration::MAX` shares for as long as the work is running, however long that is: for
    /// work whose result is as good at its end as at its start, a page fetched or a file
    /// built. Then starting the work reads no clock, and a call that nobody else shares costs
    /// about half as much: 21 ns where a window that closes costs 39.
    ///
    /// The policy keeps one window for each priority, and this sets all four.
    pub fn coalesce_window(mut self, window: Duration) -> Builder<Req, Res> {
        self.policy.coalesce_window = [window; 4];
        self
    }

    /// How long a batch that could still grow is kept back to let more work join it. By
    /// default not at all: a batch is whatever gathered while it waited for a slot.
    pub fn batch_linger(mut self, linger: Duration) -> Builder<Req, Res> {
        self.policy.batch_linger = linger;
        self
    }

    /// How much of the pool's room for requests work at `priority` may use: it is taken only
    /// while one of the first `requests` is free, and the rest is kept for more urgent work.
    /// By default each priority's share is worked out from the room; see
    /// [`Policy::request_limits`].
    pub fn request_limit(mut self, priority: Priority, requests: u16) -> Builder<Req, Res> {
        self.policy.request_limits[priority.index()] = Some(requests);
        self
    }

    /// Whether [`Pool::raise_floor`] rejects the work below the floor, as
    /// [`Pool::shed_below`] does, where by default it holds that work back until the floor
    /// comes down; see [`Policy::reject_below_floor`].
    pub fn reject_below_floor(mut self, reject: bool) -> Builder<Req, Res> {
        self.policy.reject_below_floor = reject;
        self
    }

    /// Change anything else: `change` is handed the [`Policy`] as set up so far, with every
    /// field open to it.
    pub fn policy(mut self, change: impl FnOnce(&mut Policy)) -> Builder<Req, Res> {
        change(&mut self.policy);
        self
    }

    /// The pool, and its scheduler with nothing driving it: for a
    /// [`driver`] function, or to call [`Scheduler::tick`] by hand, as a test does.
    ///
    /// The scheduler is the caller's to keep and to tick. Dropping it closes the pool, and
    /// every acquire from then on is told [`Error::Closed`](crate::Error::Closed). While
    /// nobody ticks it, a caller that finds a slot free takes it, and one that has to wait
    /// waits for a tick that does not come. For a pool that runs by itself, finish with
    /// [`spawn`](Builder::spawn) or [`spawn_tokio`](Builder::spawn_tokio).
    ///
    /// ```
    /// use std::time::Instant;
    ///
    /// use gateline::{
    ///     Pool,
    ///     profile::Profile,
    /// };
    ///
    /// let (pool, mut scheduler) = Pool::slots(1).unstarted();
    /// let held = pool
    ///     .try_acquire(Profile::interactive())
    ///     .expect("the slot is free");
    ///
    /// // Nothing is waiting, so this tick sends nothing.
    /// scheduler.tick(Instant::now(), &mut |_| {
    ///     unreachable!("nothing is submitted")
    /// });
    /// drop(held);
    /// ```
    #[must_use = "dropping the scheduler closes the pool"]
    pub fn unstarted(self) -> (Pool<Req, Res>, Scheduler<Req, Res>) {
        let max_requests = self.max_requests.unwrap_or_else(|| {
            self.slots
                .saturating_mul(REQUESTS_PER_SLOT)
                .max(MIN_REQUESTS)
        });
        Pool::new(self.slots, max_requests, self.policy)
    }

    /// [`unstarted`](Builder::unstarted), under its first name.
    #[deprecated(
        note = "`build` starts nothing, and a pool whose scheduler is dropped or never ticked \
                serves nobody: finish with `spawn` or `spawn_tokio` for a pool that runs by \
                itself, or with `unstarted` to drive the scheduler yourself"
    )]
    pub fn build(self) -> (Pool<Req, Res>, Scheduler<Req, Res>) {
        self.unstarted()
    }
}

impl<Req, Res> Builder<Req, Res>
where
    Req: Send + 'static,
    Res: Send + 'static,
{
    /// The pool, with its scheduler running on a thread of its own, for callers that do their
    /// own work under [`Pool::acquire`] and [`Pool::enter`]. Nothing performs what is
    /// [submitted](Pool::submit) to such a pool: it is given no response,
    /// [`Outcome::NoResponse`](crate::Outcome::NoResponse).
    ///
    /// The handle stops the thread. Dropping it leaves the thread running for as long as the
    /// process does.
    pub fn spawn(self) -> (Pool<Req, Res>, driver::Handle) {
        self.spawn_with(complete_without_response)
    }

    /// The pool, with its scheduler running on a thread of its own, for work that is
    /// [submitted](Pool::submit).
    ///
    /// `dispatch` is called on that thread with each [`Dispatch`]: one piece of work, or one
    /// batch, that now holds a slot. It is handed the pool as well, so it need own nothing.
    /// It must not do the work itself, which would hold up everyone else's turn: it passes
    /// the dispatch to whatever does, a channel or a thread pool, and returns. That runner
    /// makes a [`Job`](crate::Job) of it with [`Pool::job`], which has what each of its
    /// requests asked for and takes its response, and gives the slot back as it is dropped.
    pub fn spawn_with(
        self,
        mut dispatch: impl FnMut(&Pool<Req, Res>, Dispatch) + Send + 'static,
    ) -> (Pool<Req, Res>, driver::Handle) {
        let (pool, scheduler) = self.unstarted();
        let handed = pool.clone();
        let handle = driver::spawn(pool.clone(), scheduler, move |work| {
            dispatch(&handed, work);
        });
        (pool, handle)
    }

    /// As [`spawn`](Builder::spawn), with the scheduler as a task on the tokio runtime this
    /// is called from.
    ///
    /// The handle stops the task. Dropping it leaves the task running until the runtime
    /// shuts down.
    ///
    /// ## Panics
    ///
    /// Panics outside a tokio runtime, or in one built without `enable_time`.
    #[cfg(feature = "tokio")]
    pub fn spawn_tokio(self) -> (Pool<Req, Res>, driver::tokio::Handle) {
        self.spawn_tokio_with(complete_without_response)
    }

    /// As [`spawn_with`](Builder::spawn_with), with the scheduler as a task on the tokio
    /// runtime this is called from. `dispatch` runs in that task, and usually hands the
    /// dispatch to a task of its own:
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
    /// let (pool, scheduler) = Pool::<String, usize>::builder(8).spawn_tokio_with(|pool, dispatch| {
    ///     let pool = pool.clone();
    ///     tokio::spawn(async move {
    ///         let job = pool.job(dispatch);
    ///         for member in job.members() {
    ///             if let Some(text) = member.payload() {
    ///                 let _ = member.respond(text.len());
    ///             }
    ///         }
    ///     });
    /// });
    ///
    /// let ticket = pool
    ///     .submit(Submission::new(Profile::write(), "hello".to_string()));
    /// let Outcome::Done(response) = ticket.await else {
    ///     panic!("responded to")
    /// };
    /// assert_eq!(*response, 5);
    /// drop(response);
    ///
    /// scheduler.stop();
    /// scheduler.join().await.unwrap();
    /// # });
    /// ```
    ///
    /// This is [`driver::tokio::spawn`]. For
    /// [`spawn_combining`](driver::tokio::spawn_combining), which is faster for submitted
    /// work and asks more of `dispatch`, see
    /// [`spawn_tokio_combining_with`](Builder::spawn_tokio_combining_with).
    ///
    /// ## Panics
    ///
    /// Panics outside a tokio runtime, or in one built without `enable_time`.
    #[cfg(feature = "tokio")]
    pub fn spawn_tokio_with(
        self,
        mut dispatch: impl FnMut(&Pool<Req, Res>, Dispatch) + Send + 'static,
    ) -> (Pool<Req, Res>, driver::tokio::Handle) {
        let (pool, scheduler) = self.unstarted();
        let handed = pool.clone();
        let handle = driver::tokio::spawn(pool.clone(), scheduler, move |work| {
            dispatch(&handed, work);
        });
        (pool, handle)
    }

    /// As [`spawn_tokio_with`](Builder::spawn_tokio_with), under the driver whose callers tick
    /// and dispatch in the task's place when they find it asleep:
    /// [`driver::tokio::spawn_combining`], which has what that asks of `dispatch`. In short:
    /// it runs in the task or on any thread that submits or completes, and on several at
    /// once, so it is `Fn` and `Sync`; and a caller waits for whatever it does.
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
    /// // Work this cheap is done where it is dispatched: on the caller's own thread, if the
    /// // scheduler was asleep and there was room.
    /// let (pool, scheduler) =
    ///     Pool::<String, usize>::builder(4).spawn_tokio_combining_with(|pool, dispatch| {
    ///         let job = pool.job(dispatch);
    ///         for member in job.members() {
    ///             if let Some(text) = member.payload() {
    ///                 let _ = member.respond(text.len());
    ///             }
    ///         }
    ///     });
    ///
    /// let ticket = pool
    ///     .submit(Submission::new(Profile::write(), "hello".to_string()));
    /// let Outcome::Done(response) = ticket.await else {
    ///     panic!("responded to")
    /// };
    /// assert_eq!(*response, 5);
    /// drop(response);
    ///
    /// scheduler.stop();
    /// scheduler.join().await.unwrap();
    /// # });
    /// ```
    ///
    /// The pool keeps `dispatch` for as long as it lives, since a caller may call it at any
    /// time. So `dispatch` is handed the pool, as it is by the other drivers, and should own no
    /// handle to it: one that did would keep the pool that keeps it, and neither would be
    /// freed. What it is lent keeps nothing alive and is counted nowhere, so the lending costs
    /// nothing, and a pool spawned here is freed when its last handle goes, with `dispatch` and
    /// what it captured.
    ///
    /// ## Panics
    ///
    /// Panics outside a tokio runtime, or in one built without `enable_time`.
    #[cfg(feature = "tokio")]
    pub fn spawn_tokio_combining_with(
        self,
        dispatch: impl Fn(&Pool<Req, Res>, Dispatch) + Send + Sync + 'static,
    ) -> (Pool<Req, Res>, driver::tokio::Handle) {
        let (pool, scheduler) = self.unstarted();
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

/// A [`DynamicPool`] being set up, from [`DynamicPool::builder`]. It is a [`Builder`], with
/// the same settings and the same defaults; see each there.
///
/// It finishes by [`spawn`](DynamicBuilder::spawn) or
/// [`spawn_tokio`](DynamicBuilder::spawn_tokio), or by
/// [`unstarted`](DynamicBuilder::unstarted) for a scheduler to drive by hand: a dynamic pool's
/// callers run their own work, under [`DynamicPool::share`], [`DynamicPool::batch`] and
/// [`DynamicPool::acquire`], so there is no dispatch to hand it.
#[must_use = "a builder makes nothing until one of the `spawn` methods or `unstarted` is called"]
pub struct DynamicBuilder {
    inner: Builder<Erased, Erased>,
}

impl DynamicPool {
    /// Start setting up a dynamic pool of `slots` slots: the most work that runs at once. See
    /// [`Builder`] for the settings, all optional.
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
    /// How many requests the pool has room for at once; see [`Builder::max_requests`].
    pub fn max_requests(self, requests: u16) -> DynamicBuilder {
        self.with(|builder| builder.max_requests(requests))
    }

    /// Let work at `priority` in only while fewer than `slots` slots are busy; see
    /// [`Builder::slot_limit`].
    pub fn slot_limit(self, priority: Priority, slots: u16) -> DynamicBuilder {
        self.with(|builder| builder.slot_limit(priority, slots))
    }

    /// Let work at `priority` in only while the work that holds slots weighs less than
    /// `weight`; see [`Builder::weight_limit`].
    pub fn weight_limit(self, priority: Priority, weight: u32) -> DynamicBuilder {
        self.with(|builder| builder.weight_limit(priority, weight))
    }

    /// How long interactive work can keep background work waiting; see
    /// [`Builder::starvation_timeout`].
    pub fn starvation_timeout(self, starvation_timeout: Duration) -> DynamicBuilder {
        self.with(|builder| builder.starvation_timeout(starvation_timeout))
    }

    /// How long after shared work has started a caller may still be handed its response;
    /// see [`Builder::coalesce_window`].
    pub fn coalesce_window(self, window: Duration) -> DynamicBuilder {
        self.with(|builder| builder.coalesce_window(window))
    }

    /// How long a batch that could still grow is kept back; see [`Builder::batch_linger`].
    pub fn batch_linger(self, linger: Duration) -> DynamicBuilder {
        self.with(|builder| builder.batch_linger(linger))
    }

    /// How much of the pool's room for requests work at `priority` may use; see
    /// [`Builder::request_limit`].
    pub fn request_limit(self, priority: Priority, requests: u16) -> DynamicBuilder {
        self.with(|builder| builder.request_limit(priority, requests))
    }

    /// Whether a raised floor rejects the work below it; see
    /// [`Builder::reject_below_floor`].
    pub fn reject_below_floor(self, reject: bool) -> DynamicBuilder {
        self.with(|builder| builder.reject_below_floor(reject))
    }

    /// Change anything else of the [`Policy`]; see [`Builder::policy`].
    pub fn policy(self, change: impl FnOnce(&mut Policy)) -> DynamicBuilder {
        self.with(|builder| builder.policy(change))
    }

    /// The pool, and its scheduler with nothing driving it, to keep and to tick; see
    /// [`Builder::unstarted`].
    #[must_use = "dropping the scheduler closes the pool"]
    pub fn unstarted(self) -> (DynamicPool, Scheduler<Erased, Erased>) {
        let (pool, scheduler) = self.inner.unstarted();
        (DynamicPool::from_pool(pool), scheduler)
    }

    /// [`unstarted`](DynamicBuilder::unstarted), under its first name.
    #[deprecated(
        note = "`build` starts nothing, and a pool whose scheduler is dropped or never ticked \
                serves nobody: finish with `spawn` or `spawn_tokio` for a pool that runs by \
                itself, or with `unstarted` to drive the scheduler yourself"
    )]
    pub fn build(self) -> (DynamicPool, Scheduler<Erased, Erased>) {
        self.unstarted()
    }

    /// The pool, with its scheduler running on a thread of its own; see [`Builder::spawn`].
    pub fn spawn(self) -> (DynamicPool, driver::Handle) {
        let (pool, handle) = self.inner.spawn();
        (DynamicPool::from_pool(pool), handle)
    }

    /// The pool, with its scheduler as a task on the tokio runtime this is called from; see
    /// [`Builder::spawn_tokio`].
    ///
    /// ## Panics
    ///
    /// Panics if called from outside a tokio runtime.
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

    /// `build` is `unstarted` under its first name, for as long as it is kept.
    #[test]
    #[allow(deprecated)]
    fn build_still_gives_the_pool_and_its_scheduler() {
        let (pool, mut scheduler) = Pool::<(), ()>::builder(3).max_requests(70).build();
        assert_eq!(pool.status().slots(), 3);
        let held = pool
            .try_acquire(Profile::interactive())
            .expect("a free slot");
        scheduler.tick(std::time::Instant::now(), &mut |_| {
            unreachable!("nothing is submitted")
        });
        drop(held);

        let (dynamic, _scheduler) = DynamicPool::builder(3).build();
        assert!(dynamic.try_acquire(Profile::interactive()).is_ok());
    }

    /// The scheduler discarded where the pool is made: the pool is closed, and says why.
    #[test]
    fn a_pool_whose_scheduler_was_dropped_says_so() {
        let (pool, _) = Pool::slots(2).unstarted();
        let Err(refused) = pool.try_acquire(Profile::interactive()) else {
            panic!("a closed pool gives no slot");
        };
        assert!(matches!(refused, crate::TryAcquireError::Closed));
        assert_eq!(
            refused.to_string(),
            "the pool is closed: its scheduler was stopped or dropped"
        );
        let Err(refused) = block_on(pool.acquire(Profile::interactive())) else {
            panic!("a closed pool gives no slot");
        };
        assert_eq!(
            refused.to_string(),
            "the pool is closed: its scheduler was stopped or dropped"
        );
    }

    #[test]
    fn the_defaults_are_the_policy_for_its_slots_and_max_requests_by_the_slot() {
        let (pool, scheduler) = Pool::<(), ()>::builder(8).unstarted();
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
        // Each with its scheduler, for as long as it is asked: a pool without one is closed.
        let build = || Pool::<(), ()>::builder(8).unstarted();
        assert_eq!(room(&pool, Priority::Critical), 256);
        assert_eq!(room(&build().0, Priority::Interactive), 240);
        assert_eq!(room(&build().0, Priority::Background), 192);
        assert_eq!(room(&build().0, Priority::BestEffort), 128);
        // Never too little to be useful, and never past what an index can name.
        let least = || Pool::<(), ()>::builder(1).unstarted();
        assert_eq!(room(&least().0, Priority::Critical), 64);
        assert_eq!(room(&least().0, Priority::Interactive), 60);
        // Not under Miri, where filling a pool takes time by the square of its size: forty
        // seconds for 2,048 requests, and so half a day for these 65,535.
        if !cfg!(miri) {
            assert_eq!(
                room(
                    &Pool::<(), ()>::builder(4_000).unstarted().0,
                    Priority::Critical
                ),
                u16::MAX
            );
        }
        // A pool with room for fewer than eight keeps none of it back.
        for priority in Priority::ALL {
            assert_eq!(
                room(
                    &Pool::<(), ()>::builder(8).max_requests(3).unstarted().0,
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
                .unstarted()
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
            .unstarted();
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
        let (pool, scheduler) = Pool::slots(3).unstarted();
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
            .unstarted();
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
