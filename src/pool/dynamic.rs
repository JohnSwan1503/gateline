//! The pool for work of many kinds: one set of slots, and a payload and a response whose types each
//! call names.

use core::fmt;

use super::{
    Pool,
    error::TryAcquireError,
};
use crate::{
    acquire::{
        Acquire,
        OwnedAcquire,
        OwnedPermit,
        Permit,
    },
    erased::Erased,
    profile::{
        Priority,
        Profile,
    },
    status::PoolStatus,
};

/// A pool for work of many kinds: one set of slots and one order, with payloads and responses of
/// whatever types each call names. Clone it freely, as a [`Pool`]; it is one.
///
/// A [`Pool<Req, Res>`](Pool) carries one type each way, which suits a pool with one kind of
/// work, or one whose callers only take permits. A service has many kinds: a count is a `u64`,
/// a user is a struct, a page of them a `Vec`. A `DynamicPool` stands behind all of them, so a
/// health check, a lookup and a migration wait in one order for the same slots.
/// [`share`](DynamicPool::share) and [`batch`](DynamicPool::batch) take their types from the
/// call, and work of different types shares nothing, whatever keys its callers chose.
///
/// The types are forgotten on the way in and recalled on the way out ([`Erased`]). For a value
/// of up to three words, aligned to no more than a word, that costs nothing: a number, a
/// `String`, a `Vec`, an `Arc`. A larger one is boxed, one allocation each time it goes in.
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
/// let read = Submission::new(Profile::read(), ()).with_key(42);
///
/// // Two kinds of work behind the same four slots: a count, and a name.
/// let orders = pool.share(read, |_slot| async { 17u64 });
/// let user = pool.share(read, |_slot| async { String::from("Ada") });
/// // The same key, and nothing shared: a count is no response to a question about a name.
/// assert_eq!(block_on(orders).unwrap(), 17);
/// assert_eq!(block_on(user).unwrap(), "Ada");
///
/// scheduler.stop();
/// scheduler.join().unwrap();
/// ```
#[derive(Clone)]
pub struct DynamicPool {
    inner: Pool<Erased, Erased>,
}

impl From<DynamicPool> for Pool<Erased, Erased> {
    /// The pool itself, for what takes a [`Pool`] of any types and reads no payload: a permit,
    /// the status, a tower layer that admits requests.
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

    /// A permit for one slot; see [`Pool::acquire`]. A permit carries nothing, so it is the
    /// same permit whatever the pool carries.
    #[inline]
    pub fn acquire(&self, profile: Profile) -> Acquire<'_, Erased, Erased> {
        self.inner.acquire(profile)
    }

    /// [`acquire`](DynamicPool::acquire), for work that weighs `weight` rather than one; see
    /// [`Pool::acquire_weighted`].
    #[inline]
    pub fn acquire_weighted(&self, profile: Profile, weight: u16) -> Acquire<'_, Erased, Erased> {
        self.inner.acquire_weighted(profile, weight)
    }

    /// [`acquire`](DynamicPool::acquire), for a permit that holds a handle to the pool where a
    /// permit borrows it; see [`Pool::acquire_owned`]. The handle is to the pool underneath,
    /// which is what [`OwnedPermit::pool`](crate::OwnedPermit::pool) gives.
    pub fn acquire_owned(&self, profile: Profile) -> OwnedAcquire<Erased, Erased> {
        self.inner.acquire_owned(profile)
    }

    /// [`acquire_owned`](DynamicPool::acquire_owned), for work that weighs `weight` rather
    /// than one; see [`Pool::acquire_owned_weighted`].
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

    /// The pool as it stands; see [`Pool::status`].
    pub fn status(&self) -> PoolStatus {
        self.inner.status()
    }

    /// The pool as it stands and what it has done so far; see [`Pool::metrics`]. Only in a
    /// build with the `metrics` feature.
    #[cfg(feature = "metrics")]
    pub fn metrics(&self) -> crate::PoolMetrics {
        self.inner.metrics()
    }

    /// Admit nothing less urgent than `floor` from now on; see [`Pool::raise_floor`].
    pub fn raise_floor(&self, floor: Priority) -> PoolStatus {
        self.inner.raise_floor(floor)
    }

    /// Reject everything less urgent than `floor` from now on; see [`Pool::shed_below`].
    pub fn shed_below(&self, floor: Priority) -> PoolStatus {
        self.inner.shed_below(floor)
    }

    /// Admit everything at least as urgent as `floor` from now on; see [`Pool::lower_floor`].
    pub fn lower_floor(&self, floor: Priority) -> PoolStatus {
        self.inner.lower_floor(floor)
    }
}
