//! The owned permit and the owned acquire, which hold a handle to their pool where the others
//! borrow it.

use core::{
    fmt,
    future::Future,
    pin::Pin,
    task::{
        Context,
        Poll,
    },
};

use super::{
    future::{
        Acquire,
        RawAcquire,
        Unqueued,
    },
    permit::{
        Permit,
        RawPermit,
    },
};
use crate::{
    pool::{
        Error,
        Pool,
    },
    profile::Profile,
};

/// A [`Permit`] that holds a handle to its pool where a permit borrows it. It has no lifetime,
/// so it goes where a borrow cannot: into a spawned task, into a struct beside what it guards,
/// down a channel. From [`Pool::acquire_owned`].
///
/// Dropping it gives the slot back, as dropping a permit does, a panic's unwinding included,
/// and forgetting it keeps the slot for ever, as forgetting a permit does. It keeps the pool
/// alive while it is held: the slot is a slot of that pool, and goes back to it.
#[must_use = "dropping a permit gives its slot back at once"]
pub struct OwnedPermit<Req = (), Res = ()> {
    /// The handle its [`OwnedAcquire`] was made with, moved in as that resolved.
    pool: Pool<Req, Res>,
    /// What a `Permit` holds beside its borrow, as it is there.
    held: RawPermit,
}

impl<Req, Res> OwnedPermit<Req, Res> {
    /// A slot taken directly on the fast path with `weight`, owning `pool`.
    #[inline(always)]
    pub(crate) fn fast(pool: Pool<Req, Res>, slot: u16, weight: u16) -> OwnedPermit<Req, Res> {
        OwnedPermit {
            pool,
            held: RawPermit::taken(slot, weight),
        }
    }

    /// The permit `raw` was, with `pool` for the borrow it had.
    ///
    /// ## Safety
    ///
    /// As [`Permit::from_raw`]: `raw` came from a permit of `pool`, and is put back together
    /// once, here.
    unsafe fn from_raw(pool: Pool<Req, Res>, raw: RawPermit) -> OwnedPermit<Req, Res> {
        OwnedPermit { pool, held: raw }
    }

    /// The slot held, `1..=slots`; see [`Permit::slot`].
    pub fn slot(&self) -> u16 {
        self.held.slot()
    }

    /// The pool the slot is of.
    pub fn pool(&self) -> &Pool<Req, Res> {
        &self.pool
    }

    /// Did the scheduler grant this permit, rather than the fast path take it?
    #[cfg(test)]
    pub(crate) fn queued(&self) -> bool {
        self.held.is_granted()
    }
}

impl<Req, Res> Drop for OwnedPermit<Req, Res> {
    /// Gives the slot back as a [`Permit`] does, and then lets the handle go.
    fn drop(&mut self) {
        // SAFETY: the word is a permit's of `self.pool`, by `from_raw`'s contract, and is
        // put back together here alone: a drop runs once.
        drop(unsafe { Permit::from_raw(&self.pool, self.held) });
    }
}

impl<Req, Res> fmt::Debug for OwnedPermit<Req, Res> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("OwnedPermit")
            .field("slot", &self.held.slot())
            .field("queued", &self.held.is_granted())
            .finish()
    }
}

/// An [`Acquire`] that holds a handle to its pool where an acquire borrows it: an
/// [`OwnedPermit`] on its way, with no lifetime, as that has none. From
/// [`Pool::acquire_owned`].
///
/// What an [`Acquire`] says of itself holds here. The slot is asked for as this is made, not
/// at its first poll. Dropping it gives up. Forgetting one that waits is forgetting the permit
/// it would have become. And it spends nothing of tokio's cooperative budget.
#[must_use = "an acquire does nothing unless polled; dropping it gives up"]
pub struct OwnedAcquire<Req = (), Res = ()> {
    /// The handle, and the acquire with its borrow of the handle taken off; `None` once it
    /// resolved. The permit it resolves to takes the handle, so resolving clones nothing.
    asking: Option<(Pool<Req, Res>, RawAcquire)>,
}

impl<Req, Res> OwnedAcquire<Req, Res> {
    /// Ask `pool` for a slot for `profile` and `weight`, and keep the handle it was asked of.
    ///
    /// Inline, and [`poll`](OwnedAcquire::poll) with it, so that an owned acquire that finds
    /// room is the fast path in its caller, as a borrowed one is. Out of line the two were a
    /// call each, with the acquire and then the permit handed between them through memory,
    /// and an owned acquire with room cost 12 ns where 0.1.0's cost 6.2. It costs 6.3.
    #[inline]
    pub(crate) fn new(pool: Pool<Req, Res>, profile: Profile, weight: u16) -> Self {
        let raw = pool.acquire_weighted(profile, weight).into_raw();
        OwnedAcquire {
            asking: Some((pool, raw)),
        }
    }

    /// The request that waits, or zero if the fast path took a slot or the acquire resolved.
    #[cfg(test)]
    pub(crate) fn index(&self) -> u16 {
        self.asking.as_ref().map_or(0, |(_, raw)| raw.index())
    }

    /// [`Acquire::poll`], for the permit that owns its handle.
    ///
    /// ## Panics
    ///
    /// Panics if polled again after it resolved.
    #[inline]
    pub fn poll(&mut self, cx: &mut Context<'_>) -> Poll<Result<OwnedPermit<Req, Res>, Error>> {
        let (pool, raw) = self.asking.take().expect("polled after it resolved");
        // SAFETY: `raw` came from an `Acquire` of this pool, in `new` or below, and is put back
        // on here once: `asking` was emptied of it above. A poll that unwinds drops the
        // acquire it put together, which gives up, and leaves nothing here to give up again.
        let mut acquire = unsafe { Acquire::from_raw(&pool, raw) };
        // Its permit comes apart at once, so that nothing borrows the handle but the acquire.
        let polled = acquire
            .poll(cx)
            .map(|resolved| resolved.map(Permit::into_raw));
        match polled {
            Poll::Pending => {
                let raw = acquire.into_raw();
                self.asking = Some((pool, raw));
                Poll::Pending
            }
            Poll::Ready(resolved) => {
                // Resolved: it holds nothing, and its drop does nothing.
                drop(acquire);
                // SAFETY: the raw permit is of the acquire's permit, of `pool`, taken apart
                // just above and put back together nowhere else.
                Poll::Ready(resolved.map(|raw| unsafe { OwnedPermit::from_raw(pool, raw) }))
            }
        }
    }
}

impl<Req, Res> Future for OwnedAcquire<Req, Res> {
    type Output = Result<OwnedPermit<Req, Res>, Error>;

    fn poll(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<Result<OwnedPermit<Req, Res>, Error>> {
        OwnedAcquire::poll(self.get_mut(), cx)
    }
}

impl<Req, Res> Drop for OwnedAcquire<Req, Res> {
    /// Gives up as an [`Acquire`] does, and then lets the handle go.
    fn drop(&mut self) {
        if let Some((pool, raw)) = self.asking.take() {
            // SAFETY: as in `poll`: from an `Acquire` of this pool, and put back on once.
            drop(unsafe { Acquire::from_raw(&pool, raw) });
        }
    }
}

impl<Req, Res> fmt::Debug for OwnedAcquire<Req, Res> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let asking = self.asking.as_ref().map(|(_, raw)| raw);
        f.debug_struct("OwnedAcquire")
            .field("ready", &asking.is_some_and(|raw| raw.permit().is_some()))
            .field("index", &asking.map_or(0, |raw| raw.index()))
            .field(
                "unqueued",
                &asking.map_or(Unqueued::None, |raw| raw.unqueued()),
            )
            .finish()
    }
}
