//! The acquire: a permit on its way, as a future.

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
    give_back::give_back,
    grant::{
        ARMED,
        BARE,
        Granted,
        HANDED,
        REFUSED,
        TAKING,
        decode,
    },
    permit::{
        Permit,
        RawPermit,
    },
    sole_waiter::SoleWaiter,
};
use crate::pool::{
    Error,
    Notifier,
    Pool,
    Shared,
    complete,
    leave,
};

/// What an [`Acquire`] has or waits for beside its borrow of the pool, in one word, as a
/// [`RawPermit`] is a permit's: the acquire is then a pointer and a word too, and one the
/// fast path took a slot for is made and polled out in registers.
///
/// A slot the fast path took, as the permit's own word with a mark on it; or the request
/// that waits, with the scheduler or as the sole waiter; or why there is neither, for the
/// first poll to say; or nothing, once it resolved.
///
/// It is also an acquire with its borrow taken off, as a [`RawPermit`] is a permit's.
#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) struct RawAcquire(u64);

impl RawAcquire {
    /// It resolved, or gave up: it holds nothing and waits for nothing.
    pub(super) const RESOLVED: RawAcquire = RawAcquire(0);
    /// The pool had no room for its request to wait.
    pub(super) const FULL: RawAcquire = RawAcquire(Self::UNQUEUED);
    /// The pool was shedding work of its priority.
    pub(super) const REJECTED: RawAcquire = RawAcquire(Self::UNQUEUED | 1 << Self::INDEX);

    // The marks, in bits a permit's word leaves clear.
    /// The rest is a [`RawPermit`]: a slot the fast path took.
    const READY: u64 = 1 << 3;
    /// The rest is the index of a request that waits.
    const WAITING: u64 = 1 << 4;
    /// Neither: the rest says why.
    const UNQUEUED: u64 = 1 << 5;
    const INDEX: u32 = 16;

    #[inline(always)]
    pub(super) const fn ready(slot: u16, weight: u16) -> RawAcquire {
        RawAcquire(RawPermit::taken(slot, weight).0 | Self::READY)
    }

    #[inline(always)]
    pub(super) const fn waiting(index: u16) -> RawAcquire {
        RawAcquire((index as u64) << Self::INDEX | Self::WAITING)
    }

    /// The slot the fast path took, if it took one and it has not been polled out.
    #[inline(always)]
    pub(super) const fn permit(self) -> Option<RawPermit> {
        if self.0 & Self::READY != 0 {
            Some(RawPermit(self.0 & !Self::READY))
        } else {
            None
        }
    }

    /// The request that waits, or zero.
    #[inline(always)]
    pub(super) const fn index(self) -> u16 {
        if self.0 & Self::WAITING != 0 {
            (self.0 >> Self::INDEX) as u16
        } else {
            0
        }
    }

    /// Why there is neither a slot nor a request, if the caller has not been told yet.
    pub(super) fn unqueued(self) -> Unqueued {
        if self == Self::FULL {
            Unqueued::Full
        } else if self == Self::REJECTED {
            Unqueued::Rejected
        } else {
            Unqueued::None
        }
    }
}

impl<'a, Req, Res> Acquire<'a, Req, Res> {
    /// Take the borrow off. Nothing is given up: the request keeps its place, and whoever has
    /// the raw acquire owes its poll or its drop.
    #[inline]
    pub(crate) fn into_raw(self) -> RawAcquire {
        let raw = self.state;
        core::mem::forget(self);
        raw
    }

    /// Put the borrow back on.
    ///
    /// ## Safety
    ///
    /// `raw` came from [`into_raw`](Acquire::into_raw) on an acquire of `pool`, and is put back
    /// together once: the request it names has one poller, and is given up once, and a slot
    /// it holds is given back once.
    #[inline]
    pub(crate) unsafe fn from_raw(
        pool: &'a Pool<Req, Res>,
        raw: RawAcquire,
    ) -> Acquire<'a, Req, Res> {
        Acquire { pool, state: raw }
    }
}

/// Why an acquire has neither a slot nor a request that waits, for its first poll to say.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Unqueued {
    /// It has one or the other, or it has resolved.
    None,
    /// The pool had no room for a request to wait.
    Full,
    /// The pool was shedding work of its priority.
    Rejected,
}

/// A permit on its way: ready at once if the fast path took a slot, otherwise a request the
/// scheduler will grant a dispatch or reject. Poll it, or await it, for the [`Permit`], or
/// for why there is none: the pool had no room for the request to wait, or was shedding work
/// of its priority, either of which the first poll says, or the scheduler rejected it; see
/// [`Error`].
///
/// Dropping it gives up: a slot the fast path took goes back, a request still waiting is
/// cancelled, and a dispatch granted meanwhile is completed, by whichever of the caller and
/// the scheduler comes second.
///
/// Forgetting one that waits is forgetting the [`Permit`] it would have become: the scheduler
/// grants it in turn, and nobody gives the grant back. For an exclusive one that holds exclusive
/// for ever.
///
/// It spends nothing of tokio's cooperative budget: a task that takes permits in a loop with no
/// other await never yields. On a current-thread runtime that starves every other task, the
/// scheduler's among them; give such a loop an await that yields, or wrap the acquire in
/// something that spends the budget, as `tokio::sync::Semaphore::acquire` does.
#[must_use = "an acquire does nothing unless polled; dropping it gives up"]
pub struct Acquire<'a, Req = (), Res = ()> {
    pool: &'a Pool<Req, Res>,
    /// What the fast path took, until it is polled out; or the request that waits; or why
    /// there is neither, until the caller is told.
    state: RawAcquire,
}

/// What a poll of an acquire that waits finds.
enum Polled {
    Pending,
    Permit(RawPermit),
    Failed(Error),
}

impl<'a, Req, Res> Acquire<'a, Req, Res> {
    #[inline(always)]
    pub(crate) fn ready(pool: &'a Pool<Req, Res>, slot: u16, weight: u16) -> Acquire<'a, Req, Res> {
        Acquire {
            pool,
            state: RawAcquire::ready(slot, weight),
        }
    }

    pub(crate) fn queued(pool: &'a Pool<Req, Res>, index: u16) -> Acquire<'a, Req, Res> {
        Acquire {
            pool,
            state: RawAcquire::waiting(index),
        }
    }

    /// A permit that will not come: the pool had no room for its request to wait. Its first
    /// poll says so.
    #[cold]
    pub(crate) fn full(pool: &'a Pool<Req, Res>) -> Acquire<'a, Req, Res> {
        pool.shared().metrics.full();
        Acquire {
            pool,
            state: RawAcquire::FULL,
        }
    }

    /// A permit that will not come: the pool is shedding work of its priority. Its first poll
    /// says so. No request was claimed for it, and the scheduler never hears of it.
    #[cold]
    pub(crate) fn rejected(pool: &'a Pool<Req, Res>) -> Acquire<'a, Req, Res> {
        pool.shared().metrics.rejected();
        Acquire {
            pool,
            state: RawAcquire::REJECTED,
        }
    }

    /// The request that waits, or zero if the fast path took a slot.
    #[cfg(test)]
    pub(crate) fn index(&self) -> u16 {
        self.state.index()
    }

    /// Did the pool have no room for the request to wait, which the first poll is yet to say?
    #[cfg(test)]
    pub(crate) fn is_full(&self) -> bool {
        self.state == RawAcquire::FULL
    }

    /// Register the waker, then read the grant, then the state, in that order, so a grant or
    /// a rejection between them is not missed: the scheduler writes the grant before it wakes,
    /// and rejects before it wakes.
    ///
    /// ## Panics
    ///
    /// Panics if polled again after it resolved.
    #[inline]
    pub fn poll(&mut self, cx: &mut Context<'_>) -> Poll<Result<Permit<'a, Req, Res>, Error>> {
        let shared = self.pool.shared();
        if let Some(held) = self.state.permit() {
            self.state = RawAcquire::RESOLVED;
            return Poll::Ready(Ok(Permit { shared, held }));
        }
        match self.poll_waiting(cx) {
            Polled::Pending => Poll::Pending,
            Polled::Permit(held) => Poll::Ready(Ok(Permit { shared, held })),
            Polled::Failed(error) => Poll::Ready(Err(error)),
        }
    }

    /// [`poll`](Acquire::poll), of an acquire the fast path took no slot for. Out of line, so
    /// that polling one it did take a slot for is a move of the permit, in the caller; and
    /// what it finds is a few words, so that the caller keeps nothing in memory for it.
    #[inline(never)]
    fn poll_waiting(&mut self, cx: &mut Context<'_>) -> Polled {
        let index = self.state.index();
        if index == 0 {
            return self.unqueued();
        }
        let shared = self.pool.shared();
        let node = shared.requests.get(index);
        let mut word = node.grant().load();
        if word & !ARMED == BARE {
            // SAFETY: the one poller of this index: the `Acquire` that claimed it, by `&mut self`.
            match unsafe { node.grant().wait(node.waker(), word, cx.waker()) } {
                None => return Polled::Pending,
                Some(now) => word = now,
            }
        }
        if word & TAKING != 0 {
            // Whoever resolved it is at the slot for an instant more, with a waker this poll may
            // not be of.
            cx.waker().wake_by_ref();
            return Polled::Pending;
        }
        self.state = RawAcquire::RESOLVED;
        if word & HANDED != 0 {
            // Handed over with no group, so the request is over here and now, and the permit is
            // as one the fast path took: its slot goes back, or on, when it drops.
            let weight = node.weight();
            free(shared, index);
            return Polled::Permit(RawPermit::taken((word >> 32) as u16, weight));
        }
        if let Some(dispatch) = decode(word, index) {
            return Polled::Permit(RawPermit::granted(&dispatch));
        }
        debug_assert!(word & REFUSED != 0, "nothing else resolves an acquire");
        free(shared, index);
        Polled::Failed(shared.refusal())
    }

    /// Polled with no slot taken and no request waiting: the pool was full when the permit was
    /// asked for, or was shedding work of its priority, which this poll says, once.
    ///
    /// ## Panics
    ///
    /// Panics if it has said so already, or the acquire resolved any other way.
    #[cold]
    fn unqueued(&mut self) -> Polled {
        match core::mem::replace(&mut self.state, RawAcquire::RESOLVED).unqueued() {
            Unqueued::Full => Polled::Failed(Error::Full),
            Unqueued::Rejected => Polled::Failed(self.pool.shared().refusal()),
            Unqueued::None => panic!("polled after it resolved"),
        }
    }
}

impl<'a, Req, Res> Future for Acquire<'a, Req, Res> {
    type Output = Result<Permit<'a, Req, Res>, Error>;

    #[inline]
    fn poll(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<Result<Permit<'a, Req, Res>, Error>> {
        Acquire::poll(self.get_mut(), cx)
    }
}

impl<Req, Res> Drop for Acquire<'_, Req, Res> {
    /// A slot the fast path took and nobody polled out goes back with it. A request that
    /// waits as the sole waiter, with nobody come for it, is taken back out and is over. Any
    /// other is given up as `give_up` says, and what was granted already is given back here,
    /// since nobody else will: a group is completed, and a slot handed on goes back, or on
    /// again.
    #[inline]
    fn drop(&mut self) {
        if self.state != RawAcquire::RESOLVED {
            self.give_up();
        }
    }
}

impl<Req, Res> Acquire<'_, Req, Res> {
    /// The drop of an acquire that has not resolved: it holds a slot nobody polled out, or
    /// its request waits or was granted, or it was never told why it has neither. Out of
    /// line: one that resolved, as nearly every one has, drops as a test of its word.
    #[inline(never)]
    fn give_up(&mut self) {
        let state = core::mem::replace(&mut self.state, RawAcquire::RESOLVED);
        let shared = self.pool.shared();
        if let Some(held) = state.permit() {
            drop(Permit { shared, held });
            return;
        }
        let index = state.index();
        if index == 0 {
            // Full, or shed, and never told: nothing was taken and nothing waits.
            return;
        }
        let node = shared.requests.get(index);
        // The request's own fields, read while the index is this claim's: they make the
        // word it wrote, if it wrote itself in.
        let weight = node.weight();
        let priority = node.word().load().profile().priority();
        if shared
            .sole_waiter
            .claim(SoleWaiter::word(index, priority, weight, node.generation()))
        {
            // Nobody ever saw it, so nothing comes of this but the waker, out of its slot.
            // SAFETY: the one poller of this index, which is dropped here.
            let granted = unsafe { node.grant().give_up(node.waker(), index) };
            debug_assert!(granted.is_none(), "nobody claimed it");
            free(shared, index);
            return;
        }
        node.word().cancel();
        // SAFETY: as above.
        match unsafe { node.grant().give_up(node.waker(), index) } {
            Some(Granted::Group(dispatch)) => {
                leave(shared, index);
                complete(shared, &dispatch, Notifier::RunsOn);
            }
            Some(Granted::Slot(slot)) => {
                free(shared, index);
                give_back(shared, slot, weight);
            }
            Some(Granted::Refused) => free(shared, index),
            None => leave(shared, index),
        }
    }
}

/// Free the index of an acquire that was resolved with no group, or never seen: nobody but its
/// caller knows of the request any more. One store and one `fetch_and`. It never had a payload, a
/// response or a leader, and its waker is out of its slot, so there is nothing to clear.
#[inline]
pub(crate) fn free<Req, Res>(shared: &Shared<Req, Res>, index: u16) {
    shared.requests.get(index).readers().close();
    shared.requests.release(index);
}

impl<Req, Res> fmt::Debug for Acquire<'_, Req, Res> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Acquire")
            .field("ready", &self.state.permit())
            .field("index", &self.state.index())
            .field("unqueued", &self.state.unqueued())
            .finish()
    }
}
