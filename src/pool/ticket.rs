//! The ticket: a caller's hold on a request it submitted.

use core::{
    future::Future,
    marker::PhantomData,
    pin::Pin,
    ptr::NonNull,
    task::{
        Context,
        Poll,
    },
};

use super::{
    Pool,
    finish::leave,
    response::{
        Outcome,
        Response,
    },
    shared::Shared,
};
use crate::{
    profile::{
        Priority,
        Profile,
    },
    request::State,
};

/// A caller's hold on a submitted request. Poll it, or await it, for the request's
/// [`Outcome`], which asks `Res: Sync`; see [`Ticket::poll`]. Dropping it cancels whatever has
/// not finished.
///
/// It borrows the pool it came from rather than counting a reference to it, so a request
/// costs no traffic on a shared line beyond its own. Keep the pool handle as long as the
/// ticket; a task that owns a clone of the pool can hold a ticket across its awaits.
pub struct Ticket<'a, Req, Res> {
    pub(super) pool: &'a Pool<Req, Res>,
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
pub(crate) struct RawTicket(pub(super) u64);

impl RawTicket {
    /// The ticket has seen its request finished: a poll returned ready.
    pub(super) const FINISHED: u64 = 1 << 16;
    /// There is no request: the pool had no room for one.
    pub(super) const FULL: u64 = 1 << 17;
    /// There is no request: the pool was shedding work of its priority.
    pub(super) const REJECTED: u64 = 1 << 18;
    /// Where the profile of a ticket of no request is kept, by its bits.
    const PROFILE: u32 = 32;

    /// The ticket of the request at `index`, which has seen nothing final of it.
    #[inline(always)]
    pub(super) const fn live(index: u16) -> RawTicket {
        RawTicket(index as u64)
    }

    /// A ticket of no request, for want of room or because the pool shed it: `why`.
    #[inline(always)]
    pub(super) const fn none(why: u64, profile: Profile) -> RawTicket {
        RawTicket(why | (profile.to_bits() as u64) << Self::PROFILE)
    }

    /// The request, or zero if the pool took none.
    #[inline(always)]
    pub(super) const fn index(self) -> u16 {
        self.0 as u16
    }

    /// What the ticket has seen of its request.
    #[inline]
    pub(super) fn phase(self) -> TicketPhase {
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
    pub(super) const fn is_live(self) -> bool {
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
pub(super) enum TicketPhase {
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
    pub(super) fn live(pool: &'a Pool<Req, Res>, index: u16) -> Ticket<'a, Req, Res> {
        Ticket {
            pool,
            held: RawTicket::live(index),
        }
    }

    /// A ticket for no request: the pool had no room for one, when `profile` was asked for.
    #[cold]
    pub(super) fn full(pool: &'a Pool<Req, Res>, profile: Profile) -> Ticket<'a, Req, Res> {
        pool.shared.metrics.full();
        Ticket {
            pool,
            held: RawTicket::none(RawTicket::FULL, profile),
        }
    }

    /// A ticket for no request: the pool was shedding work of `profile`'s priority when it
    /// was asked for. The scheduler never hears of it.
    #[cold]
    pub(super) fn rejected(pool: &'a Pool<Req, Res>, profile: Profile) -> Ticket<'a, Req, Res> {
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

    /// The request's index, `1..=requests`: how a runner names it, in
    /// [`Pool::members`], [`Pool::payload`] and [`Pool::respond`]. The pool hands the index out
    /// again once the request is finished and nothing reads it. Zero, which names no request,
    /// if the pool had no room for this one.
    #[inline]
    pub fn index(&self) -> u16 {
        self.held.index()
    }

    #[cfg(test)]
    pub(crate) fn request(&self) -> crate::request::Request {
        self.shared().requests.get(self.index()).word().load()
    }

    /// The request's profile as it stands: as submitted, at the priority it has been promoted
    /// to since. One load.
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

    /// Where the request is in its life. Two loads. Done and rejected are final: the scheduler
    /// sets them in the one move that finishes the request, so a caller that reads either may
    /// act on it at once. Queued and scheduled may be a moment old. A request the pool had no
    /// room for reads rejected: it was rejected before any group.
    pub fn state(&self) -> State {
        if self.index() == 0 {
            return State::Rejected;
        }
        self.shared().requests.get(self.index()).state()
    }

    /// Raise the request's priority. If this call is the one that raised it, the request is
    /// pushed again at the new priority and the scheduler notified. Nothing, if the ticket has seen
    /// the request finished: a finished request goes nowhere.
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

    /// Register the waker, then read the state, in that order, so a finish between the two
    /// is not missed. A waker of the task this ticket registered last is kept as it is: one read
    /// and one comparison, and no atomic. Done hands out the response as one more reader of the
    /// cell it sits in, the ticket's own or its leader's: one load and one `fetch_add`. Polling
    /// again hands out another.
    ///
    /// Readers of a cell on different threads hold a reference into it each, at once, so this
    /// asks `Res: Sync`, and a response that is only `Send` does not compile; a boxed error wants
    /// `+ Sync`. A `Cell` here would be a data race:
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
    /// A ticket for a request the pool had no room for resolves at once, to
    /// [`Outcome::Full`], however often it is polled.
    ///
    /// ## Panics
    ///
    /// Panics if the response has 2^30 readers already: responses handed out and not dropped,
    /// tickets and followers.
    pub fn poll(&mut self, cx: &mut Context<'_>) -> Poll<Outcome<'a, Req, Res>>
    where
        Res: Sync,
    {
        if self.index() == 0 {
            return Poll::Ready(if self.is_rejected() {
                Outcome::refused(self.shared())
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
                Poll::Ready(Outcome::refused(shared))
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
    /// Cancel, then leave: one `fetch_or` on the word, so the scheduler rejects the request if
    /// it is still waiting, and one leave of the reader word. A ticket that has seen its
    /// request finished skips the cancel, and leaves with one load if it is the last reader. A
    /// leave that was the last out of a finished request releases it; if the request is not
    /// finished, the scheduler's finish will, or the last reader out after it. See `release`.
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
