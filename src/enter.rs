//! Keyed work the callers run; see [`Pool::enter`](crate::Pool::enter).
//!
//! The first caller to enter for a key leads its group: the scheduler grants it the dispatch, slot
//! and all, as it grants a [`Permit`](crate::Permit), and its [`Enter`] resolves to a [`Leader`].
//! It runs the work for everyone in the group, with their payloads lent to it where they lie, puts
//! their responses, and finishes. The rest resolve to their responses, read in place. There is no
//! runner and no dispatch closure, and the work never leaves the caller's task.
//!
//! Under a driver, work that coalesces by its key does not wait for the scheduler at all while
//! there is room. The first caller for a key takes the key's *flight*, in a word the callers
//! share, takes its slot itself as an acquire's fast path does, and leads at once. A caller that
//! comes for the key while it is in flight, within the policy's coalesce window, puts itself on
//! the flight's list by one swap, and the leader responds to it and wakes it as it finishes. No
//! tick is made for any of them; see `flights` and `acquire::enter_flight`. A leader that finds no
//! room keeps its flight and waits for a slot with the scheduler, which hands it one as a grant,
//! and whoever comes for the key meanwhile joins the flight all the same. Work that shares nothing
//! leads the same way, with room and nothing waiting at its priority or above, and has no flight;
//! see `acquire::dispatch_direct`.
//!
//! Whoever joins a flight reads its leader's response and is no [`Member`] of the leader: the
//! leader is handed nobody's payload but its own. The scheduler attaches a request to a group
//! of its own, with its members for the leader to walk, when the request must be decided
//! there: work that batches, work that caps what it shares a group with, a pool with no
//! driver, a policy with a coalesce window of zero.
//!
//! A leader that goes away mid-flight, its future dropped or its task unwinding, loses the group,
//! and the policy's [`on_leader_lost`](crate::Policy::on_leader_lost) says what becomes of it: the
//! next member whose caller still waits leads it, on the slot it holds, or it ends and its members
//! read no response.
//!
//! The parts, each a module here:
//!
//! - [`leader`]: who runs a group's work, and the members it runs it for;
//! - [`share`] and [`batch`]: work the pool runs for its caller, once for all who ask for the
//!   same, or once for a batch of them;
//! - [`dynamic`]: both again, on a pool of many kinds of work;
//! - [`work_error`]: why work that may fail gave a caller nothing.

mod batch;
mod dynamic;
mod leader;
mod share;
mod work_error;

/// Dispatches a caller forms itself, on a pool whose driver has handed over its clock: here
/// the tests hand it over, and tick by hand to see exactly which ticks are needed.
#[cfg(all(test, not(loom)))]
mod direct_tests;
#[cfg(all(test, not(loom)))]
mod tests;

use core::{
    fmt,
    future::Future,
    mem,
    pin::Pin,
    task::{
        Context,
        Poll,
    },
};

pub use batch::Batch;
#[cfg(any(feature = "tower", all(test, not(loom))))]
pub(crate) use dynamic::keyed_for;
pub use dynamic::{
    DynamicBatch,
    DynamicMember,
};
pub(crate) use leader::RawLeader;
pub use leader::{
    Leader,
    Member,
};
pub use work_error::WorkError;

#[cfg(feature = "tower")]
use crate::pool::Pool;
use crate::{
    acquire::{
        end_direct,
        give_up,
    },
    pool::{
        Error,
        Notifier,
        Response,
        Ticket,
        leader_lost,
        leave,
    },
    request::State,
};

/// What an entered request resolves to.
pub enum Entered<'a, Req, Res> {
    /// This caller leads: it holds the slot and runs the work for everyone in the group.
    Leader(Leader<'a, Req, Res>),
    /// A leader ran it: its response, read in place.
    Done(Response<'a, Req, Res>),
    /// A leader ran it and gave no response for this request, or every leader went away.
    NoResponse,
    /// Rejected before any group: by the scheduler, or as it was entered, if the pool was
    /// shedding work of its priority ([`Pool::shed_below`]). Then the pool never took it, and
    /// its payload was dropped there.
    Rejected,
    /// The pool is closed, since its [`Scheduler`](crate::Scheduler) has gone: the request
    /// waited as it went, or was entered after. [`Error::Closed`], for an entry.
    Closed,
    /// The pool had no room for another request in flight, and never took this one: its
    /// payload was dropped as it was entered. Said by the first poll.
    Full,
}

// Written out rather than derived: a derive would ask the same of `Req`, which no `Entered` shows.
impl<Req, Res: fmt::Debug> fmt::Debug for Entered<'_, Req, Res> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Entered::Leader(leader) => f.debug_tuple("Leader").field(leader).finish(),
            Entered::Done(response) => f.debug_tuple("Done").field(response).finish(),
            Entered::NoResponse => f.write_str("NoResponse"),
            Entered::Rejected => f.write_str("Rejected"),
            Entered::Closed => f.write_str("Closed"),
            Entered::Full => f.write_str("Full"),
        }
    }
}

/// What [`Enter::poll_waiting`] found, with the word that goes with it: two scalars, so that
/// they come back in two registers, where an [`Entered`] would come back through memory.
struct Polled(Found, u64);

/// What a poll found of a request that did not lead as it entered.
impl Found {
    /// What a request the pool refused found: closed, of a pool whose scheduler has gone,
    /// and rejected of any other.
    #[cold]
    fn refused<Req, Res>(shared: &crate::pool::Shared<Req, Res>) -> Found {
        match shared.refusal() {
            Error::Closed => Found::Closed,
            _ => Found::Rejected,
        }
    }
}

#[derive(Clone, Copy)]
enum Found {
    /// Nothing yet.
    Pending,
    /// A group to lead: the word is its [`RawLeader`].
    Leader,
    /// A response, in the cell of the request the word names, with a claim on that cell.
    Done,
    NoResponse,
    Rejected,
    Closed,
    Full,
}

/// A poll of an entered request that has resolved already.
#[cold]
#[inline(never)]
fn resolved() -> ! {
    panic!("polled after it resolved")
}

/// An entered request, until it resolves: poll it, or await it, for its [`Entered`]. Dropping it
/// gives up: a request still waiting is cancelled, and a group granted to it meanwhile is lost,
/// to be led by the next member or ended, by the policy.
#[must_use = "an entered request does nothing unless polled; dropping it gives up"]
pub struct Enter<'a, Req, Res> {
    ticket: Option<Ticket<'a, Req, Res>>,
}

impl<'a, Req, Res> Enter<'a, Req, Res> {
    pub(crate) fn new(ticket: Ticket<'a, Req, Res>) -> Enter<'a, Req, Res> {
        Enter {
            ticket: Some(ticket),
        }
    }

    /// Did the pool have no room for the request, which the first poll is yet to say?
    #[cfg(test)]
    pub(crate) fn is_full(&self) -> bool {
        self.ticket
            .as_ref()
            .is_some_and(|ticket| ticket.index() == 0 && !ticket.is_rejected())
    }

    /// Register the waker, then read the grant, then the state, in that order, so a grant or
    /// a finish between them is not missed: the scheduler writes either before it wakes.
    ///
    /// ## Panics
    ///
    /// Panics if polled again after it resolved, or if the response has 2^30 readers already.
    #[inline(always)]
    pub fn poll(&mut self, cx: &mut Context<'_>) -> Poll<Entered<'a, Req, Res>>
    where
        Res: Sync,
    {
        let Some(ticket) = &self.ticket else {
            resolved()
        };
        let (pool, index) = (ticket.pool(), ticket.index());
        // A caller that led as it entered, with no group: its grant has been in the word
        // since before it had a ticket, and it leads here and now, with nothing registered
        // and nothing else looked at. Everything else is `poll_waiting`'s, out of line.
        if index != 0
            && let Some(dispatch) = pool.shared().requests.get(index).grant().granted(index)
            && dispatch.group == 0
        {
            // The leader holds the request's claim from here.
            mem::forget(self.ticket.take());
            return Poll::Ready(Entered::Leader(Leader::of(pool, &dispatch)));
        }
        let Polled(found, word) = self.poll_waiting(cx);
        Poll::Ready(match found {
            Found::Pending => return Poll::Pending,
            Found::Leader => Entered::Leader(Leader {
                pool,
                held: RawLeader(word),
            }),
            // SAFETY: `poll_waiting` found a response in the cell of the request `word` names,
            // and hands over the claim it held on it.
            Found::Done => Entered::Done(unsafe { Response::claimed(pool.shared(), word as u16) }),
            Found::NoResponse => Entered::NoResponse,
            Found::Rejected => Entered::Rejected,
            Found::Closed => Entered::Closed,
            Found::Full => Entered::Full,
        })
    }

    /// [`poll`](Enter::poll), of a request that did not lead as it entered: it waits, or was
    /// granted a group, or is finished, or was never taken. Out of line, so that what a
    /// caller with room compiles in is the read of its grant, and what it found comes back in
    /// two registers.
    #[inline(never)]
    fn poll_waiting(&mut self, cx: &mut Context<'_>) -> Polled
    where
        Res: Sync,
    {
        let ticket = self.ticket.as_mut().expect("polled after it resolved");
        let (pool, index) = (ticket.pool(), ticket.index());
        if index == 0 {
            // The pool had no room for the request, or was shedding it: the ticket holds
            // none, and goes with nothing to give up.
            let rejected = ticket.is_rejected();
            self.ticket = None;
            return Polled(
                if rejected {
                    Found::refused(pool.shared())
                } else {
                    Found::Full
                },
                0,
            );
        }
        let node = pool.shared().requests.get(index);
        // A grant that is there already needs no waker: a caller that led at once, or one
        // granted before its first poll.
        let mut granted = node.grant().granted(index);
        if granted.is_none() {
            // SAFETY: the one poller of this index: this future, by `&mut self`.
            unsafe { node.register(cx.waker()) };
            granted = node.grant().granted(index);
        }
        if let Some(dispatch) = granted {
            // The leader holds the request's claim from here.
            mem::forget(self.ticket.take());
            return Polled(Found::Leader, RawLeader::leading(&dispatch).0);
        }
        // Finished, the request has nothing left to cancel and nothing granted to lose, so
        // it is left as a ticket that saw it finished is: with no word of going. And the
        // response it resolves to takes over the claim the request holds on the cell it reads,
        // its own or its leader's, so that a caller that reads its leader's response costs
        // that leader's line no reader in and none out.
        let shared = pool.shared();
        let found = match node.state() {
            State::Queued | State::Scheduled => return Polled(Found::Pending, 0),
            State::Rejected => Found::refused(shared),
            State::Done => {
                let leader = node.leader();
                let at = if leader == 0 { index } else { leader };
                if shared.requests.response(at).is_full() {
                    // The request holds a claim on its own cell, by its ticket, and one on
                    // its leader's, given it by whoever finished it, before the finish that
                    // `state` acquired. Whichever it reads goes to the response the caller
                    // makes of this, and the other, if there is one, is left here.
                    mem::forget(self.ticket.take());
                    if leader != 0 {
                        // Its own index reads no leader's cell any more, and is free
                        // as soon as nobody reads its own.
                        node.set_leader(0);
                        leave(shared, index);
                    }
                    return Polled(Found::Done, u64::from(at));
                }
                Found::NoResponse
            }
        };
        mem::forget(self.ticket.take());
        leave(shared, index);
        Polled(found, 0)
    }

    /// Give the request up. A grant this finds was never run: the group is lost, and the
    /// scheduler leads it again or ends it. Out of line: an enter that resolved, as nearly
    /// every one has when it drops, has no ticket and is not sent here.
    #[inline(never)]
    fn release(&mut self) {
        let Some(ticket) = self.ticket.take() else {
            return;
        };
        let (pool, index) = (ticket.pool(), ticket.index());
        if index == 0 {
            // No request to give up.
            return;
        }
        mem::forget(ticket);
        let shared = pool.shared();
        let node = shared.requests.get(index);
        if node.grant().is_direct() {
            // It led from the moment it entered, and never ran: lost, as a leader dropped is.
            node.word().cancel();
            if let Some(dispatch) = node.grant().granted(index) {
                end_direct(shared, &dispatch, false, true, Notifier::RunsOn);
            }
            return;
        }
        if let Some(dispatch) = give_up(shared, index) {
            leader_lost(shared, dispatch.group, Notifier::RunsOn);
        }
    }
}

/// An [`Enter`] with its borrow of the pool taken off, as a
/// [`RawPermit`](crate::acquire::RawPermit) is a permit's: its ticket's word, or zero if it
/// had resolved.
#[cfg(feature = "tower")]
#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) struct RawEnter(u64);

#[cfg(feature = "tower")]
impl<'a, Req, Res> Enter<'a, Req, Res> {
    /// Take the borrow off. Nothing is given up: the request keeps its place, and whoever has
    /// the raw enter owes its poll or its drop.
    #[inline]
    pub(crate) fn into_raw(mut self) -> RawEnter {
        // With the ticket out, the drop that follows gives nothing up.
        RawEnter(
            self.ticket
                .take()
                .map_or(0, |ticket| ticket.into_raw().word()),
        )
    }

    /// Put the borrow back on.
    ///
    /// ## Safety
    ///
    /// `raw` came from [`into_raw`](Enter::into_raw) on an enter of `pool`, and is put
    /// back together once.
    #[inline]
    pub(crate) unsafe fn from_raw(pool: &'a Pool<Req, Res>, raw: RawEnter) -> Enter<'a, Req, Res> {
        Enter {
            // SAFETY: a raw ticket inside a raw enter came from that enter's own, of
            // `pool`.
            ticket: crate::pool::RawTicket::of_word(raw.0)
                .map(|ticket| unsafe { Ticket::from_raw(pool, ticket) }),
        }
    }
}

impl<'a, Req, Res: Sync> Future for Enter<'a, Req, Res> {
    type Output = Entered<'a, Req, Res>;

    #[inline(always)]
    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Entered<'a, Req, Res>> {
        Enter::poll(self.get_mut(), cx)
    }
}

impl<Req, Res> Drop for Enter<'_, Req, Res> {
    #[inline]
    fn drop(&mut self) {
        if self.ticket.is_some() {
            self.release();
        }
    }
}

impl<Req, Res> fmt::Debug for Enter<'_, Req, Res> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Enter")
            .field("index", &self.ticket.as_ref().map(Ticket::index))
            .finish()
    }
}

/// A leader and an entered request cross threads as a permit does: they hold a shared pool, and
/// what they touch is atomic.
const _: () = {
    const fn crosses<T: Send + Sync>() {}
    crosses::<Leader<'static, core::cell::Cell<u8>, u64>>();
    crosses::<Enter<'static, core::cell::Cell<u8>, u64>>();
};
