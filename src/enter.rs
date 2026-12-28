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
//! ## What a leader may touch
//!
//! A leader reads payloads by reference, since a group that is led again needs them still. A
//! reference into a cell is good only while nothing empties the cell, and two things could:
//!
//! - a take, which any holder of the pool may ask for by index
//!   ([`Pool::payload`](crate::Pool::payload)). So lending marks the cell lent, and a take
//!   of a lent cell finds nothing; see [`Handoff::lend`](crate::handoff::Handoff::lend).
//! - the release of the member's request, which comes after it is finished: by the scheduler,
//!   only as it retires the group, or by the leader of a dispatch with no group, of its own
//!   request, as it ends it. A group a caller leads is retired on its leader's word alone,
//!   [`Leader::finish`] or the loss of the leader, never on a runner's
//!   [`Pool::complete`](crate::Pool::complete), which a leader does not control; see
//!   [`LED`](crate::pool::LED). And both end the borrow the references were lent under.
//!
//! So a [`Leader`] lends only the payloads of its own group's members, through the [`Member`]s it
//! hands out, and never by a bare index.

/// Dispatches a caller forms itself, on a pool whose driver has handed over its clock: here
/// the tests hand it over, and tick by hand to see exactly which ticks are needed.
#[cfg(all(test, not(loom)))]
mod direct_tests;
#[cfg(all(test, not(loom)))]
mod tests;

use core::{
    any::TypeId,
    convert::Infallible,
    fmt,
    future::Future,
    hash::{
        Hash,
        Hasher,
    },
    marker::PhantomData,
    mem,
    pin::Pin,
    task::{
        Context,
        Poll,
    },
};

use crate::{
    Submission,
    acquire::{
        end_direct,
        give_up,
    },
    erased::Erased,
    pool::{
        DynamicPool,
        Error,
        Notifier,
        Pool,
        Response,
        Ticket,
        complete,
        leader_lost,
        leave,
    },
    profile::Sharing,
    request::State,
    scheduler::Dispatch,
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

/// The leader's hold on its group: the slot, and its members. The leader runs the work,
/// puts a [response](Leader::respond) for the group's followers or one for each
/// [`member`](Leader::members) of a batch, and calls [`finish`](Leader::finish), which completes
/// the group.
///
/// Dropping it without finishing, as a cancelled or panicking leader does, loses the group: the
/// scheduler leads it again or ends it, by the policy's
/// [`on_leader_lost`](crate::Policy::on_leader_lost). Forgetting it keeps the slot for ever, and
/// its members waiting, as forgetting a [`Permit`](crate::Permit) keeps its slot.
#[must_use = "dropping a leader without `finish` loses the group"]
pub struct Leader<'a, Req, Res> {
    pool: &'a Pool<Req, Res>,
    /// The group as granted.
    held: RawLeader,
}

/// What a [`Leader`] holds beside its borrow of the pool, in one word, as a
/// [`RawPermit`](crate::acquire::RawPermit) is a permit's: the leader is then a pointer and a
/// word, and is made, handed over and finished in two registers.
///
/// The slot, the group, the leader's own request, and whether the group is exclusive or
/// bypasses: what ends the group. Who joined first and who last, which only a walk of the
/// members and a response for them ask, are read where the scheduler wrote them when one is
/// asked for; see [`Leader::head`]. A caller that led as it entered has no group, and is both.
///
/// It is also a leader with its borrow taken off, for a holder that owns its pool handle and
/// so cannot also borrow it. The group stays led until the leader is put back together, by
/// [`Leader::from_raw`], and finished or dropped.
#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) struct RawLeader(u64);

impl RawLeader {
    const EXCLUSIVE: u64 = 1;
    const BYPASS: u64 = 1 << 1;
    const SLOT: u32 = 16;
    const GROUP: u32 = 32;
    const LEADER: u32 = 48;

    /// The group `dispatch` grants its leader.
    #[inline(always)]
    fn leading(dispatch: &Dispatch) -> RawLeader {
        RawLeader(
            if dispatch.exclusive {
                Self::EXCLUSIVE
            } else {
                0
            } | if dispatch.bypass { Self::BYPASS } else { 0 }
                | u64::from(dispatch.slot) << Self::SLOT
                | u64::from(dispatch.group) << Self::GROUP
                | u64::from(dispatch.leader) << Self::LEADER,
        )
    }

    #[inline(always)]
    const fn slot(self) -> u16 {
        (self.0 >> Self::SLOT) as u16
    }

    /// The group, or zero for a dispatch its own caller formed.
    #[inline(always)]
    const fn group(self) -> u16 {
        (self.0 >> Self::GROUP) as u16
    }

    /// The leader's own request.
    #[inline(always)]
    const fn leader(self) -> u16 {
        (self.0 >> Self::LEADER) as u16
    }

    /// The dispatch, for whoever ends it. Its `last` is the leader: no ending by a leader reads
    /// who joined last, neither [`end_direct`] nor a completion from the leader's side.
    #[inline(always)]
    const fn dispatch(self) -> Dispatch {
        Dispatch {
            group: self.group(),
            slot: self.slot(),
            leader: self.leader(),
            last: self.leader(),
            exclusive: self.0 & Self::EXCLUSIVE != 0,
            bypass: self.0 & Self::BYPASS != 0,
        }
    }
}

impl<'a, Req, Res> Leader<'a, Req, Res> {
    /// The leader of the group `dispatch` grants, which is this caller's to finish or lose.
    #[inline(always)]
    fn of(pool: &'a Pool<Req, Res>, dispatch: &Dispatch) -> Leader<'a, Req, Res> {
        Leader {
            pool,
            held: RawLeader::leading(dispatch),
        }
    }
}

impl<Req, Res> Leader<'_, Req, Res> {
    /// The slot held, `1..=slots`: which connection, say, the work goes through. Nothing else
    /// holds it until the group is finished, however many times it is led.
    #[inline]
    pub fn slot(&self) -> u16 {
        self.held.slot()
    }

    /// This caller's own request: which of the [`members`](Leader::members) it is.
    #[inline]
    pub fn index(&self) -> u16 {
        self.held.leader()
    }

    /// The group's first member, whose cell its followers read. This caller's own request
    /// for a dispatch it formed itself, which has no group, and then nothing is read. For a
    /// group it is where the scheduler noted it as the group started, since the group may
    /// have been led before: one load.
    #[inline]
    fn head(&self) -> u16 {
        match self.held.group() {
            0 => self.held.leader(),
            group => self.pool.shared().heads[usize::from(group)]
                .load(core::sync::atomic::Ordering::Relaxed) as u16,
        }
    }

    /// The last member that had joined when the group was granted. This caller's own request
    /// for a dispatch it formed itself. For a group it is in this caller's own grant word,
    /// which nothing moves while it leads: one load.
    #[inline]
    fn last(&self) -> u16 {
        let leader = self.held.leader();
        match self.held.group() {
            0 => leader,
            _ => self.pool.shared().requests.get(leader).grant().last(),
        }
    }

    /// The members, the first first, in the order they joined, this caller's own
    /// request among them. A member whose caller has gone is still among them: its work was asked
    /// for, and a follower may be reading its response.
    pub fn members(&self) -> impl Iterator<Item = Member<'_, Req, Res>> + '_ {
        let pool = self.pool;
        pool.members(&Dispatch {
            leader: self.head(),
            last: self.last(),
            ..self.held.dispatch()
        })
        .map(move |index| Member { pool, index })
    }

    /// What this caller itself asked for, lent; see [`Member::payload`]. For work every member
    /// asked for alike, as followers of one read did, it is all a leader needs.
    pub fn payload(&self) -> Option<&Req>
    where
        Req: Sync,
    {
        // SAFETY: as for a member's, in `Member::payload`: the leader's own request is in
        // the group it leads.
        unsafe { self.pool.shared().requests.payload(self.index()).lend() }
    }

    /// The response the group's followers read, in the first member's cell: for work that
    /// coalesces, every member's response. `Err` hands it back if one is there already, as when a
    /// leader before this one responded and then went away.
    #[inline]
    pub fn respond(&self, response: Res) -> Result<(), Res> {
        self.pool.respond(self.head(), response)
    }

    /// The group is done: its members read their responses, and the slot goes back. A member
    /// nothing was put for reads no response.
    #[inline]
    pub fn finish(self) {
        let (pool, dispatch) = (self.pool, self.held.dispatch());
        // Finished from here, whatever comes: no drop follows, to lose the group.
        mem::forget(self);
        let shared = pool.shared();
        if dispatch.group == 0 {
            end_direct(shared, &dispatch, false, false, Notifier::RunsOn);
        } else {
            finish_group(shared, &dispatch);
        }
    }
}

/// A leader the scheduler granted a group finishes it. Out of line, so that a leader that
/// led as it entered, with no group, finishes into its caller.
#[inline(never)]
fn finish_group<Req, Res>(shared: &crate::pool::Shared<Req, Res>, dispatch: &Dispatch) {
    // Out of the request first, as a permit is; see `Permit`'s drop.
    leave(shared, dispatch.leader);
    complete(shared, dispatch, Notifier::RunsOn);
}

#[cfg(feature = "tower")]
impl<'a, Req, Res> Leader<'a, Req, Res> {
    /// Take the borrow off. The group is neither finished nor lost: whoever has the raw leader
    /// owes one or the other.
    #[inline]
    pub(crate) fn into_raw(self) -> RawLeader {
        let raw = self.held;
        mem::forget(self);
        raw
    }

    /// Put the borrow back on.
    ///
    /// ## Safety
    ///
    /// `raw` came from [`into_raw`](Leader::into_raw) on a leader of `pool`, and is put back
    /// together once: a group is finished or lost once.
    #[inline]
    pub(crate) unsafe fn from_raw(
        pool: &'a Pool<Req, Res>,
        raw: RawLeader,
    ) -> Leader<'a, Req, Res> {
        Leader { pool, held: raw }
    }
}

impl<Req, Res> Drop for Leader<'_, Req, Res> {
    /// The group is lost: a leader that finishes is forgotten, and never comes here.
    #[inline]
    fn drop(&mut self) {
        self.lose();
    }
}

impl<Req, Res> Leader<'_, Req, Res> {
    /// The drop of a leader, which did not finish. Out of line: a caller that finishes has
    /// this only where it unwinds.
    #[cold]
    #[inline(never)]
    fn lose(&mut self) {
        // Gone mid-flight. Cancelled first, so the scheduler passes this request over as it
        // looks for the next leader.
        let dispatch = self.held.dispatch();
        let shared = self.pool.shared();
        shared.requests.get(dispatch.leader).word().cancel();
        if dispatch.group == 0 {
            end_direct(shared, &dispatch, false, true, Notifier::RunsOn);
            return;
        }
        leave(shared, dispatch.leader);
        leader_lost(shared, dispatch.group, Notifier::RunsOn);
    }
}

impl<Req, Res> fmt::Debug for Leader<'_, Req, Res> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Leader")
            .field("slot", &self.slot())
            .field("index", &self.index())
            .finish()
    }
}

/// One request in a group, as its [`Leader`] sees it: what it asked for, and where its response
/// goes. It borrows the leader, so nothing of a group is touched once it is finished or lost.
pub struct Member<'l, Req, Res> {
    pool: &'l Pool<Req, Res>,
    index: u16,
}

impl<'l, Req, Res> Member<'l, Req, Res> {
    /// The request's index, as [`Ticket::index`] and [`Leader::index`] name requests.
    pub fn index(&self) -> u16 {
        self.index
    }

    /// What the member asked for, lent: it stays in its cell, so a group led again still has
    /// it, and the reference lasts as long as the leader is borrowed. `None` if the cell is
    /// empty: a follower taken with [`Pool::follow`], which carries nothing, or a payload someone
    /// took by index with [`Pool::payload`] before it was lent. One compare-and-swap.
    ///
    /// The leader's thread reads what the member's put, and a leader shared between threads lends
    /// to each, hence `Req: Sync`. A leader that wants a payload whole may take it instead, with
    /// [`Pool::payload`], and leave nothing for a leader after it.
    pub fn payload(&self) -> Option<&'l Req>
    where
        Req: Sync,
    {
        // SAFETY: nothing clears the cell while the reference lives. A cell is cleared only as
        // its request is released, after the scheduler finishes it. This request is in a
        // started group that a caller leads: the leader's own walk found it there. The scheduler
        // finishes such a request only as it retires the group, on its leader's word: the
        // leader's `finish`, which takes the leader by value, or its loss, which is its drop. Both
        // end the borrow `'l`, and the pool, borrowed for longer, outlives it.
        unsafe { self.pool.shared().requests.payload(self.index).lend() }
    }

    /// The response for this member alone: for a batch, where each member reads its own. `Err`
    /// hands it back if one is there already. A follower reads the group's
    /// [response](Leader::respond) instead, and one put here for it is never read.
    pub fn respond(&self, response: Res) -> Result<(), Res> {
        self.pool.respond(self.index, response)
    }

    /// Has a response been put for it already? By a caller that led the group before and went
    /// away, if by anyone other than the leader that asks.
    pub(crate) fn responded(&self) -> bool {
        self.pool.shared().requests.response(self.index).is_full()
    }
}

impl<Req, Res> fmt::Debug for Member<'_, Req, Res> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Member")
            .field("index", &self.index)
            .finish()
    }
}

/// Why work that may fail gave a caller nothing: the pool's reasons, as [`Error`] has them, or
/// the work's own. What [`Pool::try_share`] and [`Pool::try_batch`] resolve to in place of a
/// response.
///
/// More reasons may be added without a breaking release, so a `match` on this needs a wildcard
/// arm.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub enum WorkError<E> {
    /// The pool had no room for another request in flight: [`Error::Full`].
    Full,
    /// The pool rejected the request: [`Error::Rejected`].
    Rejected,
    /// The pool is closed: [`Error::Closed`].
    Closed,
    /// The work failed, with this. Only the caller that ran it is told: whoever else it ran
    /// for reads no response, asks again, and one of them runs it.
    Work(E),
}

impl<E> WorkError<E> {
    /// The work's own error, or the pool's reason if the work never failed: for a caller that
    /// handles the two apart.
    ///
    /// ```
    /// use gateline::{
    ///     Error,
    ///     WorkError,
    /// };
    ///
    /// assert_eq!(
    ///     WorkError::Work("no such row").into_work(),
    ///     Ok("no such row")
    /// );
    /// assert_eq!(WorkError::<&str>::Full.into_work(), Err(Error::Full));
    /// ```
    pub fn into_work(self) -> Result<E, Error> {
        match self {
            WorkError::Full => Err(Error::Full),
            WorkError::Rejected => Err(Error::Rejected),
            WorkError::Closed => Err(Error::Closed),
            WorkError::Work(error) => Ok(error),
        }
    }

    /// The same, with the work's error passed through `map`.
    pub fn map_work<F>(self, map: impl FnOnce(E) -> F) -> WorkError<F> {
        match self {
            WorkError::Full => WorkError::Full,
            WorkError::Rejected => WorkError::Rejected,
            WorkError::Closed => WorkError::Closed,
            WorkError::Work(error) => WorkError::Work(map(error)),
        }
    }
}

impl<E> From<Error> for WorkError<E> {
    /// What the pool said of a request it gave no response.
    fn from(error: Error) -> WorkError<E> {
        match error {
            Error::Full => WorkError::Full,
            Error::Rejected => WorkError::Rejected,
            Error::Closed => WorkError::Closed,
        }
    }
}

impl<E: fmt::Display> fmt::Display for WorkError<E> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            WorkError::Full => fmt::Display::fmt(&Error::Full, f),
            WorkError::Rejected => fmt::Display::fmt(&Error::Rejected, f),
            WorkError::Closed => fmt::Display::fmt(&Error::Closed, f),
            WorkError::Work(error) => error.fmt(f),
        }
    }
}

impl<E: core::error::Error + 'static> core::error::Error for WorkError<E> {
    fn source(&self) -> Option<&(dyn core::error::Error + 'static)> {
        match self {
            WorkError::Full | WorkError::Rejected | WorkError::Closed => None,
            WorkError::Work(error) => Some(error),
        }
    }
}

/// A batch, as the caller that leads it sees it: the slot it holds, and the members to do the
/// work for, its own request among them. What [`Pool::batch`] and [`Pool::try_batch`] hand
/// `work`.
pub struct Batch<'a, Req, Res> {
    leader: &'a Leader<'a, Req, Res>,
}

impl<'a, Req, Res> Batch<'a, Req, Res> {
    /// The slot held, `1..=slots`: which connection, say, the one query goes through.
    pub fn slot(&self) -> u16 {
        self.leader.slot()
    }

    /// The members, in the order they joined; see [`Leader::members`]. Each lends what it
    /// asked for and takes a response of its own, for work that responds to them one by one.
    pub fn members(&self) -> impl Iterator<Item = Member<'a, Req, Res>> + 'a {
        self.leader.members()
    }

    /// What each member asked for, lent, in the order they joined: the ids for the one query.
    pub fn payloads(&self) -> impl Iterator<Item = &'a Req> + 'a
    where
        Req: Sync,
    {
        self.leader.members().filter_map(|member| member.payload())
    }

    /// A response for each member, made from what it asked for. A member that has one already,
    /// put by a caller that led the batch before and went away, keeps it and is not asked
    /// about.
    pub fn respond_each(&self, mut respond: impl FnMut(&Req) -> Res)
    where
        Req: Sync,
    {
        for member in self.leader.members() {
            if !member.responded()
                && let Some(asked) = member.payload()
            {
                let _ = member.respond(respond(asked));
            }
        }
    }
}

impl<Req, Res> fmt::Debug for Batch<'_, Req, Res> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Batch")
            .field("slot", &self.slot())
            .field("members", &self.leader.members().count())
            .finish()
    }
}

impl<Req, Res> Pool<Req, Res> {
    /// Work that is the same whoever asks, done once however many ask at once: the first
    /// caller for a key runs `work`, holding a slot, and everyone who asks for that key while
    /// it runs is handed a clone of what it returned. Single-flight, in the pool's order and
    /// within its slots. `work` is told the slot it holds, `1..=slots`: which connection, say,
    /// to go through.
    ///
    /// This is [`enter`](Pool::enter) with each [`Entered`] handled for the caller, for work that
    /// [coalesces](crate::profile::Sharing::Coalesce): `asked` says how urgent it is and gives the
    /// key, by [`Submission::with_key`] or [`with_hashed_key`](Submission::with_hashed_key). The
    /// caller takes its place in line here, not when the future is first polled.
    ///
    /// - A caller that asks up to the policy's [`coalesce_window`](crate::Policy::coalesce_window)
    ///   after the work began is still handed its response, which may then be that much older
    ///   than the question. A caller that asks later runs the work again.
    /// - If the caller running the work goes away before it is done, its future dropped or
    ///   `work` panicking, one of those waiting runs its own `work` in its place, or they all
    ///   ask again, as the policy's [`on_leader_lost`](crate::Policy::on_leader_lost) says. Nobody
    ///   is left waiting.
    /// - Nothing is kept once the work is done and its response read: this shares work under
    ///   way, and is not a cache.
    /// - With no key, or a profile that does not coalesce, nothing is shared: each caller runs
    ///   its own `work`, under a slot.
    ///
    /// The future resolves to the response, or to why the pool gave none: [`Error::Full`] if it
    /// had no room for another request in flight, [`Error::Rejected`] if it rejected the
    /// caller, [`Error::Closed`] if its scheduler has gone.
    ///
    /// ```
    /// use std::sync::atomic::{
    ///     AtomicUsize,
    ///     Ordering,
    /// };
    ///
    /// use gateline::{
    ///     Pool,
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
    /// let (pool, scheduler) = Pool::<(), String>::builder(4)
    ///     // A caller may be handed the response of work that began up to a second before.
    ///     .coalesce_window(std::time::Duration::from_secs(1))
    ///     .spawn();
    /// let fetches = &AtomicUsize::new(0);
    /// let page = |url: &'static str| {
    ///     pool.share(
    ///         Submission::new(Profile::read(), ()).with_hashed_key(url),
    ///         move |_slot| async move {
    ///             fetches.fetch_add(1, Ordering::Relaxed);
    ///             format!("<the page at {url}>")
    ///         },
    ///     )
    /// };
    ///
    /// // Two callers ask for the same page at once. Both are in line before either is polled.
    /// let (first, second) = (page("/home"), page("/home"));
    /// assert_eq!(block_on(first).unwrap(), "<the page at /home>");
    /// assert_eq!(block_on(second).unwrap(), "<the page at /home>");
    /// assert_eq!(fetches.load(Ordering::Relaxed), 1, "fetched once");
    ///
    /// scheduler.stop();
    /// scheduler.join().unwrap();
    /// ```
    pub fn share<F, Fut>(
        &self,
        asked: Submission<Req>,
        work: F,
    ) -> impl Future<Output = Result<Res, Error>>
    where
        Req: Clone,
        Res: Clone + Sync,
        F: FnOnce(u16) -> Fut,
        Fut: Future<Output = Res>,
    {
        // Entered here, so callers wait in the order they asked.
        let mut enter = self.enter(asked.clone());
        async move {
            loop {
                match enter.await {
                    Entered::Leader(leader) => {
                        let response = work(leader.slot()).await;
                        // Rejected only if a caller that ran this before responded and then
                        // went away: what it put is what the others read.
                        let _ = leader.respond(response.clone());
                        leader.finish();
                        return Ok(response);
                    }
                    Entered::Done(response) => return Ok(Res::clone(&response)),
                    // Whoever ran it went away before responding, and the policy ended the
                    // work there: ask again, and perhaps run it.
                    Entered::NoResponse => enter = self.enter(asked.clone()),
                    Entered::Rejected => return Err(Error::Rejected),
                    Entered::Closed => return Err(Error::Closed),
                    Entered::Full => return Err(Error::Full),
                }
            }
        }
    }

    /// [`share`](Pool::share), for work that may fail. What `work` returns in `Ok` is shared as
    /// `share` shares it. An `Err` is not: the caller that ran the work is handed it, as
    /// [`WorkError::Work`], and whoever waited on that run asks again, so one of them runs the
    /// work itself. A failure is never handed to a caller that did not see it happen.
    ///
    /// ```
    /// use gateline::{
    ///     Pool,
    ///     Submission,
    ///     WorkError,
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
    /// let (pool, scheduler) = Pool::<(), u64>::builder(4).spawn();
    /// let row = |id: u64| {
    ///     pool.try_share(
    ///         Submission::new(Profile::read(), ()).with_key(id),
    ///         move |_slot| async move {
    ///             if id < 100 {
    ///                 Ok(id * 2)
    ///             } else {
    ///                 Err("no such row")
    ///             }
    ///         },
    ///     )
    /// };
    /// assert_eq!(block_on(row(7)), Ok(14));
    /// assert_eq!(block_on(row(700)), Err(WorkError::Work("no such row")));
    ///
    /// scheduler.stop();
    /// scheduler.join().unwrap();
    /// ```
    pub fn try_share<E, F, Fut>(
        &self,
        asked: Submission<Req>,
        work: F,
    ) -> impl Future<Output = Result<Res, WorkError<E>>>
    where
        Req: Clone,
        Res: Clone + Sync,
        F: FnOnce(u16) -> Fut,
        Fut: Future<Output = Result<Res, E>>,
    {
        // Entered here, so callers wait in the order they asked.
        let enter = self.enter(asked.clone());
        share_as(
            self,
            enter,
            move || asked.clone(),
            work,
            Res::clone,
            |response| Some(Res::clone(response)),
        )
    }

    /// Work of one kind for many callers at once, each with a question and a response of its
    /// own: lookups by id that one query serves together. The callers that ask for a key
    /// while they wait for a slot form a [`Batch`]; the first runs `work` for all of them,
    /// under one slot, and puts a response for each; and every caller is handed its own, by
    /// value. The dataloader pattern, in the pool's order and within its slots.
    ///
    /// This is [`enter`](Pool::enter) with each [`Entered`] handled for the caller, for work
    /// that [batches](Sharing::Batch): `asked` carries this caller's question as its payload,
    /// and the key that says which questions may share a query. A batch gathers while it waits
    /// for a slot, and for the policy's [`batch_linger`](crate::Policy::batch_linger) if it
    /// has one; [`with_max_batch_size`](Submission::with_max_batch_size) caps it.
    ///
    /// - `work` is told the slot it holds and handed the [`Batch`]. It responds to the members
    ///   all alike, by [`Batch::respond_each`], or one by one, by [`Batch::members`].
    /// - A response is moved to its caller, not cloned, so `Res` need not be `Clone`. That
    ///   takes a response nobody else reads, so a batch never coalesces: asked for with a
    ///   profile that would, as [`Sharing::Any`] does, the work batches only.
    /// - A member `work` puts no response for asks again, and is in the next batch.
    /// - If the caller running the work goes away before it is done, one of those waiting
    ///   runs its own `work` for the batch, or they all ask again, as the policy's
    ///   [`on_leader_lost`](crate::Policy::on_leader_lost) says.
    ///
    /// The future resolves to the caller's own response, or to why the pool gave none.
    ///
    /// ```
    /// use std::{
    ///     sync::atomic::{
    ///         AtomicUsize,
    ///         Ordering,
    ///     },
    ///     time::Duration,
    /// };
    ///
    /// use gateline::{
    ///     Pool,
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
    /// let (pool, scheduler) = Pool::<u64, String>::builder(4)
    ///     // A batch waits for more to join it, here until it is full.
    ///     .batch_linger(Duration::from_secs(60))
    ///     .spawn();
    /// let queries = &AtomicUsize::new(0);
    /// let name = |id: u64| {
    ///     pool.batch(
    ///         // Every lookup of a user's name may share a query, two to a query at most.
    ///         Submission::new(Profile::read_batched(), id)
    ///             .with_hashed_key("users by id")
    ///             .with_max_batch_size(2),
    ///         async move |_slot, batch| {
    ///             // One query for every id asked for, and each caller its own row.
    ///             queries.fetch_add(1, Ordering::Relaxed);
    ///             batch.respond_each(|id| format!("user {id}"));
    ///         },
    ///     )
    /// };
    ///
    /// // Two callers ask at once. Both are in line before either is polled.
    /// let (first, second) = (name(7), name(8));
    /// assert_eq!(block_on(first).unwrap(), "user 7");
    /// assert_eq!(block_on(second).unwrap(), "user 8");
    /// assert_eq!(queries.load(Ordering::Relaxed), 1, "one query for both");
    ///
    /// scheduler.stop();
    /// scheduler.join().unwrap();
    /// ```
    ///
    /// ## Panics
    ///
    /// The future panics if `work` returns having put no response for the caller that ran it.
    /// The batch is finished first: the other members read what was put for them.
    pub fn batch<F>(
        &self,
        asked: Submission<Req>,
        work: F,
    ) -> impl Future<Output = Result<Res, Error>>
    where
        Req: Clone + Sync,
        Res: Sync,
        F: AsyncFnOnce(u16, &Batch<'_, Req, Res>),
    {
        let batched = self.try_batch(asked, async move |slot, batch: &Batch<'_, Req, Res>| {
            work(slot, batch).await;
            Ok::<(), Infallible>(())
        });
        async move { batched.await.map_err(pool_error) }
    }

    /// [`batch`](Pool::batch), for work that may fail. An `Err` from `work` is handed to the
    /// caller that ran it, as [`WorkError::Work`]. The members it had put responses for read
    /// them; the rest ask again, and are in the next batch.
    ///
    /// ## Panics
    ///
    /// The future panics if `work` returns `Ok` having put no response for the caller that ran
    /// it. The batch is finished first: the other members read what was put for them.
    pub fn try_batch<E, F>(
        &self,
        asked: Submission<Req>,
        work: F,
    ) -> impl Future<Output = Result<Res, WorkError<E>>>
    where
        Req: Clone + Sync,
        Res: Sync,
        F: AsyncFnOnce(u16, &Batch<'_, Req, Res>) -> Result<(), E>,
    {
        let asked = batched_only(asked);
        // Entered here, so callers wait in the order they asked.
        let enter = self.enter(asked.clone());
        batch_as(self, enter, move || asked.clone(), work, Some)
    }
}

/// `asked`, giving up coalescing. A batch hands each response to its caller by value, so
/// nobody else may read one: the work batches, and never follows another's.
pub(crate) fn batched_only<Req>(asked: Submission<Req>) -> Submission<Req> {
    Submission {
        profile: asked.profile.narrowed(Sharing::Coalesce),
        ..asked
    }
}

/// The caller's side of shared work that may fail, from its entry on: what
/// [`Pool::try_share`] is, and what a pool that erases its types builds its own on.
///
/// `asked` is what to enter with again, if whoever ran the work put no response. `put` makes
/// what goes in the cell the others read, from what the work returned, and `read` a caller's
/// own copy of what it finds there: `None` if that is not the kind of response it asked for,
/// which only a pool that erases its types can find, and which asks again.
pub(crate) async fn share_as<Req, Res, T, E, Fut>(
    pool: &Pool<Req, Res>,
    mut enter: Enter<'_, Req, Res>,
    asked: impl Fn() -> Submission<Req>,
    work: impl FnOnce(u16) -> Fut,
    put: impl FnOnce(&T) -> Res,
    read: impl Fn(&Res) -> Option<T>,
) -> Result<T, WorkError<E>>
where
    Res: Sync,
    Fut: Future<Output = Result<T, E>>,
{
    loop {
        match enter.await {
            Entered::Leader(leader) => {
                let worked = work(leader.slot()).await;
                if let Ok(response) = &worked {
                    // Rejected only if a caller that ran this before responded and then went
                    // away: what it put is what the others read.
                    let _ = leader.respond(put(response));
                }
                // With nothing put, whoever waited on this run reads no response.
                leader.finish();
                return worked.map_err(WorkError::Work);
            }
            Entered::Done(response) => {
                if let Some(own) = read(&response) {
                    return Ok(own);
                }
                // Another kind of response under this key: left, and asked for again.
                drop(response);
                enter = pool.enter(asked());
            }
            // Whoever ran it failed, or went away before responding: ask again, and perhaps
            // run it.
            Entered::NoResponse => enter = pool.enter(asked()),
            Entered::Rejected => return Err(WorkError::Rejected),
            Entered::Closed => return Err(WorkError::Closed),
            Entered::Full => return Err(WorkError::Full),
        }
    }
}

/// The caller's side of batched work that may fail, from its entry on: what
/// [`Pool::try_batch`] is, and what a pool that erases its types builds its own on.
///
/// `asked` is what to enter with again, for a member nothing was put for. `own` makes the
/// caller's response of what was put for it, taken out of its cell: `None` if that is not the
/// kind it asked for, as for [`share_as`].
///
/// ## Panics
///
/// Panics if `work` returns `Ok` having put nothing its own caller can take. The batch is
/// finished first.
pub(crate) async fn batch_as<Req, Res, Own, E>(
    pool: &Pool<Req, Res>,
    mut enter: Enter<'_, Req, Res>,
    asked: impl Fn() -> Submission<Req>,
    work: impl AsyncFnOnce(u16, &Batch<'_, Req, Res>) -> Result<(), E>,
    own: impl Fn(Res) -> Option<Own>,
) -> Result<Own, WorkError<E>>
where
    Res: Sync,
{
    loop {
        match enter.await {
            Entered::Leader(leader) => {
                let worked = work(leader.slot(), &Batch { leader: &leader }).await;
                // Its own response, out of its own cell before the batch is finished: nobody
                // else reads a member's, and nothing reads this one after.
                let put = pool.shared().requests.response(leader.index()).take();
                leader.finish();
                return match worked {
                    Ok(()) => Ok(put
                        .and_then(&own)
                        .expect("the work put a response for its own caller")),
                    Err(error) => Err(WorkError::Work(error)),
                };
            }
            Entered::Done(response) => {
                // By value if nobody else reads it, which work that only batches does not
                // let happen. Otherwise, or if it is another kind of response, it is left and
                // asked for again.
                if let Some(own) = response.try_unwrap().ok().and_then(&own) {
                    return Ok(own);
                }
                enter = pool.enter(asked());
            }
            // Whoever ran the batch put nothing for this caller, or went away: ask again, and
            // perhaps run the next.
            Entered::NoResponse => enter = pool.enter(asked()),
            Entered::Rejected => return Err(WorkError::Rejected),
            Entered::Closed => return Err(WorkError::Closed),
            Entered::Full => return Err(WorkError::Full),
        }
    }
}

/// Why work that cannot fail got no response: the pool's reason.
fn pool_error(error: WorkError<Infallible>) -> Error {
    match error {
        WorkError::Full => Error::Full,
        WorkError::Rejected => Error::Rejected,
        WorkError::Closed => Error::Closed,
        WorkError::Work(never) => match never {},
    }
}

/// `asked`, with the kind of work `Kind` names mixed into its key, if it has one. On a pool
/// that erases its types a key alone does not say what the work is: two calls that name
/// different types are different work, and must share nothing, whatever keys their callers
/// chose. With no key there is nothing to share, and nothing to mix.
///
/// Mixed by an exclusive or with the type's identifier, which is a hash already and a
/// constant where this is compiled: one instruction, where hashing the pair anew was the
/// process's hasher run for every keyed call. Two keys of one type stay two keys. Two types
/// come to one key only if their callers' keys differ by exactly what the two identifiers
/// do, and work that meets another type's by such an accident finds a response it cannot
/// read as its own, reads none, and asks again, as it always did.
#[inline]
pub(crate) fn keyed_for<Kind: 'static, Req>(asked: Submission<Req>) -> Submission<Req> {
    match asked.key {
        0 => asked,
        key => asked.with_key(match key ^ kind_of::<Kind>() {
            // Zero is no key.
            0 => 1,
            mixed => mixed,
        }),
    }
}

/// `Kind`'s identifier as one word: what its [`TypeId`] gives a hasher, kept as it is given.
#[inline]
fn kind_of<Kind: 'static>() -> u64 {
    /// Keeps the words it is fed, folded together if there are several.
    struct Kept(u64);
    impl Hasher for Kept {
        fn finish(&self) -> u64 {
            self.0
        }

        fn write(&mut self, bytes: &[u8]) {
            for chunk in bytes.chunks(8) {
                let mut word = [0; 8];
                word[..chunk.len()].copy_from_slice(chunk);
                self.write_u64(u64::from_ne_bytes(word));
            }
        }

        fn write_u64(&mut self, word: u64) {
            self.0 = self.0.rotate_left(5) ^ word;
        }
    }
    let mut kept = Kept(0);
    TypeId::of::<Kind>().hash(&mut kept);
    kept.finish()
}

/// A [`Batch`] of a [`DynamicPool`], as the caller that leads it sees it: the slot it holds,
/// and the members to do the work for, its own request among them, each asking with a `P` and
/// taking an `R`. What [`DynamicPool::batch`] and [`DynamicPool::try_batch`] hand `work`.
pub struct DynamicBatch<'a, P, R> {
    leader: &'a Leader<'a, Erased, Erased>,
    _carries: PhantomData<fn(&P) -> R>,
}

impl<'a, P, R> DynamicBatch<'a, P, R>
where
    P: 'static,
    R: Send + Sync + 'static,
{
    /// The slot held, `1..=slots`: which connection, say, the one query goes through.
    pub fn slot(&self) -> u16 {
        self.leader.slot()
    }

    /// The members, in the order they joined. Each lends what it asked for and takes a
    /// response of its own, for work that responds to them one by one.
    pub fn members(&self) -> impl Iterator<Item = DynamicMember<'a, P, R>> + 'a {
        self.leader.members().map(|member| DynamicMember {
            member,
            _carries: PhantomData,
        })
    }

    /// What each member asked for, lent, in the order they joined: the ids for the one query.
    pub fn payloads(&self) -> impl Iterator<Item = &'a P> + 'a {
        self.members().filter_map(|member| member.payload())
    }

    /// A response for each member, made from what it asked for. A member that has one already,
    /// put by a caller that led the batch before and went away, keeps it and is not asked
    /// about.
    pub fn respond_each(&self, mut respond: impl FnMut(&P) -> R) {
        for member in self.members() {
            if !member.member.responded()
                && let Some(asked) = member.payload()
            {
                let _ = member.respond(respond(asked));
            }
        }
    }
}

impl<P, R> fmt::Debug for DynamicBatch<'_, P, R> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("DynamicBatch")
            .field("slot", &self.leader.slot())
            .field("members", &self.leader.members().count())
            .finish()
    }
}

/// A member of a [`DynamicBatch`]: one request of the batch, as its leader sees it.
pub struct DynamicMember<'a, P, R> {
    member: Member<'a, Erased, Erased>,
    _carries: PhantomData<fn(&P) -> R>,
}

impl<'a, P, R> DynamicMember<'a, P, R>
where
    P: 'static,
    R: Send + Sync + 'static,
{
    /// What the member asked for, lent; see [`Member::payload`].
    pub fn payload(&self) -> Option<&'a P> {
        self.member.payload()?.downcast_ref()
    }

    /// The response for this member. `Err` hands it back if one is there already, as when a
    /// leader before this one responded and then went away.
    pub fn respond(&self, response: R) -> Result<(), R> {
        self.member
            .respond(Erased::new(response))
            .map_err(|back| back.downcast().expect("handed back what was put: an `R`"))
    }
}

impl<P, R> fmt::Debug for DynamicMember<'_, P, R> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("DynamicMember")
            .field("index", &self.member.index())
            .finish()
    }
}

impl DynamicPool {
    /// [`Pool::share`], for a response of whatever type `work` returns: work that is the same
    /// whoever asks, done once however many ask at once.
    ///
    /// `asked` says how urgent the work is and gives its key, as a [`Submission`] with no
    /// payload; a [`Profile`](crate::profile::Profile) alone, or a
    /// [`Priority`](crate::profile::Priority), does for work with no key, which shares
    /// nothing. The response's type is part of what the work is: two calls share a run only if
    /// their keys are equal and they name the same `T`. So a user and an order may both be
    /// asked for by the number 42, and neither is ever handed the other.
    ///
    /// Everything else is as [`Pool::share`] has it. See [`DynamicPool`] for an example.
    pub fn share<T, F, Fut>(
        &self,
        asked: impl Into<Submission<()>>,
        work: F,
    ) -> impl Future<Output = Result<T, Error>>
    where
        T: Clone + Send + Sync + 'static,
        F: FnOnce(u16) -> Fut,
        Fut: Future<Output = T>,
    {
        let shared = self.try_share(asked, move |slot| {
            let work = work(slot);
            async move { Ok::<T, Infallible>(work.await) }
        });
        async move { shared.await.map_err(pool_error) }
    }

    /// [`share`](DynamicPool::share), for work that may fail; see [`Pool::try_share`]. An
    /// `Err` is handed to the caller that ran the work, as [`WorkError::Work`], and whoever
    /// waited on that run asks again.
    pub fn try_share<T, E, F, Fut>(
        &self,
        asked: impl Into<Submission<()>>,
        work: F,
    ) -> impl Future<Output = Result<T, WorkError<E>>>
    where
        T: Clone + Send + Sync + 'static,
        F: FnOnce(u16) -> Fut,
        Fut: Future<Output = Result<T, E>>,
    {
        let asked = keyed_for::<T, _>(asked.into());
        let erased = move || asked.carrying(Erased::new(()));
        let pool = self.inner();
        // Entered here, so callers wait in the order they asked.
        let enter = pool.enter(erased());
        share_as(
            pool,
            enter,
            erased,
            work,
            |response: &T| Erased::new(response.clone()),
            |put: &Erased| put.downcast_ref::<T>().cloned(),
        )
    }

    /// [`Pool::batch`], for questions and responses of whatever types `work` takes: work of
    /// one kind for many callers at once, each with a question and a response of its own.
    ///
    /// `asked` carries this caller's question, a `P`, and the key that says which questions
    /// may share a query. The types are part of what the work is: two calls are batched
    /// together only if their keys are equal and they name the same `P` and `R`. `work` is
    /// handed a [`DynamicBatch`], which lends each member's `P` and takes its `R`.
    ///
    /// A response is moved to its caller, so `R` need not be `Clone`. Everything else is as
    /// [`Pool::batch`] has it.
    ///
    /// ```
    /// use std::time::Duration;
    ///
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
    /// /// A row that is nobody's to copy.
    /// #[derive(Debug, PartialEq)]
    /// struct User(u64, String);
    ///
    /// let (pool, scheduler) = DynamicPool::builder(4)
    ///     // A batch waits for more to join it, here until it is full.
    ///     .batch_linger(Duration::from_secs(60))
    ///     .spawn();
    /// let user = |id: u64| {
    ///     pool.batch(
    ///         Submission::new(Profile::read_batched(), id)
    ///             .with_hashed_key("users by id")
    ///             .with_max_batch_size(2),
    ///         // One query for every id asked for, and each caller its own row.
    ///         async |_slot, batch| batch.respond_each(|&id| User(id, format!("user {id}"))),
    ///     )
    /// };
    ///
    /// let (first, second) = (user(7), user(8));
    /// assert_eq!(block_on(first).unwrap(), User(7, "user 7".into()));
    /// assert_eq!(block_on(second).unwrap(), User(8, "user 8".into()));
    ///
    /// scheduler.stop();
    /// scheduler.join().unwrap();
    /// ```
    ///
    /// ## Panics
    ///
    /// The future panics if `work` returns having put no response for the caller that ran it.
    /// The batch is finished first: the other members read what was put for them.
    pub fn batch<P, R, F>(
        &self,
        asked: Submission<P>,
        work: F,
    ) -> impl Future<Output = Result<R, Error>>
    where
        P: Clone + Send + Sync + 'static,
        R: Send + Sync + 'static,
        F: AsyncFnOnce(u16, &DynamicBatch<'_, P, R>),
    {
        let batched = self.try_batch(asked, async move |slot, batch: &DynamicBatch<'_, P, R>| {
            work(slot, batch).await;
            Ok::<(), Infallible>(())
        });
        async move { batched.await.map_err(pool_error) }
    }

    /// [`batch`](DynamicPool::batch), for work that may fail; see [`Pool::try_batch`]. An
    /// `Err` from `work` is handed to the caller that ran it, as [`WorkError::Work`]. The
    /// members it had put responses for read them; the rest ask again.
    ///
    /// ## Panics
    ///
    /// The future panics if `work` returns `Ok` having put no response for the caller that ran
    /// it. The batch is finished first: the other members read what was put for them.
    pub fn try_batch<P, R, E, F>(
        &self,
        asked: Submission<P>,
        work: F,
    ) -> impl Future<Output = Result<R, WorkError<E>>>
    where
        P: Clone + Send + Sync + 'static,
        R: Send + Sync + 'static,
        F: AsyncFnOnce(u16, &DynamicBatch<'_, P, R>) -> Result<(), E>,
    {
        // What is asked, apart from the question, which is cloned for each entry: the first,
        // and any made again.
        let (asked, question) = keyed_for::<(P, R), _>(batched_only(asked)).parted();
        let erased = move || asked.carrying(Erased::new(question.clone()));
        let pool = self.inner();
        // Entered here, so callers wait in the order they asked.
        let enter = pool.enter(erased());
        batch_as(
            pool,
            enter,
            erased,
            async move |slot, batch: &Batch<'_, Erased, Erased>| {
                let typed = DynamicBatch {
                    leader: batch.leader,
                    _carries: PhantomData,
                };
                work(slot, &typed).await
            },
            |put: Erased| put.downcast::<R>().ok(),
        )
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
