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

#[cfg(all(test, not(loom)))]
mod tests {
    use std::{
        cell::Cell,
        pin::pin,
        task::{
            Context,
            Poll,
            Waker,
        },
        time::Instant,
    };

    use super::*;
    use crate::{
        Policy,
        Scheduler,
        Submission,
        policy::LeaderLost,
        profile::{
            Access,
            Hold,
            Priority,
            Profile,
            Sharing,
        },
    };

    fn tick<Req, Res>(scheduler: &mut Scheduler<Req, Res>) {
        scheduler.tick(Instant::now, &mut |_| {
            unreachable!("callers run their own work")
        });
    }

    fn poll<'a>(enter: &mut Enter<'a, u64, u64>) -> Poll<Entered<'a, u64, u64>> {
        enter.poll(&mut Context::from_waker(Waker::noop()))
    }

    fn lead<'a>(enter: &mut Enter<'a, u64, u64>) -> Leader<'a, u64, u64> {
        match poll(enter) {
            Poll::Ready(Entered::Leader(leader)) => leader,
            _ => panic!("leads"),
        }
    }

    fn read() -> Submission<u64> {
        Submission::new(Profile::read(), 7).with_key(7)
    }

    /// A noop context, for futures polled by hand between ticks.
    fn cx() -> Context<'static> {
        Context::from_waker(Waker::noop())
    }

    /// A leader and an entered request are a pointer and a word each, and what a poll found
    /// is two scalars, so that a caller with room enters, leads and finishes in registers;
    /// see [`RawLeader`]. A field added to any of them puts it back in memory, in pieces
    /// that are then read whole, and costs every such caller a few nanoseconds.
    #[test]
    fn a_leader_and_an_entry_are_two_words_each() {
        use core::mem::size_of;
        let two_words = 2 * size_of::<usize>();
        assert_eq!(size_of::<Leader<'static, u64, u64>>(), two_words);
        assert_eq!(size_of::<Enter<'static, u64, u64>>(), two_words);
        assert_eq!(size_of::<Polled>(), two_words);
        assert_eq!(size_of::<RawLeader>(), size_of::<u64>());
    }

    #[test]
    fn a_leaders_word_keeps_what_ends_its_group() {
        let widest = u16::MAX;
        for exclusive in [false, true] {
            for bypass in [false, true] {
                for (group, slot, leader, last) in [
                    (0, 1, 1, 1),
                    (1, 2, 3, 9),
                    (widest, 1, 2, 2),
                    (1, widest, widest, 1),
                    (widest, widest, widest, widest),
                ] {
                    let dispatch = Dispatch {
                        group,
                        slot,
                        leader,
                        last,
                        exclusive,
                        bypass,
                    };
                    let held = RawLeader::leading(&dispatch);
                    assert_eq!(
                        (held.slot(), held.group(), held.leader()),
                        (slot, group, leader)
                    );
                    // Who joined last is not kept: the leader reads it where it lies.
                    assert_eq!(
                        held.dispatch(),
                        Dispatch {
                            last: leader,
                            ..dispatch
                        }
                    );
                }
            }
        }
    }

    /// A group led a second time: its new leader is neither the first member nor the last,
    /// and reads both where the scheduler wrote them, the first for the cell its response
    /// goes in and the two for the walk of its members.
    #[test]
    fn a_leader_of_a_group_led_before_finds_its_first_member_and_its_last() {
        // A read, which the default policy leads again when its leader goes.
        let (pool, mut scheduler) = Pool::<u64, u64>::new(1, 8, Policy::for_slots(1));
        let mut entries: Vec<_> = (0..3).map(|_| pool.enter(read())).collect();
        tick(&mut scheduler);
        let first = lead(&mut entries[0]);
        let members: Vec<u16> = first.members().map(|member| member.index()).collect();
        assert_eq!(members.len(), 3);
        assert_eq!(
            (first.index(), first.head(), first.last()),
            (members[0], members[0], members[2])
        );
        // The first leader goes, and the second member leads what it left.
        drop(first);
        tick(&mut scheduler);
        let second = lead(&mut entries[1]);
        assert_eq!(second.index(), members[1]);
        assert_eq!((second.head(), second.last()), (members[0], members[2]));
        let again: Vec<u16> = second.members().map(|member| member.index()).collect();
        assert_eq!(again, members);
        // Its response goes in the first member's cell, where every member reads it.
        second.respond(11).unwrap();
        second.finish();
        tick(&mut scheduler);
        let Poll::Ready(Entered::Done(response)) = poll(&mut entries[2]) else {
            panic!("responded to")
        };
        assert_eq!(*response, 11);
    }

    #[test]
    fn shared_work_runs_once_for_callers_that_ask_together() {
        let (pool, mut scheduler) = Pool::<u64, u64>::new(1, 8, Policy::for_slots(1));
        let runs = &Cell::new(0);
        let asked = Submission::new(Profile::read(), 0).with_key(7);
        let work = |slot| async move {
            assert_eq!(slot, 1, "told the slot it holds");
            runs.set(runs.get() + 1);
            42
        };
        // Both are in line before either is polled.
        let mut first = pin!(pool.share(asked, work));
        let mut second = pin!(pool.share(asked, work));
        tick(&mut scheduler);
        assert_eq!(first.as_mut().poll(&mut cx()), Poll::Ready(Ok(42)));
        tick(&mut scheduler);
        assert_eq!(second.as_mut().poll(&mut cx()), Poll::Ready(Ok(42)));
        assert_eq!(runs.get(), 1, "run by the first, read by the second");
        tick(&mut scheduler);
        assert_eq!(pool.status(), crate::status::PoolStatus::new(1));
    }

    #[test]
    fn shared_work_with_no_key_runs_for_each_caller() {
        let (pool, mut scheduler) = Pool::<u64, u64>::new(2, 8, Policy::for_slots(2));
        let runs = Cell::new(0);
        let work = |_| async {
            runs.set(runs.get() + 1);
            runs.get()
        };
        let asked = Submission::new(Profile::read(), 0);
        let mut first = pin!(pool.share(asked, work));
        let mut second = pin!(pool.share(asked, work));
        tick(&mut scheduler);
        assert_eq!(first.as_mut().poll(&mut cx()), Poll::Ready(Ok(1)));
        assert_eq!(second.as_mut().poll(&mut cx()), Poll::Ready(Ok(2)));
    }

    #[test]
    fn a_read_shared_whose_runner_goes_away_is_run_by_the_next_caller() {
        let (pool, mut scheduler) = Pool::<u64, u64>::new(1, 8, Policy::for_slots(1));
        let asked = Submission::new(Profile::read(), 0).with_key(7);
        // The first caller's work never ends.
        let mut first = Box::pin(pool.share(asked, |_| std::future::pending::<u64>()));
        let mut second = pin!(pool.share(asked, |_| async { 9 }));
        tick(&mut scheduler);
        assert!(first.as_mut().poll(&mut cx()).is_pending(), "running");
        assert!(
            second.as_mut().poll(&mut cx()).is_pending(),
            "waiting on it"
        );
        drop(first);
        tick(&mut scheduler);
        // Led again, on the slot the work holds: the second caller runs its own.
        assert_eq!(second.as_mut().poll(&mut cx()), Poll::Ready(Ok(9)));
        tick(&mut scheduler);
        assert_eq!(pool.status(), crate::status::PoolStatus::new(1));
    }

    #[test]
    fn a_write_shared_whose_runner_goes_away_is_asked_for_again() {
        let (pool, mut scheduler) = Pool::<u64, u64>::new(1, 8, Policy::for_slots(1));
        // A write that vouches it may be shared: by default one that is lost is not led
        // again, since it may have applied.
        let write = Profile::new(
            Access::Write,
            Hold::Brief,
            Sharing::Coalesce,
            Priority::Interactive,
        );
        let asked = Submission::new(write, 0).with_key(7);
        let mut first = Box::pin(pool.share(asked, |_| std::future::pending::<u64>()));
        let mut second = pin!(pool.share(asked, |_| async { 9 }));
        tick(&mut scheduler);
        assert!(first.as_mut().poll(&mut cx()).is_pending());
        assert!(second.as_mut().poll(&mut cx()).is_pending());
        drop(first);
        tick(&mut scheduler);
        // No response, so it asks again, and waits its turn as anyone does.
        assert!(second.as_mut().poll(&mut cx()).is_pending());
        tick(&mut scheduler);
        assert_eq!(second.as_mut().poll(&mut cx()), Poll::Ready(Ok(9)));
        tick(&mut scheduler);
        assert_eq!(pool.status(), crate::status::PoolStatus::new(1));
    }

    #[test]
    fn shared_work_says_why_the_pool_gave_no_response() {
        // One slot, and at most one request.
        let (pool, mut scheduler) = Pool::<u64, u64>::new(1, 1, Policy::for_slots(1));
        let work = |_| async { 1 };
        let asked = Submission::new(Profile::read(), 0).with_key(7);
        let mut first = pin!(pool.share(asked, work));
        let mut full = pin!(pool.share(asked, work));
        assert_eq!(full.as_mut().poll(&mut cx()), Poll::Ready(Err(Error::Full)));
        tick(&mut scheduler);
        assert_eq!(first.as_mut().poll(&mut cx()), Poll::Ready(Ok(1)));
        tick(&mut scheduler);

        // Best-effort work does not wait for a busy pool.
        let (pool, mut scheduler) = Pool::<u64, u64>::new(1, 8, Policy::for_slots(1));
        let Poll::Ready(Ok(held)) = pool.acquire(Profile::write()).poll(&mut cx()) else {
            panic!("the pool is empty")
        };
        let prefetch = Profile::read().with_priority(Priority::BestEffort);
        let mut rejected = pin!(pool.share(Submission::new(prefetch, 0).with_key(7), work));
        tick(&mut scheduler);
        assert_eq!(
            rejected.as_mut().poll(&mut cx()),
            Poll::Ready(Err(Error::Rejected))
        );
        drop(held);
    }

    #[test]
    fn an_entry_the_pool_has_no_room_for_says_so_at_its_first_poll_and_holds_nothing() {
        // One slot, and at most one request.
        let (pool, mut scheduler) = Pool::<u64, u64>::new(1, 1, Policy::for_slots(1));
        let mut first = pool.enter(Submission::new(Profile::write(), 1));
        assert!(!first.is_full());
        let mut full = pool.enter(Submission::new(Profile::write(), 2));
        assert!(full.is_full());
        assert!(matches!(poll(&mut full), Poll::Ready(Entered::Full)));
        assert!(!full.is_full(), "said once");
        drop(full);
        // One dropped before it is polled gives nothing up, and is in nobody's way.
        let unpolled = pool.enter(Submission::new(Profile::write(), 3));
        assert!(unpolled.is_full());
        drop(unpolled);
        tick(&mut scheduler);
        let Poll::Ready(Entered::Leader(leader)) = poll(&mut first) else {
            panic!("the one request the pool has room for leads")
        };
        leader.finish();
        tick(&mut scheduler);
        assert_eq!(pool.status(), crate::status::PoolStatus::new(1));
        // And there is room again.
        assert!(!pool.enter(Submission::new(Profile::write(), 4)).is_full());
    }

    #[test]
    #[should_panic(expected = "polled after it resolved")]
    fn an_entry_that_said_the_pool_was_full_is_not_polled_again() {
        let (pool, _scheduler) = Pool::<u64, u64>::new(1, 1, Policy::for_slots(1));
        let _first = pool.enter(Submission::new(Profile::write(), 1));
        let mut full = pool.enter(Submission::new(Profile::write(), 2));
        assert!(poll(&mut full).is_ready());
        let _ = poll(&mut full);
    }

    #[test]
    fn the_first_caller_leads_and_the_rest_read_its_response() {
        let (pool, mut scheduler) = Pool::<u64, u64>::new(1, 8, Policy::for_slots(1));
        let mut a = pool.enter(read());
        let mut b = pool.enter(read());
        tick(&mut scheduler);
        assert!(poll(&mut b).is_pending(), "a follower waits for its leader");
        let leader = lead(&mut a);
        assert_eq!(leader.members().count(), 2);
        assert_eq!(leader.payload(), Some(&7), "lent, not taken");
        assert_eq!(leader.respond(8), Ok(()));
        leader.finish();
        tick(&mut scheduler);
        let Poll::Ready(Entered::Done(response)) = poll(&mut b) else {
            panic!("the follower reads the leader's response")
        };
        assert_eq!(*response, 8);
        drop(response);
        assert_eq!(pool.status().busy(), 0, "the slot is back");
    }

    #[test]
    fn a_read_whose_leader_goes_away_is_led_by_the_next_caller() {
        let (pool, mut scheduler) = Pool::<u64, u64>::new(1, 8, Policy::for_slots(1));
        let mut a = pool.enter(read());
        let mut b = pool.enter(read());
        let mut c = pool.enter(read());
        tick(&mut scheduler);
        let first = lead(&mut a);
        let slot = first.slot();
        drop(first);
        drop(a);
        tick(&mut scheduler);
        let second = lead(&mut b);
        assert_eq!(second.slot(), slot, "the group keeps its slot");
        assert_eq!(pool.status().busy(), 1, "and holds it throughout");
        assert_eq!(second.payload(), Some(&7));
        assert_eq!(second.respond(9), Ok(()));
        second.finish();
        tick(&mut scheduler);
        let Poll::Ready(Entered::Done(response)) = poll(&mut c) else {
            panic!("the last follower reads the second leader's response")
        };
        assert_eq!(*response, 9);
        drop(response);
        drop((b, c));
        tick(&mut scheduler);
        assert_eq!(pool.status().busy(), 0);
    }

    #[test]
    fn a_member_that_gives_up_as_it_is_made_leader_passes_the_group_on() {
        let (pool, mut scheduler) = Pool::<u64, u64>::new(1, 8, Policy::for_slots(1));
        let mut a = pool.enter(read());
        let b = pool.enter(read());
        let mut c = pool.enter(read());
        tick(&mut scheduler);
        drop(lead(&mut a));
        tick(&mut scheduler);
        // `b` was granted the group, and goes away without ever polling.
        drop(b);
        tick(&mut scheduler);
        let third = lead(&mut c);
        assert_eq!(third.respond(3), Ok(()));
        third.finish();
        tick(&mut scheduler);
        assert_eq!(pool.status().busy(), 0);
    }

    #[test]
    fn a_lost_group_with_nobody_left_gives_its_slot_back() {
        let (pool, mut scheduler) = Pool::<u64, u64>::new(1, 8, Policy::for_slots(1));
        let mut a = pool.enter(read());
        let b = pool.enter(read());
        tick(&mut scheduler);
        drop(b);
        drop(lead(&mut a));
        tick(&mut scheduler);
        assert_eq!(pool.status().busy(), 0, "abandoned, and the slot is back");
        let mut next = pool.enter(read());
        tick(&mut scheduler);
        lead(&mut next).finish();
    }

    #[test]
    fn a_write_whose_leader_goes_away_reads_no_response_unless_the_policy_retries_it() {
        let write = || Submission::new(Profile::write_batched(), 1).with_key(5);
        for (on_leader_lost, retries) in [
            (Policy::for_slots(1).on_leader_lost, false),
            ((|_| LeaderLost::Retry) as fn(Profile) -> LeaderLost, true),
        ] {
            let mut policy = Policy::for_slots(1);
            policy.on_leader_lost = on_leader_lost;
            let (pool, mut scheduler) = Pool::<u64, u64>::new(1, 8, policy);
            let mut a = pool.enter(write());
            let mut b = pool.enter(write());
            tick(&mut scheduler);
            drop(lead(&mut a));
            tick(&mut scheduler);
            match poll(&mut b) {
                Poll::Ready(Entered::Leader(second)) => {
                    assert!(retries, "the default ends a lost write");
                    second.finish();
                }
                Poll::Ready(Entered::NoResponse) => assert!(!retries, "asked to retry"),
                _ => panic!("resolved one way or the other"),
            }
            tick(&mut scheduler);
            assert_eq!(pool.status().busy(), 0);
        }
    }

    #[test]
    fn a_leader_is_lent_each_members_payload_and_responds_to_each() {
        let (pool, mut scheduler) = Pool::<u64, u64>::new(1, 8, Policy::for_slots(1));
        let write = |payload| Submission::new(Profile::write_batched(), payload).with_key(5);
        let mut a = pool.enter(write(10));
        let mut b = pool.enter(write(20));
        let mut c = pool.enter(write(30));
        tick(&mut scheduler);
        let leader = lead(&mut a);
        assert_eq!(leader.payload(), Some(&10), "its own");
        let members: Vec<_> = leader.members().collect();
        assert_eq!(members.len(), 3);
        assert_eq!(members[0].index(), leader.index(), "the leader is a member");
        // The references last as long as the leader is borrowed, not the member handles.
        let asked: Vec<&u64> = leader
            .members()
            .filter_map(|member| member.payload())
            .collect();
        assert_eq!(asked, [&10, &20, &30]);
        for member in &members {
            let payload = *member.payload().expect("lent again: still there");
            assert_eq!(member.respond(payload + 1), Ok(()));
        }
        assert_eq!(members[1].respond(0), Err(0), "one response each");
        leader.finish();
        tick(&mut scheduler);
        for (enter, responded) in [(&mut b, 21), (&mut c, 31)] {
            let Poll::Ready(Entered::Done(response)) = poll(enter) else {
                panic!("each member reads its own response")
            };
            assert_eq!(*response, responded);
        }
        drop((a, b, c));
        assert_eq!(pool.status(), crate::PoolStatus::new(1));
    }

    #[test]
    fn a_payload_lent_to_a_leader_is_not_taken_from_under_it() {
        let (pool, mut scheduler) = Pool::<u64, u64>::new(1, 8, Policy::for_slots(1));
        let mut a = pool.enter(read());
        let mut b = pool.enter(read());
        tick(&mut scheduler);
        let first = lead(&mut a);
        let follower = first.members().nth(1).expect("the follower is a member");
        // Anyone with the pool may ask for a payload by index. Taken before it is lent, it is
        // gone, and there is nothing to lend.
        assert_eq!(pool.payload(follower.index()), Some(7));
        assert_eq!(follower.payload(), None);
        // Lent first, it stays: the take finds nothing, and the reference is still good.
        let lent = first.payload().expect("its own");
        assert_eq!(pool.payload(first.index()), None, "lent: not to be taken");
        assert_eq!(*lent, 7);
        // And it is still there for whoever leads the group next.
        let index = first.index();
        drop(first);
        drop(a);
        tick(&mut scheduler);
        let second = lead(&mut b);
        let gone = second
            .members()
            .next()
            .expect("the first leader is a member");
        assert_eq!(gone.index(), index);
        assert_eq!(gone.payload(), Some(&7), "lent again, by the leader after");
        assert_eq!(second.payload(), None, "its own was taken");
        second.finish();
        tick(&mut scheduler);
        drop(b);
        assert_eq!(pool.status(), crate::PoolStatus::new(1));
    }

    /// A runner's `complete`, made up for a group a caller leads: safe code, and a bug. If the
    /// scheduler acted on it, it would finish the group's members under their leader, and free
    /// the one whose caller has gone, payload and all, with the payload lent. It does not: the
    /// group is retired on its leader's word alone.
    #[test]
    fn a_runners_complete_of_a_group_a_caller_leads_is_not_acted_on() {
        use std::sync::Arc;

        use crate::scheduler::Dispatch;

        let (pool, mut scheduler) = Pool::<Arc<u64>, u64>::new(2, 8, Policy::for_slots(2));
        let payload = Arc::new(7);
        let read = || Submission::new(Profile::read(), Arc::clone(&payload)).with_key(7);
        let mut a = pool.enter(read());
        let b = pool.enter(read());
        scheduler.tick(Instant::now, &mut |_| unreachable!());
        let Poll::Ready(Entered::Leader(leader)) = a.poll(&mut Context::from_waker(Waker::noop()))
        else {
            panic!("leads")
        };
        let follower = leader.members().nth(1).expect("the follower is a member");
        let lent = follower.payload().expect("lent");
        // The follower's caller goes: nobody reads its request now, and its finish would free it.
        drop(b);
        // A slot held and never given back, for the made-up complete to give back, so that the
        // counts come out even and only the completion itself is wrong.
        let Poll::Ready(Ok(permit)) = pool
            .acquire(Profile::write())
            .poll(&mut Context::from_waker(Waker::noop()))
        else {
            panic!("a second slot")
        };
        let other = permit.slot();
        core::mem::forget(permit);
        pool.complete(&Dispatch {
            group: pool
                .shared()
                .requests
                .get(leader.index())
                .word()
                .load()
                .group(),
            slot: other,
            leader: leader.index(),
            last: follower.index(),
            exclusive: false,
            bypass: false,
        });
        scheduler.tick(Instant::now, &mut |_| unreachable!());
        assert!(
            pool.shared().requests.is_claimed(follower.index()),
            "the member is not finished under its leader"
        );
        assert_eq!(Arc::strong_count(&payload), 3, "and no payload is dropped");
        assert_eq!(**lent, 7, "so what was lent is still there to read");
        // The leader's own word retires it.
        assert_eq!(leader.respond(8), Ok(()));
        let index = follower.index();
        leader.finish();
        scheduler.tick(Instant::now, &mut |_| unreachable!());
        assert!(!pool.shared().requests.is_claimed(index));
        drop(a);
        assert_eq!(Arc::strong_count(&payload), 1, "each payload dropped once");
        assert_eq!(pool.status(), crate::PoolStatus::new(2));
    }

    #[test]
    fn a_submitted_request_shares_a_group_a_caller_leads_and_is_never_asked_to_lead() {
        let (pool, mut scheduler) = Pool::<u64, u64>::new(1, 8, Policy::for_slots(1));
        let cx = &mut Context::from_waker(Waker::noop());
        let mut a = pool.enter(read());
        let mut submitted = pool.submit(read());
        tick(&mut scheduler);
        let leader = lead(&mut a);
        assert_eq!(leader.members().count(), 2);
        assert_eq!(leader.respond(8), Ok(()));
        leader.finish();
        tick(&mut scheduler);
        let Poll::Ready(crate::Outcome::Done(response)) = submitted.poll(cx) else {
            panic!("a ticket reads the leader's response")
        };
        assert_eq!(*response, 8);
        drop((response, submitted, a));

        // A lost group is offered to members whose callers run their own work, and to no
        // other: with only a submitted member left, it ends, and the member reads no response.
        let mut a = pool.enter(read());
        let mut submitted = pool.submit(read());
        tick(&mut scheduler);
        drop(lead(&mut a));
        drop(a);
        tick(&mut scheduler);
        assert!(matches!(
            submitted.poll(cx),
            Poll::Ready(crate::Outcome::NoResponse)
        ));
        drop(submitted);
        assert_eq!(pool.status(), crate::PoolStatus::new(1));
    }

    #[test]
    fn an_entered_request_shares_a_group_a_runner_runs() {
        let (pool, mut scheduler) = Pool::<u64, u64>::new(1, 8, Policy::for_slots(1));
        let cx = &mut Context::from_waker(Waker::noop());
        let mut submitted = pool.submit(read());
        let mut entered = pool.enter(read());
        let mut dispatches = Vec::new();
        scheduler.tick(Instant::now, &mut |dispatch| dispatches.push(dispatch));
        assert_eq!(dispatches.len(), 1, "led by a submission: a runner's");
        assert!(poll(&mut entered).is_pending(), "a member, and not leading");
        let members: Vec<u16> = pool.members(&dispatches[0]).collect();
        assert_eq!(members.len(), 2);
        assert_eq!(pool.payload(members[1]), Some(7), "the runner takes it");
        assert_eq!(pool.respond(dispatches[0].leader, 8), Ok(()));
        pool.complete(&dispatches[0]);
        tick(&mut scheduler);
        let Poll::Ready(Entered::Done(response)) = poll(&mut entered) else {
            panic!("it reads the runner's response")
        };
        assert_eq!(*response, 8);
        assert!(matches!(
            submitted.poll(cx),
            Poll::Ready(crate::Outcome::Done(_))
        ));
        drop((response, submitted, entered));
        assert_eq!(pool.status(), crate::PoolStatus::new(1));
    }

    #[test]
    fn a_batch_led_again_keeps_the_responses_and_the_payloads_it_had() {
        let mut policy = Policy::for_slots(1);
        policy.on_leader_lost = |_| LeaderLost::Retry;
        let (pool, mut scheduler) = Pool::<u64, u64>::new(1, 8, policy);
        let write = |payload| Submission::new(Profile::write_batched(), payload).with_key(5);
        let mut a = pool.enter(write(10));
        let mut b = pool.enter(write(20));
        let mut c = pool.enter(write(30));
        tick(&mut scheduler);
        // The first leader does one member's work, and goes.
        let first = lead(&mut a);
        let done = first.members().nth(2).expect("the third member");
        assert_eq!(done.payload(), Some(&30));
        assert_eq!(done.respond(31), Ok(()));
        drop(first);
        drop(a);
        tick(&mut scheduler);
        // The second finds that response put, and every payload still lent.
        let second = lead(&mut b);
        assert_eq!(second.members().count(), 3, "the one that went is a member");
        let mut put = Vec::new();
        for member in second.members() {
            let payload = *member.payload().expect("still in its cell");
            put.push(member.respond(payload + 1).is_ok());
        }
        assert_eq!(put, [true, true, false], "the third had a response already");
        second.finish();
        tick(&mut scheduler);
        let Poll::Ready(Entered::Done(response)) = poll(&mut c) else {
            panic!("the first leader responded to it")
        };
        assert_eq!(*response, 31);
        drop((response, b, c));
        assert_eq!(pool.status(), crate::PoolStatus::new(1));
    }

    #[test]
    fn work_that_fails_is_told_only_to_the_caller_that_ran_it() {
        let (pool, mut scheduler) = Pool::<u64, u64>::new(1, 8, Policy::for_slots(1));
        let asked = Submission::new(Profile::read(), 0).with_key(7);
        let runs = &Cell::new(0);
        let mut first = pin!(pool.try_share(asked, |_| async move {
            runs.set(runs.get() + 1);
            Err::<u64, _>("the connection dropped")
        }));
        let mut second = pin!(pool.try_share(asked, |slot| async move {
            runs.set(runs.get() + 1);
            Ok::<_, &str>(u64::from(slot) + 41)
        }));
        tick(&mut scheduler);
        assert_eq!(
            first.as_mut().poll(&mut cx()),
            Poll::Ready(Err(WorkError::Work("the connection dropped")))
        );
        tick(&mut scheduler);
        // No response to read, and nobody else's failure to be handed: it asks again.
        assert!(second.as_mut().poll(&mut cx()).is_pending());
        tick(&mut scheduler);
        assert_eq!(second.as_mut().poll(&mut cx()), Poll::Ready(Ok(42)));
        assert_eq!(runs.get(), 2, "each ran its own");
        tick(&mut scheduler);
        assert_eq!(pool.status(), crate::status::PoolStatus::new(1));
    }

    #[test]
    fn work_that_may_fail_and_does_not_is_shared_as_any_is() {
        let (pool, mut scheduler) = Pool::<u64, u64>::new(1, 8, Policy::for_slots(1));
        let asked = Submission::new(Profile::read(), 0).with_key(7);
        let runs = &Cell::new(0);
        let work = |_| async move {
            runs.set(runs.get() + 1);
            Ok::<u64, ()>(42)
        };
        let mut first = pin!(pool.try_share(asked, work));
        let mut second = pin!(pool.try_share(asked, work));
        tick(&mut scheduler);
        assert_eq!(first.as_mut().poll(&mut cx()), Poll::Ready(Ok(42)));
        tick(&mut scheduler);
        assert_eq!(second.as_mut().poll(&mut cx()), Poll::Ready(Ok(42)));
        assert_eq!(runs.get(), 1, "run by the first, read by the second");

        // And the pool's own reasons come through as they are.
        let (pool, _scheduler) = Pool::<u64, u64>::new(1, 1, Policy::for_slots(1));
        let _held = pool.try_share(asked, work);
        let mut full = pin!(pool.try_share(asked, work));
        assert_eq!(
            full.as_mut().poll(&mut cx()),
            Poll::Ready(Err(WorkError::Full))
        );
    }

    #[test]
    fn a_work_error_is_the_pools_reason_or_the_works_own() {
        #[derive(Debug, PartialEq)]
        struct Refused;
        impl fmt::Display for Refused {
            fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                f.write_str("refused")
            }
        }
        impl core::error::Error for Refused {}

        assert_eq!(WorkError::<Refused>::from(Error::Full), WorkError::Full);
        assert_eq!(
            WorkError::<Refused>::from(Error::Rejected),
            WorkError::Rejected
        );
        assert_eq!(WorkError::Work(Refused).into_work(), Ok(Refused));
        assert_eq!(
            WorkError::<Refused>::Rejected.into_work(),
            Err(Error::Rejected)
        );
        assert_eq!(
            WorkError::Work(2).map_work(|n: u8| n * 2),
            WorkError::Work(4)
        );
        assert_eq!(
            WorkError::<u8>::Full.map_work(|n| n * 2),
            WorkError::<u8>::Full
        );
        // Said as the pool says it, or as the work does; and only the work's is a source.
        assert_eq!(
            WorkError::<Refused>::Full.to_string(),
            Error::Full.to_string()
        );
        assert_eq!(
            WorkError::<Refused>::Rejected.to_string(),
            Error::Rejected.to_string()
        );
        assert_eq!(WorkError::Work(Refused).to_string(), "refused");
        let source =
            |error: &WorkError<Refused>| core::error::Error::source(error).map(ToString::to_string);
        assert_eq!(source(&WorkError::Work(Refused)), Some("refused".into()));
        assert_eq!(source(&WorkError::Full), None);
    }

    /// A response that is nobody's to copy.
    #[derive(Debug, PartialEq)]
    struct Row(u64);

    fn lookup(id: u64) -> Submission<u64> {
        Submission::new(Profile::read_batched(), id).with_key(5)
    }

    #[test]
    fn a_batch_runs_once_and_hands_each_caller_its_own_response_by_value() {
        let (pool, mut scheduler) = Pool::<u64, Row>::new(1, 8, Policy::for_slots(1));
        let runs = &Cell::new(0);
        let work = async move |slot: u16, batch: &Batch<'_, u64, Row>| {
            assert_eq!((slot, batch.slot()), (1, 1), "told the slot it holds");
            runs.set(runs.get() + 1);
            assert_eq!(batch.payloads().copied().collect::<Vec<_>>(), [10, 20, 30]);
            assert_eq!(batch.members().count(), 3);
            assert_eq!(format!("{batch:?}"), "Batch { slot: 1, members: 3 }");
            batch.respond_each(|id| Row(id + 1));
        };
        // All three are in line before any is polled.
        let mut a = pin!(pool.batch(lookup(10), work));
        let mut b = pin!(pool.batch(lookup(20), work));
        let mut c = pin!(pool.batch(lookup(30), work));
        tick(&mut scheduler);
        assert_eq!(a.as_mut().poll(&mut cx()), Poll::Ready(Ok(Row(11))));
        tick(&mut scheduler);
        assert_eq!(b.as_mut().poll(&mut cx()), Poll::Ready(Ok(Row(21))));
        assert_eq!(c.as_mut().poll(&mut cx()), Poll::Ready(Ok(Row(31))));
        assert_eq!(runs.get(), 1, "one run for the three");
        tick(&mut scheduler);
        assert_eq!(pool.status(), crate::status::PoolStatus::new(1));
        assert!(
            (1..=8).all(|index| !pool.shared().requests.is_claimed(index)),
            "every request given back"
        );
    }

    #[test]
    fn a_batch_asked_for_with_a_profile_that_would_coalesce_batches_only() {
        let (pool, mut scheduler) = Pool::<u64, Row>::new(1, 8, Policy::for_slots(1));
        // A keyed idempotent write: it would follow an identical one in flight, and read its
        // response, which here is nobody's to share.
        let either = Profile::new(
            Access::Write,
            Hold::Brief,
            Sharing::Any,
            Priority::Interactive,
        );
        let work = async |_, batch: &Batch<'_, u64, Row>| batch.respond_each(|id| Row(*id));
        let asked = Submission::new(either, 10).with_key(5);
        // The same question twice: two members, and a response each.
        let mut a = pin!(pool.batch(asked, work));
        let mut b = pin!(pool.batch(asked, work));
        tick(&mut scheduler);
        assert_eq!(a.as_mut().poll(&mut cx()), Poll::Ready(Ok(Row(10))));
        tick(&mut scheduler);
        assert_eq!(b.as_mut().poll(&mut cx()), Poll::Ready(Ok(Row(10))));
    }

    #[test]
    fn a_member_the_work_put_nothing_for_asks_again_and_is_in_the_next_batch() {
        let (pool, mut scheduler) = Pool::<u64, Row>::new(1, 8, Policy::for_slots(1));
        // Work that responds to its own caller and nobody else.
        let selfish = async |_, batch: &Batch<'_, u64, Row>| {
            let own = batch.members().next().expect("the first to join leads");
            let _ = own.respond(Row(*own.payload().expect("its own")));
        };
        let mut a = pin!(pool.batch(lookup(10), selfish));
        let mut b = pin!(pool.batch(lookup(20), selfish));
        tick(&mut scheduler);
        assert_eq!(a.as_mut().poll(&mut cx()), Poll::Ready(Ok(Row(10))));
        tick(&mut scheduler);
        assert!(b.as_mut().poll(&mut cx()).is_pending(), "asked again");
        tick(&mut scheduler);
        assert_eq!(b.as_mut().poll(&mut cx()), Poll::Ready(Ok(Row(20))));
        tick(&mut scheduler);
        assert_eq!(pool.status(), crate::status::PoolStatus::new(1));
    }

    #[test]
    fn a_batch_whose_work_fails_tells_its_runner_and_keeps_what_was_put() {
        let (pool, mut scheduler) = Pool::<u64, Row>::new(1, 8, Policy::for_slots(1));
        // The query came back short: one row, and then an error.
        let short = async |_, batch: &Batch<'_, u64, Row>| {
            let second = batch.members().nth(1).expect("two joined");
            let _ = second.respond(Row(*second.payload().expect("lent")));
            Err("the query was cut off")
        };
        let whole = async |_, batch: &Batch<'_, u64, Row>| {
            batch.respond_each(|id| Row(*id));
            Ok::<(), &str>(())
        };
        let mut a = pin!(pool.try_batch(lookup(10), short));
        let mut b = pin!(pool.try_batch(lookup(20), whole));
        let mut c = pin!(pool.try_batch(lookup(30), whole));
        tick(&mut scheduler);
        assert_eq!(
            a.as_mut().poll(&mut cx()),
            Poll::Ready(Err(WorkError::Work("the query was cut off")))
        );
        tick(&mut scheduler);
        assert_eq!(b.as_mut().poll(&mut cx()), Poll::Ready(Ok(Row(20))));
        // Nothing was put for the third: it asks again, and runs the next batch itself.
        assert!(c.as_mut().poll(&mut cx()).is_pending());
        tick(&mut scheduler);
        assert_eq!(c.as_mut().poll(&mut cx()), Poll::Ready(Ok(Row(30))));
        tick(&mut scheduler);
        assert_eq!(pool.status(), crate::status::PoolStatus::new(1));
    }

    #[test]
    fn work_that_puts_nothing_for_its_own_caller_panics_once_the_batch_is_finished() {
        let (pool, mut scheduler) = Pool::<u64, Row>::new(1, 8, Policy::for_slots(1));
        let forgetful = async |_, batch: &Batch<'_, u64, Row>| {
            let second = batch.members().nth(1).expect("two joined");
            let _ = second.respond(Row(*second.payload().expect("lent")));
        };
        let mut a = Box::pin(pool.batch(lookup(10), forgetful));
        let mut b = pin!(pool.batch(lookup(20), forgetful));
        tick(&mut scheduler);
        let panicked = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            let _ = a.as_mut().poll(&mut cx());
        }));
        assert!(
            panicked.is_err(),
            "nothing was put for the caller that ran it"
        );
        // The batch was finished all the same: the other member reads its response, and the
        // slot is back.
        tick(&mut scheduler);
        assert_eq!(b.as_mut().poll(&mut cx()), Poll::Ready(Ok(Row(20))));
        tick(&mut scheduler);
        assert_eq!(pool.status(), crate::status::PoolStatus::new(1));
    }

    #[test]
    fn a_batch_whose_runner_goes_away_is_run_by_the_next_member() {
        let (pool, mut scheduler) = Pool::<u64, Row>::new(1, 8, Policy::for_slots(1));
        let never = async |_, _: &Batch<'_, u64, Row>| std::future::pending::<()>().await;
        let whole = async |_, batch: &Batch<'_, u64, Row>| {
            // The one that went is a member still, and its question is still lent.
            assert_eq!(batch.payloads().copied().collect::<Vec<_>>(), [10, 20]);
            batch.respond_each(|id| Row(*id));
        };
        let mut a = Box::pin(pool.batch(lookup(10), never));
        let mut b = pin!(pool.batch(lookup(20), whole));
        tick(&mut scheduler);
        assert!(a.as_mut().poll(&mut cx()).is_pending(), "running");
        assert!(b.as_mut().poll(&mut cx()).is_pending(), "waiting on it");
        drop(a);
        tick(&mut scheduler);
        // A read: led again, on the slot the batch holds.
        assert_eq!(b.as_mut().poll(&mut cx()), Poll::Ready(Ok(Row(20))));
        tick(&mut scheduler);
        assert_eq!(pool.status(), crate::status::PoolStatus::new(1));
    }

    /// The futures are `Send` when what they carry is, so a task on any runtime can own one.
    #[cfg(feature = "tokio")]
    #[test]
    fn shared_and_batched_work_runs_in_tasks_of_a_multi_thread_runtime() {
        let runtime = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(2)
            .enable_time()
            .build()
            .unwrap();
        runtime.block_on(async {
            let (pool, scheduler) = Pool::<u64, Row>::builder(2)
                .batch_linger(std::time::Duration::from_millis(1))
                .spawn_tokio();
            let lookups: Vec<_> = (0..32u64)
                .map(|id| {
                    let pool = pool.clone();
                    tokio::spawn(async move {
                        pool.try_batch(lookup(id), async |_, batch: &Batch<'_, u64, Row>| {
                            tokio::task::yield_now().await;
                            batch.respond_each(|id| Row(*id));
                            Ok::<(), ()>(())
                        })
                        .await
                    })
                })
                .collect();
            for (id, lookup) in lookups.into_iter().enumerate() {
                assert_eq!(lookup.await.unwrap(), Ok(Row(id as u64)));
            }
            let (shared, scheduler_too) = Pool::<(), u64>::builder(2).spawn_tokio();
            let reads: Vec<_> = (0..32u64)
                .map(|_| {
                    let pool = shared.clone();
                    tokio::spawn(async move {
                        let asked = Submission::new(Profile::read(), ()).with_key(9);
                        pool.try_share(asked, |_| async {
                            tokio::task::yield_now().await;
                            Ok::<u64, ()>(9)
                        })
                        .await
                    })
                })
                .collect();
            for read in reads {
                assert_eq!(read.await.unwrap(), Ok(9));
            }
            for handle in [scheduler, scheduler_too] {
                handle.stop();
                handle.join().await.unwrap();
            }
        });
    }

    /// Callers on a multi-thread runtime crowd onto a few keys, and leaders go away mid-flight
    /// at random: every caller still resolves, every response is the key's, and the slots all
    /// come back.
    #[cfg(feature = "tokio")]
    #[test]
    fn stress_leaders_that_go_away_strand_nobody() {
        use std::sync::{
            Arc,
            atomic::{
                AtomicU64,
                Ordering,
            },
        };

        let runtime = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(4)
            .enable_time()
            .build()
            .unwrap();
        runtime.block_on(async {
            let (pool, scheduler) = Pool::<u64, u64>::new(4, 256, Policy::for_slots(4));
            let handle = crate::driver::tokio::spawn_combining(pool.clone(), scheduler, |_| {
                unreachable!("callers run their own work")
            });
            let (led, leaders_lost, followed) = (
                Arc::new(AtomicU64::new(0)),
                Arc::new(AtomicU64::new(0)),
                Arc::new(AtomicU64::new(0)),
            );
            let tasks: Vec<_> = (0..16u64)
                .map(|task| {
                    let pool = pool.clone();
                    let (led, leaders_lost, followed) = (
                        Arc::clone(&led),
                        Arc::clone(&leaders_lost),
                        Arc::clone(&followed),
                    );
                    tokio::spawn(async move {
                        let mut seed = 0x9e37_79b9_7f4a_7c15u64 ^ (task + 1);
                        for _ in 0..if cfg!(miri) { 12 } else { 2_000 } {
                            seed ^= seed << 13;
                            seed ^= seed >> 7;
                            seed ^= seed << 17;
                            let key = 1 + seed % 3;
                            let enter = loop {
                                let asked = Submission::new(Profile::read(), key).with_key(key);
                                let enter = pool.enter(asked);
                                if !enter.is_full() {
                                    break enter;
                                }
                                tokio::task::yield_now().await;
                            };
                            match enter.await {
                                Entered::Leader(leader) => {
                                    tokio::task::yield_now().await;
                                    if seed.is_multiple_of(4) {
                                        // Gone mid-flight.
                                        drop(leader);
                                        leaders_lost.fetch_add(1, Ordering::Relaxed);
                                    } else {
                                        let _ = leader.respond(key * 10);
                                        leader.finish();
                                        led.fetch_add(1, Ordering::Relaxed);
                                    }
                                }
                                Entered::Done(response) => {
                                    assert_eq!(*response, key * 10, "the key's response");
                                    followed.fetch_add(1, Ordering::Relaxed);
                                }
                                // Every leader of its group went away.
                                Entered::NoResponse => {}
                                Entered::Rejected => panic!("nothing rejects a read with room"),
                                Entered::Closed => panic!("the scheduler has not gone"),
                                Entered::Full => panic!("the pool had room"),
                            }
                        }
                    })
                })
                .collect();
            for task in tasks {
                // Miri's clock moves with the code it runs: a minute of it is not long.
                let timeout = std::time::Duration::from_secs(if cfg!(miri) { 900 } else { 60 });
                tokio::time::timeout(timeout, task)
                    .await
                    .expect("a caller was stranded")
                    .unwrap();
            }
            // The last completions may still be on their way to the scheduler.
            for _ in 0..200 {
                if pool.status().busy() == 0 {
                    break;
                }
                tokio::time::sleep(std::time::Duration::from_millis(5)).await;
            }
            assert_eq!(pool.status().busy(), 0, "every slot came back");
            assert!(led.load(Ordering::Relaxed) > 0 && leaders_lost.load(Ordering::Relaxed) > 0);
            handle.stop();
            handle.join().await.unwrap();
        });
    }

    /// Callers on a multi-thread runtime crowd onto more keys than there are slots, some of
    /// them two keys to one slot of the key table, at mixed priorities, entered and
    /// submitted. Leaders go away mid-flight, and callers give up while they wait to lead or
    /// for a response, at random. Every caller that stays resolves, every response read is
    /// its own key's, the slots all come back, and so does every request index.
    ///
    /// With one slot and three callers there is mostly one waiter at a time, which waits
    /// where a slot given back is handed to it; with three slots and sixteen callers the
    /// scheduler orders them.
    ///
    /// Whether a caller finds its key in flight turns on the runtime running callers side
    /// by side, which a machine busy with other tests may not do for the few milliseconds a
    /// round takes: then every caller leads. A round in which nobody joined a flight is run
    /// again, up to three rounds, so a pool in which joining never works still fails.
    #[cfg(feature = "tokio")]
    fn flights_under_callers_that_come_and_go(combining: bool, slots: u16, callers: u64) {
        flights_lingering(combining, slots, callers, std::time::Duration::ZERO);
    }

    /// The same, under a policy that lets a batch linger for `linger`, so that the
    /// requests that batch join open batches.
    #[cfg(feature = "tokio")]
    fn flights_lingering(combining: bool, slots: u16, callers: u64, linger: std::time::Duration) {
        assert!(
            (0..3).any(|_| flights_round(combining, slots, callers, linger)),
            "nobody joined a flight in three rounds"
        );
    }

    /// One round of [`flights_under_callers_that_come_and_go`]: whether anybody joined.
    #[cfg(feature = "tokio")]
    fn flights_round(
        combining: bool,
        slots: u16,
        callers: u64,
        linger: std::time::Duration,
    ) -> bool {
        use std::{
            future::poll_fn,
            sync::{
                Arc,
                atomic::{
                    AtomicU64,
                    Ordering,
                },
            },
        };

        use crate::{
            Outcome,
            profile::Priority,
        };

        const REQUESTS: u16 = 32;
        let runtime = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(4)
            .enable_time()
            .build()
            .unwrap();
        runtime.block_on(async {
            let (pool, scheduler) = Pool::<u64, u64>::new(
                slots,
                REQUESTS,
                Policy {
                    batch_linger: linger,
                    ..Policy::for_slots(slots)
                },
            );
            // A runner for what is submitted and leads a group of its own: the key's response.
            let run = pool.clone();
            let dispatch = move |work: crate::Dispatch| {
                let pool = run.clone();
                tokio::spawn(async move {
                    tokio::task::yield_now().await;
                    for member in pool.members(&work) {
                        if let Some(key) = pool.payload(member) {
                            let _ = pool.respond(member, key * 10);
                        }
                    }
                    pool.complete(&work);
                });
            };
            let handle = if combining {
                crate::driver::tokio::spawn_combining(pool.clone(), scheduler, dispatch)
            } else {
                crate::driver::tokio::spawn(pool.clone(), scheduler, dispatch)
            };
            // Six keys for three slots, and with them a key that shares the first one's slot
            // of the key table and its tag, and one that shares the slot alone.
            let flights = &pool.shared().flights;
            assert!(flights.claim(1, 1).is_ok());
            let twin = (7..).find(|&key| flights.look(key).open()).unwrap();
            let beside = (7..)
                .find(|&key| {
                    let seen = flights.look(key);
                    !seen.free() && !seen.open()
                })
                .unwrap();
            flights.end(1);
            let keys = Arc::new([1, 2, 3, 4, 5, 6, twin, beside]);
            let (led, followed, went) = (
                Arc::new(AtomicU64::new(0)),
                Arc::new(AtomicU64::new(0)),
                Arc::new(AtomicU64::new(0)),
            );
            let tasks: Vec<_> = (0..callers)
                .map(|task| {
                    let pool = pool.clone();
                    let keys = Arc::clone(&keys);
                    let (led, followed, went) =
                        (Arc::clone(&led), Arc::clone(&followed), Arc::clone(&went));
                    tokio::spawn(async move {
                        let mut seed = 0x9e37_79b9_7f4a_7c15u64 ^ (task + 1);
                        for _ in 0..if cfg!(miri) { 12 } else { 3_000 } {
                            seed ^= seed << 13;
                            seed ^= seed >> 7;
                            seed ^= seed << 17;
                            let key = keys[(seed >> 8) as usize % keys.len()];
                            let priority = match (seed >> 16) % 8 {
                                0 => Priority::Critical,
                                1 => Priority::Background,
                                _ => Priority::Interactive,
                            };
                            let asked =
                                Submission::new(Profile::read().with_priority(priority), key)
                                    .with_key(key);
                            if (seed >> 24).is_multiple_of(8) {
                                // Submitted: a runner responds to it, or a leader it follows. Or
                                // work that shares nothing, or that batches, whose runner
                                // finishes whom it was sent with.
                                let asked = match (seed >> 44) % 3 {
                                    0 => asked,
                                    1 => Submission {
                                        profile: Profile::write().with_priority(priority),
                                        ..asked
                                    },
                                    _ => Submission {
                                        profile: Profile::new(
                                            crate::profile::Access::Read,
                                            crate::profile::Hold::Brief,
                                            crate::profile::Sharing::Batch,
                                            priority,
                                        ),
                                        ..asked
                                    },
                                };
                                let mut ticket = loop {
                                    let ticket = pool.submit(asked);
                                    if ticket.index() != 0 {
                                        break ticket;
                                    }
                                    tokio::task::yield_now().await;
                                };
                                // Now and then with a follower of it, taken by name, which
                                // reads what it reads, or is given up on the way.
                                let mut follower = match (seed >> 28) % 4 {
                                    // A follower of index zero is one the pool had no room for.
                                    0 | 1 => Some(pool.follow(&ticket))
                                        .filter(|follower| follower.index() != 0),
                                    _ => None,
                                };
                                if (seed >> 28) % 4 == 1 {
                                    tokio::task::yield_now().await;
                                    follower = None;
                                }
                                match poll_fn(|cx| ticket.poll(cx)).await {
                                    Outcome::Done(response) => {
                                        assert_eq!(*response, key * 10, "the key's response");
                                    }
                                    Outcome::NoResponse => {}
                                    Outcome::Rejected => panic!("nothing rejects a read"),
                                    Outcome::Closed => panic!("the scheduler has not gone"),
                                    Outcome::Full => panic!("the pool had room"),
                                }
                                if let Some(mut follower) = follower {
                                    match poll_fn(|cx| follower.poll(cx)).await {
                                        Outcome::Done(response) => {
                                            assert_eq!(*response, key * 10, "the key's response");
                                        }
                                        Outcome::NoResponse => {}
                                        Outcome::Rejected => panic!("nothing rejects a read"),
                                        Outcome::Closed => panic!("the scheduler has not gone"),
                                        Outcome::Full => panic!("the pool had room"),
                                    }
                                }
                                continue;
                            }
                            let mut enter = loop {
                                let enter = pool.enter(asked);
                                if !enter.is_full() {
                                    break enter;
                                }
                                tokio::task::yield_now().await;
                            };
                            if (seed >> 32).is_multiple_of(8) {
                                // Gives up: at once, or after a poll or two of waiting.
                                for _ in 0..(seed >> 40) % 3 {
                                    let resolved =
                                        poll_fn(|cx| Poll::Ready(enter.poll(cx).is_ready())).await;
                                    if resolved {
                                        break;
                                    }
                                    tokio::task::yield_now().await;
                                }
                                went.fetch_add(1, Ordering::Relaxed);
                                continue;
                            }
                            match enter.await {
                                Entered::Leader(leader) => {
                                    assert_eq!(leader.payload(), Some(&key));
                                    tokio::task::yield_now().await;
                                    if (seed >> 48).is_multiple_of(6) {
                                        // Gone mid-flight.
                                        drop(leader);
                                    } else {
                                        let _ = leader.respond(key * 10);
                                        leader.finish();
                                        led.fetch_add(1, Ordering::Relaxed);
                                    }
                                }
                                Entered::Done(response) => {
                                    assert_eq!(*response, key * 10, "the key's response");
                                    followed.fetch_add(1, Ordering::Relaxed);
                                }
                                // Every leader of its flight went away.
                                Entered::NoResponse => {}
                                Entered::Rejected => panic!("nothing rejects a read"),
                                Entered::Closed => panic!("the scheduler has not gone"),
                                Entered::Full => panic!("the pool had room"),
                            }
                        }
                    })
                })
                .collect();
            for task in tasks {
                let timeout = std::time::Duration::from_secs(if cfg!(miri) { 900 } else { 60 });
                tokio::time::timeout(timeout, task)
                    .await
                    .expect("a caller was stranded")
                    .unwrap();
            }
            // The last ends may still be on their way to the scheduler. And a batch whose runner
            // finished it with nothing waiting for its slot notified the scheduler for nobody, so
            // its key is the scheduler's until a tick retires the group: notify it for one.
            pool.lower_floor(Priority::BestEffort);
            let at_rest = || {
                pool.status().busy() == 0 && keys.iter().all(|&key| flights.load(key) == (0, 0, 0))
            };
            for _ in 0..200 {
                if at_rest() {
                    break;
                }
                tokio::time::sleep(std::time::Duration::from_millis(5)).await;
            }
            assert_eq!(pool.status().busy(), 0, "every slot came back");
            for &key in keys.iter() {
                assert_eq!(flights.load(key), (0, 0, 0), "key {key} is free");
            }
            assert!(led.load(Ordering::Relaxed) > 0);
            assert!(went.load(Ordering::Relaxed) > 0);
            handle.stop();
            handle.join().await.unwrap();
            // Every index is free: as many requests as the pool has room for are taken.
            let all: Vec<_> = (0..REQUESTS)
                .map(|_| pool.enter(Submission::new(Profile::read(), 1).with_key(1)))
                .collect();
            drop(all);
            followed.load(Ordering::Relaxed) > 0
        })
    }

    #[cfg(feature = "tokio")]
    #[test]
    fn stress_flights_under_callers_that_come_and_go() {
        flights_under_callers_that_come_and_go(false, 3, 16);
    }

    #[cfg(feature = "tokio")]
    #[test]
    fn stress_flights_under_callers_that_come_and_go_combining() {
        flights_under_callers_that_come_and_go(true, 3, 16);
    }

    #[cfg(feature = "tokio")]
    #[test]
    fn stress_flights_with_one_waiter_at_a_time() {
        flights_under_callers_that_come_and_go(false, 1, 3);
    }

    #[cfg(feature = "tokio")]
    #[test]
    fn stress_flights_with_one_waiter_at_a_time_combining() {
        flights_under_callers_that_come_and_go(true, 1, 3);
    }

    #[cfg(feature = "tokio")]
    #[test]
    fn stress_flights_beside_open_batches() {
        flights_lingering(false, 3, 16, std::time::Duration::from_micros(200));
    }

    #[cfg(feature = "tokio")]
    #[test]
    fn stress_flights_beside_open_batches_combining() {
        flights_lingering(true, 3, 16, std::time::Duration::from_micros(200));
    }

    /// Sixteen tasks share work by four keys under the tokio driver, where callers join one
    /// another's flights with no tick, and now and then one gives up part way: as the caller
    /// running the work, or as one waiting on it. Everyone who stays has the response for its own
    /// key, the work runs less often than it is asked for, and nothing is left held.
    #[cfg(feature = "tokio")]
    #[test]
    fn stress_shared_work_under_callers_that_give_up() {
        use std::{
            sync::{
                Arc,
                atomic::{
                    AtomicU64,
                    Ordering,
                },
            },
            time::Duration,
        };

        const TASKS: u64 = 16;
        const ROUNDS: u64 = if cfg!(miri) { 20 } else { 400 };
        let runtime = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(4)
            .enable_time()
            .build()
            .unwrap();
        runtime.block_on(async {
            let (pool, scheduler) = Pool::<(), u64>::builder(3)
                .max_requests(256)
                .coalesce_window(Duration::from_secs(1))
                .spawn_tokio();
            let (ran, responded) = (Arc::new(AtomicU64::new(0)), Arc::new(AtomicU64::new(0)));
            let tasks: Vec<_> = (0..TASKS)
                .map(|task| {
                    let (pool, ran, responded) = (pool.clone(), ran.clone(), responded.clone());
                    tokio::spawn(async move {
                        for round in 0..ROUNDS {
                            let key = (task + round) % 4 + 1;
                            let asked = Submission::new(Profile::read(), ()).with_key(key);
                            let shared = pool.share(asked, |_| async {
                                ran.fetch_add(1, Ordering::Relaxed);
                                tokio::task::yield_now().await;
                                tokio::task::yield_now().await;
                                key * 10
                            });
                            if (task + round) % 7 == 3 {
                                // Polled once at least, then dropped where it stands.
                                let _ = tokio::time::timeout(Duration::ZERO, shared).await;
                                continue;
                            }
                            match shared.await {
                                Ok(response) => {
                                    assert_eq!(response, key * 10, "another key's response");
                                    responded.fetch_add(1, Ordering::Relaxed);
                                }
                                Err(Error::Full) => tokio::task::yield_now().await,
                                Err(Error::Rejected) => panic!("a read is not rejected"),
                                Err(Error::Closed) => panic!("the scheduler has not gone"),
                            }
                        }
                    })
                })
                .collect();
            let all = async {
                for task in tasks {
                    task.await.expect("a caller panicked");
                }
            };
            tokio::time::timeout(Duration::from_secs(60), all)
                .await
                .expect("a caller was left waiting");
            let (ran, responded) = (
                ran.load(Ordering::Relaxed),
                responded.load(Ordering::Relaxed),
            );
            println!(
                "shared: {ran} runs, {responded} responses, of {} asked",
                TASKS * ROUNDS
            );
            assert!(responded > 0);
            assert!(ran < TASKS * ROUNDS, "work was shared: {ran} runs");
            // Everything given back: the slots at once, the table as the scheduler retires.
            for _ in 0..2_000 {
                if pool.status().busy() == 0 {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(1)).await;
            }
            assert_eq!(pool.status().busy(), 0, "a slot is still held");
            scheduler.stop();
            scheduler.join().await.unwrap();
        });
    }
}

/// Dispatches a caller forms itself, on a pool whose driver has handed over its clock: here
/// the tests hand it over, and tick by hand to see exactly which ticks are needed.
#[cfg(all(test, not(loom)))]
mod direct_tests {
    use std::{
        sync::atomic::{
            AtomicU64,
            Ordering,
        },
        task::{
            Context,
            Poll,
            Waker,
        },
        time::{
            Duration,
            Instant,
        },
    };

    use super::*;
    use crate::{
        Outcome,
        Policy,
        Scheduler,
        Submission,
        profile::{
            Access,
            Hold,
            Priority,
            Profile,
            Sharing,
        },
        scheduler::still,
    };

    /// A pool whose clock stands still: a follower is in its window however long the test took.
    fn pool(slots: u16, policy: Policy) -> (Pool<u64, u64>, Scheduler<u64, u64>) {
        let (pool, scheduler) = Pool::<u64, u64>::new(slots, 8, policy);
        pool.hand_clock(still);
        (pool, scheduler)
    }

    fn tick(scheduler: &mut Scheduler<u64, u64>) {
        tick_at(scheduler, still());
    }

    fn tick_at(scheduler: &mut Scheduler<u64, u64>, now: Instant) {
        scheduler.tick(now, &mut |_| unreachable!("callers run their own work"));
    }

    fn poll<'a>(enter: &mut Enter<'a, u64, u64>) -> Poll<Entered<'a, u64, u64>> {
        enter.poll(&mut Context::from_waker(Waker::noop()))
    }

    fn lead<'a>(enter: &mut Enter<'a, u64, u64>) -> Leader<'a, u64, u64> {
        match poll(enter) {
            Poll::Ready(Entered::Leader(leader)) => leader,
            _ => panic!("leads"),
        }
    }

    fn responded(enter: &mut Enter<'_, u64, u64>) -> u64 {
        match poll(enter) {
            Poll::Ready(Entered::Done(response)) => *response,
            _ => panic!("reads its leader's response"),
        }
    }

    fn read() -> Submission<u64> {
        Submission::new(Profile::read(), 7).with_key(7)
    }

    /// The key's slot: whether a flight is there, whether anyone has joined it, and how many
    /// keys the scheduler reserves there.
    fn slot(pool: &Pool<u64, u64>, key: u64) -> (bool, bool, u16) {
        let (leader, top, reserved) = pool.shared().flights.load(key);
        (leader != 0, top != 0, reserved)
    }

    /// Nothing in flight, nothing reserved for the key, and every slot back.
    fn at_rest(pool: &Pool<u64, u64>) {
        assert_eq!(pool.status().busy(), 0, "every slot is back");
        assert_eq!(slot(pool, 7), (false, false, 0), "and the key is free");
    }

    #[test]
    fn with_room_an_entry_leads_at_once_and_ends_with_no_tick() {
        let (pool, mut scheduler) = pool(1, Policy::for_slots(1));
        for keyed in [true, false] {
            let asked = if keyed {
                read()
            } else {
                Submission::new(Profile::read(), 7)
            };
            let mut a = pool.enter(asked);
            let leader = lead(&mut a);
            assert_eq!(pool.status().busy(), 1, "under a slot");
            assert_eq!(
                slot(&pool, 7),
                (keyed, false, 0),
                "its key names it, if it has one"
            );
            assert_eq!(leader.members().count(), 1);
            assert_eq!(leader.payload(), Some(&7));
            assert_eq!(leader.respond(8), Ok(()));
            leader.finish();
            at_rest(&pool);
        }
        // The scheduler heard of none of it, and has nothing to do.
        tick(&mut scheduler);
        at_rest(&pool);
    }

    #[test]
    fn an_entry_for_a_key_in_flight_joins_it_with_no_tick() {
        let (pool, mut scheduler) = pool(2, Policy::for_slots(2));
        let mut a = pool.enter(read());
        let leader = lead(&mut a);
        let mut b = pool.enter(read());
        assert!(poll(&mut b).is_pending(), "a follower waits for its leader");
        assert_eq!(pool.status().busy(), 1, "and it took no slot of its own");
        assert_eq!(slot(&pool, 7), (true, true, 0), "on the flight's list");
        assert_eq!(
            leader.members().count(),
            1,
            "which the leader does not walk"
        );
        assert_eq!(leader.respond(8), Ok(()));
        leader.finish();
        // The leader responded to it: nothing waits on the scheduler.
        assert_eq!(responded(&mut b), 8);
        drop(b);
        at_rest(&pool);
        // And the key leads at once again.
        let mut c = pool.enter(read());
        lead(&mut c).finish();
        at_rest(&pool);
        tick(&mut scheduler);
        at_rest(&pool);
    }

    /// A batch's members each read a response of their own, so work that batches and does not
    /// coalesce is no follower of a flight, whatever is in flight for its key: by the callers' own
    /// path as by the scheduler's. It once joined the flight there, and read the leader's response
    /// as its own.
    #[test]
    fn an_entry_that_only_batches_joins_no_flight_for_its_key() {
        let (pool, mut scheduler) = pool(2, Policy::for_slots(2));
        let mut a = pool.enter(read());
        let leader = lead(&mut a);
        // Other work under the same key: a lookup that batches, with a response of its own.
        let mut b = pool.enter(Submission::new(Profile::read_batched(), 9).with_key(7));
        assert_eq!(slot(&pool, 7), (true, false, 0), "not on the flight's list");
        // The scheduler's to attach: a group of its own, beside the flight.
        tick(&mut scheduler);
        let batch = lead(&mut b);
        assert_eq!(batch.payload(), Some(&9));
        assert_eq!(pool.status().busy(), 2, "under a slot of its own");
        assert_eq!(leader.respond(8), Ok(()));
        leader.finish();
        assert_eq!(batch.respond(10), Ok(()));
        batch.finish();
        tick(&mut scheduler);
        drop((a, b));
        at_rest(&pool);

        // Work that may coalesce or batch coalesces, as before: it reads the leader's response.
        let either = Profile::new(
            Access::Read,
            Hold::Brief,
            Sharing::Any,
            Priority::Interactive,
        );
        let mut a = pool.enter(read());
        let leader = lead(&mut a);
        let mut c = pool.enter(Submission::new(either, 9).with_key(7));
        assert_eq!(slot(&pool, 7), (true, true, 0), "on the flight's list");
        assert_eq!(leader.respond(8), Ok(()));
        leader.finish();
        assert_eq!(responded(&mut c), 8);
        drop((a, c));
        tick(&mut scheduler);
        at_rest(&pool);
    }

    #[test]
    fn three_callers_share_one_flight_and_another_key_is_in_flight_beside_it() {
        let (pool, mut scheduler) = pool(2, Policy::for_slots(2));
        let mut a = pool.enter(read());
        let leader = lead(&mut a);
        // A second key that hashes elsewhere is none of its business.
        let mut other = pool.enter(Submission::new(Profile::read(), 1).with_key(8));
        let beside = lead(&mut other);
        assert_eq!(pool.status().busy(), 2);
        beside.finish();
        let mut b = pool.enter(read());
        let mut c = pool.enter(read());
        assert_eq!(pool.status().busy(), 1, "three callers, one flight");
        assert_eq!(leader.respond(3), Ok(()));
        leader.finish();
        for follower in [&mut b, &mut c] {
            assert_eq!(responded(follower), 3);
        }
        drop((b, c));
        at_rest(&pool);
        tick(&mut scheduler);
        at_rest(&pool);
    }

    #[test]
    fn a_follower_that_gives_up_is_passed_over_as_the_flight_ends() {
        let (pool, mut scheduler) = pool(2, Policy::for_slots(2));
        let mut a = pool.enter(read());
        let leader = lead(&mut a);
        let b = pool.enter(read());
        let mut c = pool.enter(read());
        drop(b);
        assert_eq!(leader.respond(4), Ok(()));
        leader.finish();
        assert_eq!(responded(&mut c), 4);
        drop(c);
        at_rest(&pool);
        // Every index is free again: the one given up was finished with the rest. And a
        // flight everyone gives up, leader first, is the scheduler's to end.
        let all: Vec<_> = (0..8).map(|_| pool.enter(read())).collect();
        drop(all);
        tick(&mut scheduler);
        tick(&mut scheduler);
        at_rest(&pool);
        let all: Vec<_> = (0..8).map(|_| pool.enter(read())).collect();
        drop(all);
    }

    #[test]
    fn a_flight_lost_with_a_follower_on_it_is_led_by_the_follower() {
        let (pool, mut scheduler) = pool(2, Policy::for_slots(2));
        let mut a = pool.enter(read());
        let first = lead(&mut a);
        let held = first.slot();
        let mut b = pool.enter(read());
        assert!(poll(&mut b).is_pending());
        drop(first);
        drop(a);
        assert_eq!(
            slot(&pool, 7),
            (false, false, 1),
            "the scheduler's now, under a reservation"
        );
        assert_eq!(pool.status().busy(), 1, "and still on its slot");
        tick(&mut scheduler);
        let second = lead(&mut b);
        assert_eq!(second.slot(), held, "the group keeps its slot");
        assert_eq!(pool.status().busy(), 1, "and holds it throughout");
        assert_eq!(second.respond(9), Ok(()));
        second.finish();
        tick(&mut scheduler);
        at_rest(&pool);
        // And a leader that entered and was never polled.
        let a = pool.enter(read());
        let mut b = pool.enter(read());
        drop(a);
        tick(&mut scheduler);
        lead(&mut b).finish();
        tick(&mut scheduler);
        at_rest(&pool);
    }

    #[test]
    fn a_dispatch_nobody_joined_is_over_when_its_leader_goes() {
        let (pool, mut scheduler) = pool(1, Policy::for_slots(1));
        let mut a = pool.enter(read());
        drop(lead(&mut a));
        at_rest(&pool);
        drop(a);
        // And one that is never polled.
        let b = pool.enter(read());
        assert_eq!(pool.status().busy(), 1, "it left as it entered");
        drop(b);
        at_rest(&pool);
        tick(&mut scheduler);
        at_rest(&pool);
    }

    #[test]
    fn a_flight_that_ended_is_not_joined() {
        let (pool, _scheduler) = pool(2, Policy::for_slots(2));
        let mut a = pool.enter(read());
        let leader = lead(&mut a);
        assert_eq!(leader.respond(8), Ok(()));
        leader.finish();
        // Over: the next caller leads a flight of its own, and reads nothing of the last.
        let mut b = pool.enter(read());
        let second = lead(&mut b);
        assert_eq!(second.respond(9), Ok(()));
        second.finish();
        at_rest(&pool);
    }

    /// How often the clock of the two tests below was read, each its own.
    static READS: AtomicU64 = AtomicU64::new(0);
    static READS_AS_A_WINDOW_CLOSES: AtomicU64 = AtomicU64::new(0);

    /// A day after [`still`], counted.
    fn a_day_later() -> Instant {
        READS.fetch_add(1, Ordering::Relaxed);
        still() + Duration::from_secs(86_400)
    }

    fn a_day_later_as_a_window_closes() -> Instant {
        READS_AS_A_WINDOW_CLOSES.fetch_add(1, Ordering::Relaxed);
        still() + Duration::from_secs(86_400)
    }

    #[test]
    fn under_a_window_that_never_closes_a_flight_reads_no_clock() {
        let mut policy = Policy::for_slots(2);
        policy.coalesce_window = [Duration::MAX; 4];
        let (pool, _scheduler) = Pool::<u64, u64>::new(2, 8, policy);
        pool.hand_clock(a_day_later);
        let mut a = pool.enter(read());
        let first = lead(&mut a);
        let mut b = pool.enter(read());
        assert_eq!(slot(&pool, 7), (true, true, 0), "joined in flight");
        assert_eq!(first.respond(5), Ok(()));
        first.finish();
        assert_eq!(responded(&mut b), 5);
        drop(b);
        at_rest(&pool);
        assert_eq!(
            READS.load(Ordering::Relaxed),
            0,
            "neither to say when it left, nor to ask whether the other was in time"
        );
        // A window that closes is counted from the moment the flight left.
        let (pool, _scheduler) = Pool::<u64, u64>::new(2, 8, Policy::for_slots(2));
        pool.hand_clock(a_day_later);
        let mut c = pool.enter(read());
        let second = lead(&mut c);
        assert_eq!(READS.load(Ordering::Relaxed), 1, "when it left");
        let mut d = pool.enter(read());
        assert_eq!(slot(&pool, 7), (true, true, 0), "joined in flight");
        assert_eq!(
            READS.load(Ordering::Relaxed),
            2,
            "and whether the other was in time"
        );
        assert_eq!(second.respond(6), Ok(()));
        second.finish();
        assert_eq!(responded(&mut d), 6);
    }

    #[test]
    fn a_flight_that_left_under_no_window_is_not_joined_once_one_closes() {
        let mut policy = Policy::for_slots(2);
        policy.coalesce_window = [Duration::MAX; 4];
        let (pool, mut scheduler) = Pool::<u64, u64>::new(2, 8, policy);
        pool.hand_clock(a_day_later_as_a_window_closes);
        let mut a = pool.enter(read());
        let first = lead(&mut a);
        assert_eq!(READS_AS_A_WINDOW_CLOSES.load(Ordering::Relaxed), 0);
        // The policy closes the window, and a tick publishes it.
        scheduler.policy_mut().coalesce_window = [Duration::from_millis(1); 4];
        tick_at(&mut scheduler, a_day_later_as_a_window_closes());
        // The flight is taken to have left as the pool began: older than it is, and past any
        // window that closes.
        let mut b = pool.enter(read());
        assert!(
            poll(&mut b).is_pending(),
            "not its to join: the scheduler's"
        );
        assert_eq!(slot(&pool, 7), (true, false, 0), "and on no list");
        tick_at(&mut scheduler, a_day_later_as_a_window_closes());
        let second = lead(&mut b);
        assert_ne!(second.slot(), first.slot(), "a group of its own");
        first.finish();
        assert_eq!(second.respond(5), Ok(()));
        second.finish();
        tick_at(&mut scheduler, a_day_later_as_a_window_closes());
        at_rest(&pool);
    }

    /// How far the clock of the test below has moved on, in nanoseconds.
    static LATER: AtomicU64 = AtomicU64::new(0);

    fn moved() -> Instant {
        still() + Duration::from_nanos(LATER.load(Ordering::Relaxed))
    }

    #[test]
    fn a_request_too_late_for_a_flight_leads_the_next_and_the_key_stays_with_its_callers() {
        let (pool, mut scheduler) = Pool::<u64, u64>::new(2, 8, Policy::for_slots(2));
        pool.hand_clock(moved);
        let mut a = pool.enter(read());
        let first = lead(&mut a);
        // Two milliseconds after the flight left, past the window.
        LATER.store(2_000_000, Ordering::Relaxed);
        let mut b = pool.enter(read());
        assert!(
            poll(&mut b).is_pending(),
            "not its to join: the scheduler's"
        );
        assert_eq!(slot(&pool, 7), (true, false, 0), "and on no list");
        tick_at(&mut scheduler, moved());
        let second = lead(&mut b);
        assert_ne!(
            second.slot(),
            first.slot(),
            "a group of its own, by the moment the flight left"
        );
        assert_eq!(pool.status().busy(), 2);
        assert_eq!(slot(&pool, 7), (true, false, 1), "beside the flight");
        // A caller that comes now finds the key reserved, and is attached to the group.
        let mut c = pool.enter(read());
        tick_at(&mut scheduler, moved());
        assert!(poll(&mut c).is_pending());
        first.finish();
        assert_eq!(second.respond(5), Ok(()));
        second.finish();
        tick_at(&mut scheduler, moved());
        assert_eq!(responded(&mut c), 5);
        drop(c);
        at_rest(&pool);
        // The group retired, the key is its callers' again: the next leads at once.
        let mut d = pool.enter(read());
        let third = lead(&mut d);
        let mut e = pool.enter(read());
        assert_eq!(slot(&pool, 7), (true, true, 0));
        assert_eq!(third.respond(6), Ok(()));
        third.finish();
        assert_eq!(responded(&mut e), 6);
        drop(e);
        at_rest(&pool);
    }

    #[test]
    fn work_the_scheduler_must_attach_waits_for_its_tick() {
        // A batch forms before it starts.
        let (pool, mut scheduler) = pool(2, Policy::for_slots(2));
        let mut a = pool.enter(Submission::new(Profile::write_batched(), 1).with_key(7));
        assert!(
            poll(&mut a).is_pending(),
            "a batch is the scheduler's to form"
        );
        assert_eq!(pool.status().busy(), 0);
        tick(&mut scheduler);
        lead(&mut a).finish();
        tick(&mut scheduler);
        at_rest(&pool);
        // A policy that lets nobody follow a group in flight: identical requests share only if
        // the scheduler attaches them together.
        let mut policy = Policy::for_slots(2);
        policy.coalesce_window = [Duration::ZERO; 4];
        let (pool, mut scheduler) = self::pool(2, policy);
        let mut a = pool.enter(read());
        let mut b = pool.enter(read());
        assert!(poll(&mut a).is_pending());
        tick(&mut scheduler);
        let leader = lead(&mut a);
        assert_eq!(leader.members().count(), 2, "attached together, as ever");
        leader.finish();
        tick(&mut scheduler);
        assert!(matches!(poll(&mut b), Poll::Ready(Entered::NoResponse)));
        at_rest(&pool);
        // A request capped in how many it shares with is the scheduler's to count.
        let (pool, mut scheduler) = self::pool(2, Policy::for_slots(2));
        let mut a = pool.enter(read().with_max_batch_size(2));
        assert!(poll(&mut a).is_pending());
        assert_eq!(slot(&pool, 7), (false, false, 0));
        tick(&mut scheduler);
        lead(&mut a).finish();
        tick(&mut scheduler);
        at_rest(&pool);
    }

    #[test]
    fn a_leader_with_no_room_waits_its_turn_and_its_flight_gathers_meanwhile() {
        let (pool, mut scheduler) = pool(1, Policy::for_slots(1));
        let mut a = pool.enter(Submission::new(Profile::read(), 1).with_key(1));
        let first = lead(&mut a);
        let mut b = pool.enter(read());
        assert!(poll(&mut b).is_pending());
        assert_eq!(
            slot(&pool, 7),
            (true, false, 0),
            "it leads its key's flight"
        );
        // Whoever comes for the key joins it there, before the scheduler has even looked.
        let mut c = pool.enter(read());
        assert_eq!(slot(&pool, 7), (true, true, 0));
        tick(&mut scheduler);
        assert!(poll(&mut b).is_pending(), "one slot, and it is taken");
        let mut d = pool.enter(read());
        first.finish();
        tick(&mut scheduler);
        let second = lead(&mut b);
        assert_eq!(pool.status().busy(), 1);
        assert_eq!(
            slot(&pool, 7),
            (true, true, 0),
            "no group, and nothing reserved"
        );
        // And one that comes once it is in flight, in its window.
        let mut e = pool.enter(read());
        assert_eq!(second.respond(2), Ok(()));
        second.finish();
        for follower in [&mut c, &mut d, &mut e] {
            assert_eq!(responded(follower), 2);
        }
        drop((c, d, e));
        at_rest(&pool);
        tick(&mut scheduler);
        at_rest(&pool);
    }

    /// How far the clock of the test below has moved on, in nanoseconds.
    static GRANTED_LATER: AtomicU64 = AtomicU64::new(0);

    fn moved_since_grant() -> Instant {
        still() + Duration::from_nanos(GRANTED_LATER.load(Ordering::Relaxed))
    }

    #[test]
    fn a_flight_that_waited_counts_its_window_from_the_grant() {
        let (pool, mut scheduler) = Pool::<u64, u64>::new(1, 8, Policy::for_slots(1));
        pool.hand_clock(moved_since_grant);
        let mut a = pool.enter(Submission::new(Profile::read(), 1).with_key(1));
        let first = lead(&mut a);
        let mut b = pool.enter(read());
        scheduler.tick(moved_since_grant, &mut |_| unreachable!());
        // However long it waits, whoever comes joins it.
        GRANTED_LATER.store(5_000_000, Ordering::Relaxed);
        let mut c = pool.enter(read());
        assert_eq!(
            slot(&pool, 7),
            (true, true, 0),
            "a flight that waits is joined"
        );
        first.finish();
        scheduler.tick(moved_since_grant, &mut |_| unreachable!());
        let second = lead(&mut b);
        // Half a millisecond after it left: in the window.
        GRANTED_LATER.store(5_500_000, Ordering::Relaxed);
        let mut d = pool.enter(read());
        // Two milliseconds after: too late, and the scheduler's to attach.
        GRANTED_LATER.store(7_000_000, Ordering::Relaxed);
        let mut e = pool.enter(read());
        assert_eq!(second.respond(4), Ok(()));
        second.finish();
        for follower in [&mut c, &mut d] {
            assert_eq!(responded(follower), 4);
        }
        assert!(poll(&mut e).is_pending(), "not on the flight's list");
        scheduler.tick(moved_since_grant, &mut |_| unreachable!());
        let third = lead(&mut e);
        third.finish();
        drop((c, d));
        at_rest(&pool);
    }

    /// How far the clock of the test below has moved on, in nanoseconds.
    static TICKED_LATER: AtomicU64 = AtomicU64::new(0);

    fn moved_since_tick() -> Instant {
        still() + Duration::from_nanos(TICKED_LATER.load(Ordering::Relaxed))
    }

    /// The same for a leader that waited with the scheduler, behind another: its flight
    /// leaves at the moment of the tick that hands it its slot.
    #[test]
    fn a_flight_granted_by_a_tick_counts_its_window_from_that_tick() {
        let (pool, mut scheduler) = Pool::<u64, u64>::new(1, 8, Policy::for_slots(1));
        pool.hand_clock(moved_since_tick);
        let mut a = pool.enter(Submission::new(Profile::read(), 1).with_key(1));
        let first = lead(&mut a);
        let mut ahead = pool.enter(Submission::new(Profile::read(), 2).with_key(2));
        let mut b = pool.enter(read());
        scheduler.tick(moved_since_tick, &mut |_| unreachable!());
        first.finish();
        scheduler.tick(moved_since_tick, &mut |_| unreachable!());
        let second = lead(&mut ahead);
        TICKED_LATER.store(5_000_000, Ordering::Relaxed);
        second.finish();
        scheduler.tick(moved_since_tick, &mut |_| unreachable!());
        let third = lead(&mut b);
        // Half a millisecond after that tick: in the window.
        TICKED_LATER.store(5_500_000, Ordering::Relaxed);
        let mut c = pool.enter(read());
        assert_eq!(slot(&pool, 7), (true, true, 0), "joined");
        // Two milliseconds after it: too late.
        TICKED_LATER.store(7_000_000, Ordering::Relaxed);
        let mut d = pool.enter(read());
        assert_eq!(third.respond(4), Ok(()));
        third.finish();
        assert_eq!(responded(&mut c), 4);
        assert!(poll(&mut d).is_pending(), "not on the flight's list");
        scheduler.tick(moved_since_tick, &mut |_| unreachable!());
        let fourth = lead(&mut d);
        fourth.finish();
        drop(c);
        scheduler.tick(moved_since_tick, &mut |_| unreachable!());
        at_rest(&pool);
    }

    /// A pool whose scheduler sleeps, as a driver's does between ticks: only then does a
    /// request wait where a slot given back is handed to it.
    fn asleep(slots: u16) -> (Pool<u64, u64>, Scheduler<u64, u64>) {
        let (pool, scheduler) = pool(slots, Policy::for_slots(slots));
        assert!(scheduler.try_park());
        (pool, scheduler)
    }

    fn has_sole_waiter(pool: &Pool<u64, u64>) -> bool {
        pool.shared().sole_waiter.waiter() != 0
    }

    #[test]
    fn a_leader_with_no_room_waits_as_the_sole_waiter_and_is_handed_its_slot_with_no_tick() {
        let (pool, scheduler) = asleep(1);
        let mut a = pool.enter(Submission::new(Profile::read(), 1).with_key(1));
        let first = lead(&mut a);
        let mut b = pool.enter(read());
        assert!(
            has_sole_waiter(&pool),
            "no push: it waits where a give-back finds it"
        );
        assert!(!scheduler.notified(), "and nobody notified it");
        assert!(poll(&mut b).is_pending());
        assert_eq!(
            slot(&pool, 7),
            (true, false, 0),
            "its flight stands meanwhile"
        );
        // Whoever comes for the key joins the flight that waits.
        let mut c = pool.enter(read());
        assert_eq!(slot(&pool, 7), (true, true, 0));
        assert!(poll(&mut c).is_pending());
        // The slot goes from hand to hand: the flight leaves on it, with no tick.
        first.finish();
        assert!(!has_sole_waiter(&pool));
        assert_eq!(pool.shared().flights.look(7).waits(), 0, "it has left");
        assert!(!scheduler.notified(), "nothing for the scheduler to do");
        assert_eq!(pool.status().busy(), 1, "the slot never went back");
        let second = lead(&mut b);
        assert_eq!(second.members().count(), 1);
        assert_eq!(second.respond(5), Ok(()));
        second.finish();
        assert_eq!(responded(&mut c), 5);
        drop(c);
        at_rest(&pool);
    }

    #[test]
    fn a_leader_that_waits_as_the_sole_waiter_and_gives_up_sends_whoever_joined_to_be_attached() {
        let (pool, mut scheduler) = asleep(1);
        let mut a = pool.enter(Submission::new(Profile::read(), 1).with_key(1));
        let first = lead(&mut a);
        let b = pool.enter(read());
        let mut c = pool.enter(read());
        assert!(has_sole_waiter(&pool));
        drop(b);
        assert!(!has_sole_waiter(&pool), "taken back out");
        assert!(
            scheduler.notified(),
            "whoever joined is the scheduler's to attach"
        );
        // It leads the key's next flight, and waits for the slot in its turn.
        tick(&mut scheduler);
        assert!(poll(&mut c).is_pending());
        first.finish();
        tick(&mut scheduler);
        let second = lead(&mut c);
        second.finish();
        at_rest(&pool);
    }

    /// Whoever hands a slot on claims the waiter first, and a caller that gives up from then
    /// on can only leave word. The hand-over, taken here a step at a time as a give-back on
    /// another thread would take it, finds the word: the flight is ended where it stood,
    /// and whoever joined it reads no response.
    #[test]
    fn a_leader_that_goes_as_it_is_handed_its_slot_leaves_whoever_joined_with_no_response() {
        let (pool, scheduler) = asleep(1);
        let shared = pool.shared();
        let mut a = pool.enter(Submission::new(Profile::read(), 1).with_key(1));
        let first = lead(&mut a);
        let b = pool.enter(read());
        let mut c = pool.enter(read());
        // The claim a give-back makes, and then the caller goes.
        let waiter = shared.sole_waiter.waiter();
        assert!(waiter != 0 && shared.sole_waiter.claim(waiter));
        drop(b);
        assert_eq!(
            slot(&pool, 7),
            (true, true, 0),
            "its flight stands: the hander's to end"
        );
        first.finish();
        let taken = crate::acquire::take(shared, Profile::read(), 1).expect("the slot is back");
        assert!(!crate::acquire::hand_slot(shared, waiter as u16, taken));
        shared.slots.release(taken);
        shared.status.release(1);
        assert!(matches!(poll(&mut c), Poll::Ready(Entered::NoResponse)));
        drop(c);
        assert!(!scheduler.notified());
        at_rest(&pool);
    }

    #[test]
    fn the_scheduler_leaves_a_leader_that_is_all_that_waits_where_a_slot_finds_it() {
        let (pool, mut scheduler) = pool(1, Policy::for_slots(1));
        let mut a = pool.enter(Submission::new(Profile::read(), 1).with_key(1));
        let first = lead(&mut a);
        // The scheduler is awake, so the leader is pushed: and the tick that pops it attaches
        // it in no group, with nothing to order it against.
        let mut b = pool.enter(read());
        assert!(!has_sole_waiter(&pool));
        tick(&mut scheduler);
        assert!(scheduler.try_park());
        assert!(has_sole_waiter(&pool));
        assert_eq!(slot(&pool, 7), (true, false, 0));
        first.finish();
        assert!(!scheduler.notified());
        let second = lead(&mut b);
        second.finish();
        at_rest(&pool);
        // With a slot free by the time it is popped, the tick hands it that slot there.
        let mut a = pool.enter(Submission::new(Profile::read(), 1).with_key(1));
        let first = lead(&mut a);
        let mut b = pool.enter(read());
        first.finish();
        tick(&mut scheduler);
        let second = lead(&mut b);
        assert_eq!(pool.status().busy(), 1);
        second.finish();
        at_rest(&pool);
    }

    /// A more urgent request for the key of a flight whose leader waits as the sole waiter goes to
    /// the scheduler, which joins it and moves the flight up, and the leader is taken from where
    /// it waited and attached at that priority. So the flight goes as soon as the pool admits work
    /// that urgent, as a group moved up does, with no slot given back.
    #[test]
    fn a_sole_waiters_flight_moved_up_goes_when_its_new_priority_may() {
        let mut policy = Policy::for_slots(2);
        policy.slot_limits[Priority::Interactive.index()] = 1;
        let (pool, mut scheduler) = pool(2, policy);
        assert!(scheduler.try_park());
        let mut a = pool.enter(Submission::new(Profile::read(), 1).with_key(1));
        let first = lead(&mut a);
        let mut b = pool.enter(read());
        assert!(has_sole_waiter(&pool), "interactive work has its one slot");
        let urgent = Profile::read().with_priority(Priority::Critical);
        let mut c = pool.enter(Submission::new(urgent, 7).with_key(7));
        assert!(
            scheduler.notified(),
            "more urgent than the flight that waits: the scheduler's"
        );
        tick(&mut scheduler);
        assert_eq!(slot(&pool, 7), (true, true, 0), "joined to it");
        assert!(!has_sole_waiter(&pool), "and its leader is the scheduler's");
        let second = lead(&mut b);
        assert_eq!(
            pool.status().busy(),
            2,
            "on the slot kept for critical work"
        );
        assert_eq!(second.respond(9), Ok(()));
        second.finish();
        assert_eq!(responded(&mut c), 9);
        drop(c);
        first.finish();
        tick(&mut scheduler);
        at_rest(&pool);
    }

    /// The same with no slot to spare: the leader waits in a group at the priority its flight
    /// was moved up to, and a caller that urgent joins the flight by its word from here.
    #[test]
    fn a_sole_waiters_flight_moved_up_is_joined_at_its_new_priority() {
        let (pool, mut scheduler) = asleep(1);
        let mut a = pool.enter(Submission::new(Profile::read(), 1).with_key(1));
        let first = lead(&mut a);
        let mut b = pool.enter(read());
        assert!(has_sole_waiter(&pool));
        let urgent = Profile::read().with_priority(Priority::Critical);
        let mut c = pool.enter(Submission::new(urgent, 7).with_key(7));
        tick(&mut scheduler);
        assert!(!has_sole_waiter(&pool), "its leader is the scheduler's");
        let critical = Priority::Critical.index() as u8;
        assert_eq!(pool.shared().flights.look(7).waits(), critical);
        assert!(scheduler.try_park());
        let mut d = pool.enter(Submission::new(urgent, 7).with_key(7));
        assert!(!scheduler.notified(), "by the word, with no tick");
        first.finish();
        tick(&mut scheduler);
        let second = lead(&mut b);
        assert_eq!(second.respond(9), Ok(()));
        second.finish();
        assert_eq!(responded(&mut c), 9);
        assert_eq!(responded(&mut d), 9);
        drop((c, d));
        tick(&mut scheduler);
        at_rest(&pool);
    }

    /// A flight moved up while its leader waited as the sole waiter takes its place at its new
    /// priority behind what already waits there, as a group that is moved up does.
    #[test]
    fn a_sole_waiters_flight_moved_up_goes_behind_what_waits_at_its_new_priority() {
        let (pool, mut scheduler) = asleep(1);
        let mut a = pool.enter(Submission::new(Profile::read(), 1).with_key(1));
        let first = lead(&mut a);
        let mut b = pool.enter(read());
        assert!(has_sole_waiter(&pool));
        let urgent = Profile::read().with_priority(Priority::Critical);
        // Critical work for another key, with no room and the sole waiter's place taken.
        let mut other = pool.enter(Submission::new(urgent, 9).with_key(9));
        let mut c = pool.enter(Submission::new(urgent, 7).with_key(7));
        tick(&mut scheduler);
        assert!(!has_sole_waiter(&pool));
        first.finish();
        tick(&mut scheduler);
        let second = lead(&mut other);
        assert!(poll(&mut b).is_pending(), "behind it");
        second.finish();
        tick(&mut scheduler);
        let third = lead(&mut b);
        assert_eq!(third.respond(3), Ok(()));
        third.finish();
        assert_eq!(responded(&mut c), 3);
        drop(c);
        tick(&mut scheduler);
        at_rest(&pool);
    }

    /// A request the scheduler joined to a flight whose leader waits as the sole waiter is
    /// promoted past the flight's priority: the flight moves up, as for a more urgent request
    /// joined to it.
    #[test]
    fn a_promotion_on_a_sole_waiters_flight_moves_it_up() {
        let mut policy = Policy::for_slots(2);
        policy.slot_limits[Priority::Interactive.index()] = 1;
        let (pool, mut scheduler) = pool(2, policy);
        assert!(scheduler.try_park());
        let mut cx = Context::from_waker(Waker::noop());
        let mut a = pool.enter(Submission::new(Profile::read(), 1).with_key(1));
        let first = lead(&mut a);
        let mut b = pool.enter(read());
        assert!(has_sole_waiter(&pool));
        let mut submitted = pool.submit(read());
        tick(&mut scheduler);
        assert_eq!(slot(&pool, 7), (true, true, 0), "joined, by the scheduler");
        assert!(
            has_sole_waiter(&pool),
            "no more urgent than the flight: its leader waits where it did"
        );
        submitted.promote(Priority::Critical);
        tick(&mut scheduler);
        assert!(!has_sole_waiter(&pool));
        let second = lead(&mut b);
        assert_eq!(
            pool.status().busy(),
            2,
            "on the slot kept for critical work"
        );
        assert_eq!(second.respond(4), Ok(()));
        second.finish();
        match submitted.poll(&mut cx) {
            Poll::Ready(Outcome::Done(response)) => assert_eq!(*response, 4),
            other => panic!("reads the leader's response: {other:?}"),
        }
        drop(submitted);
        first.finish();
        tick(&mut scheduler);
        at_rest(&pool);
    }

    /// The scheduler finds a flight that waits, and whoever gives a slot back sends the
    /// flight off before the scheduler has joined its request to it. It is the same flight:
    /// the request is joined to it by the moment it left, and leads no group beside it.
    #[test]
    fn a_request_the_scheduler_joins_as_its_flight_is_sent_off_follows_it_all_the_same() {
        let (pool, mut scheduler) = asleep(1);
        let mut cx = Context::from_waker(Waker::noop());
        let mut a = pool.enter(Submission::new(Profile::read(), 1).with_key(1));
        let first = lead(&mut a);
        let mut b = pool.enter(read());
        assert!(has_sole_waiter(&pool));
        let mut submitted = pool.submit(read());
        // The scheduler's reservation, and the word it shows: a flight that waits.
        let seen = pool.shared().flights.reserve(7);
        assert_ne!(seen.waits(), 0);
        // A slot is handed on only past a scheduler that sleeps. So the hander looked before
        // that submission's push notified the scheduler, and found it as it is put back here.
        pool.park_state().begin_tick();
        assert!(scheduler.try_park());
        first.finish();
        assert_eq!(pool.shared().flights.look(7).waits(), 0, "handed its slot");
        assert!(scheduler.follow_under(seen, 7, submitted.index(), still()));
        pool.shared().flights.unreserve(7);
        assert_eq!(slot(&pool, 7), (true, true, 0), "joined");
        let second = lead(&mut b);
        assert_eq!(second.respond(6), Ok(()));
        second.finish();
        match submitted.poll(&mut cx) {
            Poll::Ready(Outcome::Done(response)) => assert_eq!(*response, 6),
            other => panic!("reads the leader's response: {other:?}"),
        }
        drop(submitted);
        tick(&mut scheduler);
        at_rest(&pool);
    }

    #[test]
    fn a_waiting_leader_that_gives_up_before_it_is_attached_leaves_its_followers_to_lead() {
        let (pool, mut scheduler) = pool(1, Policy::for_slots(1));
        let mut a = pool.enter(Submission::new(Profile::read(), 1).with_key(1));
        let first = lead(&mut a);
        let b = pool.enter(read());
        let mut c = pool.enter(read());
        let mut d = pool.enter(read());
        drop(b);
        // The scheduler rejects the leader, ends its flight, and attaches the rest afresh: the
        // first of them leads the key's flight, and the other joins it.
        tick(&mut scheduler);
        tick(&mut scheduler);
        assert_eq!(slot(&pool, 7), (true, true, 0));
        first.finish();
        tick(&mut scheduler);
        let second = lead(&mut c);
        assert_eq!(second.respond(3), Ok(()));
        second.finish();
        assert_eq!(responded(&mut d), 3);
        drop(d);
        at_rest(&pool);
    }

    #[test]
    fn a_waiting_leader_that_gives_up_once_attached_leaves_its_followers_with_no_response() {
        let (pool, mut scheduler) = pool(1, Policy::for_slots(1));
        let mut a = pool.enter(Submission::new(Profile::read(), 1).with_key(1));
        let first = lead(&mut a);
        // Two leaders wait, so each is attached to a group, for its place in the queue.
        let mut ahead = pool.enter(Submission::new(Profile::read(), 2).with_key(2));
        let b = pool.enter(read());
        let mut c = pool.enter(read());
        tick(&mut scheduler);
        drop(b);
        first.finish();
        tick(&mut scheduler);
        let second = lead(&mut ahead);
        assert!(poll(&mut c).is_pending());
        second.finish();
        // Its group starts with nobody to run it, as a group whose leader went before its
        // grant does: the slot goes back, and whoever joined reads no response.
        tick(&mut scheduler);
        assert!(matches!(poll(&mut c), Poll::Ready(Entered::NoResponse)));
        drop(c);
        at_rest(&pool);
        // Every index is free again.
        let all: Vec<_> = (0..8).map(|_| pool.enter(read())).collect();
        drop(all);
        tick(&mut scheduler);
        at_rest(&pool);
    }

    /// A request submitted for a key in flight is joined to the flight by the scheduler, and
    /// a follower of that request, taken by name, is joined beside it: both read the leader's
    /// response. Whether the follower comes round after what it follows or in the same tick.
    #[test]
    fn a_follower_of_a_request_on_a_flight_is_joined_beside_it() {
        let (pool, mut scheduler) = pool(2, Policy::for_slots(2));
        let mut cx = Context::from_waker(Waker::noop());
        let done = |outcome: Poll<Outcome<'_, u64, u64>>| match outcome {
            Poll::Ready(Outcome::Done(response)) => *response,
            other => panic!("reads the leader's response: {other:?}"),
        };
        for together in [false, true] {
            let mut a = pool.enter(read());
            let first = lead(&mut a);
            let mut submitted = pool.submit(read());
            if !together {
                tick(&mut scheduler);
                assert_eq!(slot(&pool, 7), (true, true, 0), "joined, by the scheduler");
            }
            let mut follower = pool.follow(&submitted);
            let mut follower_of_follower = pool.follow(&follower);
            tick(&mut scheduler);
            assert!(submitted.poll(&mut cx).is_pending());
            assert!(follower.poll(&mut cx).is_pending());
            assert!(follower_of_follower.poll(&mut cx).is_pending());
            assert_eq!(first.respond(5), Ok(()));
            first.finish();
            assert_eq!(done(submitted.poll(&mut cx)), 5);
            assert_eq!(done(follower.poll(&mut cx)), 5);
            assert_eq!(done(follower_of_follower.poll(&mut cx)), 5);
            drop((submitted, follower, follower_of_follower));
            at_rest(&pool);
        }
        // Every index is free again.
        let all: Vec<_> = (0..8).map(|_| pool.enter(read())).collect();
        drop(all);
        tick(&mut scheduler);
        at_rest(&pool);
    }

    /// Work the policy will not take neither follows a flight nor keeps one: the scheduler
    /// rejects it, as it rejects any such request, and a flight it began is ended with it,
    /// with whoever joined in that moment attached afresh.
    #[test]
    fn work_the_policy_will_not_take_is_rejected_and_keeps_no_flight() {
        let mut policy = Policy::for_slots(2);
        policy.accepts = |profile| profile.priority() != Priority::Critical;
        let (pool, mut scheduler) = pool(2, policy);
        let unwanted = Profile::read().with_priority(Priority::Critical);
        // It claims its key's slot, as any leader does, and the take rejects it.
        let mut a = pool.enter(Submission::new(unwanted, 7).with_key(7));
        assert!(poll(&mut a).is_pending());
        assert_eq!(slot(&pool, 7), (true, false, 0));
        // A request the policy takes joins the flight that waits, for that moment.
        let mut b = pool.enter(read());
        assert_eq!(slot(&pool, 7), (true, true, 0));
        tick(&mut scheduler);
        assert!(matches!(poll(&mut a), Poll::Ready(Entered::Rejected)));
        tick(&mut scheduler);
        let leader = lead(&mut b);
        // And one the policy will not take does not join a flight in the air.
        let mut c = pool.enter(Submission::new(unwanted, 7).with_key(7));
        assert_eq!(slot(&pool, 7), (true, false, 0), "not on the list");
        tick(&mut scheduler);
        assert!(matches!(poll(&mut c), Poll::Ready(Entered::Rejected)));
        leader.finish();
        tick(&mut scheduler);
        at_rest(&pool);
    }

    #[test]
    fn a_more_urgent_request_moves_a_waiting_flight_up() {
        let (pool, mut scheduler) = pool(1, Policy::for_slots(1));
        let mut a = pool.enter(Submission::new(Profile::read(), 1).with_key(1));
        let first = lead(&mut a);
        // Two flights wait for the one slot, in the order they came.
        let mut ahead = pool.enter(Submission::new(Profile::read(), 1).with_key(9));
        let mut b = pool.enter(read());
        tick(&mut scheduler);
        // A critical request for the second key is the scheduler's to join: it moves the
        // flight up, past the one that came first.
        let urgent = Profile::read().with_priority(Priority::Critical);
        let mut c = pool.enter(Submission::new(urgent, 7).with_key(7));
        assert_eq!(slot(&pool, 7), (true, false, 0), "not joined by its caller");
        tick(&mut scheduler);
        assert_eq!(slot(&pool, 7), (true, true, 0), "but by the scheduler");
        first.finish();
        tick(&mut scheduler);
        assert!(poll(&mut ahead).is_pending(), "passed, by priority");
        let second = lead(&mut b);
        assert_eq!(second.respond(1), Ok(()));
        second.finish();
        assert_eq!(responded(&mut c), 1);
        drop(c);
        tick(&mut scheduler);
        lead(&mut ahead).finish();
        at_rest(&pool);
    }

    #[test]
    fn a_more_urgent_request_that_comes_before_the_leader_is_attached_moves_it_up_too() {
        let (pool, mut scheduler) = pool(1, Policy::for_slots(1));
        let mut a = pool.enter(Submission::new(Profile::read(), 1).with_key(1));
        let first = lead(&mut a);
        let mut ahead = pool.enter(Submission::new(Profile::read(), 1).with_key(9));
        let mut b = pool.enter(read());
        // The critical ring is popped first: the leader has no group yet when this joins.
        let urgent = Profile::read().with_priority(Priority::Critical);
        let mut c = pool.enter(Submission::new(urgent, 7).with_key(7));
        tick(&mut scheduler);
        assert_eq!(slot(&pool, 7), (true, true, 0));
        first.finish();
        tick(&mut scheduler);
        assert!(poll(&mut ahead).is_pending(), "passed, by priority");
        let second = lead(&mut b);
        second.finish();
        assert!(matches!(poll(&mut c), Poll::Ready(Entered::NoResponse)));
        drop(c);
        tick(&mut scheduler);
        lead(&mut ahead).finish();
        at_rest(&pool);
    }

    #[test]
    fn a_submitted_request_is_joined_to_the_flight_by_the_scheduler() {
        let (pool, mut scheduler) = pool(2, Policy::for_slots(2));
        let mut a = pool.enter(read());
        let leader = lead(&mut a);
        let mut ticket = pool.submit(read());
        tick(&mut scheduler);
        assert_eq!(pool.status().busy(), 1, "one flight, one slot");
        assert_eq!(
            slot(&pool, 7),
            (true, true, 0),
            "joined, and nothing reserved"
        );
        let mut cx = Context::from_waker(Waker::noop());
        assert!(ticket.poll(&mut cx).is_pending());
        assert_eq!(leader.respond(8), Ok(()));
        leader.finish();
        let Poll::Ready(Outcome::Done(response)) = ticket.poll(&mut cx) else {
            panic!("the leader responded to it")
        };
        assert_eq!(*response, 8);
        drop(response);
        drop(ticket);
        at_rest(&pool);
    }

    #[test]
    fn two_keys_in_one_slot_with_one_tag_never_share_a_response() {
        let (pool, mut scheduler) = pool(2, Policy::for_slots(2));
        // A second key whose hash agrees with the first's in every bit the slot keeps.
        let flights = &pool.shared().flights;
        assert!(flights.claim(7, 1).is_ok());
        let twin = (8..)
            .find(|&key| flights.look(key).open())
            .expect("one in two million");
        flights.end(7);
        let mut a = pool.enter(read());
        let leader = lead(&mut a);
        let mut b = pool.enter(Submission::new(Profile::read(), 1).with_key(twin));
        assert_eq!(slot(&pool, 7), (true, true, 0), "let in by the tag");
        assert_eq!(leader.respond(8), Ok(()));
        leader.finish();
        // Its key is not the leader's: sent on to the scheduler, and it leads its own.
        assert!(poll(&mut b).is_pending());
        tick(&mut scheduler);
        let own = lead(&mut b);
        assert_eq!(own.payload(), Some(&1));
        own.finish();
        at_rest(&pool);
    }
}
