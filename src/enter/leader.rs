//! The leader of a group, and the members it runs the work for.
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
    fmt,
    mem,
};

use crate::{
    acquire::end_direct,
    pool::{
        Notifier,
        Pool,
        complete,
        leader_lost,
        leave,
    },
    scheduler::Dispatch,
};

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
    pub(super) pool: &'a Pool<Req, Res>,
    /// The group as granted.
    pub(super) held: RawLeader,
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
pub(crate) struct RawLeader(pub(super) u64);

impl RawLeader {
    const EXCLUSIVE: u64 = 1;
    const BYPASS: u64 = 1 << 1;
    const SLOT: u32 = 16;
    const GROUP: u32 = 32;
    const LEADER: u32 = 48;

    /// The group `dispatch` grants its leader.
    #[inline(always)]
    pub(super) fn leading(dispatch: &Dispatch) -> RawLeader {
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
    pub(super) const fn slot(self) -> u16 {
        (self.0 >> Self::SLOT) as u16
    }

    /// The group, or zero for a dispatch its own caller formed.
    #[inline(always)]
    pub(super) const fn group(self) -> u16 {
        (self.0 >> Self::GROUP) as u16
    }

    /// The leader's own request.
    #[inline(always)]
    pub(super) const fn leader(self) -> u16 {
        (self.0 >> Self::LEADER) as u16
    }

    /// The dispatch, for whoever ends it. Its `last` is the leader: no ending by a leader reads
    /// who joined last, neither [`end_direct`] nor a completion from the leader's side.
    #[inline(always)]
    pub(super) const fn dispatch(self) -> Dispatch {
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
    pub(super) fn of(pool: &'a Pool<Req, Res>, dispatch: &Dispatch) -> Leader<'a, Req, Res> {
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
    pub(super) fn head(&self) -> u16 {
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
    pub(super) fn last(&self) -> u16 {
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
    ///
    /// [`Ticket::index`]: crate::Ticket::index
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
