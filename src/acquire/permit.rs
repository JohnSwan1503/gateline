//! The permit: a slot its caller holds, and what dropping it gives back.

use core::fmt;

use super::give_back::give_back;
use crate::{
    pool::{
        Notifier,
        Pool,
        Shared,
        complete,
        leave,
    },
    scheduler::Dispatch,
};

/// A slot the caller holds and runs its own work under. Dropping it gives the slot back: as a
/// semaphore permit does, if the fast path took it, or by completing the group the scheduler
/// granted, which also ends the exclusive state if it was an exclusive job's. Every drop gives it
/// back, a panic's unwinding included.
///
/// Forgetting it keeps the slot for ever, as forgetting a permit does. Forgetting an exclusive
/// one keeps exclusive held for ever, so nothing ordinary is admitted again, as forgetting a
/// `MutexGuard` keeps its mutex locked: nothing can tell a forgotten guard from a long job.
#[must_use = "dropping a permit gives its slot back at once"]
pub struct Permit<'a, Req = (), Res = ()> {
    pub(super) shared: &'a Shared<Req, Res>,
    /// The slot, and what gives it back.
    pub(super) held: RawPermit,
}

/// What a [`Permit`] holds beside its borrow of the pool, in one word: the permit is then a
/// pointer and a word, and is made, handed over and dropped in two registers, with nothing
/// written to memory for a caller that takes a slot and gives it back.
///
/// The slot, always. For a slot the fast path took, or one handed on with no group, the weight
/// it was taken with, to give back with it. For a dispatch the scheduler granted, its group
/// and its leader, the caller's own request, and whether it is exclusive or bypasses; its
/// weight is in its group word. Such a group has one member: nobody joins an acquire's.
///
/// It is also a permit with its borrow taken off, for a holder that owns its pool handle and
/// so cannot also borrow it, as an [`OwnedPermit`] does. The slot stays held until the permit
/// is put back together, by [`Permit::from_raw`], and dropped.
///
/// [`OwnedPermit`]: crate::OwnedPermit
#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) struct RawPermit(pub(super) u64);

impl RawPermit {
    /// The scheduler granted it: a group to complete. Clear for a slot to give back.
    const GRANTED: u64 = 1;
    const EXCLUSIVE: u64 = 1 << 1;
    const BYPASS: u64 = 1 << 2;
    // Bits 3 to 15 are clear: an [`Acquire`] that holds a slot keeps this word with its own
    // mark there.
    const SLOT: u32 = 16;
    /// The weight of a slot to give back, or the group of a dispatch to complete.
    const WEIGHT_OR_GROUP: u32 = 32;
    const LEADER: u32 = 48;

    /// A slot the fast path took with `weight`, or one handed on.
    #[inline(always)]
    pub(super) const fn taken(slot: u16, weight: u16) -> RawPermit {
        RawPermit((slot as u64) << Self::SLOT | (weight as u64) << Self::WEIGHT_OR_GROUP)
    }

    /// A dispatch the scheduler granted an acquire.
    pub(super) fn granted(dispatch: &Dispatch) -> RawPermit {
        debug_assert_eq!(
            dispatch.last, dispatch.leader,
            "nobody joins an acquire's group"
        );
        RawPermit(
            Self::GRANTED
                | if dispatch.exclusive {
                    Self::EXCLUSIVE
                } else {
                    0
                }
                | if dispatch.bypass { Self::BYPASS } else { 0 }
                | u64::from(dispatch.slot) << Self::SLOT
                | u64::from(dispatch.group) << Self::WEIGHT_OR_GROUP
                | u64::from(dispatch.leader) << Self::LEADER,
        )
    }

    #[inline(always)]
    pub(super) const fn slot(self) -> u16 {
        (self.0 >> Self::SLOT) as u16
    }

    #[inline(always)]
    pub(super) const fn is_granted(self) -> bool {
        self.0 & Self::GRANTED != 0
    }

    /// The weight a slot to give back was taken with.
    #[inline(always)]
    pub(super) const fn weight(self) -> u16 {
        (self.0 >> Self::WEIGHT_OR_GROUP) as u16
    }

    /// The dispatch the scheduler granted, if it granted one.
    pub(super) fn dispatch(self) -> Option<Dispatch> {
        let leader = (self.0 >> Self::LEADER) as u16;
        self.is_granted().then_some(Dispatch {
            group: (self.0 >> Self::WEIGHT_OR_GROUP) as u16,
            slot: self.slot(),
            leader,
            last: leader,
            exclusive: self.0 & Self::EXCLUSIVE != 0,
            bypass: self.0 & Self::BYPASS != 0,
        })
    }
}

impl<'a, Req, Res> Permit<'a, Req, Res> {
    /// The slot held, `1..=slots`: which connection, say, the work goes through. No other
    /// permit or runner holds it until this one drops.
    #[inline]
    pub fn slot(&self) -> u16 {
        self.held.slot()
    }

    /// A slot taken directly on the fast path with `weight`.
    #[inline(always)]
    pub(crate) fn fast(
        shared: &'a Shared<Req, Res>,
        slot: u16,
        weight: u16,
    ) -> Permit<'a, Req, Res> {
        Permit {
            shared,
            held: RawPermit::taken(slot, weight),
        }
    }

    /// Did the scheduler grant this permit, rather than the fast path take it?
    #[cfg(test)]
    pub(crate) fn queued(&self) -> bool {
        self.held.is_granted()
    }

    #[cfg(test)]
    pub(crate) fn exclusive(&self) -> bool {
        self.held
            .dispatch()
            .is_some_and(|dispatch| dispatch.exclusive)
    }

    #[cfg(test)]
    pub(crate) fn bypass(&self) -> bool {
        self.held.dispatch().is_some_and(|dispatch| dispatch.bypass)
    }
}

impl<Req, Res> Drop for Permit<'_, Req, Res> {
    #[inline]
    fn drop(&mut self) {
        let held = self.held;
        if held.is_granted() {
            complete_granted(self.shared, held);
        } else {
            give_back(self.shared, held.slot(), held.weight());
        }
    }
}

/// A permit the scheduler granted is dropped: its group is completed. Out of line, so that a
/// permit the fast path took drops into its caller, which is a give-back.
#[inline(never)]
fn complete_granted<Req, Res>(shared: &Shared<Req, Res>, held: RawPermit) {
    let Some(dispatch) = held.dispatch() else {
        return;
    };
    // Out of the request first: the group stands until the scheduler retires it, so the index
    // is not freed under the complete, and the finish then finds nobody reading and frees it
    // without waking a caller that has moved on.
    leave(shared, dispatch.leader);
    complete(shared, &dispatch, Notifier::RunsOn);
}

impl<Req, Res> fmt::Debug for Permit<'_, Req, Res> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        fmt::Debug::fmt(&self.held, f)
    }
}

impl fmt::Debug for RawPermit {
    /// As the permit it is of.
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Permit")
            .field("slot", &self.slot())
            .field("queued", &self.is_granted())
            .finish()
    }
}

impl<'a, Req, Res> Permit<'a, Req, Res> {
    /// Take the borrow off. Nothing is given back: whoever has the raw permit owes it.
    #[inline]
    pub(crate) fn into_raw(self) -> RawPermit {
        let raw = self.held;
        core::mem::forget(self);
        raw
    }

    /// Put the borrow back on.
    ///
    /// ## Safety
    ///
    /// `raw` came from [`into_raw`](Permit::into_raw) on a permit of `pool`, and is put back
    /// together once: a permit made twice gives its slot back twice, and one of another pool
    /// gives back a slot nobody took.
    #[inline]
    pub(crate) unsafe fn from_raw(
        pool: &'a Pool<Req, Res>,
        raw: RawPermit,
    ) -> Permit<'a, Req, Res> {
        Permit {
            shared: pool.shared(),
            held: raw,
        }
    }
}
