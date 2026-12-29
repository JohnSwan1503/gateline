//! Permits: the caller runs its own work under a slot, with no runner between.
//!
//! [`Pool::acquire`](crate::Pool::acquire) asks for a slot at a [`Profile`]. If the pool status
//! admits the profile's priority and nothing at that priority or above is queued, the caller takes
//! the slot there and then: one `fetch_add` on the pool status and one `fetch_or` on the slot slab,
//! at the caller's home, on a line other threads seldom touch, with no load before either, no
//! request index, no queue, no scheduler tick and no wake. That is the fast path. The
//! [`Permit`] it gets gives the slot back when it drops: one `fetch_and` and one `fetch_sub`,
//! and a notification only if the scheduler waits for a slot this one could fill: a drain, or
//! a rank it has marked whose take the slot would let through.
//!
//! Otherwise the request goes through the scheduler as whatever waits does: it queues at its
//! priority, is attached to a group of its own, and starts when the scheduler finds it a slot, in
//! priority order with everything else that waits. The dispatch is handed to the caller rather
//! than to the dispatch closure: the scheduler writes it into the request's grant word and
//! wakes the caller, whose [`Acquire`] future resolves to a [`Permit`] that completes the group
//! when it drops.
//!
//! Its rank is marked in the pool status from the moment it queues ([`push_marked`]), as the
//! scheduler marks the rank of a group it leaves waiting: by a mark it finds there and rests on,
//! or by one it makes. So nothing at its priority or below takes a slot past it before a tick
//! has attached it: not the fast path of an acquire that comes after, not a slot given back
//! and handed on, and not a take the scheduler makes for less urgent work it already holds
//! ([`owed_ahead`]).
//!
//! Between the two there is a third way, for the acquire that is the only thing waiting: whoever
//! gives a slot back hands it that slot, and it never meets the scheduler. And when several
//! acquires wait, the scheduler orders them once, and each slot given back goes to the next of
//! them. The parts, each a module here:
//!
//! - [`take`](mod@take) and [`give_back`]: the fast path, and where a slot that is given back goes;
//! - [`sole_waiter`]: the pool's one place for a waiter the scheduler has not seen;
//! - [`line`](mod@line): the acquires that go next, in order, with no tick between them;
//! - [`queued`]: how a request is pushed for the scheduler, and the mark its rank carries;
//! - [`grant`]: the word a caller waits on, and what resolves it;
//! - [`direct`] and [`flight`]: a dispatch its caller forms itself, alone or for its key;
//! - [`give_up`](mod@give_up): a caller that goes before its grant;
//! - [`published`]: what the scheduler publishes for all of them to go by;
//! - [`permit`], [`future`] and [`owned`]: what the caller holds.
//!
//! [`Profile`]: crate::profile::Profile

mod direct;
mod flight;
mod future;
mod give_back;
mod give_up;
mod grant;
mod line;
mod owned;
mod permit;
mod published;
mod queued;
mod sole_waiter;
mod take;

#[cfg(all(test, not(loom)))]
mod line_tests;
#[cfg(all(test, loom))]
mod loom_tests;
#[cfg(all(test, not(loom)))]
mod owned_tests;
#[cfg(all(test, not(loom)))]
mod regression_tests;
#[cfg(all(test, not(loom)))]
mod sole_waiter_tests;
#[cfg(all(test, not(loom)))]
mod tests;

pub(crate) use direct::{
    dispatch_direct,
    end_direct,
};
pub(crate) use flight::{
    enter_flight,
    finish_flight,
    moved_up,
    reversed,
    send_on,
    shares,
    shed_on,
    stamp,
};
pub use future::Acquire;
#[cfg(feature = "tower")]
pub(crate) use future::RawAcquire;
pub(crate) use future::free;
#[cfg(all(test, loom))]
pub(crate) use give_back::wanted_under;
pub(crate) use give_back::{
    hand_slot,
    owed,
};
pub(crate) use give_up::{
    give_up,
    offer,
};
pub(crate) use grant::AtomicGrant;
pub(crate) use line::Line;
pub use owned::{
    OwnedAcquire,
    OwnedPermit,
};
pub use permit::Permit;
#[cfg(feature = "tower")]
pub(crate) use permit::RawPermit;
pub(crate) use published::PublishedPolicy;
pub(crate) use queued::{
    Inbox,
    marks_quietly,
    owed_ahead,
    push_marked,
    push_quietly,
    rests_on_mark,
    unmark,
};
pub(crate) use sole_waiter::{
    Settled,
    SoleWaiter,
    Wait,
    adopt,
    leave_sole_waiter,
    wait_as_sole_waiter,
};
pub(crate) use take::{
    TakeFailed,
    take,
};

/// An `Acquire` and a `Permit` cross threads as a ticket does: they hold a shared pool, and what
/// they touch is atomic. The owned ones hold a handle to it, and cross as the handle does.
const _: () = {
    const fn crosses<T: Send + Sync>() {}
    crosses::<Permit<'static, core::cell::Cell<u8>, u64>>();
    crosses::<Acquire<'static, core::cell::Cell<u8>, u64>>();
    crosses::<OwnedPermit<core::cell::Cell<u8>, u64>>();
    crosses::<OwnedAcquire<core::cell::Cell<u8>, u64>>();
};
