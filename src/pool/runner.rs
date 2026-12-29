//! What a runner calls back: the members of its group, their payloads, its responses, and that it
//! is done.

use core::iter;

use super::{
    Pool,
    finish::conclude,
    shared::Notifier,
};
use crate::scheduler::Dispatch;

impl<Req, Res> Pool<Req, Res> {
    /// The members of `dispatch`, the leader first, in the order they joined: a walk along
    /// the links the scheduler made in their nodes, one load per member, allocating nothing.
    ///
    /// Walk it before [`complete`](Pool::complete), as a runner does. Until then no member is
    /// finished, so none is released and every link holds; after it, the members may be
    /// finished and their indices claimed again. A follower that joins in flight is linked after
    /// [`Dispatch::last`], where the walk stops.
    pub fn members(&self, dispatch: &Dispatch) -> impl Iterator<Item = u16> + use<'_, Req, Res> {
        let (requests, last) = (&self.shared.requests, dispatch.last);
        iter::successors(Some(dispatch.leader), move |&member| {
            (member != last).then(|| requests.get(member).next())
        })
    }

    /// The payload the request at `index` carries, for the runner it was dispatched to. One
    /// compare-and-swap and one store; `None` if it was taken already, or lent to a caller
    /// that leads its group.
    pub fn payload(&self, index: u16) -> Option<Req> {
        self.shared.requests.payload(index).take()
    }

    /// The runner's response for the request at `index`, before [`complete`](Pool::complete).
    /// One compare-and-swap and one store; `Err` hands it back if one is there already.
    pub fn respond(&self, index: u16, response: Res) -> Result<(), Res> {
        self.shared.requests.response(index).put(response)
    }

    /// The runner is done with a group. It finishes the members it was sent with and wakes them,
    /// puts the group where the scheduler retires it, and gives the slot back: one close, one end,
    /// one finish and one wake a member, one put, one release. The scheduler is notified only if it
    /// has something to do now: a group waiting that the slot lets through, as for a permit given
    /// back, or a follower attached to the group after it left, which the scheduler finishes.
    /// Otherwise the group waits for whatever tick comes next. A group still open to followers as
    /// it left, which may take one by its key at any moment, is the scheduler's to finish, on the
    /// tick this notifies it for, and so is every group of a pool too large to keep a group to
    /// spare for each slot. A dispatch that names no group, one its caller dispatched, is ended
    /// here whole unless something followed it: its slot and its count back and its request
    /// finished, with no tick.
    ///
    /// Once per dispatch, and only one the scheduler handed to the dispatch closure. A
    /// second call for a group not yet retired does nothing. Past that nothing here can tell,
    /// and anything else is a bug, though never undefined behaviour: members finished before
    /// their runner is done, so a late response lands in the cell of whoever claims the index
    /// next, the exclusive state ended early, a slot index handed out twice, and counts that stay
    /// wrong, so the pool admits too little or too much. A group a caller leads, under
    /// [`Pool::enter`], is never finished by this, whatever dispatch it is given: only its
    /// leader ends it.
    ///
    /// ## Panics
    ///
    /// Panics if `dispatch` names a group or slot index past the pool's, a slot of zero, or no
    /// group and a leader that is no request of the pool's; a slot after the pool status has moved.
    pub fn complete(&self, dispatch: &Dispatch) {
        conclude(&self.shared, dispatch, 0, Notifier::Waits);
    }
}
