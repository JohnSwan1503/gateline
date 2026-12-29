//! A caller that runs its own group and goes before its grant, and the scheduler that offers such a
//! group to the member that is next.

use super::{
    direct::end_concluded,
    flight::send_on,
    grant::Concluded,
    sole_waiter::SoleWaiter,
};
use crate::{
    node::Node,
    pool::{
        Notifier,
        Shared,
        leave,
    },
    scheduler::Dispatch,
};

/// Offer `dispatch`, a group whose leader went away, to the member at `node`: if its caller
/// runs its own work and has not gone, the group is its to lead, by one swap on its grant word.
/// `true` if it has it, and the scheduler wakes it; `false` for a member no caller will run
/// the group for, and the scheduler offers it to the next.
///
/// A caller that gives up cancels before it swaps `GONE` in ([`give_up`]), so one that goes at
/// this instant is either passed over here, or finds the grant in its swap and reports the group
/// lost again, or left `GONE` first and the grant's swap finds it: the group is some one
/// caller's to lead, or nobody's, and never two's.
pub(crate) fn offer(node: &Node, dispatch: &Dispatch) -> bool {
    node.grant().caller_runs()
        && !node.word().load().history().cancelled()
        && node.grant().grant(dispatch)
}

/// The caller that runs the request at `index` gives it up before taking a grant: cancel it, so
/// the scheduler rejects it if it still waits; swap `GONE` into its grant word; then leave, as a
/// ticket does. Returns the dispatch the scheduler granted meanwhile, if it had: nobody else
/// will run that group, so it is the caller's to complete, or to report lost.
pub(crate) fn give_up<Req, Res>(shared: &Shared<Req, Res>, index: u16) -> Option<Dispatch> {
    let node = shared.requests.get(index);
    if node.grant().leads_waiting_flight() && withdraw(shared, index) {
        return None;
    }
    node.word().cancel();
    let granted = node.grant().leave(index);
    if let Some(dispatch) = granted
        && dispatch.group == 0
    {
        // The leader of its key's flight, granted its slot as it gave up. The swap that left
        // word took the grant, so the flight is this caller's to end, and lost: the grant
        // goes back in the word, over, for a scheduler that takes the flight on to read its
        // slot from, and the end leaves the request as a leader's does.
        node.grant().restore_ended(&dispatch);
        let ended = Concluded {
            adopted: false,
            flight: true,
        };
        end_concluded(shared, &dispatch, false, true, Notifier::RunsOn, ended);
        return None;
    }
    leave(shared, index);
    granted
}

/// [`give_up`], for the leader of a flight that may wait as the sole waiter: if it does, and nobody
/// has come for it, it takes itself back out of the place, and `true`. The request is its
/// caller's alone again, and the flight is over before it left: whoever joined it is sent
/// to the scheduler, to be attached as if it had found no flight, as the scheduler does for a
/// leader it finds given up before any group; and the request is finished and left.
/// `false` if it is not in the place: the scheduler has it, or whoever is handing it a slot.
#[cold]
#[inline(never)]
fn withdraw<Req, Res>(shared: &Shared<Req, Res>, index: u16) -> bool {
    let node = shared.requests.get(index);
    // The request's own fields, read while the index is this claim's: they make the word it
    // wrote, if it wrote itself in.
    let weight = node.weight();
    let priority = node.word().load().profile().priority();
    if !shared
        .sole_waiter
        .claim(SoleWaiter::word(index, priority, weight, node.generation()))
    {
        return false;
    }
    node.word().cancel();
    send_on(shared, shared.flights.end(node.key()));
    node.readers().finish();
    leave(shared, index);
    true
}
