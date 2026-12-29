//! A direct dispatch: work that shares nothing takes its slot on its caller's thread, starts with
//! no group, and is ended by whoever ran it.

use super::{
    flight::finish_flight,
    give_back::{
        hand_back,
        owed,
    },
    grant::Concluded,
    take::take,
};
use crate::{
    pool::{
        DIRECT as RETIRED_DIRECT,
        LEADER_LOST,
        LED,
        Notifier,
        Shared,
        finish,
        leave,
    },
    profile::Profile,
    request::{
        Request,
        Role,
    },
    scheduler::Dispatch,
};

/// A direct dispatch of work that shares nothing: the request at `index`, which its caller
/// has claimed and reset and not yet published, takes its slot as an acquire's fast path does,
/// [`take`], and starts at once with no group, no tick and no wake. Its caller leads it, or
/// its `runner` performs it. `Ok` is the slot. `Err` sends the request to the scheduler, with
/// nothing changed, and says whether a notification is owed for a take that was undone ([`take`]):
/// a push that notifies the scheduler settles it, and one that would not must notify the scheduler
/// for it.
///
/// So it passes what an acquire may pass: a request pushed and not yet popped, for at most the
/// scheduler's next tick.
///
/// Only once a driver has handed the pool its clock; see [`Pool::hand_clock`]. A scheduler
/// ticked by hand decides everything itself, tick by tick, by whatever clock it is given.
///
/// The request is attached as it stands, the leader of group zero: no group. The scheduler gives
/// it one only for an explicit [follow](crate::Pool::follow) of it, by its grant word; see
/// [`end_direct`]. Work that may share a group by its key starts by [`enter_flight`] instead.
///
/// [`Pool::hand_clock`]: crate::Pool::hand_clock
/// [`enter_flight`]: super::flight::enter_flight
#[inline]
pub(crate) fn dispatch_direct<Req, Res>(
    shared: &Shared<Req, Res>,
    index: u16,
    profile: Profile,
    weight: u16,
    runner: bool,
) -> Result<u16, bool> {
    match shared.clock.get() {
        Some(_) => dispatch_direct_by(shared, index, profile, weight, runner),
        None => Err(false),
    }
}

/// What [`dispatch_direct`] does once a driver drives the pool: [`take`], which is small now
/// that all it does without room is a call, and two stores.
#[inline]
fn dispatch_direct_by<Req, Res>(
    shared: &Shared<Req, Res>,
    index: u16,
    profile: Profile,
    weight: u16,
    runner: bool,
) -> Result<u16, bool> {
    // A runner's work looks before it takes: one load of the pool status, and no take that would be
    // undone. With every slot busy a submission's add and undo cost it far more than the two
    // instructions, measured at 40 to 50 ns in 650 with four slots for sixteen tasks, and the
    // look takes most of that back for a few nanoseconds where there is room. A caller that
    // leads its own work does not look: its undone take costs it under 10 ns, less than the
    // look costs it with room, where the load and the add are two visits to a contended line.
    if runner {
        let priority = profile.priority();
        let limit = shared.published.limit(priority);
        if !shared.status.load().admits_fast(priority, limit) {
            return Err(false);
        }
    }
    // An undo that owes a notification gets it from the push that follows.
    let slot = take(shared, profile, weight).map_err(|failed| failed.owed)?;
    let node = shared.requests.get(index);
    node.word()
        .reset(Request::new(profile).attached(Role::Leader, 0));
    node.grant().reset_direct(slot, index, runner);
    Ok(slot)
}

/// A direct dispatch is over: finished or completed, or `leader_lost` by a caller that led it and
/// went away. By whoever ran it: its `runner`, or its caller.
///
/// A dispatch that led its key's flight ends the flight: the list of whoever joined is
/// closed in the instruction that frees the key's slot, and each request on it is responded to
/// and woken here ([`finish_flight`]), after the slot of the pool has gone back, so that one of
/// them that asks again at once finds room. No tick is made at all. A notification only if the
/// scheduler waits for the slot; see [`wanted`].
///
/// A flight that is lost after somebody joined it is the scheduler's to lead again or to end,
/// by the policy: it is handed over whole, under a reservation of its key taken before the slot is
/// freed, so that no flight for the key begins meanwhile, and the scheduler gives it a group
/// as it retires it.
///
/// Work that shares nothing has no flight. The scheduler gives its dispatch a group only
/// for an explicit follow of it, by its grant word, and then ends it, on a word put here.
///
/// [`wanted`]: super::give_back::wanted
#[inline]
pub(crate) fn end_direct<Req, Res>(
    shared: &Shared<Req, Res>,
    dispatch: &Dispatch,
    runner: bool,
    leader_lost: bool,
    notifier: Notifier,
) {
    let node = shared.requests.get(dispatch.leader);
    let Some(ended) = node.grant().conclude(runner) else {
        return;
    };
    if ended.adopted || ended.flight || runner {
        end_concluded(shared, dispatch, runner, leader_lost, notifier, ended);
    } else {
        // Nobody joined it, and the scheduler never gave it a group: all there is to end is
        // its slot and its own request, lost or not, and that is compiled into its caller.
        end_held(shared, dispatch, 0, node.weight(), 0, false, notifier);
    }
}

/// [`end_direct`], once the grant word says the dispatch is this party's to end: by its
/// conclusion, or for a caller that gave up as it was granted, by the swap that took the
/// grant.
pub(crate) fn end_concluded<Req, Res>(
    shared: &Shared<Req, Res>,
    dispatch: &Dispatch,
    runner: bool,
    leader_lost: bool,
    notifier: Notifier,
    ended: Concluded,
) {
    let leader = dispatch.leader;
    let node = shared.requests.get(leader);
    let (key, weight) = (node.key(), node.weight());
    let mut followers = 0;
    let handed = ended.adopted
        || (ended.flight && {
            if leader_lost {
                followers = shared.flights.lose(key);
                if followers == 0 {
                    // Nobody joined: over, as a flight that ends is.
                    shared.flights.stamp(key, crate::flights::CLOSED);
                    shared.flights.unreserve(key);
                }
            } else {
                followers = shared.flights.end(key);
            }
            leader_lost && followers != 0
        });
    if handed {
        let mut entry = u32::from(leader) | RETIRED_DIRECT;
        if !runner {
            if followers != 0 {
                // Whoever joined, for the scheduler to attach to the group it gives the flight.
                node.set_next(followers);
            }
            // Out of the request first, as a permit is; see `Permit`'s drop.
            leave(shared, leader);
            entry |= LED;
        }
        if leader_lost {
            entry |= LEADER_LOST;
        }
        shared.retire(entry);
        shared.notify_as(notifier);
        return;
    }
    end_held(shared, dispatch, key, weight, followers, runner, notifier);
}

/// The rest of [`end_concluded`], for a dispatch that is not handed to the scheduler: its
/// slot back, whoever joined its flight finished, its own request finished, and the
/// notification a slot given back may owe. Always inline: [`end_direct`] compiles it into a
/// caller whose dispatch nobody joined, with no followers and no runner, and what is left of
/// it there is the give-back and the request's two moves.
#[inline(always)]
fn end_held<Req, Res>(
    shared: &Shared<Req, Res>,
    dispatch: &Dispatch,
    key: u64,
    weight: u16,
    followers: u16,
    runner: bool,
    notifier: Notifier,
) {
    probe!(Direct);
    let leader = dispatch.leader;
    let prior = if dispatch.bypass {
        // Admitted to bypass the exclusive state, which the scheduler waits behind.
        shared.slots.release(dispatch.slot);
        shared.status.release_bypass();
        shared.notify_as(notifier);
        None
    } else {
        hand_back(shared, dispatch.slot, weight)
    };
    if followers != 0 {
        finish_flight(shared, leader, key, followers);
    }
    if runner {
        finish(shared, leader);
    } else {
        // The leader's claim is the one left of its own: finished, then out, which frees the
        // index once nobody reads its response.
        shared.requests.get(leader).readers().finish();
        leave(shared, leader);
    }
    if prior.is_some_and(|prior| owed(shared, prior, weight)) {
        shared.notify_as(notifier);
    }
}
