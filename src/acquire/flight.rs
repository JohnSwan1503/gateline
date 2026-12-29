//! A key's flight, by the callers themselves: who leads it, who joins it, and what becomes of
//! whoever joined once it is over.

use std::time::Instant;

use super::{
    sole_waiter::{
        Wait,
        wait_as_sole_waiter,
    },
    take::take,
};
use crate::{
    flights::{
        Admits,
        Claimed,
    },
    node::Node,
    pool::{
        Shared,
        finish,
        leave,
        release,
    },
    profile::{
        Access,
        Priority,
        Profile,
        Sharing,
    },
    request::{
        Request,
        Role,
    },
};

/// May a request with this key and profile share a group: join one open for its key, or be
/// joined on its own?
#[inline]
pub(crate) fn shares(profile: Profile, key: u64) -> bool {
    key != 0 && profile.sharing() != Sharing::Unshared
}

/// How many times a caller looks at its key's slot again, after a compare-and-swap that lost
/// to another caller's or a flight between two stamps, before it goes to the scheduler. Each
/// loss is somebody else's gain, so the callers of a key make progress together; the bound
/// only keeps one of them from spinning behind a leader the system has taken off its
/// processor.
const TRIES: usize = 16;

/// The request at `index`, entered for `key` with work that coalesces, and claimed and reset and
/// not yet published, takes its place in the key's flight with no scheduler: it leads the
/// flight, if none is in the key's [slot](crate::flights), or joins the one that is.
/// `Ok` if it leads with its slot taken, or has joined: its caller has nothing more to do
/// but poll. `Err` sends the request to the scheduler: as it stands, or as the leader of
/// the flight, waiting for a slot of the pool, which its grant word then says.
///
/// What the scheduler would have decided, each from words published for it:
///
/// - a leader takes its slot as an acquire does, [`take`]: room under its priority's limit,
///   nothing waiting at its priority or above, the exclusive state open. With no room it waits
///   its turn with the scheduler, while its flight gathers whoever comes for the key meanwhile;
/// - a request joins a flight in the air only within the policy's coalesce window for its own
///   priority, counted from the moment the flight left, by the clock the driver handed over;
/// - a request joins a flight that still waits for its slot whatever the window, but only
///   at a priority no higher than its leader's: a more urgent one moves the flight up the
///   scheduler's queue, which is the scheduler's to do;
/// - work the policy will not take, and a request capped in how many it will share with,
///   are the scheduler's to decide, and so is any key the scheduler holds a group of its
///   own for.
///
/// Only work that coalesces takes a place here, and of that only what does not batch leads: a
/// batch forms before its group starts, among requests the scheduler attaches together, and
/// work that batches and does not coalesce is the scheduler's whatever is in flight for its key, as
/// the scheduler itself joins no such request to a flight. Only once a driver has handed the
/// pool its clock, and only while the policy lets a follower of every priority join a group in
/// flight for some while.
#[inline]
pub(crate) fn enter_flight<Req, Res>(
    shared: &Shared<Req, Res>,
    index: u16,
    profile: Profile,
    key: u64,
    weight: u16,
) -> Result<(), ()> {
    match shared.clock.get() {
        Some(&clock) => enter_flight_by(shared, index, profile, key, weight, clock),
        None => Err(()),
    }
}

/// What [`enter_flight`] does once it has the driver's clock.
#[inline(never)]
fn enter_flight_by<Req, Res>(
    shared: &Shared<Req, Res>,
    index: u16,
    profile: Profile,
    key: u64,
    weight: u16,
    clock: fn() -> Instant,
) -> Result<(), ()> {
    let node = shared.requests.get(index);
    let sharing = profile.sharing();
    // Work that only batches follows nothing: each member of a batch reads a response of its
    // own, and a flight has one response for everyone on it.
    if !shared.published.coalesces_in_flight()
        || !sharing.coalesces()
        || node.max_batch_size() != u16::MAX
        || matches!(profile.access(), Access::Exclusive)
    {
        return Err(());
    }
    let flights = &shared.flights;
    let leads = !sharing.batches();
    // The claim is the first look: it takes the slot, or returns what stands there. Whether
    // the policy takes the work at all is asked by the take that follows, as of an acquire: a
    // leader it rejects is rejected by the scheduler, and its flight ended with it.
    let mut seen = if leads {
        match flights.claim(key, index) {
            Ok(claimed) => return lead_flight(shared, index, profile, key, weight, clock, claimed),
            Err(seen) => seen,
        }
    } else {
        flights.look(key)
    };
    // Nobody follows a flight with work the policy will not take: the scheduler rejects it.
    if !shared.published.accepts(profile) {
        return Err(());
    }
    let priority = profile.priority();
    // The clock is read once, for the first flight that asks it: a later look in this call
    // goes by the same moment, as every request a tick attaches goes by the tick's one read.
    let mut now = None;
    // Attached as a follower of no group while it tries to join, and as it was before it leaves
    // here any other way: nobody reads the word of a request that is on no list.
    let mut attached = false;
    let detach = |attached: bool| {
        if attached {
            node.word().reset(Request::new(profile));
            node.set_next(0);
        }
    };
    for _ in 0..TRIES {
        if seen.free() {
            if !leads {
                break;
            }
            detach(attached);
            attached = false;
            match flights.claim(key, index) {
                Ok(claimed) => {
                    return lead_flight(shared, index, profile, key, weight, clock, claimed);
                }
                Err(now) => seen = now,
            }
            continue;
        }
        // Another key's flight, or a key the scheduler has reserved: the scheduler's to decide.
        if !seen.open() {
            break;
        }
        match flights.admits(key, seen, priority.index() as u8, |left| {
            // A window that never closes is asked nothing, and the clock is not read.
            let window = shared.published.window(priority);
            window == u64::MAX || {
                let now = *now.get_or_insert_with(|| shared.nanos(clock()));
                now.saturating_sub(left) <= window
            }
        }) {
            Admits::Join => {}
            Admits::Look => {
                core::hint::spin_loop();
                seen = flights.look(key);
                continue;
            }
            Admits::No => break,
        }
        // Attached, and linked to whoever joined last, before the swap that publishes both.
        if !attached {
            node.word()
                .reset(Request::new(profile).attached(Role::Follower, 0));
            attached = true;
        }
        node.set_next(seen.top());
        match flights.join(key, seen, index) {
            Ok(()) => {
                probe!(Joined);
                return Ok(());
            }
            Err(now) => seen = now,
        }
    }
    detach(attached);
    Err(())
}

/// The request at `index` has just claimed `key`'s slot, and leads the flight there. It
/// takes its slot of the pool as an acquire does, stamps when it left, and is granted its
/// own dispatch: `Ok`. With no room, work the scheduler would simply hold until a slot
/// came, interactive or critical, stays the flight's leader and waits its turn with the
/// scheduler, and its grant word says so; anything else ends the flight it began, sends
/// on whoever joined in that moment, and goes to the scheduler as any request does. Both
/// are `Err`: the caller pushes the request.
#[inline]
fn lead_flight<Req, Res>(
    shared: &Shared<Req, Res>,
    index: u16,
    profile: Profile,
    key: u64,
    weight: u16,
    clock: fn() -> Instant,
    claimed: Claimed<'_>,
) -> Result<(), ()> {
    let node = shared.requests.get(index);
    match take(shared, profile, weight) {
        Ok(slot) => {
            node.word()
                .reset(Request::new(profile).attached(Role::Leader, 0));
            claimed.stamp(leaves(shared, clock));
            node.grant().reset_flight(slot, index);
            Ok(())
        }
        // A leader the pool is shedding goes to the scheduler all the same, which rejects it
        // and sends on whoever joined it meanwhile.
        Err(failed) => wait_or_finish(shared, index, profile, key, weight, failed.owed, clock),
    }
}

/// [`lead_flight`], for a leader that found no room. Out of line: a leader with room goes nowhere
/// near it. `Ok` if nothing is left for its caller to do but poll: it waits as the sole waiter,
/// where whoever gives a slot back hands it that slot, or room came as it wrote itself in and it
/// leads after all. `Err` if the request is the scheduler's, by a push, which also notifies
/// the scheduler for an undo that `owes` a notification.
///
/// Its flight says that it waits before anybody can hand it a slot, so whoever does finds
/// a flight to send off ([`hand_flight`]).
#[cold]
#[inline(never)]
pub(super) fn wait_or_finish<Req, Res>(
    shared: &Shared<Req, Res>,
    index: u16,
    profile: Profile,
    key: u64,
    weight: u16,
    owes: bool,
    clock: fn() -> Instant,
) -> Result<(), ()> {
    if profile.priority() < Priority::Interactive {
        // Background work is timed and best-effort work with no room is rejected, each
        // with its group and everyone on it: the scheduler's to do, in a group of its own.
        send_on(shared, shared.flights.end(key));
        return Err(());
    }
    shared.flights.wait(key, profile.priority().index() as u8);
    shared.requests.get(index).grant().wait_flight();
    wait_alone_or_finish(shared, index, profile, key, weight, owes, clock)
}

/// [`wait_or_finish`], for a leader whose flight says that it waits: as the sole waiter if it may,
/// where whoever gives a slot back hands it that slot, and otherwise with the scheduler.
///
/// The scheduler moves a flight up for a more urgent request it joins to it, in the
/// flight's word, and the tick that does so takes the leader out of the place to attach it at
/// that priority. A leader that was not there yet for that tick to find looks at its word
/// once it is, and notifies the scheduler if it was moved up: one of the two sees the other, so no
/// flight rests in the sole waiter's place at a priority below the one it waits at.
pub(super) fn wait_alone_or_finish<Req, Res>(
    shared: &Shared<Req, Res>,
    index: u16,
    profile: Profile,
    key: u64,
    weight: u16,
    owes: bool,
    clock: fn() -> Instant,
) -> Result<(), ()> {
    let node = shared.requests.get(index);
    match wait_as_sole_waiter(shared, index, profile, weight, owes) {
        Wait::SoleWaiter => {
            if moved_up(&shared.flights, key, profile.priority()) {
                shared.notify();
            }
            Ok(())
        }
        Wait::Took(slot) => {
            // Nobody ever saw the request wait: it leaves now, as one that found room.
            node.word()
                .reset(Request::new(profile).attached(Role::Leader, 0));
            shared.flights.start(key, leaves(shared, clock));
            node.grant().reset_flight(slot, index);
            Ok(())
        }
        // Its push notifies the scheduler, owed or not.
        Wait::Queue { .. } => Err(()),
    }
}

/// [`hand_slot`], for a request that leads its key's flight and waited for a slot of the
/// pool: the flight leaves now, on `slot`, and its leader is granted a dispatch with no
/// group, which it ends as one it formed itself. What the scheduler does as the group that
/// kept such a leader's place starts, and by the same moves: the leader attached as the
/// leader of no group, the moment the flight left in its key's slot and the wait out of its
/// word, then the grant. The clock is the driver's, read once.
///
/// `false` if its caller gave up while it waited. Nobody will run the flight: it is ended
/// here, whoever joined it reads no response, as the members of a group whose leader went
/// before its grant do, and the slot is still the hander's.
///
/// [`hand_slot`]: super::give_back::hand_slot
#[cold]
#[inline(never)]
pub(super) fn hand_flight<Req, Res>(shared: &Shared<Req, Res>, leader: u16, slot: u16) -> bool {
    let node = shared.requests.get(leader);
    let key = node.key();
    let mut word = node.word().load();
    // A caller that gave up cancelled first, and the grant finds that it went.
    while !word.history().cancelled() {
        match node.word().attach(word, Role::Leader, 0) {
            Ok(_) => break,
            Err(now) => word = now,
        }
    }
    let clock = shared
        .clock
        .get()
        .expect("nobody waits as the sole waiter with no driver");
    shared.flights.start(key, leaves(shared, *clock));
    if node.grant().grant_flight(slot, leader, false) {
        probe!(WakeGrant);
        node.wake();
        return true;
    }
    let followers = shared.flights.end(key);
    finish_flight(shared, leader, key, followers);
    finish(shared, leader);
    false
}

/// Does the flight in `key`'s slot, whose leader's own priority is `priority`, wait at a
/// higher one: moved up by the scheduler, for a more urgent request it joined to it? For
/// the flight's leader, and for the scheduler of a leader it has to itself; the flight is
/// that leader's for as long as it waits.
///
/// One look at the slot's word, by a move and not a load, as a sole waiter looks at the
/// pool ([`wait_as_sole_waiter`]): the leader wrote itself into the sole waiter's place before it,
/// and the scheduler looks in that place after it has moved the word. A move that came first
/// is in the word this returns; one that comes after has acquired the leader's writing in,
/// and finds the leader.
#[inline]
pub(crate) fn moved_up(flights: &crate::flights::Flights, key: u64, priority: Priority) -> bool {
    usize::from(flights.look_after(key).waits()) > priority.index()
}

/// A moment a flight left at, as its slot keeps it: never the value that means no moment.
#[inline]
pub(crate) fn stamp(nanos: u64) -> u64 {
    nanos.min(crate::flights::CLOSED - 1)
}

/// The moment a flight leaves at, by a caller that sends it off: `clock`'s, unless no
/// priority's window ever closes. Then nobody counts from it, and the clock is not read,
/// which is 18 ns of the 39 a caller that leads alone pays: the flight is said to have left
/// as the pool began.
///
/// A window the policy closes later is published by a tick. A flight that left before that
/// stands as one older than it is, so whoever joins it by the new window would have been in
/// time by its true moment too.
#[inline]
fn leaves<Req, Res>(shared: &Shared<Req, Res>, clock: fn() -> Instant) -> u64 {
    if shared.published.windows_never_close() {
        0
    } else {
        stamp(shared.nanos(clock()))
    }
}

/// The requests on the list `top` heads joined a flight that will not carry them: each is
/// taken off it and pushed to the scheduler, to be attached as if it had found no flight, the
/// first to have joined first. By whoever closed the list.
#[cold]
#[inline(never)]
pub(crate) fn send_on<Req, Res>(shared: &Shared<Req, Res>, top: u16) {
    let mut follower = reversed(shared, top);
    while follower != 0 {
        let next = shared.requests.get(follower).next();
        send_one_on(shared, follower);
        follower = next;
    }
}

/// [`send_on`], for a flight the pool sheds before it left. A request on the list that is
/// below `floor` is rejected here, by `reject`: sent on, it would only come back a tick
/// later to lead the rest and be rejected then, and a flight many had joined would be shed
/// one caller a tick. A request at `floor` or above is sent on as ever, to lead a group of
/// its own.
#[cold]
#[inline(never)]
pub(crate) fn shed_on<Req, Res>(
    shared: &Shared<Req, Res>,
    top: u16,
    floor: Priority,
    mut reject: impl FnMut(u16),
) {
    let mut follower = reversed(shared, top);
    while follower != 0 {
        let node = shared.requests.get(follower);
        let next = node.next();
        node.set_next(0);
        let priority = node.word().detach().profile().priority();
        if priority < floor {
            reject(follower);
        } else {
            shared.push(follower, priority);
        }
        follower = next;
    }
}

/// [`send_on`], for one request, whose link has been read.
#[cold]
#[inline(never)]
fn send_one_on<Req, Res>(shared: &Shared<Req, Res>, follower: u16) {
    let node = shared.requests.get(follower);
    node.set_next(0);
    let priority = node.word().detach().profile().priority();
    shared.push(follower, priority);
}

/// The list `top` heads, latest first, turned round in place: returns its head, the first
/// to have joined. By whoever closed the list, to which the links are then private.
pub(crate) fn reversed<Req, Res>(shared: &Shared<Req, Res>, top: u16) -> u16 {
    let (mut follower, mut before) = (top, 0);
    while follower != 0 {
        let node = shared.requests.get(follower);
        let next = node.next();
        node.set_next(before);
        before = follower;
        follower = next;
    }
    before
}

/// The flight `leader` led for `key` is over, and its list, which `top` heads, is closed:
/// each request on it reads the leader's response, in the leader's cell, and is finished and
/// woken here. By whoever closed the list, while the leader's request is still claimed: its
/// own leader's claim, which goes after this.
///
/// A request is given the response only if its key is the leader's, whole. The slot's tag let
/// it join, a few bits of a hash, and two keys in one slot may share those: such a request
/// is sent on to the scheduler instead, as if it had found no flight.
///
/// A request with no key is a follower by name, of a request on this list, which the
/// scheduler joined here beside it. It came with a claim on that request's cell, and reads
/// the leader's from here as that request does: the claim it came with goes, once it has
/// the other.
///
/// One more reader of the leader's cell for each, counted here, under the leader's claim;
/// then whose response the request reads; then its finish, which is what its caller's poll
/// reads first. Its link is read before that, since the finish may free its index for a
/// claimer to reset.
pub(crate) fn finish_flight<Req, Res>(shared: &Shared<Req, Res>, leader: u16, key: u64, top: u16) {
    let cell = shared.requests.get(leader);
    let mut follower = top;
    // How many read the leader's response: counted once, after the last, and by nobody else.
    let mut coalesced = 0;
    while follower != 0 {
        let node = shared.requests.get(follower);
        let next = node.next();
        let own = node.key();
        if own != key && own != 0 {
            send_one_on(shared, follower);
        } else {
            // Read before the finish, which may free the follower's index for a claimer.
            let followed = if own == 0 { node.leader() } else { 0 };
            let readers = share_response(cell, node, leader);
            coalesced += 1;
            if followed != 0 {
                leave(shared, followed);
            }
            if readers.deserted() {
                // Its caller had gone: nobody reads it, and it is released here.
                release(shared, follower);
            } else {
                probe!(WakeFinish);
                node.wake();
            }
        }
        follower = next;
    }
    if coalesced != 0 {
        shared.metrics.coalesced(coalesced);
    }
}

/// The request at `follower` reads the response in the cell of the request at `cell`, which is
/// `leader`, and is finished: one more reader of that cell, then whose cell it is, then the
/// finish, in that order, which is the order its caller's poll leans on. Returns the
/// follower's reader word as the finish found it: deserted, and the request is the caller's
/// to release; otherwise its caller is there to be woken.
///
/// By whoever holds the leader's request claimed and has the follower to itself: the party that
/// closed the list the follower was on.
#[inline]
pub(crate) fn share_response(cell: &Node, follower: &Node, leader: u16) -> crate::readers::Readers {
    // SAFETY: for the follower's one claim through its leader, which it has not had: it read
    // its own cell until now. Made under a claim on the leader's request.
    unsafe { cell.readers().add_unchecked() };
    follower.set_leader(leader);
    follower.readers().finish()
}
