//! The one thread that forms trips, hands out slots, and finishes what comes back.
//! Everything it owns is plain data, sized when the pool is made: the table from key to open
//! trip, the trips waiting for a slot, the first and last member of each, the members between
//! linked through their nodes.
//! Everything it shares it moves by the words' single-instruction operations, so nothing here
//! takes a lock and nothing here loops on contention.
//!
//! A pass is: [`AtomicBell::looking`](crate::queue::AtomicBell::looking), then retire the trips runners
//! have completed, then admit what callers have pushed, then send what can go.
//!
//! Retiring a trip finishes its members, in order, the leader first. A rider reads its
//! leader's answer in place, as one more reader of the leader's cell, counted on the leader
//! when the rider joined; the cell lives while any reader count holds it, whatever the order
//! of finishing, so the plain order asks nothing special of the common solo trip.
//!
//! Admitting a request means seating it on a trip, but for a lease that is all that waits,
//! which gets a slot with no trip or waits where a give-back finds it; see `settle_sole`. If
//! a request's key names an open trip that admits its kind, it joins, riding if the work is
//! identical or batching if it is merely to the same group, and is a rider or member of that
//! trip. Otherwise it leads a new trip, which waits for a slot in the order it came, by
//! urgency. A promotion is a request pushed again into a
//! higher ring: when it comes round, its trip moves up. An explicit ride, from
//! [`Pool::ride`](crate::pool::Pool::ride), names the request it rides instead of a key. It is
//! followed to the cell that request reads, and seated on the trip of the request whose cell
//! that is, or finished at once if that request already was; see `follow`. A ride is decided
//! after what it rides: if that still waits when the ride comes round, it is seated first;
//! see `seat`.
//!
//! Sending a trip means taking a slot from the ledger, which is optimistic and never loops,
//! then claiming a slot index, departing the trip, and handing a [`Departure`] to the runner:
//! the dispatch closure, or, for a request whose caller runs it, that caller, through its lease
//! word (see [`lease`](crate::lease)). A trip that cannot take a slot marks its rank queued in
//! the ledger before it is left waiting, so a lease taken without the scheduler does not pass
//! it, and a release from then on rings if it would let that rank's take through; the mark is
//! cleared once nothing at that rank waits.
//! An exclusive trip instead raises the fence and goes when the ordinary count has drained,
//! which the ledger tells the scheduler on its next pass, or when the policy's patience for
//! the drain runs out, beside whatever is still busy; brief critical work may pass the fence
//! meanwhile. A batch with room is held back for the policy's hold to let it grow, and the
//! queue behind it is not. Opportunistic work that finds no room is turned away rather than queued:
//! its trip is abandoned and every request on it is unseated and refused, so each reads as
//! refused, never as done.
//!
//! A caller under a driver may form a departure of its own, with no trip, when nothing is left
//! to decide: room, nothing waiting at its urgency or above, and no trip open for its key; see
//! `lease::depart_direct`. The scheduler hears of it only if a request comes for a key in its
//! key's slot of the pool's [`flights`](crate::flights). Before it leads a trip for a key it
//! has no trip open for, it holds that slot, and a departure the hold shows is given a trip
//! there and then, as it stands: the request joins it or rides it, and its end is retired as
//! any trip's is; see `adopt`.
//!
//! Time is the pass's to read, not the caller's: a pass reads its [`Clock`] at most once, and
//! only for a decision that needs it. Deferred work's patience and a batch's hold count from
//! the pass that seats the trip's leader, which stamps the trip only if one of them will be
//! asked of it: a deferred trip, or a batch while the policy holds batches. A trip that becomes
//! deferred by a promotion is stamped by the pass that moves it, unless it was already. So
//! unkeyed, undeferred, unheld work costs no clock read anywhere, and a pass that has only such
//! work reads none. The one read a caller makes is of the clock its driver handed the pool, as
//! it forms a departure a rider may join: when it went, for the policy's ride window.

mod keys;

use std::{
    collections::VecDeque,
    sync::Arc,
    time::{
        Duration,
        Instant,
    },
};

use keys::Keys;

use crate::{
    lease::{
        Settled,
        adopt,
        hand_slot,
        leave_alone,
        offer,
    },
    ledger::{
        Fence,
        Limit,
        queued_bit,
    },
    policy::Policy,
    pool::{
        DIRECT,
        LED,
        LOST,
        Ringer,
        Shared,
        complete,
        finish,
        leave,
    },
    profile::{
        Effect,
        Grant,
        Sharing,
        Urgency,
    },
    queue::{
        Consumer,
        Entry,
        Taker,
    },
    request::{
        Request,
        Role,
        State,
    },
    trip::Trip,
};

/// How many times a pass looks for a slot for a lease that is all that waits, before it seats
/// the lease as it would any other; see `settle_sole`.
const LOOKS: usize = 4;

/// A trip handed to a slot. The runner walks its members with
/// [`Pool::members`](crate::pool::Pool::members), performs it, then calls
/// [`Pool::complete`](crate::pool::Pool::complete) with it. A handful of numbers, so it is
/// `Copy` and handing one over allocates nothing.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Departure {
    /// The trip's index: what [`Pool::complete`](crate::pool::Pool::complete) retires. Zero
    /// for a submission its own caller dispatched, which has no trip unless something comes to
    /// ride it; `complete` ends that one by its leader.
    pub trip: u16,
    /// The slot it holds, `1..=slots`: which connection or worker, say, performs it. Nothing
    /// else holds the slot until the trip is completed.
    pub slot: u16,
    /// The request that leads it, and the first of its members.
    pub leader: u16,
    /// The last request aboard when it departed. The members are the leader, then each one
    /// that joined after it, to here. A rider that joins in flight joins after this one and is
    /// not among them: it reads the leader's answer, in the leader's cell.
    pub last: u16,
    /// The exclusive job. It holds the fence until completed.
    pub exclusive: bool,
    /// Admitted past a raised fence, in a passing slot.
    pub passing: bool,
}

/// What a pass did, and when the scheduler next has something timed to do: a batch hold
/// expiring, deferred work running out of patience, a fence running out of patience. A
/// driver sleeps until `next` or the next ring, whichever comes first.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Passed {
    /// How many trips departed.
    pub departed: usize,
    /// When to pass again even if nothing rings.
    pub next: Option<Instant>,
}

/// Where a pass gets the time. The core reads no clock of its own: a driver hands one to
/// [`Scheduler::pass`]. An [`Instant`] is a clock stopped there. A function, such as
/// `Instant::now`, is read at most once a pass, and only if the pass has something timed to
/// decide: a ride window, a batch hold, deferred work's patience, or the fence's. Unkeyed,
/// undeferred, unheld work, and an idle pass, read nothing.
///
/// Those two are the only clocks: the trait is sealed, so it names what `pass` accepts and
/// adds nothing anyone implements.
pub trait Clock: sealed::Sealed {
    /// The time, for the pass that asks.
    fn now(&mut self) -> Instant;
}

mod sealed {
    use std::time::Instant;

    pub trait Sealed {}

    impl Sealed for Instant {}

    impl<F: FnMut() -> Instant> Sealed for F {}
}

impl Clock for Instant {
    #[inline]
    fn now(&mut self) -> Instant {
        *self
    }
}

impl<F: FnMut() -> Instant> Clock for F {
    #[inline]
    fn now(&mut self) -> Instant {
        self()
    }
}

/// A clock for tests, stopped: every reading is the same, a day after the first, which is
/// later than the beginning of any pool a run of the tests makes. Handed to a pool and passed
/// by, it keeps what a test decides from turning on how long the machine took over it. A
/// millisecond's ride window is otherwise missed by a test the system takes off its processor
/// between two lines, and always under Miri, whose clock moves with the code it runs. A test
/// that wants time to have passed adds to it.
#[cfg(test)]
pub(crate) fn still() -> Instant {
    static AT: std::sync::OnceLock<Instant> = std::sync::OnceLock::new();
    *AT.get_or_init(|| Instant::now() + std::time::Duration::from_secs(86_400))
}

/// The time a pass decides by: read from its clock the first time a decision needs it, and
/// the same for the rest of the pass.
struct Now<'c> {
    clock: &'c mut dyn Clock,
    at: Option<Instant>,
    /// `at` in nanoseconds since the pool began, once asked for.
    nanos: Option<u64>,
}

impl<'c> Now<'c> {
    fn new(clock: &'c mut dyn Clock) -> Now<'c> {
        Now {
            clock,
            at: None,
            nanos: None,
        }
    }

    #[inline]
    fn get(&mut self) -> Instant {
        match self.at {
            Some(at) => at,
            None => *self.at.insert(self.clock.now()),
        }
    }

    /// Nanoseconds since the pool began.
    #[inline]
    fn nanos<P, A>(&mut self, shared: &Shared<P, A>) -> u64 {
        match self.nanos {
            Some(nanos) => nanos,
            None => {
                let nanos = shared.nanos(self.get());
                *self.nanos.insert(nanos)
            }
        }
    }
}

/// What the scheduler knows about a trip that nobody else needs to. Its members are the
/// leader, then each one linked from the one before, in its node, to `last`.
struct Standing {
    key: u64,
    cap: u16,
    /// The most the trip may weigh: the least any member asked for.
    weight_cap: u16,
    leader: u16,
    /// The latest to join, whose node the next to join is linked from.
    last: u16,
    urgency: Urgency,
    /// When the pass that seated the leader read its clock, in nanoseconds since the pool
    /// began, for a trip that something counts time from: deferred work, whose patience runs
    /// from here, and a batch while the policy holds batches, whose hold does. A trip that
    /// becomes deferred later is stamped then. `None` for any other trip, which is seated with
    /// no clock read and is never asked.
    since: Option<u64>,
    departed: Option<Instant>,
    exclusive: bool,
    /// The leader's caller runs the trip: its departure is granted to it, not dispatched.
    leased: bool,
    /// The departure as it was sent, for a trip that is re-led or ended after its leader went
    /// away.
    sent: Option<Departure>,
}

/// What came of trying to send a trip.
enum Attempt {
    /// It departed: hand it over, to its leader's caller if `leased`.
    Sent(Departure, bool),
    /// It cannot take a slot now, and waits.
    Blocked,
    /// Opportunistic work with no room: turn it away.
    TurnAway,
}

impl Standing {
    /// The trip moves up to `urgency`, from below it. Work that becomes deferred, as only
    /// opportunistic work can, counts its patience from here, unless it was timed already.
    fn move_up<P, A>(&mut self, urgency: Urgency, now: &mut Now<'_>, shared: &Shared<P, A>) {
        debug_assert!(urgency > self.urgency, "a trip only moves up");
        self.urgency = urgency;
        if urgency == Urgency::Deferred && self.since.is_none() {
            self.since = Some(now.nanos(shared));
        }
    }
}

/// Owned by the one scheduler thread. Drive it with [`Scheduler::pass`], and between passes
/// [`Scheduler::park`] says whether it may sleep. [`driver`](crate::driver) has that loop
/// ready made, for a thread and for a tokio task.
pub struct Scheduler<P, A> {
    shared: Arc<Shared<P, A>>,
    policy: Policy,
    consumer: Consumer,
    retired: Taker,
    /// The open trip for each key, if any.
    open: Keys,
    /// By trip index.
    trips: Vec<Option<Standing>>,
    /// Trips waiting for a slot, by urgency, in order, each with room for every trip from the
    /// start. Entries may be stale; see `depart`.
    waiting: [VecDeque<u16>; 4],
    /// Where `depart` parks what it keeps while it scans a queue. Empty between passes, and
    /// keeps its buffer.
    scratch: VecDeque<u16>,
    /// The exclusive trip that has raised the fence, and when it did, until it is retired.
    exclusive: Option<(u16, Instant)>,
    /// By request index: was the explicit ride there refused for anything but a cancel? A ride
    /// of one that was is refused too; see `follow`. Written as `seat_ride` decides each ride.
    refused: Vec<bool>,
    /// Rides put off while what they ride is seated first, the last put off the first seated;
    /// see `seat`. Empty between seats, with room for every request from the start.
    first: Vec<u16>,
    /// By urgency: the most a pass takes from that ring, its capacity. See `admit`.
    shares: [usize; 4],
    /// The ranks this scheduler has marked queued in the ledger, which it alone moves.
    queued: u8,
    /// The limits and `may_take` last published for leases, to see the policy change, and
    /// whether the policy lets riders join in flight, for direct departures.
    published: ([Limit; 4], fn(crate::profile::Profile) -> bool, bool),
    /// By request index: the trip the scheduler gave the direct departure that request leads,
    /// when it adopted it, or zero; see `adopt`. Whoever ends the departure names the request.
    adopted: Vec<u16>,
}

impl<P, A> Scheduler<P, A> {
    pub(crate) fn new(
        shared: Arc<Shared<P, A>>,
        policy: Policy,
        consumer: Consumer,
        retired: Taker,
    ) -> Scheduler<P, A> {
        let capacity = shared.trips.capacity();
        let trips = (0..=capacity).map(|_| None).collect();
        let queue = || VecDeque::with_capacity(capacity as usize);
        let requests = usize::from(shared.requests.capacity());
        let refused = vec![false; requests + 1];
        let mut shares = [0; 4];
        for urgency in Urgency::ALL {
            shares[urgency.index()] = shared.queue.ring(urgency).capacity();
        }
        Scheduler {
            shared,
            consumer,
            retired,
            open: Keys::for_trips(capacity),
            trips,
            waiting: [(); 4].map(|()| queue()),
            scratch: queue(),
            exclusive: None,
            refused,
            first: Vec::with_capacity(requests),
            shares,
            queued: 0,
            published: (
                policy.every_limit(),
                policy.may_take,
                policy.rides_in_flight(),
            ),
            adopted: vec![0; requests + 1],
            policy,
        }
    }

    /// The policy the scheduler decides by.
    pub fn policy(&self) -> &Policy {
        &self.policy
    }

    /// The policy, to change between passes. The next pass decides by it, and stores its limits
    /// and `may_take` for [leases taken without the scheduler](crate::pool::Pool::lease), which
    /// go by the old ones until then.
    pub fn policy_mut(&mut self) -> &mut Policy {
        &mut self.policy
    }

    /// One pass: look, retire, admit, depart. `next` is the soonest moment something changes
    /// with no ring to say so: a batch hold expiring, deferred work running out of patience,
    /// an exclusive job running out of patience for the drain.
    ///
    /// The time comes from `clock`: an [`Instant`], or a function such as `Instant::now` that
    /// the pass reads only if it has something timed to decide; see [`Clock`].
    ///
    /// A pass is bounded. It takes at most a ring's capacity from each urgency's ring, which is
    /// all a ring can hold, so it sweeps everything that was waiting when it began, stale
    /// entries included, and only entries pushed while it runs can reach the bound: a flood
    /// of requests submitted and dropped as fast as the pass frees their indices. Then it
    /// leaves the rest for the next pass and rings the bell, so [`park`](Scheduler::park) says
    /// to pass again, and departures and the driver's turn to yield are not held up. And it
    /// retires what had ended when it came to that: a trip that ends later in the pass is the
    /// next pass's, which whoever ended it rings for.
    ///
    /// The clock, like `dispatch`, is the caller's code running inside the pass. If either
    /// panics, the pass unwinds part-way through, and what it had begun stays half done: a
    /// trip taken from its queue and not put back, say. No later pass repairs that.
    /// `Instant::now` does not panic.
    pub fn pass(&mut self, mut clock: impl Clock, dispatch: &mut dyn FnMut(Departure)) -> Passed {
        let mut now = Now::new(&mut clock);
        probe!(Pass);
        #[cfg(probe)]
        let did = {
            use crate::probe::{
                Event,
                local,
            };
            || local(Event::Retired) + local(Event::Admitted) + local(Event::Departed)
        };
        #[cfg(probe)]
        let before = did();
        self.shared.bell.looking();
        self.publish_terms();
        self.retire();
        self.admit(&mut now);
        let (departed, next) = self.depart(&mut now, dispatch);
        #[cfg(probe)]
        if did() == before {
            probe!(PassIdle);
        }
        Passed { departed, next }
    }

    /// After a pass that found nothing more to do: may the thread sleep? `true` if nothing has
    /// rung since the pass looked, and from then on the next ring calls what
    /// [`Pool::on_ring`](crate::pool::Pool::on_ring) set, once. `false` if something rang
    /// meanwhile: pass again. One `fetch_or`.
    pub fn park(&self) -> bool {
        self.shared.bell.park()
    }

    /// Has anything rung since the last pass looked? One load and no write, so a driver that
    /// spins before it parks can watch it without taking the bell's line from producers, and
    /// without telling them it sleeps: a ring while it spins costs the producer no wake.
    #[inline]
    pub(crate) fn rung(&self) -> bool {
        self.shared.bell.is_rung()
    }

    /// Ring the bell, as a producer does, with nobody to wake: for whoever passed in the
    /// driver's place and now wakes it, so that its park fails and it passes for itself.
    #[cfg(feature = "tokio")]
    pub(crate) fn ring(&self) {
        self.shared.bell.ring();
    }

    /// Could a pass ever name a time to pass again? Only if the policy times something: a
    /// batch hold, deferred work's patience, or the fence's, short enough to name a moment;
    /// a hold or a patience as long as `Duration::MAX` never runs out. A driver with no timer
    /// of its own may ask before it relies on not needing one.
    #[cfg(feature = "tokio")]
    pub(crate) fn times_anything(&self) -> bool {
        let policy = &self.policy;
        let ends = |duration: Duration| nanos(duration) != u64::MAX;
        (policy.batch_hold != Duration::ZERO && ends(policy.batch_hold))
            || ends(policy.patience)
            || policy.fence_patience != Duration::MAX
    }

    /// Trips waiting for a slot, stale entries included.
    pub fn waiting(&self) -> usize {
        self.waiting.iter().map(VecDeque::len).sum()
    }

    /// Room in the waiting queues and the scratch together, to see that a warm scheduler
    /// allocates nothing.
    #[cfg(test)]
    pub(crate) fn waiting_capacity(&self) -> usize {
        self.waiting.iter().map(VecDeque::capacity).sum::<usize>() + self.scratch.capacity()
    }

    /// Leases taken without the scheduler go by its limits and `may_take`: store them again if
    /// the policy has changed since. Two compares when it has not.
    ///
    /// A give-back decides whether to ring by the limits, read after the ledger word it moved;
    /// see `lease::wanted`. So once new limits are stored, the marks already in the ledger are
    /// marked again, one `fetch_or` that changes no bit: a give-back whose word comes after it
    /// reads the new limits, and one whose word came before is in the word this pass takes by.
    fn publish_terms(&mut self) {
        let (limits, may_take) = (self.policy.every_limit(), self.policy.may_take);
        let rides = self.policy.rides_in_flight();
        if limits != self.published.0
            || !core::ptr::fn_addr_eq(may_take, self.published.1)
            || rides != self.published.2
        {
            self.shared.terms.publish(limits, may_take);
            self.shared.terms.publish_rides(rides);
            self.published = (limits, may_take, rides);
            if self.queued != 0 {
                self.shared.ledger.queue(self.queued);
            }
        }
    }

    /// Trips completed by whoever ran them: finish the members, forget the trip, free its
    /// index.
    ///
    /// A trip is retired on its own side's word only: one a caller leads when the entry is
    /// marked [`LED`], as its leader's completion is, and one a runner was handed when it is
    /// not. An entry from the other side is a runner's `complete` of a departure it was never
    /// handed: a bug, but one safe code can write, and acting on it would finish members whose
    /// payloads their leader may hold lent, and free them under it. It is dropped.
    ///
    /// A pass takes the pile once, and what ends while it goes through that waits for the
    /// next pass, which whoever put it there rings for: a second look at the top is a second
    /// claim on the line every putter writes, and sixteen tasks submitting to four slots
    /// read 689 ns a request with it against 663 without. All but what the pass puts there
    /// itself, a lost trip it ends with nobody left to lead it: for that it takes the pile
    /// again, so a pass retires what it finds lost.
    fn retire(&mut self) {
        while self.retire_taken() {}
    }

    /// Take the pile and retire what is on it. Returns whether this ended a trip itself, and
    /// so put one there.
    fn retire_taken(&mut self) -> bool {
        self.retired.take();
        let mut ended = false;
        // Bare trip indices, with no serial: a trip's index cannot be claimed again before it
        // is popped here, since only the scheduler frees trip indices, and only after this.
        while let Some(entry) = self.retired.pop() {
            // A direct departure the scheduler adopted is named by its leader, since whoever
            // ends it was never told its trip.
            let direct = entry & DIRECT != 0;
            let trip = if direct {
                core::mem::take(&mut self.adopted[usize::from(entry as u16)])
            } else {
                entry as u16
            };
            if entry & LOST != 0 {
                ended |= self.relead(trip);
                continue;
            }
            let led = entry & LED != 0;
            let Some(done) = self.trips[trip as usize].take_if(|standing| standing.leased == led)
            else {
                continue;
            };
            probe!(Retired);
            if direct {
                // What a runner's or a leader's completion does for a trip it can name: the
                // trip closed and over, and its slot and its weight back.
                let word = self.shared.trips.get(trip);
                word.close();
                let weight = word.finish().weight();
                let sent = done.sent.expect("adopted as it flew");
                self.shared.slots.release(sent.slot);
                self.shared.ledger.release(weight);
            }
            each_member(&self.shared, done.leader, done.last, |member| {
                finish(&self.shared, member);
            });
            if done.exclusive {
                self.exclusive = None;
            }
            if done.key != 0 && self.open.remove(done.key, trip) {
                self.shared.flights.unhold(done.key);
            }
            self.shared.trips.release(trip);
        }
        ended
    }

    /// Give the direct departure the request at `leader` leads a trip of the scheduler's own,
    /// as it stands, departed on its slot with its leader aboard, so that a request may join
    /// it or ride it, and so that it is retired as any trip is. Returns the trip.
    ///
    /// For a leader that a hold on a key's [slot](crate::flights) has just shown: the hold
    /// adopted it, in one instruction, and this is the scheduler making good on that. The
    /// departure stands until the scheduler ends it: whoever runs it can no longer end it
    /// alone, and pushes its end here; so the request's fields are its own, and its lease word
    /// keeps its slot. Its key may not be the one the hold asked after, two keys in one slot,
    /// and it is adopted all the same, and is none the worse for it.
    ///
    /// Its key is named in the scheduler's own table, with the hold on the key's slot that
    /// every key there has, and its leader's bits leave the slot: the scheduler has it now.
    #[cold]
    #[inline(never)]
    fn adopt(&mut self, leader: u16) -> u16 {
        probe!(Adopted);
        let shared = &self.shared;
        let node = shared.requests.get(leader);
        // Every trip has a leader, and no request leads two, so there is one for this leader.
        let trip = shared.trips.claim().expect("a trip for every leader");
        let (slot, runner) = node.lease().standing();
        let (key, weight) = (node.key(), node.weight());
        // The request leads trip zero; now it leads this one. A promotion or a cancel may
        // move the word meanwhile, each once.
        let mut word = node.word().load();
        let profile = loop {
            let seated = Request::try_new(word.profile(), word.history(), word.role(), trip)
                .expect("a seat on a trip");
            match node.word().compare_exchange(word, seated) {
                Ok(_) => break word.profile(),
                Err(now) => word = now,
            }
        };
        let open = if key != 0 {
            profile.sharing()
        } else {
            Sharing::Singular
        };
        shared.trips.get(trip).reset(Trip::new(open, weight));
        shared.trips.get(trip).depart(slot);
        shared.heads[usize::from(trip)].store(leader, core::sync::atomic::Ordering::Relaxed);
        // When it went, if a rider may ask: its caller's note. Otherwise the pool's epoch, as
        // an unkeyed trip is stamped.
        let departed = if open != Sharing::Singular {
            let nanos =
                shared.departed[usize::from(leader)].load(core::sync::atomic::Ordering::Relaxed);
            shared.at(nanos).unwrap_or(shared.epoch)
        } else {
            shared.epoch
        };
        let departure = Departure {
            trip,
            slot,
            leader,
            last: leader,
            exclusive: false,
            passing: false,
        };
        self.trips[usize::from(trip)] = Some(Standing {
            key,
            cap: node.batch_max(),
            weight_cap: node.weight_max(),
            leader,
            last: leader,
            urgency: profile.urgency(),
            since: None,
            departed: Some(departed),
            exclusive: false,
            leased: !runner,
            sent: Some(departure),
        });
        self.adopted[usize::from(leader)] = trip;
        if open != Sharing::Singular {
            if self.open.get(key).is_none() {
                shared.flights.hold(key);
            }
            let named = self.open.insert(key, trip);
            debug_assert!(named, "a slot for every trip");
            shared.flights.leave(key);
        }
        trip
    }

    /// For a ride of the request at `owner`, which is seated on no trip: the trip of the
    /// direct departure it leads, adopted here if it still flies, or `None` if its end came
    /// first. Work that shares nothing, so its lease word arbitrates; a ticket holds the
    /// request, so the index is still its own.
    #[cold]
    #[inline(never)]
    fn adopt_ridden(&mut self, owner: u16) -> Option<u16> {
        self.shared
            .requests
            .get(owner)
            .lease()
            .adopt()
            .then(|| self.adopt(owner))
    }

    /// The caller leading `trip` went away before finishing it. If the policy re-leads the
    /// leader's profile, grant the trip, slot and all, to the next member aboard whose caller
    /// runs its own work and has not gone: one swap on its lease word, which a member giving up
    /// at that instant finds, and loses the trip again. Otherwise, or with nobody to lead it,
    /// complete it, so its members read what the leader left them, and the slot comes back.
    /// Returns whether it completed it.
    fn relead(&mut self, trip: u16) -> bool {
        let Some(standing) = self.trips[trip as usize].as_ref() else {
            return false;
        };
        let Some(mut departure) = standing.sent else {
            return false;
        };
        let (head, last) = (standing.leader, standing.last);
        // Riders that joined in flight are aboard too.
        departure.last = last;
        let shared = &self.shared;
        let profile = shared.requests.get(head).word().load().profile();
        if (self.policy.on_lost)(profile) == crate::policy::Lost::Relead {
            let mut member = head;
            loop {
                let node = shared.requests.get(member);
                // Read before the grant: a member that takes it and finishes may free the link.
                let next = node.next();
                if offer(node, &departure) {
                    probe!(WakeGrant);
                    node.wake();
                    return false;
                }
                if member == last {
                    break;
                }
                member = next;
            }
        }
        complete(shared, &departure, Ringer::Waits);
        true
    }

    /// Requests callers have pushed: seat each on a trip, or act on its promotion, the most
    /// urgent ring first. Each ring gives a pass at most its share, its capacity: as many as
    /// it can hold, so whatever it held when the pass began, stale entries included, is swept
    /// every pass, whatever the rings above it hold. That is what the rings' sizing asks (see
    /// [`queue`](crate::queue)): a share any smaller lets stale entries pile up in a lower
    /// ring, behind live ones that keep using the share above it, until a push finds it full.
    /// Past a share there can only be entries pushed during this pass, a flood refilling the
    /// ring as fast as the pass empties it. Those wait for the next pass, and the bell makes
    /// sure there is one: their producers ring after this pass looked, and so does this.
    fn admit(&mut self, now: &mut Now<'_>) {
        let mut left = self.shares;
        // An entry popped to see whether a lease was all there was to seat, which waits its
        // turn behind that lease.
        let mut behind = None;
        // Whether the lease that waits alone has been looked for: once a pass, when the rings
        // have no more to give it.
        let mut looked = false;
        loop {
            let mut alone = false;
            let next = behind.take().or_else(|| pop(&mut self.consumer, &mut left));
            let (urgency, entry) = match next {
                Some(next) => next,
                None if looked => break,
                None => {
                    looked = true;
                    let Some(waiter) = adopt_alone(&self.shared) else {
                        break;
                    };
                    alone = true;
                    waiter
                }
            };
            if self.sole(urgency, entry) && self.settle_sole(urgency, entry, &mut left, &mut behind)
            {
                // It has its slot, or waits alone where this pass would only find it again;
                // and there was nothing else to seat. What is pushed from here rings.
                break;
            }
            self.admit_one(urgency, entry, now);
            if alone {
                self.put_first(urgency, entry.index);
            }
        }
        if Urgency::ALL
            .into_iter()
            .any(|urgency| left[urgency.index()] == 0 && self.consumer.peek_from(urgency).is_some())
        {
            self.shared.ring();
        }
    }

    /// The lease at `index` waited alone, and has just been seated at `urgency`: its trip
    /// goes to the front of that rank. A waiter writes itself in only while the scheduler
    /// sleeps with nothing rung, no rank marked and no fence up (see
    /// [`lease`](crate::lease)), so nothing the rings have held since, and nothing left
    /// waiting at any rank, came before it: whatever stands in its rank's queue was pushed
    /// as it came or after, or is a batch held back to grow, which anything may pass. And
    /// every pass takes the waiter, so nothing is seated in a pass before the one that
    /// seats it.
    fn put_first(&mut self, urgency: Urgency, index: u16) {
        let queue = &mut self.waiting[urgency.index()];
        if let Some(&trip) = queue.back()
            && self.trips[trip as usize]
                .as_ref()
                .is_some_and(|standing| standing.leader == index)
        {
            queue.pop_back();
            queue.push_front(trip);
        }
    }

    /// Does nothing wait for a slot, no exclusive job hold the fence, and no rank stand marked
    /// queued for leases? Then a pass has nothing to send, nothing timed, and no mark to clear.
    #[inline]
    fn quiet(&self) -> bool {
        self.exclusive.is_none() && self.queued == 0 && self.waiting.iter().all(VecDeque::is_empty)
    }

    /// Is the request `entry` names, popped or adopted at `urgency`, a lease that would be the
    /// only thing waiting, and one the scheduler would simply hold until a slot came:
    /// interactive or critical, under a driver? Then it is not seated out of hand; see
    /// `settle_sole`. One load says no for anything that is not a lease, which is nearly
    /// everything a pass pops. The entry may be stale, and the rest is asked of the request
    /// itself there.
    #[inline]
    fn sole(&self, urgency: Urgency, entry: Entry) -> bool {
        self.shared.requests.get(entry.index).lease().bare()
            && urgency >= Urgency::Interactive
            && self.quiet()
            && self.shared.clock.get().is_some()
    }

    /// A lease that is the only thing waiting is not seated: it leads no trip anybody joins,
    /// and with nothing to order it against, a trip would only be something to retire. It is
    /// handed a slot now, bare, if the pool admits it, as the fast path would have taken one;
    /// and if there is none, it is left in the place for a waiter of one
    /// ([`lease`](crate::lease)), where whoever gives a slot back hands it that slot with no
    /// pass. Either way its lease, when it comes, is as one the fast path took, and gives
    /// its slot back, or on, without the scheduler. So a pool with one waiter at a time
    /// comes to rest there whatever went before, and the scheduler sleeps.
    ///
    /// Only if nothing else is to be seated in this pass: one more entry is popped to see,
    /// and waits in `behind` while the lease is seated first, in the order they came; and
    /// nobody may be waiting alone, who came before a lease that was pushed.
    ///
    /// `true` if the lease has its slot or waits alone. `false` if it is the scheduler's to
    /// seat after all: one of two; stale, cancelled, exclusive, or work the policy will not
    /// take; or not something a slot given back would serve, with the floor over it or more
    /// weight in flight than one holder leaving would clear, which the scheduler waits out as
    /// it always has; or a request that found the place taken, or a rank marked as it was
    /// left there.
    ///
    /// A slot may go back while this looks, and be gone again by the next look: whoever gave
    /// it back takes it again, since nothing is marked as waiting. A lease seated for that
    /// would wait on a trip with its rank marked, and the lease that came next would find
    /// the mark and be seated behind it. With two tasks for one slot that is every handover
    /// through the scheduler for as long as they both keep asking, and it was seen: three
    /// times in 1,340 runs of two tasks on two processors, each from one such look. So it
    /// judges by the word that refused its take, not by a later one, and when a slot goes
    /// back as the lease is left in the place, it tries again, [`LOOKS`] times before it
    /// seats the lease.
    #[inline(never)]
    fn settle_sole(
        &mut self,
        urgency: Urgency,
        entry: Entry,
        left: &mut [usize; 4],
        behind: &mut Option<(Urgency, Entry)>,
    ) -> bool {
        if behind.is_none() {
            *behind = pop(&mut self.consumer, left);
        }
        if behind.is_some() || self.shared.alone.waiter() != 0 {
            return false;
        }
        let node = self.shared.requests.get(entry.index);
        let Some((word, State::Waiting)) = node.state_for(entry.serial) else {
            return false;
        };
        let profile = word.profile();
        if word.history().cancelled()
            || profile.urgency() != urgency
            || matches!(profile.effect(), Effect::Exclusive)
            || !self.policy.may_take(profile)
            || !node.lease().bare()
        {
            return false;
        }
        let weight = node.weight();
        let limit = self.policy.limit(urgency);
        for _ in 0..LOOKS {
            let refused = match self.shared.ledger.take(urgency, weight, limit) {
                Ok(_) => {
                    if let Some(slot) = self.shared.slots.claim() {
                        if !hand_slot(&self.shared, entry.index, slot) {
                            // Its caller gave up first, and it is finished: the slot goes back.
                            self.shared.slots.release(slot);
                            self.shared.ledger.release(weight);
                        }
                        return true;
                    }
                    // Counted, but no index free at this instant: a releaser between its two
                    // moves.
                    self.shared.ledger.release(weight);
                    continue;
                }
                Err(refused) => refused,
            };
            // Would a slot given back serve it? By the pool that turned the take away.
            if refused.busy() == 0
                || refused.weight() < u32::from(weight)
                || !refused.released(weight).admits(urgency, limit)
            {
                return false;
            }
            match leave_alone(&self.shared, entry.index, urgency, weight, entry.serial) {
                Settled::Alone => return true,
                // A slot went back in between, and the lease is out of the place again.
                Settled::Room => {}
                Settled::Queue => return false,
            }
        }
        false
    }

    /// Seat one popped entry, act on its promotion, or skip it as stale.
    #[inline]
    fn admit_one(&mut self, urgency: Urgency, entry: Entry, now: &mut Now<'_>) {
        probe!(Admitted);
        let index = entry.index;
        let Some((word, state)) = self.shared.requests.get(index).state_for(entry.serial) else {
            // The entry outlived its request: the index belongs to someone else now, or is
            // free.
            return;
        };
        match state {
            State::Waiting => {
                if word.profile().urgency() > urgency {
                    // Promoted since: the higher ring has it.
                    return;
                }
                self.seat(index, word, now);
            }
            // A promotion of a request already on a trip: the trip moves up.
            State::Seated => self.raise(word.trip(), word.profile().urgency(), now),
            State::Refused | State::Done => {}
        }
    }

    /// Seat a waiting request: an explicit ride in `seat_ride`, anything else in
    /// `join_or_lead`.
    ///
    /// A ride can come round before what it rides, which then still waits. That request's own
    /// entry is still to come: the ride was promoted past it into a higher ring, or it was
    /// promoted itself, so the entry in its first ring is left to the ring above, and that
    /// promotion's push has not landed. Then the ride is put off, in `first`, and what it
    /// rides is seated now, as its entry would have seated it; and if that is a ride of
    /// something that waits too, it is put off in turn, and so on down. Each ride put off is
    /// seated on the way back up, the deepest first. So every ride finds what it rides seated
    /// or finished, as it does when the rings hand them over in the order they were taken, and
    /// none is refused for coming round early. The entries left behind find their requests
    /// seated or finished, and do what entries of such requests do: move a trip up, or
    /// nothing.
    ///
    /// Down and back in this one loop, so a chain costs no stack however long it is, and a
    /// caller can make one as long as the arena. Each request on it is held by the claim of
    /// the ride above it, so none is released meanwhile, and only the scheduler seats or
    /// refuses, so each still waits when its turn comes. How many are put off is counted
    /// here, so a request that puts nothing off, as nearly all do, looks at nothing more.
    fn seat(&mut self, mut index: u16, mut word: Request, now: &mut Now<'_>) {
        let mut put_off = 0_usize;
        loop {
            let target = self.shared.requests.get(index).leader();
            if target == 0 {
                self.join_or_lead(index, word, now);
            } else if !self.seat_ride(index, word, target, now) {
                // What it rides still waits: that first, then back to this.
                self.first.push(index);
                put_off += 1;
                index = target;
                word = self.shared.requests.get(index).word().load();
                continue;
            }
            if put_off == 0 {
                return;
            }
            put_off -= 1;
            index = self.first.pop().expect("as many as were put off");
            word = self.shared.requests.get(index).word().load();
        }
    }

    /// Seat a waiting request that rides nothing: join an open trip for its key, or lead a
    /// new one. A cancelled request, or one the policy will not take, is refused. A new trip
    /// is stamped with the pass's time if anything will count from it: its patience, if it is
    /// deferred, or its hold, if it is a batch and the policy holds batches. Nothing else
    /// reads the clock here.
    fn join_or_lead(&mut self, index: u16, word: Request, now: &mut Now<'_>) {
        let profile = word.profile();
        let (key, weight, batch_max, weight_max, leased) = {
            let node = self.shared.requests.get(index);
            (
                node.key(),
                node.weight(),
                node.batch_max(),
                node.weight_max(),
                node.lease().leased(),
            )
        };
        if word.history().cancelled() || !self.policy.may_take(profile) {
            refuse(&self.shared, index);
            return;
        }
        let open = if key != 0 {
            profile.sharing()
        } else {
            Sharing::Singular
        };
        // Does this call hold the key's slot, for an entry in `open` it has yet to make?
        let mut held = false;
        if open != Sharing::Singular {
            if let Some(trip) = self.open.get(key) {
                if self.join(trip, index, word, now) {
                    return;
                }
            } else {
                // No trip of the scheduler's is open for the key. Hold its slot: no caller
                // forms a departure for the key from here, and the word that comes back names
                // the one in flight, if any, to adopt and join.
                held = true;
                let leader = self.shared.flights.hold(key);
                if leader != 0 {
                    // The hold adopted it, whatever its key.
                    let trip = self.adopt(leader);
                    if self.open.get(key) == Some(trip) && self.join(trip, index, word, now) {
                        // The adopted trip's entry has a hold of its own.
                        self.shared.flights.unhold(key);
                        return;
                    }
                }
            }
        }
        let Some(trip) = self.shared.trips.claim() else {
            if held {
                self.shared.flights.unhold(key);
            }
            refuse(&self.shared, index);
            return;
        };
        self.shared.trips.get(trip).reset(Trip::new(open, weight));
        if !seat_word(&self.shared, index, word, Role::Leader, trip) {
            if held {
                self.shared.flights.unhold(key);
            }
            self.shared.trips.release(trip);
            refuse(&self.shared, index);
            return;
        }
        let timed = profile.urgency() == Urgency::Deferred
            || (self.policy.batch_hold != Duration::ZERO && open.needs().batch());
        self.trips[trip as usize] = Some(Standing {
            key,
            cap: batch_max,
            weight_cap: weight_max,
            leader: index,
            last: index,
            urgency: profile.urgency(),
            since: timed.then(|| now.nanos(&self.shared)),
            departed: None,
            exclusive: matches!(profile.effect(), Effect::Exclusive),
            leased,
            sent: None,
        });
        if open != Sharing::Singular {
            // Keyed, or it would be singular; and the table has room for every trip's key.
            // One hold on the key's slot for each key named here: this call's, unless an
            // adopted trip this request could not join left the key named already.
            if held && self.open.get(key).is_some() {
                self.shared.flights.unhold(key);
            }
            let named = self.open.insert(key, trip);
            debug_assert!(named, "a slot for every trip");
        }
        self.waiting[profile.urgency().index()].push_back(trip);
    }

    /// Join `index` to `trip` if the trip admits its kind of sharing. `true` if it did.
    fn join(&mut self, trip: u16, index: u16, word: Request, now: &mut Now<'_>) -> bool {
        let Some(standing) = self.trips[trip as usize].as_ref() else {
            return false;
        };
        let (cap, departed, urgency) = (standing.cap, standing.departed, standing.urgency);
        let node = self.shared.requests.get(index);
        let profile = word.profile();
        let wants = profile.sharing().needs();
        let cap = cap.min(node.batch_max());
        let weight_cap = standing.weight_cap.min(node.weight_max());
        for kind in [Grant::Ride, Grant::Batch] {
            // A rider adds no weight: no work is done for it. So a trip weighs what its
            // leader and its batch do, which is settled when it departs, and the weight its
            // completion gives back is the weight its departure took.
            let (weight, most) = if kind == Grant::Batch {
                (node.weight(), weight_cap)
            } else {
                (0, u16::MAX)
            };
            if !wants.covers(kind) {
                continue;
            }
            if let Some(at) = departed
                && (kind != Grant::Ride
                    || now.get().duration_since(at) > self.policy.ride_window(profile.urgency()))
            {
                continue;
            }
            // One load turns away what the trip would turn away anyway, a kind it is not open
            // to, no room left or too much weight, so only a runner closing it this instant
            // costs a seat and an unseat.
            let seen = self.shared.trips.get(trip).load();
            if !(seen.admits(kind, cap) && seen.bears(weight, most)) {
                continue;
            }
            let role = if kind == Grant::Ride {
                Role::Rider
            } else {
                Role::Member
            };
            // The seat comes before the ticket, so a cancel that lands here touches nothing
            // on the trip: every ticket on a trip word belongs to a member in its list.
            if !seat_word(&self.shared, index, word, role, trip) {
                refuse(&self.shared, index);
                return true;
            }
            if self
                .shared
                .trips
                .get(trip)
                .join(kind, cap, weight, most)
                .is_err()
            {
                // Turned away: the trip is full, closed by the member that filled it, or a
                // runner finished it this instant. The scheduler is the one actor on tickets,
                // so nothing else can. One `fetch_and` takes the seat back, and the next
                // kind, or a new trip, takes the request.
                node.word().unseat();
                continue;
            }
            let standing = self.trips[trip as usize].as_mut().expect("checked above");
            if role == Role::Rider {
                // One more reader of the leader's cell, and whose it is. The leader is not
                // finished while its trip stands, so it cannot be released under this add.
                // SAFETY: for this index's one claim through its leader, which it has not had:
                // a keyed request reads its own cell until now.
                unsafe {
                    self.shared
                        .requests
                        .get(standing.leader)
                        .readers()
                        .add_unchecked()
                };
                node.set_leader(standing.leader);
            }
            standing.cap = cap;
            if kind == Grant::Batch {
                standing.weight_cap = weight_cap;
            }
            self.shared.requests.get(standing.last).set_next(index);
            standing.last = index;
            if departed.is_none() && profile.urgency() > urgency {
                standing.move_up(profile.urgency(), now, &self.shared);
                self.waiting[profile.urgency().index()].push_back(trip);
            }
            return true;
        }
        false
    }

    /// Seat an explicit ride of `target`, whose cell it already reads. First the ride is
    /// followed to the cell `target` reads, if that is another's; see `follow`. Then it goes by
    /// the request whose cell it reads now. If that request is seated, its trip stands: the
    /// ride joins it as a rider, with no ticket on the trip word, no weight and no window, to
    /// be finished with it, and moves it up to its own urgency if that is higher, as a rider
    /// by key does. If it is done, its answer is in the cell already: the ride is seated on
    /// the trip it took, long since retired, and finished at once, so it reads done. If it
    /// was refused, it has no answer to read, and the ride is refused, as it is for a cancel
    /// and by the policy. A refusal for anything but a cancel is marked in `refused`, for a
    /// ride of this one: one plain store per ride, and no atomic.
    ///
    /// And if `target` still waits, nothing is decided and nothing moves: `false`, for `seat`
    /// to seat `target` first and come back. `true` once the ride is decided.
    fn seat_ride(&mut self, index: u16, word: Request, target: u16, now: &mut Now<'_>) -> bool {
        let shared = &self.shared;
        let (seat, state) = follow(shared, index, target, self.refused[usize::from(target)]);
        if state == State::Waiting {
            return false;
        }
        let cancelled = word.history().cancelled();
        // A request with an answer of its own is on a trip: seated or done, never refused.
        let refused =
            !cancelled && (!self.policy.may_take(word.profile()) || !seat.role().own_answer());
        self.refused[usize::from(index)] = refused;
        // A waiting ride's word is the scheduler's to seat, so the seat fails for a cancel
        // only, which marks nothing.
        if cancelled || refused || !seat_word(shared, index, word, Role::Rider, seat.trip()) {
            refuse(shared, index);
        } else if state == State::Done {
            finish(shared, index);
        } else {
            // Seated on trip zero is a direct departure, which has no trip until something
            // comes to ride it: this does. If its end came first, its answer is in its cell
            // already, put before the completion that ended it, and the ride reads it as the
            // ride of a finished request does.
            let trip = match seat.trip() {
                0 => {
                    let owner = shared.requests.get(index).leader();
                    match self.adopt_ridden(owner) {
                        Some(trip) => trip,
                        None => {
                            finish(&self.shared, index);
                            return true;
                        }
                    }
                }
                trip => trip,
            };
            let shared = &self.shared;
            let standing = self.trips[trip as usize]
                .as_mut()
                .expect("a seated request's trip stands");
            shared.requests.get(standing.last).set_next(index);
            standing.last = index;
            // A ride queues at the urgency of what it rides, so it is above its trip only if
            // it was promoted since, and that promotion's entry found it waiting and did
            // nothing.
            let urgency = word.profile().urgency();
            if standing.departed.is_none() && urgency > standing.urgency {
                standing.move_up(urgency, now, shared);
                self.waiting[urgency.index()].push_back(trip);
            }
        }
        true
    }

    /// A member of `trip` was promoted to `urgency`: the trip moves up if it is still waiting.
    fn raise(&mut self, trip: u16, urgency: Urgency, now: &mut Now<'_>) {
        if let Some(standing) = self.trips[trip as usize].as_mut()
            && standing.departed.is_none()
            && urgency > standing.urgency
        {
            standing.move_up(urgency, now, &self.shared);
            self.waiting[urgency.index()].push_back(trip);
        }
    }

    /// Give waiting trips slots, most urgent first, deferred first when it has waited long
    /// enough. Each queue is scanned in order: stale entries go as they are met, a batch held
    /// back to grow is passed over, and the scan stops at the first trip that cannot take a
    /// slot. The scan pops the front and puts back what it keeps, so nothing is removed from
    /// the middle and a warm scheduler allocates nothing. Returns how many departed, and when
    /// to look again if nothing rings.
    fn depart(
        &mut self,
        now: &mut Now<'_>,
        dispatch: &mut dyn FnMut(Departure),
    ) -> (usize, Option<Instant>) {
        if self.quiet() {
            // Nothing to send, nothing timed, and no mark to clear.
            return (0, None);
        }
        let mut departed = 0;
        let mut next = None;
        departed += self.drive_exclusive(now, dispatch, &mut next);
        let mut fenced = self.shared.ledger.load().fence() != Fence::Open;
        let patience = nanos(self.policy.patience);
        let overdue = self
            .oldest_deferred()
            .is_some_and(|since| now.nanos(&self.shared) >= since.saturating_add(patience));
        let order = if overdue {
            [
                Urgency::Critical,
                Urgency::Deferred,
                Urgency::Interactive,
                Urgency::Opportunistic,
            ]
        } else {
            [
                Urgency::Critical,
                Urgency::Interactive,
                Urgency::Deferred,
                Urgency::Opportunistic,
            ]
        };
        let hold = nanos(self.policy.batch_hold);
        // The ranks left with a trip waiting for a slot, to mark queued in the ledger.
        let mut blocked = 0;
        for urgency in order {
            let queue = urgency.index();
            // An overdue deferred trip goes before interactive work; see `ranks`.
            let overdue_here = overdue && urgency == Urgency::Deferred;
            // What stays, a batch held back or the first trip that cannot go, is parked in
            // the scratch and put back in front of the rest at the end, in order.
            while let Some(trip) = self.waiting[queue].pop_front() {
                let Some(standing) = self.live(trip, urgency) else {
                    continue;
                };
                let (exclusive, since) = (standing.exclusive, standing.since);
                let room = (standing.cap, standing.weight_cap);
                if exclusive {
                    if self.exclusive.is_some() || fenced {
                        let ranks = self.ranks(urgency, overdue_here);
                        blocked |= ranks;
                        self.mark(ranks);
                        self.scratch.push_back(trip);
                        break;
                    }
                    self.exclusive = Some((trip, now.get()));
                    fenced = true;
                    self.shared.ledger.raise();
                    departed += self.drive_exclusive(now, dispatch, &mut next);
                    continue;
                }
                if let Some(expiry) = self.held_until(trip, room, since, hold, now) {
                    // Held back to let the batch grow; the queue behind it is not.
                    sooner(&mut next, self.shared.at(expiry));
                    self.scratch.push_back(trip);
                    continue;
                }
                let mut attempt = self.attempt(trip, urgency, fenced, now);
                let mut ranks = queued_bit(urgency);
                let again = match attempt {
                    // Marked just now. A release before the mark is in the ledger already, and
                    // one after it rings if the slot could serve this trip; look once more, for
                    // the first kind.
                    Attempt::Blocked => {
                        ranks = self.ranks(urgency, overdue_here);
                        self.mark(ranks)
                    }
                    // Opportunistic work found no room. A lease taken without the scheduler adds
                    // before it looks and undoes what it should not have taken, so the count may
                    // have been one over for that moment: look once more before turning the
                    // work away. A lessee stopped between its add and its undo for longer still
                    // turns it away.
                    Attempt::TurnAway => true,
                    Attempt::Sent(..) => false,
                };
                if again {
                    attempt = self.attempt(trip, urgency, fenced, now);
                }
                match attempt {
                    Attempt::Sent(departure, leased) => {
                        hand_over(&self.shared, departure, leased, dispatch);
                        departed += 1;
                    }
                    Attempt::TurnAway => self.turn_away(trip),
                    Attempt::Blocked => {
                        blocked |= ranks;
                        self.scratch.push_back(trip);
                        self.ring_if_room(urgency, fenced);
                        break;
                    }
                }
            }
            while let Some(trip) = self.scratch.pop_back() {
                self.waiting[queue].push_front(trip);
            }
        }
        // Ranks marked before and with nothing waiting at them now: clear them, so leases at
        // those ranks may go again, and releases stop ringing for them.
        let stale = self.queued & !blocked;
        if stale != 0 {
            self.shared.ledger.dequeue(stale);
            self.queued &= !stale;
        }
        // Deferred work still waiting after all that: when its patience runs out is timed.
        if let Some(since) = self.oldest_deferred() {
            let deadline = since.saturating_add(patience);
            if now.nanos(&self.shared) < deadline {
                sooner(&mut next, self.shared.at(deadline));
            }
        }
        (departed, next)
    }

    /// The trip, if it still waits in `urgency`'s queue. An entry is stale, and `None`, once its
    /// trip is gone, has departed, or has moved up to a higher queue.
    fn live(&self, trip: u16, urgency: Urgency) -> Option<&Standing> {
        self.trips[trip as usize]
            .as_ref()
            .filter(|standing| standing.departed.is_none() && standing.urgency == urgency)
    }

    /// When the hold on `trip` is up, if it is a batch still held back to grow: one with room,
    /// for another member under its cap and for more weight under its weight cap, stamped as it
    /// was seated, whose hold has not run out. A batch seated while the policy held none was
    /// not stamped, and is not held.
    fn held_until(
        &self,
        trip: u16,
        (cap, weight_cap): (u16, u16),
        since: Option<u64>,
        hold: u64,
        now: &mut Now<'_>,
    ) -> Option<u64> {
        if hold == 0 {
            return None;
        }
        let expiry = since?.saturating_add(hold);
        let word = self.shared.trips.get(trip).load();
        (word.open().needs().batch()
            && word.cohort(cap) < cap
            && word.weight() < weight_cap
            && now.nanos(&self.shared) < expiry)
            .then_some(expiry)
    }

    /// Send the exclusive trip that holds the fence, if it has not departed, once the
    /// ordinary count has drained or the policy's patience for the drain has run out, in
    /// which case it goes beside the stragglers. Returns how many departed, and notes the
    /// patience deadline in `next` while it waits.
    fn drive_exclusive(
        &mut self,
        now: &mut Now<'_>,
        dispatch: &mut dyn FnMut(Departure),
        next: &mut Option<Instant>,
    ) -> usize {
        let Some((trip, raised)) = self.exclusive else {
            return 0;
        };
        if self.trips[trip as usize]
            .as_ref()
            .is_none_or(|standing| standing.departed.is_some())
        {
            return 0;
        }
        let ledger = self.shared.ledger.load();
        if ledger.fence() == Fence::Raised
            && ledger.busy() != 0
            && now.get().saturating_duration_since(raised) < self.policy.fence_patience
        {
            sooner(next, raised.checked_add(self.policy.fence_patience));
            return 0;
        }
        // Drained, out of patience, or held already and short of a slot index last time.
        self.shared.ledger.hold();
        match self.send(trip, now, true, false) {
            Some((departure, leased)) => {
                hand_over(&self.shared, departure, leased, dispatch);
                1
            }
            None => 0,
        }
    }

    /// The ranks a trip waiting at `urgency` marks queued: its own, which a give-back that could
    /// let its take through rings for, and holds back leases at that rank and below. An
    /// `overdue` deferred trip goes before interactive work, so it marks the interactive rank
    /// too, holding back interactive leases as well, but only while it is next in line: while one
    /// slot given back would let its take through, at the weight in flight as it stands, since
    /// what a give-back will weigh is not known ahead. Otherwise the slot an interactive lease
    /// takes is one it could not use, as when deferred work's share is full of deferred work,
    /// and sending interactive leases through the scheduler would cost them two hops each for
    /// no change in order: the scheduler admits interactive trips past a deferred trip it
    /// cannot send. One load, for an overdue deferred trip only.
    fn ranks(&self, urgency: Urgency, overdue: bool) -> u8 {
        let own = queued_bit(urgency);
        if !overdue {
            return own;
        }
        let word = self.shared.ledger.load();
        let next_in_line =
            word.busy() > 0 && word.released(0).admits(urgency, self.policy.limit(urgency));
        if next_in_line {
            own | queued_bit(Urgency::Interactive)
        } else {
            own
        }
    }

    /// A trip at `urgency` is left waiting: if the ledger has room for it after all, ring the
    /// bell, so the driver passes again rather than sleeping. One load.
    ///
    /// The take adds before it looks closely and undoes what it should not have taken, as a
    /// lease does. A give-back that lands between the add and the undo counts the add, may find
    /// no room this rank could use, and not ring. The undo is then the release that leaves the
    /// room, and whoever undoes acts on it as a releaser would: a lessee rings, or queues and
    /// rings; the scheduler rings itself here. A give-back after the undo sees the mark and the
    /// room, and rings.
    fn ring_if_room(&self, urgency: Urgency, fenced: bool) {
        if !fenced
            && self
                .shared
                .ledger
                .load()
                .admits(urgency, self.policy.limit(urgency))
        {
            self.shared.bell.ring();
        }
    }

    /// Mark `ranks`, a mask of [`queued_bit`]s, queued in the ledger, those this scheduler has
    /// not marked already. `true` if this call marked any, and the caller looks once more for a
    /// release that came before.
    fn mark(&mut self, ranks: u8) -> bool {
        let new = ranks & !self.queued;
        if new == 0 {
            return false;
        }
        self.shared.ledger.queue(new);
        self.queued |= new;
        true
    }

    /// Try to send `trip`, waiting at `urgency`: take an ordinary slot, with the weight the
    /// trip has gathered, or a passing one past a raised fence if the policy lets the leader's
    /// profile past, then a slot index.
    fn attempt(&mut self, trip: u16, urgency: Urgency, fenced: bool, now: &mut Now<'_>) -> Attempt {
        let leader = self.trips[trip as usize]
            .as_ref()
            .expect("a waiting trip stands")
            .leader;
        let profile = self.shared.requests.get(leader).word().load().profile();
        // Settled: only this thread adds weight to a trip, and none once it departs.
        let weight = self.shared.trips.get(trip).load().weight();
        let taken: Result<bool, ()> = if fenced {
            if self.policy.passes_fence(profile) {
                self.shared
                    .ledger
                    .pass(self.policy.beside)
                    .map(|_| true)
                    .map_err(|_| ())
            } else {
                Err(())
            }
        } else {
            self.shared
                .ledger
                .take(urgency, weight, self.policy.limit(urgency))
                .map(|_| false)
                .map_err(|_| ())
        };
        match taken {
            Ok(passing) => match self.send(trip, now, false, passing) {
                Some((departure, leased)) => Attempt::Sent(departure, leased),
                None => {
                    // No slot index after all: give the count back and wait.
                    if passing {
                        self.shared.ledger.release_passing();
                    } else {
                        self.shared.ledger.release(weight);
                    }
                    Attempt::Blocked
                }
            },
            Err(()) if urgency == Urgency::Opportunistic && !fenced => Attempt::TurnAway,
            Err(()) => Attempt::Blocked,
        }
    }

    /// When the deferred trip at the front of its queue began to count its patience, in
    /// nanoseconds since the pool began, dropping stale entries ahead of it. Every deferred trip
    /// is stamped, as it is seated or as it becomes deferred, so `None` is an empty queue.
    fn oldest_deferred(&mut self) -> Option<u64> {
        let urgency = Urgency::Deferred;
        let queue = urgency.index();
        while let Some(&trip) = self.waiting[queue].front() {
            if let Some(standing) = self.live(trip, urgency) {
                debug_assert!(standing.since.is_some(), "deferred work is timed");
                return standing.since;
            }
            self.waiting[queue].pop_front();
        }
        None
    }

    /// Claim a slot index, depart the trip on it, and describe it for the runner.
    fn send(
        &mut self,
        trip: u16,
        now: &mut Now<'_>,
        exclusive: bool,
        passing: bool,
    ) -> Option<(Departure, bool)> {
        // When it went is read only for the ride window, which only a request joining by key
        // asks after: an unkeyed trip stamps the pool's epoch rather than read the clock. Read
        // before anything moves, so the trip word and the standing never disagree on whether
        // it departed, should the clock panic.
        let keyed = self.trips[trip as usize]
            .as_ref()
            .is_some_and(|standing| standing.key != 0);
        let departed = if keyed { now.get() } else { self.shared.epoch };
        let slot = self.shared.slots.claim()?;
        let Some(standing) = self.trips[trip as usize].as_mut() else {
            self.shared.slots.release(slot);
            return None;
        };
        self.shared.trips.get(trip).depart(slot);
        standing.departed = Some(departed);
        let departure = Departure {
            trip,
            slot,
            leader: standing.leader,
            last: standing.last,
            exclusive,
            passing,
        };
        standing.sent = Some(departure);
        self.shared.heads[usize::from(trip)]
            .store(standing.leader, core::sync::atomic::Ordering::Relaxed);
        Some((departure, standing.leased))
    }

    /// Opportunistic work that found no room: the trip is abandoned and each member taken
    /// off it and refused, so it reads as refused, not done; the trip's progress says it
    /// never went. Unseating is the scheduler's alone, and comes first, so the finish that
    /// follows reads refused.
    fn turn_away(&mut self, trip: u16) {
        let Some(gone) = self.trips[trip as usize].take() else {
            return;
        };
        self.shared.trips.get(trip).finish();
        each_member(&self.shared, gone.leader, gone.last, |member| {
            self.shared.requests.get(member).word().unseat();
            refuse(&self.shared, member);
        });
        if gone.key != 0 && self.open.remove(gone.key, trip) {
            self.shared.flights.unhold(gone.key);
        }
        self.shared.trips.release(trip);
    }
}

/// Hand a departed trip to its runner: the dispatch closure, or the leader's caller, whose
/// lease word takes the grant and who is woken to run it. A caller that gave up before the
/// grant left `GONE` there, and nobody will run the trip, so the scheduler completes it here,
/// as a runner with nothing to do: the slot goes straight back.
fn hand_over<P, A>(
    shared: &Shared<P, A>,
    departure: Departure,
    leased: bool,
    dispatch: &mut dyn FnMut(Departure),
) {
    probe!(Departed);
    if !leased {
        dispatch(departure);
        return;
    }
    // The leader is on the trip and not finished, so its index is claimed and its lease word
    // is this claim's.
    let node = shared.requests.get(departure.leader);
    if node.lease().grant(&departure) {
        probe!(WakeGrant);
        node.wake();
    } else {
        complete(shared, &departure, Ringer::Waits);
    }
}

/// Keep the earlier of `next` and `at`.
fn sooner(next: &mut Option<Instant>, at: Option<Instant>) {
    if let Some(at) = at {
        *next = Some(next.map_or(at, |next| next.min(at)));
    }
}

/// A duration in whole nanoseconds, saturating.
fn nanos(duration: Duration) -> u64 {
    u64::try_from(duration.as_nanos()).unwrap_or(u64::MAX)
}

/// Seat `index` as `role` on `trip`, retrying past promotions. `false` if the
/// request was cancelled or is no longer waiting.
fn seat_word<P, A>(
    shared: &Shared<P, A>,
    index: u16,
    mut word: Request,
    role: Role,
    trip: u16,
) -> bool {
    let node = shared.requests.get(index);
    loop {
        if word.role().on_trip() || word.history().cancelled() {
            return false;
        }
        match node.word().seat(word, role, trip) {
            Ok(_) => return true,
            Err(now) => word = now,
        }
    }
}

/// `index`, an explicit ride the scheduler has come to, reads `target`'s cell. If `target` has
/// no answer of its own, a rider or a request off a trip, and reads another's cell, move the
/// ride's claim there: one add, one store, one leave, and no loop. Returns the word and state
/// of the request whose cell the ride reads now. Done before the ride is seated or finished,
/// so a caller that reads the ride on a trip, or finished, reads the new leader.
///
/// A `target` that still waits is not followed, and nothing moves: its word and state come
/// back as they are, waiting, and the ride is followed again once `target` is decided; see
/// `seat`.
///
/// So one step is enough: a target is decided before any ride of it is followed past it. A
/// target seated as a rider was followed in turn, or joined by key, so its leader owns its
/// answer and reads its own cell; a target refused was followed before it was. A ride of a
/// ride is one link from a cell however it was taken. `release` walks any chain in a loop.
///
/// A target that reads refused on its own account, `refused`, is not followed: the ride reads
/// what the target reads, refused, and keeps its claim on the target, given back as it was
/// taken, once. Only a ride is marked, as it is refused, and a ride is decided before it can
/// read refused, so the mark is that claim's. A mark left by an index's claim before is read
/// only of a keyed rider its trip turned away, whose leader was turned away with it, so
/// following it reads refused all the same. A target refused for a cancel only, dropped
/// before it was popped, is followed, as it would have been seated.
///
/// The add comes first: the ride holds a claim on `target`, so `target` is not released and
/// holds its claim on the leader, so the leader is not released under the add, finished or
/// not. The leave comes last, and may be the last out of a finished `target`, which this then
/// releases. The leader's word and state are the scheduler's to move, so they stay as read;
/// but for a leader whose caller dispatched it, which its runner may finish meanwhile, and
/// `seat_ride` asks its lease word which came first.
fn follow<P, A>(shared: &Shared<P, A>, index: u16, target: u16, refused: bool) -> (Request, State) {
    let node = shared.requests.get(target);
    let (seat, state) = node.seat_and_state();
    // Only the scheduler moves a request's claim, or a claimer once it is released, which
    // the ride's claim keeps it from: so this is what `target` reads, for as long as this runs.
    let leader = node.leader();
    if seat.role().own_answer()
        || leader == 0
        || state == State::Waiting
        || (refused && state == State::Refused)
    {
        return (seat, state);
    }
    let node = shared.requests.get(leader);
    // SAFETY: for the ride's one claim through its leader, made under the claim `target` holds
    // on `leader`, which the ride's claim on `target` keeps; the ride's claim on `target` goes
    // just after.
    unsafe { node.readers().add_unchecked() };
    shared.requests.get(index).set_leader(leader);
    leave(shared, target);
    node.seat_and_state()
}

/// The next entry callers have pushed, the most urgent ring first, while its ring has share
/// left in this pass.
#[inline]
fn pop(consumer: &mut Consumer, left: &mut [usize; 4]) -> Option<(Urgency, Entry)> {
    for urgency in Urgency::ALL.into_iter().rev() {
        let left = &mut left[urgency.index()];
        if *left != 0
            && let Some(entry) = consumer.pop_from(urgency)
        {
            *left -= 1;
            return Some((urgency, entry));
        }
    }
    None
}

/// The lease that waits alone, if one does, as an entry of its rank's ring: taken out of the
/// place it wrote itself into and the scheduler's from here; see [`adopt`]. Every pass asks,
/// once, when its rings have no more to give it, so such a waiter stands only while the
/// scheduler sleeps with nothing else to order, and whatever wakes the scheduler puts it in
/// the scheduler's hands: a second waiter's push, a release it could not be handed, a floor
/// lowered.
#[inline]
fn adopt_alone<P, A>(shared: &Shared<P, A>) -> Option<(Urgency, Entry)> {
    let (index, urgency, serial) = adopt(&shared.alone)?;
    Some((urgency, Entry { index, serial }))
}

/// Hand `act` each member of a trip, from `leader` to `last`, in the order they joined. Each
/// member's link is read before `act` has the member, since finishing it may free its index
/// for a caller to claim, and a claim clears the link.
fn each_member<P, A>(shared: &Shared<P, A>, leader: u16, last: u16, mut act: impl FnMut(u16)) {
    let mut member = leader;
    loop {
        let next = shared.requests.get(member).next();
        act(member);
        if member == last {
            return;
        }
        member = next;
    }
}

/// Turn a request away before any trip: a finish with no seat, which reads refused. The
/// scheduler is the one party that seats or refuses, so nothing can seat it meanwhile, and no
/// loop is needed to make sure.
fn refuse<P, A>(shared: &Shared<P, A>, index: u16) {
    debug_assert!(
        !shared.requests.get(index).word().load().role().on_trip(),
        "a refusal is a finish with no seat"
    );
    finish(shared, index);
}
