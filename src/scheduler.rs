//! The one thread that forms trips, hands out slots, and finishes what comes back.
//! Everything it owns is plain data, sized when the pool is made: the table from key to open
//! trip, the trips waiting for a slot, the first and last member of each, the members between
//! linked through their nodes.
//! Everything it shares it moves by the words' single-instruction operations, so nothing here
//! takes a lock and nothing here loops on contention.
//!
//! A pass is: [`AtomicParkState::begin_tick`](crate::queue::AtomicParkState::begin_tick), then retire the trips runners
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
//! [`Pool::follow`](crate::pool::Pool::follow), names the request it rides instead of a key. It is
//! followed to the cell that request reads, and seated on the trip of the request whose cell
//! that is, or finished at once if that request already was; see `resolve_target`. A ride is decided
//! after what it rides: if that still waits when the ride comes round, it is seated first;
//! see `seat`.
//!
//! Sending a trip means taking a slot from the ledger, which is optimistic and never loops,
//! then claiming a slot index, departing the trip, and handing a [`Dispatch`] to the runner:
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
//! A caller under a driver may form a departure of its own, with no trip. Work that shares
//! nothing does when nothing is left to decide: room, and nothing waiting at its urgency or
//! above; see `lease::dispatch_direct`. The scheduler hears of it only if a request rides it by
//! name, and then gives it a trip as it stands, whose end is retired as any trip's is; see
//! `adopt`.
//!
//! Work that rides by its key leads or joins its key's *flight*, in the key's slot of the
//! pool's [`flights`](crate::flights), and a flight's leader answers and wakes whoever
//! joined it, with no pass; see `lease::fly`. The scheduler hears of a flight three ways:
//!
//! - Its leader found no room and comes for a slot. It is queued on a trip that is only its
//!   place in line, and when that trip would depart, the slot is handed to the leader as a
//!   grant and the trip forgotten; see `lead_flight` and `hand_flight`.
//! - A request comes for the key that could not join the flight itself: submitted, or
//!   entered with no driver's clock, or more urgent than a flight that waits, or too late
//!   for one that left. Before the scheduler leads a trip for a key it has no trip open for,
//!   it holds the key's slot, so that no caller leads or joins there. A flight the hold
//!   shows is joined on the request's behalf, as its caller would have joined it, if the
//!   policy lets it ride; see `ride_flight`. A slot the hold shows empty is given back to
//!   the callers, with the request as the next flight's leader, if it is one that may lead;
//!   see `Flights::yield_to`. Otherwise the request leads a trip here, and the key is the
//!   scheduler's until that trip is retired.
//! - Its leader went away with requests aboard. The flight is handed over whole, under a
//!   hold, and given a trip, to be led again or ended as the policy says; see `adopt_lost`.
//!
//! Time is the pass's to read, not the caller's: a pass reads its [`Clock`] at most once, and
//! only for a decision that needs it. Deferred work's patience and a batch's hold count from
//! the pass that seats the trip's leader, which stamps the trip only if one of them will be
//! asked of it: a deferred trip, or a batch while the policy holds batches. A trip that becomes
//! deferred by a promotion is stamped by the pass that moves it, unless it was already. So
//! unkeyed, undeferred, unheld work costs no clock read anywhere, and a pass that has only such
//! work reads none. The one read a caller makes is of the clock its driver handed the pool:
//! as it leads a flight, for when the flight left, or as it joins one that has left, for the
//! policy's ride window.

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
    flights::{
        CLOSED,
        FlightView,
    },
    lease::{
        self,
        Settled,
        adopt,
        hand_slot,
        leave_sole_waiter,
        offer,
    },
    ledger::{
        ExclusiveState,
        Limit,
        queued_bit,
    },
    policy::Policy,
    pool::{
        DIRECT,
        DONE,
        LEADER_LOST,
        LED,
        Notifier,
        Shared,
        complete,
        finish,
        leave,
        sent_with,
    },
    profile::{
        Access,
        Priority,
        Sharing,
    },
    queue::{
        Consumer,
        Entry,
        StackConsumer,
    },
    request::{
        Request,
        Role,
        State,
    },
    trip::Group,
};

/// How many times a pass looks for a slot for a lease that is all that waits, before it seats
/// the lease as it would any other; see `settle_sole`.
const LOOKS: usize = 4;

/// A trip handed to a slot. The runner walks its members with
/// [`Pool::members`](crate::pool::Pool::members), performs it, then calls
/// [`Pool::complete`](crate::pool::Pool::complete) with it. A handful of numbers, so it is
/// `Copy` and handing one over allocates nothing.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Dispatch {
    /// The trip's index: what [`Pool::complete`](crate::pool::Pool::complete) retires. Zero
    /// for a submission its own caller dispatched, which has no trip unless something comes to
    /// ride it; `complete` ends that one by its leader.
    pub group: u16,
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
    pub bypass: bool,
}

/// What a pass did, and when the scheduler next has something timed to do: a batch hold
/// expiring, deferred work running out of patience, a fence running out of patience. A
/// driver sleeps until `next` or the next ring, whichever comes first.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Tick {
    /// How many trips departed.
    pub dispatched: usize,
    /// When to pass again even if nothing rings.
    pub wake_at: Option<Instant>,
}

/// Where a pass gets the time. The core reads no clock of its own: a driver hands one to
/// [`Scheduler::tick`]. An [`Instant`] is a clock stopped there. A function, such as
/// `Instant::now`, is read at most once a pass, and only if the pass has something timed to
/// decide: a ride window, a batch hold, deferred work's patience, or the fence's. Unkeyed,
/// undeferred, unheld work, and an idle pass, read nothing.
///
/// Those two are the only clocks: the trait is sealed, so it names what `tick` accepts and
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
    fn nanos<Req, Res>(&mut self, shared: &Shared<Req, Res>) -> u64 {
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
    urgency: Priority,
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
    sent: Option<Dispatch>,
    /// The trip is only its leader's place in the queue: the request leads the flight in its
    /// key's [slot](crate::flights), where whoever shares it gathers, and waits here for a
    /// slot of the pool. Nothing joins the trip, it names no key, and as it departs the slot
    /// is handed to the leader and the trip forgotten; see `hand_flight`.
    flight: bool,
    /// It went to a runner that finishes the members it was sent with as it completes the
    /// trip (`pool::finish_sent`), so their links are not this scheduler's to write from
    /// then on, nor to read once the trip is over.
    runs: bool,
    /// The first to board after the trip left for such a runner, and zero if nobody has:
    /// whoever boards after is linked from it, to `last`, and all of them are this
    /// scheduler's to finish.
    late: u16,
}

/// Who a departed trip is handed to.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Runs {
    /// The dispatch closure's runner.
    Runner,
    /// The leader's own caller, through its lease word.
    Caller,
    /// The leader's own caller, as the leader of its key's flight: the slot alone, with the
    /// trip forgotten.
    Flight,
}

/// What came of trying to send a trip.
enum Attempt {
    /// It departed: hand it over, to whoever runs it.
    Sent(Dispatch, Runs),
    /// It cannot take a slot now, and waits.
    Blocked,
    /// Opportunistic work with no room: turn it away.
    TurnAway,
}

impl Standing {
    /// The trip moves up to `urgency`, from below it. Work that becomes deferred, as only
    /// opportunistic work can, counts its patience from here, unless it was timed already.
    fn move_up<Req, Res>(
        &mut self,
        urgency: Priority,
        now: &mut Now<'_>,
        shared: &Shared<Req, Res>,
    ) {
        debug_assert!(urgency > self.urgency, "a trip only moves up");
        self.urgency = urgency;
        if urgency == Priority::Background && self.since.is_none() {
            self.since = Some(now.nanos(shared));
        }
    }
}

/// What the scheduler publishes for callers that take a slot or join a flight without it:
/// each urgency's limit and `accepts`, for leases, and each urgency's ride window in
/// nanoseconds, for flights.
type Published = (
    [Limit; 4],
    fn(crate::profile::Profile) -> bool,
    [u64; 4],
    bool,
);

/// Owned by the one scheduler thread. Drive it with [`Scheduler::tick`], and between passes
/// [`Scheduler::park`] says whether it may sleep. [`driver`](crate::driver) has that loop
/// ready made, for a thread and for a tokio task.
pub struct Scheduler<Req, Res> {
    shared: Arc<Shared<Req, Res>>,
    policy: Policy,
    consumer: Consumer,
    retired: StackConsumer,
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
    /// of one that was is refused too; see `resolve_target`. Written as `seat_ride` decides each ride.
    refused: Vec<bool>,
    /// Rides put off while what they ride is seated first, the last put off the first seated;
    /// see `seat`. Empty between seats, with room for every request from the start.
    first: Vec<u16>,
    /// By urgency: the most a pass takes from that ring, its capacity. See `admit`.
    shares: [usize; 4],
    /// The ranks this scheduler has marked queued in the ledger, which it alone moves.
    queued: u8,
    /// Does the pool keep a trip to spare for every slot (`pool::groups_for`)? Then a runner
    /// finishes the members it was sent with.
    spare: bool,
    /// What this scheduler last said in [`Shared::tight`](crate::pool::Shared), which it
    /// alone stores.
    tight: bool,
    /// What was last published to callers, to see the policy change.
    published: Published,
    /// The keys of the batches this scheduler has said board, in their keys' words, since
    /// its last pass began; see `board`.
    boarding: Vec<u64>,
    /// What this scheduler last said in `PublishedPolicy::open_batches`, which it alone stores.
    boarded: bool,
    /// By request index: the trip the scheduler gave the direct departure that request leads,
    /// when it adopted it, or zero; see `adopt`. Whoever ends the departure names the request.
    adopted: Vec<u16>,
    /// By request index: the trip on which the leader of a flight waits for its slot, or
    /// zero; see `lead_flight`.
    leading: Vec<u16>,
    /// By request index: the leader of the flight the scheduler joined that request to; see
    /// `ride_flight`. Read only for a promotion of such a request, which only a request the
    /// scheduler seated can have.
    riding: Vec<u16>,
}

impl<Req, Res> Scheduler<Req, Res> {
    pub(crate) fn new(
        shared: Arc<Shared<Req, Res>>,
        policy: Policy,
        consumer: Consumer,
        retired: StackConsumer,
    ) -> Scheduler<Req, Res> {
        let capacity = shared.groups.capacity();
        let trips = (0..=capacity).map(|_| None).collect();
        let queue = || VecDeque::with_capacity(capacity as usize);
        let requests = usize::from(shared.requests.capacity());
        let refused = vec![false; requests + 1];
        let spare = usize::from(capacity) >= requests + usize::from(shared.slots.capacity());
        let mut shares = [0; 4];
        for urgency in Priority::ALL {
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
            tight: false,
            spare,
            published: (
                policy.every_limit(),
                policy.accepts,
                policy.coalesce_windows(),
                policy.batch_linger != Duration::ZERO,
            ),
            boarding: Vec::with_capacity(requests),
            boarded: false,
            adopted: vec![0; requests + 1],
            leading: vec![0; requests + 1],
            riding: vec![0; requests + 1],
            policy,
        }
    }

    /// The policy the scheduler decides by.
    pub fn policy(&self) -> &Policy {
        &self.policy
    }

    /// The policy, to change between passes. The next pass decides by it, and stores its limits
    /// and `accepts` for [leases taken without the scheduler](crate::pool::Pool::acquire), which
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
    pub fn tick(&mut self, mut clock: impl Clock, dispatch: &mut dyn FnMut(Dispatch)) -> Tick {
        let mut now = Now::new(&mut clock);
        probe!(Tick);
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
        self.shared.park_state.begin_tick();
        self.unboard();
        self.publish_terms();
        self.retire();
        self.admit(&mut now);
        let (departed, next) = self.depart(&mut now, dispatch);
        self.publish_tight();
        let boards = !self.boarding.is_empty();
        if boards != self.boarded {
            self.boarded = boards;
            self.shared.published.publish_open_batches(boards);
        }
        #[cfg(probe)]
        if did() == before {
            probe!(TickIdle);
        }
        Tick {
            dispatched: departed,
            wake_at: next,
        }
    }

    /// Say whether this pass leaves the pool with no room for interactive work, if that
    /// has changed: what a submission goes by before it looks for itself. One load of the
    /// ledger, and a store when the pool has filled or emptied since the last pass.
    #[inline]
    fn publish_tight(&mut self) {
        let limit = self.published.0[Priority::Interactive.index()];
        let tight = !self
            .shared
            .status
            .load()
            .admits(Priority::Interactive, limit);
        if tight != self.tight {
            self.tight = tight;
            self.shared
                .tight
                .store(tight, core::sync::atomic::Ordering::Relaxed);
        }
    }

    /// After a pass that found nothing more to do: may the thread sleep? `true` if nothing has
    /// rung since the pass looked, and from then on the next ring calls what
    /// [`Pool::on_notify`](crate::pool::Pool::on_notify) set, once. `false` if something rang
    /// meanwhile: pass again. One `fetch_or`.
    pub fn park(&self) -> bool {
        self.shared.park_state.park()
    }

    /// Has anything rung since the last pass looked? One load and no write, so a driver that
    /// spins before it parks can watch it without taking the bell's line from producers, and
    /// without telling them it sleeps: a ring while it spins costs the producer no wake.
    #[inline]
    pub(crate) fn rung(&self) -> bool {
        self.shared.park_state.is_notified()
    }

    /// Ring the bell, as a producer does, with nobody to wake: for whoever passed in the
    /// driver's place and now wakes it, so that its park fails and it passes for itself.
    #[cfg(feature = "tokio")]
    pub(crate) fn ring(&self) {
        self.shared.park_state.notify();
    }

    /// Could a pass ever name a time to pass again? Only if the policy times something: a
    /// batch hold, deferred work's patience, or the fence's, short enough to name a moment;
    /// a hold or a patience as long as `Duration::MAX` never runs out. A driver with no timer
    /// of its own may ask before it relies on not needing one.
    #[cfg(feature = "tokio")]
    pub(crate) fn times_anything(&self) -> bool {
        let policy = &self.policy;
        let ends = |duration: Duration| nanos(duration) != u64::MAX;
        (policy.batch_linger != Duration::ZERO && ends(policy.batch_linger))
            || ends(policy.starvation_timeout)
            || policy.drain_timeout != Duration::MAX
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

    /// Leases taken without the scheduler go by its limits and `accepts`: store them again if
    /// the policy has changed since. Two compares when it has not.
    ///
    /// A give-back decides whether to ring by the limits, read after the ledger word it moved;
    /// see `lease::wanted`. So once new limits are stored, the marks already in the ledger are
    /// marked again, one `fetch_or` that changes no bit: a give-back whose word comes after it
    /// reads the new limits, and one whose word came before is in the word this pass takes by.
    fn publish_terms(&mut self) {
        let (limits, may_take) = (self.policy.every_limit(), self.policy.accepts);
        let windows = self.policy.coalesce_windows();
        let holds = self.policy.batch_linger != Duration::ZERO;
        if limits != self.published.0
            || !core::ptr::fn_addr_eq(may_take, self.published.1)
            || windows != self.published.2
            || holds != self.published.3
        {
            self.shared.published.publish(limits, may_take);
            self.shared.published.publish_coalesce_windows(windows);
            self.shared.published.publish_lingers(holds);
            self.published = (limits, may_take, windows, holds);
            if self.queued != 0 {
                self.shared.status.queue(self.queued);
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
        self.retired.take_all();
        let mut ended = false;
        // Bare trip indices, with no serial: a trip's index cannot be claimed again before it
        // is popped here, since only the scheduler frees trip indices, and only after this.
        while let Some(entry) = self.retired.pop() {
            // A direct departure the scheduler adopted is named by its leader, since whoever
            // ends it was never told its trip.
            let direct = entry & DIRECT != 0;
            let mut trip = if direct {
                core::mem::take(&mut self.adopted[usize::from(entry as u16)])
            } else {
                entry as u16
            };
            if entry & LEADER_LOST != 0 {
                if direct && trip == 0 {
                    // A flight lost with somebody aboard: it has no trip until now.
                    trip = self.adopt_lost(entry as u16);
                }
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
                let word = self.shared.groups.get(trip);
                word.close();
                let weight = word.finish().weight();
                let sent = done.sent.expect("adopted as it flew");
                self.shared.slots.release(sent.slot);
                self.shared.status.release(weight);
            }
            debug_assert!(!done.flight, "a flight's trip is forgotten as it departs");
            // Whoever the trip left with: its runner finished them, if it says so, and their
            // links are not to be read. Then whoever boarded after it left such a runner.
            if entry & DONE == 0 {
                let last = match (done.late, done.sent) {
                    (0, _) | (_, None) => done.last,
                    (_, Some(sent)) => sent.last,
                };
                each_member(&self.shared, done.leader, last, |member| {
                    finish(&self.shared, member);
                });
            }
            if done.late != 0 {
                each_member(&self.shared, done.late, done.last, |member| {
                    finish(&self.shared, member);
                });
            }
            if done.exclusive {
                self.exclusive = None;
            }
            if done.key != 0 && self.open.remove(done.key, trip) {
                self.shared.flights.unreserve(done.key);
            }
            self.shared.groups.release(trip);
        }
        ended
    }

    /// Give the direct departure the request at `leader` leads a trip of the scheduler's own,
    /// as it stands, departed on its slot with its leader aboard, so that an explicit ride of
    /// it has a trip to be seated on, and so that it is retired as any trip is. Returns the
    /// trip.
    ///
    /// For work that shares nothing, whose lease word the scheduler has just marked adopted:
    /// the departure stands until the scheduler ends it, since whoever runs it can no longer
    /// end it alone, and puts its end where the scheduler finds it; so the request's fields
    /// are its own, and its lease word keeps its slot. Nothing joins such a trip by key.
    #[cold]
    #[inline(never)]
    fn adopt(&mut self, leader: u16) -> u16 {
        probe!(Adopted);
        let shared = &self.shared;
        let node = shared.requests.get(leader);
        // Every trip has a leader, and no request leads two, so there is one for this leader.
        let trip = shared.groups.claim().expect("a trip for every leader");
        let (slot, runner) = node.grant().adopted_slot();
        let profile = reseat(node, trip);
        shared
            .groups
            .get(trip)
            .reset(Group::new(Sharing::Unshared, node.weight()));
        shared.groups.get(trip).start(slot);
        shared.heads[usize::from(trip)]
            .store(u64::from(leader), core::sync::atomic::Ordering::Relaxed);
        let dispatch = Dispatch {
            group: trip,
            slot,
            leader,
            last: leader,
            exclusive: false,
            bypass: false,
        };
        self.trips[usize::from(trip)] = Some(Standing {
            key: 0,
            cap: node.max_batch_size(),
            weight_cap: node.max_batch_weight(),
            leader,
            last: leader,
            urgency: profile.priority(),
            since: None,
            departed: Some(shared.epoch),
            exclusive: false,
            leased: !runner,
            sent: Some(dispatch),
            flight: false,
            runs: false,
            late: 0,
        });
        self.adopted[usize::from(leader)] = trip;
        trip
    }

    /// A flight was lost, its leader gone before finishing, with somebody aboard: give it a
    /// trip of the scheduler's own, as it stands, departed on its slot, with its leader and
    /// everyone on its list aboard, so that it is led again or ended as any lost trip is,
    /// and retired as any trip is. Returns the trip.
    ///
    /// Its leader closed its list as it went, and left the head of it in its own link, with
    /// a hold on the key in the scheduler's name, taken before the slot was freed: so no
    /// flight for the key has begun since, the moment this one left is still in the slot,
    /// and the trip is named for the key under that hold, as any trip the scheduler leads
    /// for a key is. Each request on the list is seated on the trip as a rider, as the
    /// scheduler seats any rider: one more reader of the leader's cell, whose answer it
    /// reads, and a link from the member before. One whose key is not the leader's, two
    /// keys with one tag, is sent back to be seated afresh.
    #[cold]
    #[inline(never)]
    fn adopt_lost(&mut self, leader: u16) -> u16 {
        probe!(Adopted);
        let shared = &self.shared;
        let node = shared.requests.get(leader);
        let trip = shared.groups.claim().expect("a trip for every leader");
        let (slot, passing) = node.grant().flight_lost();
        let (key, weight) = (node.key(), node.weight());
        let profile = reseat(node, trip);
        shared
            .groups
            .get(trip)
            .reset(Group::new(profile.sharing(), weight));
        shared.groups.get(trip).start(slot);
        shared.heads[usize::from(trip)]
            .store(u64::from(leader), core::sync::atomic::Ordering::Relaxed);
        let left = shared.flights.since(key);
        shared.flights.stamp(key, CLOSED);
        let mut last = leader;
        let mut rider = lease::reversed(shared, node.next());
        while rider != 0 {
            let seat = shared.requests.get(rider);
            let next = seat.next();
            if seat.key() == key {
                reseat(seat, trip);
                // SAFETY: for this index's one claim through its leader, which it has not
                // had. The leader is not finished while its trip stands.
                unsafe { node.readers().add_unchecked() };
                seat.set_leader(leader);
                let _ = shared
                    .groups
                    .get(trip)
                    .join(Sharing::Coalesce, u16::MAX, 0, u16::MAX);
                shared.requests.get(last).set_next(rider);
                last = rider;
            } else {
                lease::send_on(shared, {
                    seat.set_next(0);
                    rider
                });
            }
            rider = next;
        }
        self.trips[usize::from(trip)] = Some(Standing {
            key,
            cap: u16::MAX,
            weight_cap: node.max_batch_weight(),
            leader,
            last,
            urgency: profile.priority(),
            since: None,
            departed: Some(shared.at(left).unwrap_or(shared.epoch)),
            exclusive: false,
            leased: true,
            sent: Some(Dispatch {
                group: trip,
                slot,
                leader,
                last: leader,
                exclusive: false,
                bypass: passing,
            }),
            flight: false,
            runs: false,
            late: 0,
        });
        // One hold for each key named in the table: the leader's, unless a trip the
        // scheduler leads for the key holds it already.
        if self.open.get(key).is_some() {
            shared.flights.unreserve(key);
        } else {
            let named = self.open.insert(key, trip);
            debug_assert!(named, "a slot for every trip");
        }
        trip
    }

    /// A request of `urgency` is aboard the flight `seen` shows in `key`'s slot, which waits
    /// for its slot of the pool; `seen` is the word as it stands, under this scheduler's
    /// hold. The flight moves up to that urgency if it is higher: in its word, and on the
    /// trip its leader waits on, if it has come for one.
    ///
    /// The word is what every party goes by. A leader that has yet to come for its place in
    /// the queue is given a trip at the urgency its word says ([`lead_flight`]). A leader
    /// that waits alone, where whoever gives a slot back hands it that slot, is taken from
    /// there by the pass that moved it up and seated at that urgency (`settle_sole`), or
    /// finds its word moved up as it comes to rest there, and rings. And a caller no more
    /// urgent than the flight now waits at joins it by the word, with no pass.
    ///
    /// A swap that fails found the flight gone: it left at that instant, on a slot somebody
    /// gave back, or ended, and has nothing to move up.
    ///
    /// [`lead_flight`]: Scheduler::lead_flight
    fn raise_flight(&mut self, key: u64, seen: FlightView, urgency: Priority, now: &mut Now<'_>) {
        let rank = urgency.index() as u8;
        if rank <= seen.waits() || !self.shared.flights.raise(key, seen, rank) {
            return;
        }
        match self.leading[usize::from(seen.leader())] {
            0 => {}
            trip => self.raise(trip, urgency, now),
        }
    }

    /// The request at `index`, which the scheduler joined to a flight
    /// ([`ride_flight`](Scheduler::ride_flight)) and which is on no trip, was promoted to
    /// `urgency`: the flight moves up, if it still waits. Which flight, the scheduler noted
    /// as it joined the request, by its leader; the note may be of a flight that is over,
    /// so the list of the flight the hold shows is walked for the request first, and the
    /// move is a swap from the word the hold returned, as for a ride put beside it
    /// ([`ride_beside`](Scheduler::ride_beside)).
    #[cold]
    #[inline(never)]
    fn raise_aboard(&mut self, index: u16, urgency: Priority, now: &mut Now<'_>) {
        let leader = self.riding[usize::from(index)];
        let key = self.shared.requests.get(leader).key();
        let seen = self.shared.flights.reserve(key);
        if seen.has_flight()
            && seen.leader() == leader
            && seen.waits() != 0
            && listed(&self.shared, seen.top(), index)
        {
            self.raise_flight(key, seen, urgency, now);
        }
        self.shared.flights.unreserve(key);
    }

    /// `index` is an explicit ride of `target`, a request the scheduler joined to the flight
    /// in its key's slot ([`ride_flight`](Scheduler::ride_flight)), which is still on that
    /// flight's list: it will read its leader's answer, and nothing says whose yet. The ride
    /// is joined to the same flight, beside it, as one more request on the list for whoever
    /// ends the flight to answer and wake; with no window, as a ride of a request on a trip
    /// has none, and moving a flight that waits up to its own urgency. It keeps its claim
    /// on `target`, and the word of it, until whoever ends the flight moves it to the
    /// leader's cell (`lease::land`); so a ride that is sent back with a flight that will
    /// not carry it is a ride of `target` still.
    ///
    /// Which flight that is, the scheduler noted as it joined `target`: by its leader, whose
    /// key picks the slot. The note may be of a flight that is over, and the leader's index
    /// another request's by now, leading another flight. So the list of the flight the hold
    /// shows is walked for `target` first, and the swap that follows is from the word the
    /// hold returned: it takes only if that flight stood all the while, with `target` on it.
    ///
    /// If the flight ended first, `target` is being answered at this instant, on another
    /// thread, or has been handed on to the scheduler, and its entry is on its way: the
    /// ride is pushed again, to be decided by the pass that finds `target` decided.
    #[cold]
    #[inline(never)]
    fn ride_beside(&mut self, index: u16, word: Request, target: u16, now: &mut Now<'_>) {
        let shared = &self.shared;
        let cancelled = word.history().cancelled();
        if cancelled || !self.policy.accepts(word.profile()) {
            self.refused[usize::from(index)] = !cancelled;
            refuse(shared, index);
            return;
        }
        let node = shared.requests.get(index);
        let leader = self.riding[usize::from(target)];
        let key = shared.requests.get(leader).key();
        let seen = shared.flights.reserve(key);
        if seen.has_flight() && seen.leader() == leader && listed(shared, seen.top(), target) {
            if !seat_word(shared, index, word, Role::Follower, 0) {
                // Cancelled at this instant.
                shared.flights.unreserve(key);
                refuse(shared, index);
                return;
            }
            node.set_next(seen.top());
            if shared.flights.join(key, seen, index).is_ok() {
                shared.flights.unreserve(key);
                self.refused[usize::from(index)] = false;
                self.riding[usize::from(index)] = leader;
                if seen.waits() != 0 {
                    self.raise_flight(key, seen.joined(index), word.profile().priority(), now);
                }
                return;
            }
            node.word().detach();
            node.set_next(0);
        }
        shared.flights.unreserve(key);
        shared.push(index, word.profile().priority());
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
            .grant()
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
        let Some(mut dispatch) = standing.sent else {
            return false;
        };
        let (head, last) = (standing.leader, standing.last);
        // Riders that joined in flight are aboard too.
        dispatch.last = last;
        let shared = &self.shared;
        let profile = shared.requests.get(head).word().load().profile();
        if (self.policy.on_leader_lost)(profile) == crate::policy::LeaderLost::Retry {
            let mut member = head;
            loop {
                let node = shared.requests.get(member);
                // Read before the grant: a member that takes it and finishes may free the link.
                let next = node.next();
                if offer(node, &dispatch) {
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
        complete(shared, &dispatch, Notifier::Waits);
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
                // Ahead of what was pushed since it came to wait. A leader whose flight was
                // moved up meanwhile is not at the back of its own rank's queue, and stays
                // where a trip that is moved up goes: behind what waits at the new rank.
                self.put_first(urgency, entry.index);
            }
        }
        if Priority::ALL
            .into_iter()
            .any(|urgency| left[urgency.index()] == 0 && self.consumer.peek_from(urgency).is_some())
        {
            self.shared.notify();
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
    fn put_first(&mut self, urgency: Priority, index: u16) {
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

    /// Is the request `entry` names, popped or adopted at `urgency`, a lease or the leader of
    /// a flight that would be the only thing waiting, and one the scheduler would simply
    /// hold until a slot came:
    /// interactive or critical, under a driver? Then it is not seated out of hand; see
    /// `settle_sole`. One load says no for anything that is not a lease, which is nearly
    /// everything a pass pops. The entry may be stale, and the rest is asked of the request
    /// itself there.
    #[inline]
    fn sole(&self, urgency: Priority, entry: Entry) -> bool {
        self.shared.requests.get(entry.index).grant().sole()
            && urgency >= Priority::Interactive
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
    /// take; the leader of a flight that was moved up past its own urgency, which waits on
    /// a trip at the urgency its word says, as the scheduler orders it;
    /// or not something a slot given back would serve, with the floor over it or more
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
        urgency: Priority,
        entry: Entry,
        left: &mut [usize; 4],
        behind: &mut Option<(Priority, Entry)>,
    ) -> bool {
        if behind.is_none() {
            *behind = pop(&mut self.consumer, left);
        }
        if behind.is_some() || self.shared.sole_waiter.waiter() != 0 {
            return false;
        }
        let node = self.shared.requests.get(entry.index);
        let Some((word, State::Queued)) = node.state_for(entry.generation) else {
            return false;
        };
        let profile = word.profile();
        if word.history().cancelled()
            || profile.priority() != urgency
            || matches!(profile.access(), Access::Exclusive)
            || !self.policy.accepts(profile)
            || !node.grant().sole()
            || self.moved_up(entry.index, urgency)
        {
            return false;
        }
        let weight = node.weight();
        let limit = self.policy.limit(urgency);
        for _ in 0..LOOKS {
            let refused = match self.shared.status.take(urgency, weight, limit) {
                Ok(_) => {
                    if let Some(slot) = self.shared.slots.claim() {
                        if !hand_slot(&self.shared, entry.index, slot) {
                            // Its caller gave up first, and it is finished: the slot goes back.
                            self.shared.slots.release(slot);
                            self.shared.status.release(weight);
                        }
                        return true;
                    }
                    // Counted, but no index free at this instant: a releaser between its two
                    // moves.
                    self.shared.status.release(weight);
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
            match leave_sole_waiter(&self.shared, entry.index, urgency, weight, entry.generation) {
                Settled::SoleWaiter => return true,
                // A slot went back in between, and the lease is out of the place again.
                Settled::Room => {}
                Settled::Queue => return false,
            }
        }
        false
    }

    /// Does the request at `index`, whose own urgency is `urgency`, lead a flight that waits
    /// at a higher one: moved up, for a more urgent request joined to it? One look at its
    /// key's word, for the leader of a flight, and nothing for a lease.
    #[cold]
    #[inline(never)]
    fn moved_up(&self, index: u16, urgency: Priority) -> bool {
        let node = self.shared.requests.get(index);
        node.grant().leads_waiting_flight()
            && lease::moved_up(&self.shared.flights, node.key(), urgency)
    }

    /// Seat one popped entry, act on its promotion, or skip it as stale.
    #[inline]
    fn admit_one(&mut self, urgency: Priority, entry: Entry, now: &mut Now<'_>) {
        probe!(Admitted);
        let index = entry.index;
        let Some((word, state)) = self.shared.requests.get(index).state_for(entry.generation)
        else {
            // The entry outlived its request: the index belongs to someone else now, or is
            // free.
            return;
        };
        match state {
            State::Queued => {
                if word.profile().priority() > urgency {
                    // Promoted since: the higher ring has it.
                    return;
                }
                self.seat(index, word, now);
            }
            // A promotion of a request already on a trip: the trip moves up. One the
            // scheduler joined to a flight is on no trip, and moves the flight up, if it
            // still waits.
            State::Scheduled => match word.group() {
                0 if word.role() == Role::Follower => {
                    self.raise_aboard(index, word.profile().priority(), now);
                }
                trip => self.raise(trip, word.profile().priority(), now),
            },
            State::Rejected | State::Done => {}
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
        let (key, weight, max_batch_size, max_batch_weight, leased) = {
            let node = self.shared.requests.get(index);
            (
                node.key(),
                node.weight(),
                node.max_batch_size(),
                node.max_batch_weight(),
                node.grant().caller_runs(),
            )
        };
        // The leader of its key's flight, come for a slot of the pool; see `lead_flight`.
        // Only a request its caller runs leads one, so nothing more is read for the rest.
        let flies = leased
            && self
                .shared
                .requests
                .get(index)
                .grant()
                .leads_waiting_flight();
        if word.history().cancelled() || !self.policy.accepts(profile) {
            if flies {
                self.abandon(index);
            }
            refuse(&self.shared, index);
            return;
        }
        if flies {
            self.lead_flight(index, word);
            return;
        }
        let open = if key != 0 {
            profile.sharing()
        } else {
            Sharing::Unshared
        };
        // Does this call hold the key's slot, for an entry in `open` it has yet to make?
        let mut held = false;
        if open != Sharing::Unshared {
            if let Some(trip) = self.open.get(key) {
                if self.join(trip, index, word, now) {
                    return;
                }
            } else {
                // No trip of the scheduler's is open for the key. Hold its slot: no caller
                // leads or joins a flight there from here, and the word that comes back
                // shows the one in the air, if any, for this request to join.
                held = true;
                let seen = self.shared.flights.reserve(key);
                if seen.leader() != 0 {
                    if self.ride_flight(seen, key, index, word, now) {
                        self.shared.flights.unreserve(key);
                        return;
                    }
                } else if seen.reserved() == 1
                    && leased
                    && max_batch_size == u16::MAX
                    && self.leads_flights(profile)
                    && self
                        .shared
                        .flights
                        .yield_to(key, index, profile.priority().index() as u8)
                {
                    // Nothing in the slot but this hold: the key goes back to its callers.
                    // This request leads the flight kept there, and waits for its slot of
                    // the pool as that flight's leader, so whoever comes for the key
                    // meanwhile joins it with no pass.
                    self.lead_flight(index, word);
                    return;
                }
            }
        }
        let Some(trip) = self.shared.groups.claim() else {
            if held {
                self.shared.flights.unreserve(key);
            }
            refuse(&self.shared, index);
            return;
        };
        self.shared.groups.get(trip).reset(Group::new(open, weight));
        if !seat_word(&self.shared, index, word, Role::Leader, trip) {
            if held {
                self.shared.flights.unreserve(key);
            }
            self.shared.groups.release(trip);
            refuse(&self.shared, index);
            return;
        }
        let timed = profile.priority() == Priority::Background
            || (self.policy.batch_linger != Duration::ZERO && open.batches());
        self.trips[trip as usize] = Some(Standing {
            key,
            cap: max_batch_size,
            weight_cap: max_batch_weight,
            leader: index,
            last: index,
            urgency: profile.priority(),
            since: timed.then(|| now.nanos(&self.shared)),
            departed: None,
            exclusive: matches!(profile.access(), Access::Exclusive),
            leased,
            sent: None,
            flight: false,
            runs: false,
            late: 0,
        });
        if open != Sharing::Unshared {
            // Keyed, or it would be singular; and the table has room for every trip's key.
            // One hold on the key's slot for each key named here: this call's, which is
            // only taken while the key names no trip.
            debug_assert!(!held || self.open.get(key).is_none());
            let named = self.open.insert(key, trip);
            debug_assert!(named, "a slot for every trip");
        }
        self.waiting[profile.priority().index()].push_back(trip);
    }

    /// May a request with this profile lead the flight in its key's slot while it waits
    /// for a slot of the pool? Work that rides and does not batch, that the scheduler would
    /// simply hold until a slot came: interactive or critical, not exclusive. Under a
    /// driver, whose clock the callers that join a flight read, and a policy that lets a
    /// rider of every urgency join a trip in flight. What `lease::fly` asks of a caller.
    fn leads_flights(&self, profile: crate::profile::Profile) -> bool {
        // The clock first: a scheduler passed by hand has none, and asks nothing more.
        self.shared.clock.get().is_some()
            && profile.sharing() == Sharing::Coalesce
            && profile.priority() >= Priority::Interactive
            && !matches!(profile.access(), Access::Exclusive)
            && self.policy.coalesces_in_flight()
    }

    /// Seat the request at `index`, which leads the flight in its key's slot and found no
    /// slot of the pool: on a trip of its own, which is only its place in the queue. The
    /// trip names no key and nothing joins it: whoever comes for the key joins the flight,
    /// in its slot, with no pass, or is joined to it by the scheduler ([`ride_flight`]).
    /// When the trip departs the slot it took is handed to the leader, whose departure is
    /// then as one it formed itself, and the trip is forgotten ([`hand_flight`]).
    ///
    /// Queued at the urgency the flight's word says it waits at: the leader's, or that of
    /// the most urgent request the scheduler joined to the flight before the leader came
    /// round ([`raise_flight`](Scheduler::raise_flight)).
    ///
    /// [`ride_flight`]: Scheduler::ride_flight
    /// [`hand_flight`]: Scheduler::hand_flight
    #[inline(never)]
    fn lead_flight(&mut self, index: u16, word: Request) {
        let shared = &self.shared;
        let node = shared.requests.get(index);
        let trip = shared.groups.claim().expect("a trip for every leader");
        shared
            .groups
            .get(trip)
            .reset(Group::new(Sharing::Unshared, node.weight()));
        if !seat_word(shared, index, word, Role::Leader, trip) {
            // Cancelled at this instant.
            shared.groups.release(trip);
            self.abandon(index);
            refuse(&self.shared, index);
            return;
        }
        let mut urgency = word.profile().priority();
        let seen = shared.flights.look(node.key());
        debug_assert!(
            seen.leader() == index && seen.waits() != 0,
            "it leads, and waits"
        );
        if seen.leader() == index && usize::from(seen.waits()) > urgency.index() {
            urgency = Priority::ALL[usize::from(seen.waits())];
        }
        self.trips[usize::from(trip)] = Some(Standing {
            key: 0,
            cap: u16::MAX,
            weight_cap: node.max_batch_weight(),
            leader: index,
            last: index,
            urgency,
            since: None,
            departed: None,
            exclusive: false,
            leased: true,
            sent: None,
            flight: true,
            runs: false,
            late: 0,
        });
        self.leading[usize::from(index)] = trip;
        self.waiting[urgency.index()].push_back(trip);
    }

    /// The request at `index` led the flight in its key's slot and is refused before any
    /// trip: the flight is over before it left. Its list is closed, and whoever had joined
    /// is sent back to be seated afresh, as if it had found no flight, the first to have
    /// joined first.
    #[cold]
    #[inline(never)]
    fn abandon(&mut self, index: u16) {
        let key = self.shared.requests.get(index).key();
        lease::send_on(&self.shared, self.shared.flights.end(key));
    }

    /// The request at `index`, which the scheduler is seating under the hold whose word is
    /// `seen`, finds a flight in its key's slot. If the flight is one it may ride, it is
    /// joined to it as its own caller would have joined it: seated as a rider of no trip,
    /// linked, and swapped onto the flight's list, to be answered and woken by whoever ends
    /// the flight. `true` if the request is decided, joined or refused. `false` if the
    /// flight is not its to ride, or ended first, and the request leads a trip instead.
    ///
    /// What `join` asks of a trip in flight: the same key, whole; work that rides; nothing
    /// capped; and the ride window of the request's own urgency, from the moment the flight
    /// left. A flight whose leader still waits for a slot is joined whatever the window, as
    /// a trip that waits is, and moves up to the request's urgency if that is higher
    /// ([`raise_flight`](Scheduler::raise_flight)).
    ///
    /// The swap is from a word read under the hold, and no caller joins a held slot, so it
    /// fails only if the flight moved on: its leader came to wait, which is looked for
    /// first; it ended; or it left on a slot somebody gave back, with no pass. A flight
    /// that left is still the flight the hold showed, since nothing leads in a held slot,
    /// and the request is judged again by the moment it left.
    #[inline(never)]
    fn ride_flight(
        &mut self,
        mut seen: FlightView,
        key: u64,
        index: u16,
        word: Request,
        now: &mut Now<'_>,
    ) -> bool {
        let shared = &self.shared;
        let node = shared.requests.get(index);
        let profile = word.profile();
        let leader = seen.leader();
        if !seen.has_flight()
            || !profile.sharing().coalesces()
            || node.max_batch_size() != u16::MAX
            || shared.requests.get(leader).key() != key
        {
            return false;
        }
        // Does the flight wait for its slot? Its word says so. If not, it has left, and the
        // moment in the slot is what the window counts from; or its leader has claimed the
        // slot this instant and has yet to learn which, a few instructions.
        let mut looks = 0;
        loop {
            let waits = seen.waits() != 0;
            if !waits {
                let left = shared.flights.since(key);
                if left == CLOSED {
                    looks += 1;
                    if looks > LOOKS {
                        return false;
                    }
                    core::hint::spin_loop();
                    seen = shared.flights.look(key);
                    if !seen.has_flight() {
                        // Over, in that instant.
                        return false;
                    }
                    continue;
                }
                let window = nanos(self.policy.coalesce_window(profile.priority()));
                if now.nanos(shared).saturating_sub(left) > window {
                    return false;
                }
            }
            if !seat_word(shared, index, word, Role::Follower, 0) {
                refuse(shared, index);
                return true;
            }
            node.set_next(seen.top());
            match shared.flights.join(key, seen, index) {
                Ok(()) => {
                    // Published: the request is the flight's from here, and may be finished
                    // and its index claimed again at any moment. Nothing more is read of it.
                    self.riding[usize::from(index)] = leader;
                    if waits {
                        self.raise_flight(key, seen.joined(index), profile.priority(), now);
                    }
                    return true;
                }
                Err(moved) => {
                    // On no list, and waiting again.
                    node.word().detach();
                    node.set_next(0);
                    if !moved.has_flight() {
                        // The flight ended first.
                        return false;
                    }
                    // It left at that instant, on a slot somebody gave back: the same
                    // flight, since nothing leads here under a hold, to be judged by its
                    // moment.
                    seen = moved;
                }
            }
        }
    }

    /// For tests: [`ride_flight`](Scheduler::ride_flight) for the request at `index`, by
    /// `seen`, the word a hold the test took returned. A hold's word goes stale when
    /// whoever gives a slot back sends the flight off between the hold and the join, which
    /// no pass by hand can stage.
    #[cfg(test)]
    pub(crate) fn ride_under(
        &mut self,
        seen: FlightView,
        key: u64,
        index: u16,
        mut clock: impl Clock,
    ) -> bool {
        let word = self.shared.requests.get(index).word().load();
        let mut now = Now::new(&mut clock);
        self.ride_flight(seen, key, index, word, &mut now)
    }

    /// The trip a flight's leader waited on has departed: the slot it took is handed to the
    /// leader, as the grant of a departure with no trip, which the leader ends itself as it
    /// ends one it formed, answering whoever joined the flight; and the trip is forgotten.
    /// The moment the flight left is stamped in its key's slot first, for the ride window
    /// of whoever comes from here.
    ///
    /// A leader that gave up while it waited left word, and nobody will run the flight: it
    /// is ended here, its slot given back, and whoever joined reads unanswered, as the
    /// members of a trip whose leader went before its grant do.
    #[inline(never)]
    fn hand_flight(&mut self, dispatch: Dispatch, now: &mut Now<'_>) {
        probe!(Departed);
        let (leader, trip) = (dispatch.leader, dispatch.group);
        self.trips[usize::from(trip)] = None;
        self.leading[usize::from(leader)] = 0;
        let shared = &self.shared;
        let weight = shared.groups.get(trip).finish().weight();
        shared.groups.release(trip);
        let node = shared.requests.get(leader);
        let key = node.key();
        // The leader of no trip again, as a caller that leads at once is.
        reseat(node, 0);
        shared.flights.start(key, lease::stamp(now.nanos(shared)));
        if node
            .grant()
            .grant_flight(dispatch.slot, leader, dispatch.bypass)
        {
            probe!(WakeGrant);
            node.wake();
            return;
        }
        let riders = shared.flights.end(key);
        shared.slots.release(dispatch.slot);
        if dispatch.bypass {
            shared.status.release_bypass();
        } else {
            shared.status.release(weight);
        }
        lease::finish_flight(shared, leader, key, riders);
        finish(shared, leader);
        // A slot is back that a trip passed over in this pass may want.
        shared.park_state.notify();
    }

    /// Join `index` to `trip` if the trip admits its kind of sharing. `true` if it did.
    fn join(&mut self, trip: u16, index: u16, word: Request, now: &mut Now<'_>) -> bool {
        let Some(standing) = self.trips[trip as usize].as_ref() else {
            return false;
        };
        let (cap, departed, urgency) = (standing.cap, standing.departed, standing.urgency);
        let node = self.shared.requests.get(index);
        let profile = word.profile();
        let wants = profile.sharing();
        let cap = cap.min(node.max_batch_size());
        let weight_cap = standing.weight_cap.min(node.max_batch_weight());
        for kind in [Sharing::Coalesce, Sharing::Batch] {
            // A rider adds no weight: no work is done for it. So a trip weighs what its
            // leader and its batch do, which is settled when it departs, and the weight its
            // completion gives back is the weight its departure took.
            let (weight, most) = if kind == Sharing::Batch {
                (node.weight(), weight_cap)
            } else {
                (0, u16::MAX)
            };
            if !wants.covers(kind) {
                continue;
            }
            if let Some(at) = departed
                && (kind != Sharing::Coalesce
                    || now.get().duration_since(at)
                        > self.policy.coalesce_window(profile.priority()))
            {
                continue;
            }
            // One load turns away what the trip would turn away anyway, a kind it is not open
            // to, no room left or too much weight, so only a runner closing it this instant
            // costs a seat and an unseat.
            let seen = self.shared.groups.get(trip).load();
            if !(seen.admits(kind, cap) && seen.fits_weight(weight, most)) {
                continue;
            }
            let role = if kind == Sharing::Coalesce {
                Role::Follower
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
                .groups
                .get(trip)
                .join(kind, cap, weight, most)
                .is_err()
            {
                // Turned away: the trip is full, closed by the member that filled it, or a
                // runner finished it this instant. The scheduler is the one actor on tickets,
                // so nothing else can. One `fetch_and` takes the seat back, and the next
                // kind, or a new trip, takes the request.
                node.word().detach();
                continue;
            }
            let standing = self.trips[trip as usize].as_mut().expect("checked above");
            if role == Role::Follower {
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
            if kind == Sharing::Batch {
                standing.weight_cap = weight_cap;
            }
            link(&self.shared, standing, index);
            if departed.is_none() && profile.priority() > urgency {
                standing.move_up(profile.priority(), now, &self.shared);
                self.waiting[profile.priority().index()].push_back(trip);
            }
            return true;
        }
        false
    }

    /// Seat an explicit ride of `target`, whose cell it already reads. First the ride is
    /// followed to the cell `target` reads, if that is another's; see `resolve_target`. Then it goes by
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
        let (seat, state) =
            resolve_target(shared, index, target, self.refused[usize::from(target)]);
        if state == State::Queued {
            return false;
        }
        if state == State::Scheduled && seat.group() == 0 && seat.role() == Role::Follower {
            // What it rides is aboard a flight, and has yet to be told whose cell it reads.
            self.ride_beside(index, word, target, now);
            return true;
        }
        let cancelled = word.history().cancelled();
        // A request with an answer of its own is on a trip: seated or done, never refused.
        let refused =
            !cancelled && (!self.policy.accepts(word.profile()) || !seat.role().own_response());
        self.refused[usize::from(index)] = refused;
        // A waiting ride's word is the scheduler's to seat, so the seat fails for a cancel
        // only, which marks nothing.
        if cancelled || refused || !seat_word(shared, index, word, Role::Follower, seat.group()) {
            refuse(shared, index);
        } else if state == State::Done {
            finish(shared, index);
        } else {
            // Seated on trip zero is a direct departure, which has no trip until something
            // comes to ride it: this does. If its end came first, its answer is in its cell
            // already, put before the completion that ended it, and the ride reads it as the
            // ride of a finished request does.
            let trip = match seat.group() {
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
            // The first to board late says so in the trip's word, and reads there whether
            // the runner has ended the trip; whoever boards after it joins a list the
            // runner rings for already.
            if standing.runs
                && standing.late == 0
                && shared.groups.get(trip).join_late().progress().over()
            {
                // Its runner ended the trip with no word of this ride, and rings for
                // nobody: but what the ride reads was answered before that, or never will
                // be, so it is finished here, as the ride of a finished request is.
                finish(shared, index);
                return true;
            }
            link(shared, standing, index);
            // A ride queues at the urgency of what it rides, so it is above its trip only if
            // it was promoted since, and that promotion's entry found it waiting and did
            // nothing.
            let urgency = word.profile().priority();
            if standing.departed.is_none() && urgency > standing.urgency {
                standing.move_up(urgency, now, shared);
                self.waiting[urgency.index()].push_back(trip);
            }
        }
        true
    }

    /// A member of `trip` was promoted to `urgency`: the trip moves up if it is still waiting.
    fn raise(&mut self, trip: u16, urgency: Priority, now: &mut Now<'_>) {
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
        dispatch: &mut dyn FnMut(Dispatch),
    ) -> (usize, Option<Instant>) {
        // A rank a submission marked for itself, having found no room
        // (`Shared::waits_quietly`), is this scheduler's to clear from here, as one it
        // marked: when nothing waits at it.
        self.queued |= self.shared.status.load().queued();
        if self.quiet() {
            // Nothing to send, nothing timed, and no mark to clear.
            return (0, None);
        }
        let mut departed = 0;
        let mut next = None;
        departed += self.drive_exclusive(now, dispatch, &mut next);
        let mut fenced = self.shared.status.load().exclusive() != ExclusiveState::Open;
        let patience = nanos(self.policy.starvation_timeout);
        let overdue = self
            .oldest_deferred()
            .is_some_and(|since| now.nanos(&self.shared) >= since.saturating_add(patience));
        let order = if overdue {
            [
                Priority::Critical,
                Priority::Background,
                Priority::Interactive,
                Priority::BestEffort,
            ]
        } else {
            [
                Priority::Critical,
                Priority::Interactive,
                Priority::Background,
                Priority::BestEffort,
            ]
        };
        let hold = nanos(self.policy.batch_linger);
        // The ranks left with a trip waiting for a slot, to mark queued in the ledger.
        let mut blocked = 0;
        for urgency in order {
            let queue = urgency.index();
            // An overdue deferred trip goes before interactive work; see `ranks`.
            let overdue_here = overdue && urgency == Priority::Background;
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
                    self.shared.status.begin_drain();
                    departed += self.drive_exclusive(now, dispatch, &mut next);
                    continue;
                }
                if let Some(expiry) = self.held_until(trip, room, since, hold, now) {
                    // Held back to let the batch grow; the queue behind it is not.
                    sooner(&mut next, self.shared.at(expiry));
                    self.scratch.push_back(trip);
                    self.board(trip);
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
                    Attempt::Sent(work, Runs::Flight) => {
                        self.hand_flight(work, now);
                        departed += 1;
                    }
                    Attempt::Sent(work, runs) => {
                        hand_over(&self.shared, work, runs == Runs::Caller, dispatch);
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
            self.queued &= !stale;
            // A submission that marked one of those ranks for itself, and did not ring,
            // may be in the rank's ring unseen: then pass again for it.
            if lease::unmark(&self.shared.status, stale, |urgency| {
                self.consumer.peek_from(urgency).is_some()
            }) {
                self.shared.park_state.notify();
            }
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
    fn live(&self, trip: u16, urgency: Priority) -> Option<&Standing> {
        self.trips[trip as usize]
            .as_ref()
            .filter(|standing| standing.departed.is_none() && standing.urgency == urgency)
    }

    /// `trip` is a batch left held back to grow: say so in its key's word, with the seats
    /// it has left, so that a request that would only be seated on it takes a seat there
    /// and rings nobody (`Shared::joined_open_batch`). The last seat rings, and the pass it brings
    /// finds the batch full; the hold's end brings a pass of its own.
    ///
    /// Only a batch whose weight is not capped, which the word has no room to say. A batch
    /// the word cannot say, or a slot with another key's flight in it, is left as it was,
    /// and whoever comes for it rings.
    fn board(&mut self, trip: u16) {
        let Some(standing) = self.trips[usize::from(trip)].as_ref() else {
            return;
        };
        if standing.key == 0 || standing.weight_cap != u16::MAX {
            return;
        }
        let aboard = self
            .shared
            .groups
            .get(trip)
            .load()
            .members_up_to(standing.cap);
        let seats = standing.cap.saturating_sub(aboard);
        if seats < 2 {
            // Whoever takes the last seat rings, as it would with nothing said.
            return;
        }
        let rank = standing.urgency.index() as u8;
        if self
            .shared
            .flights
            .open_batch(standing.key, rank, standing.cap, seats)
        {
            self.boarding.push(standing.key);
        }
    }

    /// Take back every word that says a batch boards, at the start of a pass, before the
    /// rings are looked at and before any trip is retired: whoever took a seat is in a ring
    /// by now, and is seated by this pass; whoever comes from here rings, until the pass
    /// says again which batches board.
    fn unboard(&mut self) {
        for key in self.boarding.drain(..) {
            self.shared.flights.close_batch(key);
        }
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
        let word = self.shared.groups.get(trip).load();
        (word.open().batches()
            && word.members_up_to(cap) < cap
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
        dispatch: &mut dyn FnMut(Dispatch),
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
        let ledger = self.shared.status.load();
        if ledger.exclusive() == ExclusiveState::Draining
            && ledger.busy() != 0
            && now.get().saturating_duration_since(raised) < self.policy.drain_timeout
        {
            sooner(next, raised.checked_add(self.policy.drain_timeout));
            return 0;
        }
        // Drained, out of patience, or held already and short of a slot index last time.
        self.shared.status.hold_exclusive();
        match self.send(trip, now, true, false) {
            Some((work, runs)) => {
                debug_assert!(runs != Runs::Flight, "no flight is exclusive");
                hand_over(&self.shared, work, runs == Runs::Caller, dispatch);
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
    fn ranks(&self, urgency: Priority, overdue: bool) -> u8 {
        let own = queued_bit(urgency);
        if !overdue {
            return own;
        }
        let word = self.shared.status.load();
        let next_in_line =
            word.busy() > 0 && word.released(0).admits(urgency, self.policy.limit(urgency));
        if next_in_line {
            own | queued_bit(Priority::Interactive)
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
    fn ring_if_room(&self, urgency: Priority, fenced: bool) {
        if !fenced
            && self
                .shared
                .status
                .load()
                .admits(urgency, self.policy.limit(urgency))
        {
            self.shared.park_state.notify();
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
        self.shared.status.queue(new);
        self.queued |= new;
        true
    }

    /// Try to send `trip`, waiting at `urgency`: take an ordinary slot, with the weight the
    /// trip has gathered, or a passing one past a raised fence if the policy lets the leader's
    /// profile past, then a slot index.
    fn attempt(
        &mut self,
        trip: u16,
        urgency: Priority,
        fenced: bool,
        now: &mut Now<'_>,
    ) -> Attempt {
        let leader = self.trips[trip as usize]
            .as_ref()
            .expect("a waiting trip stands")
            .leader;
        let profile = self.shared.requests.get(leader).word().load().profile();
        // Settled: only this thread adds weight to a trip, and none once it departs.
        let weight = self.shared.groups.get(trip).load().weight();
        let taken: Result<bool, ()> = if fenced {
            if self.policy.bypasses_exclusive(profile) {
                self.shared
                    .status
                    .take_bypass(self.policy.bypass_slots)
                    .map(|_| true)
                    .map_err(|_| ())
            } else {
                Err(())
            }
        } else {
            self.shared
                .status
                .take(urgency, weight, self.policy.limit(urgency))
                .map(|_| false)
                .map_err(|_| ())
        };
        match taken {
            Ok(passing) => match self.send(trip, now, false, passing) {
                Some((dispatch, runs)) => Attempt::Sent(dispatch, runs),
                None => {
                    // No slot index after all: give the count back and wait.
                    if passing {
                        self.shared.status.release_bypass();
                    } else {
                        self.shared.status.release(weight);
                    }
                    Attempt::Blocked
                }
            },
            Err(()) if urgency == Priority::BestEffort && !fenced => Attempt::TurnAway,
            Err(()) => Attempt::Blocked,
        }
    }

    /// When the deferred trip at the front of its queue began to count its patience, in
    /// nanoseconds since the pool began, dropping stale entries ahead of it. Every deferred trip
    /// is stamped, as it is seated or as it becomes deferred, so `None` is an empty queue.
    fn oldest_deferred(&mut self) -> Option<u64> {
        let urgency = Priority::Background;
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
    ) -> Option<(Dispatch, Runs)> {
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
        let runs = match (standing.leased, standing.flight) {
            (_, true) => Runs::Flight,
            (true, false) => Runs::Caller,
            (false, false) => Runs::Runner,
        };
        // A trip still open to riders as it leaves may take one by its key at any moment,
        // and the scheduler finishes its members as it always has.
        standing.runs = runs == Runs::Runner
            && self.spare
            && !self
                .shared
                .groups
                .get(trip)
                .load()
                .open()
                .without(Sharing::Batch)
                .covers(Sharing::Coalesce);
        // Before the word says it departed: whoever completes a trip reads this once the
        // word has told it so.
        self.shared.heads[usize::from(trip)].store(
            sent_with(standing.leader, standing.last, standing.runs),
            core::sync::atomic::Ordering::Relaxed,
        );
        self.shared.groups.get(trip).start(slot);
        standing.departed = Some(departed);
        let dispatch = Dispatch {
            group: trip,
            slot,
            leader: standing.leader,
            last: standing.last,
            exclusive,
            bypass: passing,
        };
        standing.sent = Some(dispatch);
        Some((dispatch, runs))
    }

    /// Opportunistic work that found no room: the trip is abandoned and each member taken
    /// off it and refused, so it reads as refused, not done; the trip's progress says it
    /// never went. Unseating is the scheduler's alone, and comes first, so the finish that
    /// follows reads refused.
    fn turn_away(&mut self, trip: u16) {
        let Some(gone) = self.trips[trip as usize].take() else {
            return;
        };
        debug_assert!(
            !gone.flight,
            "only work that is never turned away leads a flight"
        );
        self.shared.groups.get(trip).finish();
        each_member(&self.shared, gone.leader, gone.last, |member| {
            self.shared.requests.get(member).word().detach();
            refuse(&self.shared, member);
        });
        if gone.key != 0 && self.open.remove(gone.key, trip) {
            self.shared.flights.unreserve(gone.key);
        }
        self.shared.groups.release(trip);
    }
}

/// Hand a departed trip to its runner: the dispatch closure, or the leader's caller, whose
/// lease word takes the grant and who is woken to run it. A caller that gave up before the
/// grant left `GONE` there, and nobody will run the trip, so the scheduler completes it here,
/// as a runner with nothing to do: the slot goes straight back.
fn hand_over<Req, Res>(
    shared: &Shared<Req, Res>,
    work: Dispatch,
    leased: bool,
    dispatch: &mut dyn FnMut(Dispatch),
) {
    probe!(Departed);
    if !leased {
        dispatch(work);
        return;
    }
    // The leader is on the trip and not finished, so its index is claimed and its lease word
    // is this claim's.
    let node = shared.requests.get(work.leader);
    if node.grant().grant(&work) {
        probe!(WakeGrant);
        node.wake();
    } else {
        complete(shared, &work, Notifier::Waits);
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

/// The seated request at `node` sits on `trip` from here, in the role it has: for a request
/// whose departure the scheduler gives a trip, or takes one from. A promotion or a cancel
/// may move the word meanwhile, each once. Returns its profile as the swap found it.
fn reseat(node: &crate::node::Node, trip: u16) -> crate::profile::Profile {
    let mut word = node.word().load();
    loop {
        let seated = Request::try_new(word.profile(), word.history(), word.role(), trip)
            .expect("a seat on a trip");
        match node.word().compare_exchange(word, seated) {
            Ok(_) => return word.profile(),
            Err(now) => word = now,
        }
    }
}

/// Seat `index` as `role` on `trip`, retrying past promotions. `false` if the
/// request was cancelled or is no longer waiting.
fn seat_word<Req, Res>(
    shared: &Shared<Req, Res>,
    index: u16,
    mut word: Request,
    role: Role,
    trip: u16,
) -> bool {
    let node = shared.requests.get(index);
    loop {
        if word.role().in_group() || word.history().cancelled() {
            return false;
        }
        match node.word().attach(word, role, trip) {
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
fn resolve_target<Req, Res>(
    shared: &Shared<Req, Res>,
    index: u16,
    target: u16,
    refused: bool,
) -> (Request, State) {
    let node = shared.requests.get(target);
    let (seat, state) = node.word_and_state();
    // Only the scheduler moves a request's claim, or a claimer once it is released, which
    // the ride's claim keeps it from: so this is what `target` reads, for as long as this runs.
    let leader = node.leader();
    if seat.role().own_response()
        || leader == 0
        || state == State::Queued
        || (refused && state == State::Rejected)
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
    node.word_and_state()
}

/// The next entry callers have pushed, the most urgent ring first, while its ring has share
/// left in this pass.
#[inline]
fn pop(consumer: &mut Consumer, left: &mut [usize; 4]) -> Option<(Priority, Entry)> {
    for urgency in Priority::ALL.into_iter().rev() {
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
fn adopt_alone<Req, Res>(shared: &Shared<Req, Res>) -> Option<(Priority, Entry)> {
    let (index, urgency, serial) = adopt(&shared.sole_waiter)?;
    Some((
        urgency,
        Entry {
            index,
            generation: serial,
        },
    ))
}

/// Is `request` on the list `top` heads, the latest to join first? For the scheduler, of the
/// list a hold's word shows. The links are read as they stand, and the flight may end
/// meanwhile, its list turned round and its requests claimed again: the answer is good
/// only if a swap from that word then takes, and the walk is no longer than the arena.
fn listed<Req, Res>(shared: &Shared<Req, Res>, top: u16, request: u16) -> bool {
    let mut at = top;
    for _ in 0..shared.requests.capacity() {
        if at == request {
            return true;
        }
        if at == 0 {
            return false;
        }
        at = shared.requests.get(at).next();
    }
    false
}

/// Link `index` on as the latest aboard `standing`'s trip. After the one before it, by that
/// one's link: but the first to board a trip that has left for a runner that finishes whom it
/// was sent with heads a list of its own, since the one before it is that runner's to finish,
/// and its index may be another request's by now.
fn link<Req, Res>(shared: &Shared<Req, Res>, standing: &mut Standing, index: u16) {
    if standing.runs && standing.late == 0 {
        standing.late = index;
    } else {
        shared.requests.get(standing.last).set_next(index);
    }
    standing.last = index;
}

/// Hand `act` each member of a trip, from `leader` to `last`, in the order they joined. Each
/// member's link is read before `act` has the member, since finishing it may free its index
/// for a caller to claim, and a claim clears the link.
fn each_member<Req, Res>(
    shared: &Shared<Req, Res>,
    leader: u16,
    last: u16,
    mut act: impl FnMut(u16),
) {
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
fn refuse<Req, Res>(shared: &Shared<Req, Res>, index: u16) {
    debug_assert!(
        !shared.requests.get(index).word().load().role().in_group(),
        "a refusal is a finish with no seat"
    );
    finish(shared, index);
}
