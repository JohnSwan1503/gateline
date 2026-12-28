//! The one thread that forms groups, hands out slots, and finishes what comes back.
//! Everything it owns is plain data, sized when the pool is made: the table from key to open
//! group, the groups waiting for a slot, the first and last member of each, the members between
//! linked through their nodes.
//! Everything it shares it moves by the words' single-instruction operations, so nothing here
//! takes a lock and nothing here loops on contention.
//!
//! A tick is: [`AtomicParkState::begin_tick`](crate::queue::AtomicParkState::begin_tick), then
//! retire the groups runners have completed, then attach what callers have pushed, then send
//! what can go.
//!
//! Retiring a group finishes its members, in order, the leader first. A follower reads its
//! leader's response in place, as one more reader of the leader's cell, counted on the leader
//! when the follower joined; the cell lives while any reader count holds it, whatever the order
//! of finishing, so the plain order asks nothing special of the common unshared group.
//!
//! Attaching a request means putting it in a group, but for an acquire that is all that waits,
//! which gets a slot with no group or waits where a give-back finds it; see `settle_sole`. If a
//! request's key names an open group that admits its kind, it joins, coalescing if the work is
//! identical or batching if it is merely to the same group, and is a follower or member of that
//! group. Otherwise it leads a new group, which waits for a slot in the order it came, by
//! priority. A promotion is a request pushed again into a higher ring: when it comes round, its
//! group moves up. An explicit follower, from [`Pool::follow`](crate::pool::Pool::follow),
//! names the request it follows instead of a key. It is resolved to the cell that request
//! reads, and attached to the group of the request whose cell that is, or finished at once if
//! that request already was; see `resolve_target`. A follower is decided after what it follows:
//! if that still waits when the follower comes round, it is attached first; see `attach`.
//!
//! Sending a group means taking a slot from the pool status, which is optimistic and never
//! loops, then claiming a slot index, starting the group, and handing a [`Dispatch`] to the
//! runner: the dispatch closure, or, for a request whose caller runs it, that caller, through
//! its grant word (see [`acquire`](crate::acquire)). A group that cannot take a slot marks its
//! rank queued in the pool status before it is left waiting, so a permit taken without the
//! scheduler does not pass it, and a release from then on notifies the scheduler if it would
//! let that rank's take through; the mark is cleared once nothing at that rank waits. An
//! exclusive group instead starts the drain and goes when the ordinary count has drained, which
//! the pool status tells the scheduler on its next tick, or when the policy's drain timeout
//! runs out, beside whatever is still busy; brief critical work may bypass the exclusive state
//! meanwhile. A batch with room lingers for the policy's batch linger to let it grow, and the
//! queue behind it does not. Best-effort work that finds no room is rejected rather than
//! queued: its group is abandoned and every request in it is detached and rejected, so each
//! reads as rejected, never as done.
//!
//! A caller under a driver may form a dispatch of its own, with no group. Work that shares
//! nothing does when nothing is left to decide: room, and nothing waiting at its priority or
//! above; see `acquire::dispatch_direct`. The scheduler hears of it only if a request follows
//! it by name, and then gives it a group as it stands, whose end is retired as any group's is;
//! see `adopt`.
//!
//! Work that coalesces by its key leads or joins its key's *flight*, in the key's slot of the
//! pool's [`flights`](crate::flights), and a flight's leader responds to and wakes whoever
//! joined it, with no tick; see `acquire::enter_flight`. The scheduler hears of a flight three
//! ways:
//!
//! - Its leader found no room and comes for a slot. It is queued in a group that is only its
//!   place in line, and when that group would start, the slot is handed to the leader as a
//!   grant and the group forgotten; see `lead_flight` and `hand_flight`.
//! - A request comes for the key that could not join the flight itself: submitted, or entered
//!   with no driver's clock, or more urgent than a flight that waits, or too late for one that
//!   left. Before the scheduler leads a group for a key it has no group open for, it reserves
//!   the key's slot, so that no caller leads or joins there. A flight the reservation shows is
//!   joined on the request's behalf, as its caller would have joined it, if the policy lets it
//!   follow; see `follow_flight`. A slot the reservation shows empty is given back to the
//!   callers, with the request as the next flight's leader, if it is one that may lead; see
//!   `Flights::yield_to`. Otherwise the request leads a group here, and the key is the
//!   scheduler's until that group is retired.
//! - Its leader went away with requests that had joined. The flight is handed over whole, under
//!   a reservation, and given a group, to be led again or ended as the policy says; see
//!   `adopt_lost`.
//!
//! Time is the tick's to read, not the caller's: a tick reads its [`Clock`] at most once, and
//! only for a decision that needs it. Background work's starvation timeout and a batch's linger
//! count from the tick that attaches the group's leader, which stamps the group only if one of
//! them will be asked of it: a background group, or a batch while the policy lets batches
//! linger. A group that becomes background by a promotion is stamped by the tick that moves it,
//! unless it was already. So unkeyed work that is neither background nor lingering costs no
//! clock read anywhere, and a tick that has only such work reads none. The one read a caller
//! makes is of the clock its driver handed the pool: as it leads a flight, for when the flight
//! left, or as it joins one that has left, for the policy's coalesce window.

mod keys;

use core::mem::ManuallyDrop;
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
    acquire::{
        self,
        Settled,
        adopt,
        hand_slot,
        leave_sole_waiter,
        offer,
    },
    flights::{
        CLOSED,
        FlightView,
    },
    group::Group,
    metrics::SchedulerCounters,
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
    status::{
        ExclusiveState,
        Limit,
        PoolStatus,
        queued_bit,
    },
    sync::{
        Ordering,
        fence,
    },
};

/// How many times a tick looks for a slot for an acquire that is all that waits, before it
/// attaches the acquire as it would any other; see `settle_sole`.
const LOOKS: usize = 4;

/// A group handed to a slot. The runner walks its members with
/// [`Pool::members`](crate::pool::Pool::members), performs it, then calls
/// [`Pool::complete`](crate::pool::Pool::complete) with it. A handful of numbers, so it is
/// `Copy` and handing one over allocates nothing.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Dispatch {
    /// The group's index: what [`Pool::complete`](crate::pool::Pool::complete) retires. Zero
    /// for a submission its own caller dispatched, which has no group unless something comes to
    /// follow it; `complete` ends that one by its leader.
    pub group: u16,
    /// The slot it holds, `1..=slots`: which connection or worker, say, performs it. Nothing
    /// else holds the slot until the group is completed.
    pub slot: u16,
    /// The request that leads it, and the first of its members.
    pub leader: u16,
    /// The last request that had joined when it started. The members are the leader, then each
    /// one that joined after it, to here. A follower that joins in flight joins after this one
    /// and is not among them: it reads the leader's response, in the leader's cell.
    pub last: u16,
    /// The exclusive job. It holds exclusive until completed.
    pub exclusive: bool,
    /// Admitted past the exclusive state, in a bypass slot.
    pub bypass: bool,
}

/// What a tick did, and when the scheduler next has something timed to do: a batch linger
/// expiring, background work's starvation timeout running out, the drain timeout running out. A
/// driver sleeps until `wake_at` or the next notification, whichever comes first.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Tick {
    /// How many groups were dispatched.
    pub dispatched: usize,
    /// When to tick again even if nothing notifies the scheduler.
    pub wake_at: Option<Instant>,
}

/// Where a tick gets the time. The core reads no clock of its own: a driver hands one to
/// [`Scheduler::tick`]. An [`Instant`] is a clock stopped there. A function, such as
/// `Instant::now`, is read at most once a tick, and only if the tick has something timed to
/// decide: a coalesce window, a batch linger, background work's starvation timeout, or the
/// drain timeout. Unkeyed work that is neither background nor lingering, and an idle tick, read
/// nothing.
///
/// Those two are the only clocks: the trait is sealed, so it names what `tick` accepts and
/// adds nothing anyone implements.
pub trait Clock: sealed::Sealed {
    /// The time, for the tick that asks.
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

/// A clock for tests, stopped: every reading is the same, a day after the first, which is later
/// than the beginning of any pool a run of the tests makes. Handed to a pool and ticked by, it
/// keeps what a test decides from turning on how long the machine took over it. A millisecond's
/// coalesce window is otherwise missed by a test the system takes off its processor between two
/// lines, and always under Miri, whose clock moves with the code it runs. A test that wants
/// time to have passed adds to it.
#[cfg(test)]
pub(crate) fn still() -> Instant {
    static AT: std::sync::OnceLock<Instant> = std::sync::OnceLock::new();
    *AT.get_or_init(|| Instant::now() + std::time::Duration::from_secs(86_400))
}

/// The time a tick decides by: read from its clock the first time a decision needs it, and
/// the same for the rest of the tick.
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

/// What the scheduler knows about a group that nobody else needs to. Its members are the
/// leader, then each one linked from the one before, in its node, to `last`.
struct GroupInfo {
    key: u64,
    cap: u16,
    /// The most the group may weigh: the least any member asked for.
    weight_cap: u16,
    leader: u16,
    /// The latest to join, whose node the next to join is linked from.
    last: u16,
    priority: Priority,
    /// When the tick that attached the leader read its clock, in nanoseconds since the pool
    /// began, for a group that something counts time from: background work, whose starvation
    /// timeout runs from here, and a batch while the policy lets batches linger, whose linger
    /// does. A group that becomes background later is stamped then. `None` for any other group,
    /// which is attached with no clock read and is never asked.
    since: Option<u64>,
    started_at: Option<Instant>,
    exclusive: bool,
    /// The leader's caller runs the group: its dispatch is granted to it, not dispatched.
    caller_runs: bool,
    /// The leader is an acquire: it wants a slot and nothing more, and nobody joins it. Under a
    /// driver the group is only its place in the queue, and is forgotten as it has its slot.
    bare: bool,
    /// The dispatch as it was sent, for a group that is retried or ended after its leader went
    /// away.
    sent: Option<Dispatch>,
    /// The group is only its leader's place in the queue: the request leads the flight in its
    /// key's [slot](crate::flights), where whoever shares it gathers, and waits here for a slot
    /// of the pool. Nothing joins the group, it names no key, and as it is dispatched the slot
    /// is handed to the leader and the group forgotten; see `hand_flight`.
    flight: bool,
    /// It went to a runner that finishes the members it was sent with as it completes the
    /// group (`pool::finish_sent`), so their links are not this scheduler's to write from
    /// then on, nor to read once the group is over.
    runs: bool,
    /// The first to join after the group left for such a runner, and zero if nobody has:
    /// whoever joins after is linked from it, to `last`, and all of them are this
    /// scheduler's to finish.
    late: u16,
    /// A newer group has its key's name: a request for the key that could not join this
    /// one led a group of its own (`join_or_lead`). Nothing joins this group from then on,
    /// since the scheduler joins by the name, and the key's one reservation is the newer
    /// group's to give up. So it is not said to be an open batch (`open_batch`).
    passed: bool,
}

/// Who a started group is handed to.
#[derive(Clone, Copy, PartialEq, Eq)]
enum RunBy {
    /// The dispatch closure's runner.
    Runner,
    /// The leader's own caller, through its grant word.
    Caller,
    /// The leader's own caller, as the leader of its key's flight: the slot alone, with the
    /// group forgotten.
    FlightLeader,
}

/// What came of trying to send a group.
enum Attempt {
    /// It started: hand it over, to whoever runs it.
    Dispatched(Dispatch, RunBy),
    /// It was the place of an acquire, and is forgotten: hand the request at `index` this slot,
    /// taken with this weight.
    Handed { index: u16, slot: u16, weight: u16 },
    /// It cannot take a slot now, and waits.
    Blocked,
    /// Best-effort work with no room: reject it.
    Reject,
}

impl GroupInfo {
    /// The group moves up to `priority`, from below it. Work that becomes background, as only
    /// best-effort work can, counts its starvation timeout from here, unless it was timed already.
    fn move_up<Req, Res>(
        &mut self,
        priority: Priority,
        now: &mut Now<'_>,
        shared: &Shared<Req, Res>,
    ) {
        debug_assert!(priority > self.priority, "a group only moves up");
        self.priority = priority;
        if priority == Priority::Background && self.since.is_none() {
            self.since = Some(now.nanos(shared));
        }
    }
}

/// What the scheduler publishes for callers that take a slot or join a flight without it:
/// each priority's limit and `accepts`, for acquires, and each priority's coalesce window in
/// nanoseconds, for flights.
type Published = (
    [Limit; 4],
    fn(crate::profile::Profile) -> bool,
    [u64; 4],
    bool,
    bool,
    [Option<u16>; 4],
);

/// Owned by the one scheduler thread. Drive it with [`Scheduler::tick`], and between ticks
/// [`Scheduler::try_park`] says whether it may sleep. [`driver`](crate::driver) has that loop
/// ready made, for a thread and for a tokio task.
///
/// ## Dropping it closes the pool
///
/// A pool gives nothing out without its scheduler, so the scheduler does not go quietly:
/// when it is dropped the pool is closed, for good. That is what a driver's `stop` comes to,
/// and what is left of a driver whose runtime shut down under it, or whose dispatch
/// panicked.
///
/// Whoever waited for a slot, for a group to run in, or for a flight to lead is told so at
/// once, and whoever asks from then on is told as it asks, whether or not a slot is free:
/// [`Error::Closed`](crate::Error::Closed), [`Outcome::Closed`](crate::Outcome::Closed),
/// [`Entered::Closed`](crate::Entered::Closed). Nobody is left waiting.
///
/// What already had a slot keeps it. A permit is given back as ever; a group a runner was
/// handed is completed as ever, and its members read their responses; a caller that leads a
/// flight finishes it for whoever had joined. A scheduler that goes with a panic closes the
/// pool too, as far as the tick that panicked left it able to: see [`Scheduler::tick`].
#[must_use = "dropping the scheduler closes the pool"]
pub struct Scheduler<Req, Res>(ManuallyDrop<Core<Req, Res>>);

/// What a [`Scheduler`] is: every word of it. Apart from the type callers hold so that a
/// scheduler that is dropped can leave it with the pool, to be ticked by whoever still has
/// something to say to it; see [`Core::close`].
pub(crate) struct Core<Req, Res> {
    shared: Arc<Shared<Req, Res>>,
    policy: Policy,
    consumer: Consumer,
    retired: StackConsumer,
    /// The open group for each key, if any.
    open: Keys,
    /// By group index.
    groups: Vec<Option<GroupInfo>>,
    /// Groups waiting for a slot, by priority, in order, each with room for every group from the
    /// start. Entries may be stale; see `dispatch_waiting`.
    waiting: [VecDeque<u16>; 4],
    /// Where `dispatch_waiting` parks what it keeps while it scans a queue. Empty between
    /// ticks, and keeps its buffer.
    scratch: VecDeque<u16>,
    /// The exclusive group that has started the drain, and when it did, until it is retired.
    exclusive: Option<(u16, Instant)>,
    /// By request index: was the explicit follower there rejected for anything but a cancel? A
    /// follower of one that was is rejected too; see `resolve_target`. Written as
    /// `attach_follower` decides each follower.
    rejected: Vec<bool>,
    /// Followers put off while what they follow is attached first, the last put off the first
    /// attached; see `attach`. Empty between attaches, with room for every request from the
    /// start.
    first: Vec<u16>,
    /// By priority: the most a tick takes from that ring, its capacity. See `attach_queued`.
    shares: [usize; 4],
    /// The ranks this scheduler has marked queued in the pool status, which it alone moves.
    queued: u8,
    /// The ranks this tick's pass has tried and left waiting for a slot, a mask of
    /// [`queued_bit`]s: a slot that comes back while the pass goes on is theirs before it is
    /// any rank's the pass tries after them; see `owed_ahead`. Cleared as a tick begins, and
    /// read by nothing between ticks.
    held: u8,
    /// The marks this scheduler holds for nothing that waits any more, since this tick sent
    /// off the one group that waited ahead of an acquire it popped (`serve_one_ahead`): no
    /// bar to leaving that acquire in the sole waiter's place. Cleared as a tick begins.
    served: u8,
    /// Groups this tick sent off as it attached, for the count it reports.
    early: usize,
    /// Does the pool keep a group to spare for every slot (`pool::groups_for`)? Then a runner
    /// finishes the members it was sent with.
    spare: bool,
    /// What this scheduler last said in [`Shared::tight`](crate::pool::Shared), which it
    /// alone stores.
    tight: bool,
    /// What was last published to callers, to see the policy change.
    published: Published,
    /// What this scheduler counts, for `Pool::metrics`: in fields of
    /// its own, stored for readers as a tick ends.
    counters: SchedulerCounters,
    /// Has the policy been lent out to be changed since it was last looked at for
    /// publishing? [`policy_mut`](Scheduler::policy_mut) is the only way to it, and says so
    /// here, so a tick that finds this down works nothing out.
    policy_lent: bool,
    /// The keys of the batches this scheduler has said are open, in their keys' words, since
    /// its last tick began; see `open_batch`.
    open_batches: Vec<u64>,
    /// What this scheduler last said in `PublishedPolicy::open_batches`, which it alone stores.
    had_open_batches: bool,
    /// By request index: the group the scheduler gave the direct dispatch that request leads,
    /// when it adopted it, or zero; see `adopt`. Whoever ends the dispatch names the request.
    adopted: Vec<u16>,
    /// By request index: the group on which the leader of a flight waits for its slot, or
    /// zero; see `lead_flight`.
    leading: Vec<u16>,
    /// By request index: the leader of the flight the scheduler joined that request to; see
    /// `follow_flight`. Read only for a promotion of such a request, which only a request the
    /// scheduler attached can have.
    following: Vec<u16>,
    /// The rank whose first groups are in [the line](crate::acquire#the-line), while this
    /// scheduler has it open.
    lined: Option<Priority>,
    /// How many times this scheduler has opened the line.
    openings: u64,
    /// Which ranks' rings are open, while this scheduler does not pop them; see
    /// [the line](crate::acquire#the-line).
    opened: u8,
    /// How many of the line's groups are forgotten already, since their acquires were handed
    /// their slots.
    settled: usize,
}

impl<Req, Res> Scheduler<Req, Res> {
    pub(crate) fn new(
        shared: Arc<Shared<Req, Res>>,
        policy: Policy,
        consumer: Consumer,
        retired: StackConsumer,
    ) -> Scheduler<Req, Res> {
        Scheduler(ManuallyDrop::new(Core::new(
            shared, policy, consumer, retired,
        )))
    }

    /// The policy the scheduler decides by.
    pub fn policy(&self) -> &Policy {
        self.0.policy()
    }

    /// The policy, to change between ticks. The next tick decides by it, and stores its limits
    /// and `accepts` for [permits taken without the scheduler](crate::pool::Pool::acquire),
    /// which go by the old ones until then.
    pub fn policy_mut(&mut self) -> &mut Policy {
        self.0.policy_mut()
    }

    /// One tick: look, retire, attach, dispatch. `wake_at` is the soonest moment something
    /// changes with no notification to say so: a batch linger expiring, background work's
    /// starvation timeout running out, an exclusive job's drain timeout running out.
    ///
    /// The time comes from `clock`: an [`Instant`], or a function such as `Instant::now` that
    /// the tick reads only if it has something timed to decide; see [`Clock`].
    ///
    /// A tick is bounded. It takes at most a ring's capacity from each priority's ring, which
    /// is all a ring can hold, so it sweeps everything that was waiting when it began, stale
    /// entries included, and only entries pushed while it runs can reach the bound: a flood of
    /// requests submitted and dropped as fast as the tick frees their indices. Then it leaves
    /// the rest for the next tick and notifies the scheduler, so
    /// [`try_park`](Scheduler::try_park) says to tick again, and dispatches and the driver's
    /// turn to yield are not held up. And it retires what had ended when it came to that: a
    /// group that ends later in the tick is the next tick's, which whoever ended it notifies
    /// the scheduler for.
    ///
    /// The clock, like `dispatch`, is the caller's code running inside the tick. If either
    /// panics, the tick unwinds part-way through, and what it had begun stays half done: a
    /// group taken from its queue and not put back, say. No later tick repairs that.
    /// `Instant::now` does not panic. A scheduler dropped by such a panic still closes the
    /// pool, and whoever waits is told, but for the members of a group the tick had started
    /// and not handed over: their dispatch went with the panic.
    #[inline]
    pub fn tick(&mut self, clock: impl Clock, dispatch: &mut dyn FnMut(Dispatch)) -> Tick {
        self.0.tick(clock, dispatch)
    }

    /// After a tick that found nothing more to do: may the thread sleep? `true` if nothing has
    /// notified the scheduler since the tick looked, and from then on the next notification
    /// calls what [`Pool::on_notify`](crate::pool::Pool::on_notify) set, once. `false` if
    /// something notified it meanwhile: tick again. One `fetch_or`.
    #[inline]
    pub fn try_park(&self) -> bool {
        self.0.try_park()
    }

    /// Has anything notified the scheduler since the last tick looked? One load and no write,
    /// so a driver that spins before it parks can watch it without taking the park state's line
    /// from producers, and without telling them it sleeps: a notification while it spins costs
    /// the producer no wake.
    #[inline]
    pub(crate) fn notified(&self) -> bool {
        self.0.notified()
    }

    /// Notify the scheduler, as a producer does, with nobody to wake: for whoever ticked in the
    /// driver's place and now wakes it, so that its park fails and it ticks for itself.
    #[cfg(feature = "tokio")]
    pub(crate) fn notify(&self) {
        self.0.notify();
    }

    /// Could a tick ever name a time to tick again? Only if the policy times something: a batch
    /// linger, background work's starvation timeout, or the drain timeout, short enough to name
    /// a moment; a linger or a timeout as long as `Duration::MAX` never runs out. A driver with
    /// no timer of its own may ask before it relies on not needing one.
    #[cfg(feature = "tokio")]
    pub(crate) fn times_anything(&self) -> bool {
        self.0.times_anything()
    }

    /// Groups waiting for a slot, stale entries included.
    pub fn waiting(&self) -> usize {
        self.0.waiting()
    }

    /// Room in the waiting queues and the scratch together, to see that a warm scheduler
    /// allocates nothing.
    #[cfg(test)]
    pub(crate) fn waiting_capacity(&self) -> usize {
        self.0.waiting_capacity()
    }

    /// For tests: `Core::follow_under`.
    #[cfg(test)]
    pub(crate) fn follow_under(
        &mut self,
        seen: FlightView,
        key: u64,
        index: u16,
        clock: impl Clock,
    ) -> bool {
        self.0.follow_under(seen, key, index, clock)
    }
}

impl<Req, Res> Drop for Scheduler<Req, Res> {
    /// The scheduler goes, and the pool is closed; see [`Scheduler`].
    fn drop(&mut self) {
        // SAFETY: taken once, here, where nothing reads `self.0` again.
        let core = unsafe { ManuallyDrop::take(&mut self.0) };
        core.close();
    }
}

/// What a closed pool's policy takes: nothing.
fn nothing(_: crate::profile::Profile) -> bool {
    false
}

impl<Req, Res> Core<Req, Res> {
    fn new(
        shared: Arc<Shared<Req, Res>>,
        policy: Policy,
        consumer: Consumer,
        retired: StackConsumer,
    ) -> Core<Req, Res> {
        let capacity = shared.groups.capacity();
        let groups = (0..=capacity).map(|_| None).collect();
        let queue = || VecDeque::with_capacity(capacity as usize);
        let requests = usize::from(shared.requests.capacity());
        let rejected = vec![false; requests + 1];
        let spare = usize::from(capacity) >= requests + usize::from(shared.slots.capacity());
        let mut shares = [0; 4];
        for priority in Priority::ALL {
            shares[priority.index()] = shared.queue.ring(priority).capacity();
        }
        Core {
            shared,
            consumer,
            retired,
            open: Keys::for_groups(capacity),
            groups,
            waiting: [(); 4].map(|()| queue()),
            scratch: queue(),
            exclusive: None,
            rejected,
            first: Vec::with_capacity(requests),
            shares,
            queued: 0,
            held: 0,
            served: 0,
            early: 0,
            tight: false,
            spare,
            counters: SchedulerCounters::new(),
            policy_lent: false,
            published: (
                policy.every_limit(),
                policy.accepts,
                policy.coalesce_windows(),
                policy.batch_linger != Duration::ZERO,
                policy.reject_below_floor,
                policy.request_limits,
            ),
            open_batches: Vec::with_capacity(requests),
            had_open_batches: false,
            adopted: vec![0; requests + 1],
            leading: vec![0; requests + 1],
            following: vec![0; requests + 1],
            lined: None,
            openings: 0,
            settled: 0,
            opened: 0,
            policy,
        }
    }

    /// [`Scheduler::policy`].
    fn policy(&self) -> &Policy {
        &self.policy
    }

    /// [`Scheduler::policy_mut`].
    fn policy_mut(&mut self) -> &mut Policy {
        self.policy_lent = true;
        &mut self.policy
    }

    /// [`Scheduler::tick`].
    fn tick(&mut self, mut clock: impl Clock, dispatch: &mut dyn FnMut(Dispatch)) -> Tick {
        let mut now = Now::new(&mut clock);
        probe!(Tick);
        #[cfg(gateline_probe)]
        let did = {
            use crate::probe::{
                Event,
                local,
            };
            || local(Event::Retired) + local(Event::Attached) + local(Event::Dispatched)
        };
        #[cfg(gateline_probe)]
        let before = did();
        self.shared.park_state.begin_tick();
        (self.held, self.served) = (0, 0);
        if !self.close_rings() {
            // Pairs with the fence of an acquire that waits by its rank's mark; see
            // `acquire::rests_on_mark`. The closing has one of its own.
            fence(Ordering::SeqCst);
        }
        self.look_along_line();
        self.close_batches();
        self.publish_policy();
        self.retire();
        // The line stays open until here, so that slots go on from hand to hand while the
        // scheduler attaches whoever goes in it next.
        self.attach_queued(&mut now);
        self.close_line();
        let (dispatched, next) = self.dispatch_waiting(&mut now, dispatch);
        let dispatched = dispatched + core::mem::take(&mut self.early);
        self.publish_tight();
        let has_open_batches = !self.open_batches.is_empty();
        if has_open_batches != self.had_open_batches {
            self.had_open_batches = has_open_batches;
            self.shared.published.publish_open_batches(has_open_batches);
        }
        self.shared.metrics.flush(&mut self.counters);
        #[cfg(all(test, feature = "metrics"))]
        self.check_waiting();
        #[cfg(gateline_probe)]
        if did() == before {
            probe!(TickIdle);
        }
        Tick {
            dispatched,
            wake_at: next,
        }
    }

    /// Say whether this tick leaves the pool with no room for interactive work, if that
    /// has changed: what a submission goes by before it looks for itself. One load of the
    /// pool status, and a store when the pool has filled or emptied since the last tick.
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

    /// [`Scheduler::try_park`].
    #[inline]
    fn try_park(&self) -> bool {
        self.shared.park_state.park()
    }

    /// [`Scheduler::notified`].
    #[inline]
    fn notified(&self) -> bool {
        self.shared.park_state.is_notified()
    }

    /// [`Scheduler::notify`].
    #[cfg(feature = "tokio")]
    fn notify(&self) {
        self.shared.park_state.notify();
    }

    /// [`Scheduler::times_anything`].
    #[cfg(feature = "tokio")]
    fn times_anything(&self) -> bool {
        let policy = &self.policy;
        let ends = |duration: Duration| nanos(duration) != u64::MAX;
        (policy.batch_linger != Duration::ZERO && ends(policy.batch_linger))
            || ends(policy.starvation_timeout)
            || policy.drain_timeout != Duration::MAX
    }

    /// [`Scheduler::waiting`].
    #[inline]
    fn waiting(&self) -> usize {
        self.waiting.iter().map(VecDeque::len).sum()
    }

    /// [`Scheduler::waiting_capacity`].
    #[cfg(test)]
    fn waiting_capacity(&self) -> usize {
        self.waiting.iter().map(VecDeque::capacity).sum::<usize>() + self.scratch.capacity()
    }

    /// Permits taken without the scheduler go by its limits and `accepts`: store them again if
    /// the policy has changed since. One test of a flag when nobody has had the policy to
    /// change, as on nearly every tick.
    #[inline]
    fn publish_policy(&mut self) {
        if self.policy_lent {
            self.policy_lent = false;
            self.publish_changes();
        }
    }

    /// [`publish_policy`](Core::publish_policy), once the policy has been lent out: what
    /// callers go by is worked out again, and stored if it is not what was stored last.
    ///
    /// A give-back decides whether to notify the scheduler by the limits, read after the pool
    /// status word it moved; see `acquire::wanted`. So once new limits are stored, the marks
    /// already in the pool status are marked again, one `fetch_or` that changes no bit: a
    /// give-back whose word comes after it reads the new limits, and one whose word came before
    /// is in the word this tick takes by.
    #[cold]
    #[inline(never)]
    fn publish_changes(&mut self) {
        let (limits, may_take) = (self.policy.every_limit(), self.policy.accepts);
        let windows = self.policy.coalesce_windows();
        let lingers = self.policy.batch_linger != Duration::ZERO;
        let rejects = self.policy.reject_below_floor;
        // As set, not as resolved: the pool's room does not change, so the limits as set say
        // whether the resolved ones would.
        let room = self.policy.request_limits;
        if limits != self.published.0
            || !core::ptr::fn_addr_eq(may_take, self.published.1)
            || windows != self.published.2
            || lingers != self.published.3
            || rejects != self.published.4
            || room != self.published.5
        {
            self.shared.published.publish(limits, may_take);
            self.shared.published.publish_coalesce_windows(windows);
            self.shared.published.publish_lingers(lingers);
            self.shared.published.publish_reject_below_floor(rejects);
            self.shared.published.publish_request_limits(
                self.policy
                    .resolved_request_limits(self.shared.requests.capacity()),
            );
            self.published = (limits, may_take, windows, lingers, rejects, room);
            if self.queued != 0 {
                self.shared.status.queue(self.queued);
            }
        }
    }

    /// Groups completed by whoever ran them: finish the members, forget the group, free its
    /// index.
    ///
    /// A group is retired on its own side's word only: one a caller leads when the entry is
    /// marked [`LED`], as its leader's completion is, and one a runner was handed when it is
    /// not. An entry from the other side is a runner's `complete` of a dispatch it was never
    /// handed: a bug, but one safe code can write, and acting on it would finish members whose
    /// payloads their leader may hold lent, and free them under it. It is dropped.
    ///
    /// A tick takes the stack once, and what ends while it goes through that waits for the next
    /// tick, which whoever put it there notifies the scheduler for: a second look at the top is
    /// a second claim on the line every pusher writes, and sixteen tasks submitting to four
    /// slots read 689 ns a request with it against 663 without. All but what the tick puts
    /// there itself, a lost group it ends with nobody left to lead it: for that it takes the
    /// stack again, so a tick retires what it finds lost.
    fn retire(&mut self) {
        while self.retire_taken() {}
    }

    /// Take the stack and retire what is on it. Returns whether this ended a group itself, and
    /// so put one there.
    fn retire_taken(&mut self) -> bool {
        self.retired.take_all();
        let mut ended = false;
        // Bare group indices, with no generation: a group's index cannot be claimed again before it
        // is popped here, since only the scheduler frees group indices, and only after this.
        while let Some(entry) = self.retired.pop() {
            // A direct dispatch the scheduler adopted is named by its leader, since whoever
            // ends it was never told its group.
            let direct = entry & DIRECT != 0;
            let mut group = if direct {
                core::mem::take(&mut self.adopted[usize::from(entry as u16)])
            } else {
                entry as u16
            };
            if entry & LEADER_LOST != 0 {
                if direct && group == 0 {
                    // A flight lost after somebody joined: it has no group until now.
                    group = self.adopt_lost(entry as u16);
                }
                ended |= self.retry_lost(group);
                continue;
            }
            let led = entry & LED != 0;
            let Some(done) = self.groups[group as usize].take_if(|info| info.caller_runs == led)
            else {
                continue;
            };
            probe!(Retired);
            if direct {
                // What a runner's or a leader's completion does for a group it can name: the
                // group closed and over, and its slot and its weight back.
                let word = self.shared.groups.get(group);
                word.close();
                let weight = word.finish().weight();
                let sent = done.sent.expect("adopted in flight");
                self.shared.slots.release(sent.slot);
                self.shared.status.release(weight);
            }
            debug_assert!(
                !done.flight,
                "a flight's group is forgotten as it is dispatched"
            );
            // Whoever the group left with: its runner finished them, if it says so, and their
            // links are not to be read. Then whoever joined after it left such a runner.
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
            if done.key != 0 && self.open.remove(done.key, group) {
                self.shared.flights.unreserve(done.key);
            }
            self.shared.groups.release_alone(group);
        }
        ended
    }

    /// Give the direct dispatch the request at `leader` leads a group of the scheduler's own,
    /// as it stands, started on its slot with its leader attached, so that an explicit follower
    /// of it has a group to be attached to, and so that it is retired as any group is. Returns
    /// the group.
    ///
    /// For work that shares nothing, whose grant word the scheduler has just marked adopted:
    /// the dispatch stands until the scheduler ends it, since whoever runs it can no longer
    /// end it alone, and puts its end where the scheduler finds it; so the request's fields
    /// are its own, and its grant word keeps its slot. Nothing joins such a group by key.
    #[cold]
    #[inline(never)]
    fn adopt(&mut self, leader: u16) -> u16 {
        probe!(Adopted);
        // Every group has a leader, and no request leads two, so there is one for this leader.
        let group = self.claim_group().expect("a group for every leader");
        let shared = &self.shared;
        let node = shared.requests.get(leader);
        let (slot, runner) = node.grant().adopted_slot();
        let profile = reattach(node, group);
        shared
            .groups
            .get(group)
            .reset(Group::new(Sharing::Unshared, node.weight()));
        shared.groups.get(group).start(slot);
        shared.heads[usize::from(group)]
            .store(u64::from(leader), core::sync::atomic::Ordering::Relaxed);
        let dispatch = Dispatch {
            group,
            slot,
            leader,
            last: leader,
            exclusive: false,
            bypass: false,
        };
        self.groups[usize::from(group)] = Some(GroupInfo {
            key: 0,
            cap: node.max_batch_size(),
            weight_cap: node.max_batch_weight(),
            leader,
            last: leader,
            priority: profile.priority(),
            since: None,
            started_at: Some(shared.epoch),
            exclusive: false,
            caller_runs: !runner,
            bare: false,
            sent: Some(dispatch),
            flight: false,
            runs: false,
            late: 0,
            passed: false,
        });
        self.adopted[usize::from(leader)] = group;
        group
    }

    /// A flight was lost, its leader gone before finishing, after somebody joined: give it a
    /// group of the scheduler's own, as it stands, started on its slot, with its leader and
    /// everyone on its list attached, so that it is led again or ended as any lost group is,
    /// and retired as any group is. Returns the group.
    ///
    /// Its leader closed its list as it went, and left the head of it in its own link, with a
    /// reservation on the key in the scheduler's name, taken before the slot was freed: so no
    /// flight for the key has begun since, the moment this one left is still in the slot, and
    /// the group is named for the key under that reservation, as any group the scheduler leads
    /// for a key is. Each request on the list is attached to the group as a follower, as the
    /// scheduler attaches any follower: one more reader of the leader's cell, whose response it
    /// reads, and a link from the member before. One whose key is not the leader's, two keys
    /// with one tag, is sent back to be attached afresh.
    #[cold]
    #[inline(never)]
    fn adopt_lost(&mut self, leader: u16) -> u16 {
        probe!(Adopted);
        let group = self.claim_group().expect("a group for every leader");
        let shared = &self.shared;
        let node = shared.requests.get(leader);
        let (slot, bypass) = node.grant().flight_lost();
        let (key, weight) = (node.key(), node.weight());
        let profile = reattach(node, group);
        shared
            .groups
            .get(group)
            .reset(Group::new(profile.sharing(), weight));
        shared.groups.get(group).start(slot);
        shared.heads[usize::from(group)]
            .store(u64::from(leader), core::sync::atomic::Ordering::Relaxed);
        let left = shared.flights.since(key);
        shared.flights.stamp(key, CLOSED);
        let mut last = leader;
        let mut follower = acquire::reversed(shared, node.next());
        while follower != 0 {
            let follower_node = shared.requests.get(follower);
            let next = follower_node.next();
            if follower_node.key() == key {
                reattach(follower_node, group);
                // SAFETY: for this index's one claim through its leader, which it has not
                // had. The leader is not finished while its group stands.
                unsafe { node.readers().add_unchecked() };
                follower_node.set_leader(leader);
                let _ = shared
                    .groups
                    .get(group)
                    .join(Sharing::Coalesce, u16::MAX, 0, u16::MAX);
                shared.requests.get(last).set_next(follower);
                last = follower;
            } else {
                acquire::send_on(shared, {
                    follower_node.set_next(0);
                    follower
                });
            }
            follower = next;
        }
        self.groups[usize::from(group)] = Some(GroupInfo {
            key,
            cap: u16::MAX,
            weight_cap: node.max_batch_weight(),
            leader,
            last,
            priority: profile.priority(),
            since: None,
            started_at: Some(shared.at(left).unwrap_or(shared.epoch)),
            exclusive: false,
            caller_runs: true,
            bare: false,
            sent: Some(Dispatch {
                group,
                slot,
                leader,
                last: leader,
                exclusive: false,
                bypass,
            }),
            flight: false,
            runs: false,
            late: 0,
            passed: false,
        });
        // One reservation for each key named in the table: the leader's, unless a group the
        // scheduler leads for the key has reserved it already.
        if self.open.get(key).is_some() {
            shared.flights.unreserve(key);
        } else {
            let named = self.open.insert(key, group);
            debug_assert!(named, "a slot for every group");
        }
        group
    }

    /// A request of `priority` has joined the flight `seen` shows in `key`'s slot, which waits
    /// for its slot of the pool; `seen` is the word as it stands, under this scheduler's
    /// reservation. The flight moves up to that priority if it is higher: in its word, and on
    /// the group its leader waits on, if it has come for one.
    ///
    /// The word is what every party goes by. A leader that has yet to come for its place in the
    /// queue is given a group at the priority its word says ([`lead_flight`]). A leader that
    /// waits as the sole waiter, where whoever gives a slot back hands it that slot, is taken
    /// from there by the tick that moved it up and attached at that priority (`settle_sole`),
    /// or finds its word moved up as it comes to rest there, and notifies the scheduler. And a
    /// caller no more urgent than the flight now waits at joins it by the word, with no tick.
    ///
    /// A swap that fails found the flight gone: it left at that instant, on a slot somebody
    /// gave back, or ended, and has nothing to move up.
    ///
    /// [`lead_flight`]: Core::lead_flight
    fn raise_flight(&mut self, key: u64, seen: FlightView, priority: Priority, now: &mut Now<'_>) {
        let rank = priority.index() as u8;
        if rank <= seen.waits() || !self.shared.flights.raise(key, seen, rank) {
            return;
        }
        match self.leading[usize::from(seen.leader())] {
            0 => {}
            group => self.raise(group, priority, now),
        }
    }

    /// The request at `index`, which the scheduler joined to a flight
    /// ([`follow_flight`](Core::follow_flight)) and which is in no group, was promoted to
    /// `priority`: the flight moves up, if it still waits. Which flight, the scheduler noted
    /// as it joined the request, by its leader; the note may be of a flight that is over,
    /// so the list of the flight the reservation shows is walked for the request first, and the
    /// move is a swap from the word the reservation returned, as for a follower put beside it
    /// ([`follow_beside`](Core::follow_beside)).
    #[cold]
    #[inline(never)]
    fn raise_joined(&mut self, index: u16, priority: Priority, now: &mut Now<'_>) {
        let leader = self.following[usize::from(index)];
        let key = self.shared.requests.get(leader).key();
        let seen = self.shared.flights.reserve(key);
        if seen.has_flight()
            && seen.leader() == leader
            && seen.waits() != 0
            && listed(&self.shared, seen.top(), index)
        {
            self.raise_flight(key, seen, priority, now);
        }
        self.shared.flights.unreserve(key);
    }

    /// `index` is an explicit follower of `target`, a request the scheduler joined to the
    /// flight in its key's slot ([`follow_flight`](Core::follow_flight)), which is still
    /// on that flight's list: it will read its leader's response, and nothing says whose yet.
    /// The follower is joined to the same flight, beside it, as one more request on the list
    /// for whoever ends the flight to respond to and wake; with no window, as a follower of a
    /// request in a group has none, and moving a flight that waits up to its own priority. It
    /// keeps its claim on `target`, and the word of it, until whoever ends the flight moves it
    /// to the leader's cell (`acquire::finish_flight`); so a follower that is sent back with a
    /// flight that will not carry it is a follower of `target` still.
    ///
    /// Which flight that is, the scheduler noted as it joined `target`: by its leader, whose
    /// key picks the slot. The note may be of a flight that is over, and the leader's index
    /// another request's by now, leading another flight. So the list of the flight the
    /// reservation shows is walked for `target` first, and the swap that follows is from the
    /// word the reservation returned: it takes only if that flight stood all the while, with
    /// `target` on it.
    ///
    /// If the flight ended first, `target` is getting its response at this instant, on another
    /// thread, or has been handed on to the scheduler, and its entry is on its way: the
    /// follower is pushed again, to be decided by the tick that finds `target` decided.
    #[cold]
    #[inline(never)]
    fn follow_beside(&mut self, index: u16, word: Request, target: u16, now: &mut Now<'_>) {
        let shared = &self.shared;
        let cancelled = word.history().cancelled();
        if cancelled || !self.policy.accepts(word.profile()) {
            self.rejected[usize::from(index)] = !cancelled;
            reject(shared, index);
            return;
        }
        let node = shared.requests.get(index);
        let leader = self.following[usize::from(target)];
        let key = shared.requests.get(leader).key();
        let seen = shared.flights.reserve(key);
        if seen.has_flight() && seen.leader() == leader && listed(shared, seen.top(), target) {
            if !attach_word(shared, index, word, Role::Follower, 0) {
                // Cancelled at this instant.
                shared.flights.unreserve(key);
                reject(shared, index);
                return;
            }
            node.set_next(seen.top());
            if shared.flights.join(key, seen, index).is_ok() {
                shared.flights.unreserve(key);
                self.rejected[usize::from(index)] = false;
                self.following[usize::from(index)] = leader;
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

    /// For a follower of the request at `owner`, which is attached to no group: the group of
    /// the direct dispatch it leads, adopted here if it is still in flight, or `None` if its
    /// end came first. Work that shares nothing, so its grant word arbitrates; a ticket holds
    /// the request, so the index is still its own.
    #[cold]
    #[inline(never)]
    fn adopt_followed(&mut self, owner: u16) -> Option<u16> {
        self.shared
            .requests
            .get(owner)
            .grant()
            .adopt()
            .then(|| self.adopt(owner))
    }

    /// The caller leading `group` went away before finishing it. If the policy retries the
    /// leader's profile, grant the group, slot and all, to the next member in the group whose
    /// caller runs its own work and has not gone: one swap on its grant word, which a member
    /// giving up at that instant finds, and loses the group again. Otherwise, or with nobody to
    /// lead it, complete it, so its members read what the leader left them, and the slot comes
    /// back. Returns whether it completed it.
    fn retry_lost(&mut self, group: u16) -> bool {
        let Some(info) = self.groups[group as usize].as_ref() else {
            return false;
        };
        let Some(mut dispatch) = info.sent else {
            return false;
        };
        let (head, last) = (info.leader, info.last);
        // Followers that joined in flight are in the group too.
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

    /// Requests callers have pushed: attach each to a group, or act on its promotion, the most
    /// urgent ring first. Each ring gives a tick at most its share, its capacity: as many as it
    /// can hold, so whatever it held when the tick began, stale entries included, is swept
    /// every tick, whatever the rings above it hold. That is what the rings' sizing asks (see
    /// [`queue`](crate::queue)): a share any smaller lets stale entries build up in a lower
    /// ring, behind live ones that keep using the share above it, until a push finds it full.
    /// Past a share there can only be entries pushed during this tick, a flood refilling the
    /// ring as fast as the tick empties it. Those wait for the next tick, and the park state
    /// makes sure there is one: their producers notify the scheduler after this tick looked,
    /// and so does this.
    fn attach_queued(&mut self, now: &mut Now<'_>) {
        let mut left = self.shares;
        // An entry popped to see whether an acquire was all there was to attach, which waits
        // its turn behind that acquire.
        let mut behind = None;
        // Whether the acquire that waits as the sole waiter has been looked for: once a tick,
        // when the rings have no more to give it.
        let mut looked = false;
        loop {
            let mut from_sole_waiter = false;
            let next = behind.take().or_else(|| pop(&mut self.consumer, &mut left));
            let (priority, entry) = match next {
                Some(next) => next,
                None if looked => break,
                None => {
                    looked = true;
                    let Some(waiter) = adopt_sole_waiter(&self.shared) else {
                        break;
                    };
                    from_sole_waiter = true;
                    waiter
                }
            };
            if self.sole(priority, entry)
                && self.settle_sole(
                    priority,
                    entry,
                    from_sole_waiter,
                    &mut left,
                    &mut behind,
                    now,
                )
            {
                // It has its slot, or waits as the sole waiter where this tick would only find
                // it again; and there was nothing else to attach. What is pushed from here
                // notifies the scheduler.
                break;
            }
            self.attach_entry(priority, entry, now);
            if from_sole_waiter {
                // Ahead of what was pushed since it came to wait. A leader whose flight was
                // moved up meanwhile is not at the back of its own rank's queue, and stays
                // where a group that is moved up goes: behind what waits at the new rank.
                self.put_first(priority, entry.index);
            }
        }
        if Priority::ALL.into_iter().any(|priority| {
            left[priority.index()] == 0 && self.consumer.peek_from(priority).is_some()
        }) {
            self.shared.notify();
        }
    }

    /// The acquire at `index` waited as the sole waiter, and has just been attached at
    /// `priority`: its group goes to the front of that rank. A waiter writes itself in only
    /// while the scheduler sleeps with no notification, no rank marked and the exclusive state
    /// open (see [`acquire`](crate::acquire)), so nothing the rings have held since, and
    /// nothing left waiting at any rank, came before it: whatever stands in its rank's queue
    /// was pushed as it came or after, or is a batch that lingers to grow, which anything may
    /// pass. And every tick takes the waiter, so nothing is attached in a tick before the one
    /// that attaches it.
    fn put_first(&mut self, priority: Priority, index: u16) {
        if self.lined.is_some() {
            // It wrote itself in and has yet to find its rank marked, behind whoever is in line.
            return;
        }
        let queue = &mut self.waiting[priority.index()];
        if let Some(&group) = queue.back()
            && self.groups[group as usize]
                .as_ref()
                .is_some_and(|info| info.leader == index)
        {
            queue.pop_back();
            queue.push_front(group);
        }
    }

    /// Does nothing wait for a slot, no exclusive job hold exclusive, and no rank stand marked
    /// queued for acquires? Then a tick has nothing to send, nothing timed, and no mark to
    /// clear.
    #[inline]
    fn quiet(&self) -> bool {
        self.queued == 0 && self.nothing_waits()
    }

    /// Does nothing wait for a slot, and no exclusive job hold exclusive? Ranks may stand marked
    /// all the same, for what waited until a moment ago.
    #[inline]
    fn nothing_waits(&self) -> bool {
        self.exclusive.is_none() && self.waiting.iter().all(VecDeque::is_empty)
    }

    /// Nothing waits with this scheduler, and ranks stand marked: clear them. `true` if nothing was
    /// pushed meanwhile that rests on one of those marks; see [`acquire::unmark`].
    #[cold]
    #[inline(never)]
    fn clear_marks(&mut self) -> bool {
        let stale = self.queued | self.shared.status.load().queued();
        self.queued = 0;
        stale == 0
            || !acquire::unmark(&self.shared.status, stale, |priority| {
                self.consumer.peek_from(priority).is_some()
            })
    }

    /// Close the line, if it is open, before a slot is given to anybody here: the groups of the
    /// acquires that were handed their slots are forgotten, from the front of their rank's
    /// queue, and the rest wait there as they did. One swap.
    #[inline]
    fn close_line(&mut self) {
        if self.lined.is_some() {
            let claimed = self.shared.line.close();
            self.settle_line(claimed);
            self.lined = None;
            self.settled = 0;
        }
    }

    /// Close the rings that are open, before anything is popped, and look at the marks again: while
    /// a ring was open, whoever gave a slot back to nobody cleared them. One `fetch_and` each, a
    /// fence and a load. `true` if any was open.
    ///
    /// The fence pairs with that of whoever clears them, `acquire::give_back_unmarked`: either
    /// this finds them gone, or that finds the ring closed, and puts them back.
    #[inline]
    fn close_rings(&mut self) -> bool {
        if self.opened == 0 {
            return false;
        }
        for priority in [Priority::Critical, Priority::Interactive] {
            if self.opened & queued_bit(priority) != 0 {
                self.consumer.close(priority);
            }
        }
        self.opened = 0;
        fence(Ordering::SeqCst);
        self.queued = self.shared.status.load().queued();
        true
    }

    /// As a tick begins: forget whoever has been handed a slot along the line since the last, and
    /// close it if that was everyone. One load.
    #[inline]
    fn look_along_line(&mut self) {
        let Some(priority) = self.lined else {
            return;
        };
        let claimed = self.shared.line.claimed();
        self.settle_line(claimed);
        if self.waiting[priority.index()].is_empty() {
            self.close_line();
        }
    }

    /// `claimed` of the line's acquires have been handed their slots by now: forget the groups of
    /// those not forgotten yet.
    #[inline]
    fn settle_line(&mut self, claimed: usize) {
        let Some(priority) = self.lined else {
            return;
        };
        for _ in self.settled..claimed {
            let group = self.waiting[priority.index()]
                .pop_front()
                .expect("the line is the front of its rank's queue");
            self.forget(group);
        }
        self.settled = claimed;
    }

    /// Claim a group. There is one for every request, and an acquire handed its slot along the line
    /// may have asked again already, while the group that kept its place still stands: so if none
    /// is free, those are forgotten first.
    #[inline]
    fn claim_group(&mut self) -> Option<u16> {
        if let Some(group) = self.shared.groups.claim_alone() {
            return Some(group);
        }
        let claimed = self.shared.line.claimed();
        self.settle_line(claimed);
        self.shared.groups.claim_alone()
    }

    /// Forget `group`, the place an acquire kept in the queue: its request is somebody else's to
    /// see through, or has been. Nobody else ever knew of the group.
    #[inline]
    fn forget(&mut self, group: u16) {
        let gone = self.groups[usize::from(group)]
            .take()
            .expect("a waiting group stands");
        debug_assert!(gone.bare && gone.started_at.is_none());
        self.counters.waits_no_longer(gone.priority);
        self.shared.groups.release_alone(group);
    }

    /// Open the line, as a tick ends with work left waiting: the acquires at the front of the most
    /// urgent rank that waits, in order, for whoever gives a slot back to hand it to. As far as
    /// they go: up to the first group that is anything but an acquire of the same weight.
    ///
    /// `overdue` says that background work goes before interactive work for now, and waits: then
    /// the next slot is not the line's. Nor is there a line while an exclusive job drains or
    /// runs.
    #[inline]
    fn open_line(&mut self, overdue: bool) {
        if overdue || self.exclusive.is_some() || self.shared.clock.get().is_none() {
            return;
        }
        let Some(priority) = [Priority::Critical, Priority::Interactive]
            .into_iter()
            .find(|priority| !self.waiting[priority.index()].is_empty())
        else {
            return;
        };
        let line = &self.shared.line;
        let (mut end, mut weight) = (0, 0);
        for &group in self.waiting[priority.index()].iter().take(line.capacity()) {
            let Some(info) = self.live(group, priority).filter(|info| info.bare) else {
                break;
            };
            let weighs = self.shared.requests.get(info.leader).weight();
            if end == 0 {
                weight = weighs;
            } else if weighs != weight {
                break;
            }
            line.put(end, info.leader);
            end += 1;
        }
        if end == 0 {
            return;
        }
        // Whoever is handed a slot in line has nobody of its rank before it, and the ring behind
        // the line holds whoever comes next: as long as the line takes in all that wait here.
        let goes_on = end == self.waiting[priority.index()].len();
        self.openings += 1;
        line.open(end, priority, weight, goes_on, self.openings);
        self.lined = Some(priority);
        for rank in [Priority::Critical, Priority::Interactive] {
            if self.waiting[rank.index()].is_empty() || rank == priority && goes_on {
                self.consumer.open(rank);
                self.opened |= queued_bit(rank);
            }
        }
        // What was pushed since this tick looked may come before the line. Then there is
        // another tick to come at once, and that one opens it; see `Shared::notify_pushed`.
        fence(Ordering::SeqCst);
        if self.shared.park_state.is_notified() {
            self.close_rings();
            self.close_line();
        }
    }

    /// Is the request `entry` names, popped or adopted at `priority`, an acquire or the leader
    /// of a flight, and one the scheduler would simply hold until a slot came: interactive or
    /// critical, under a driver, with no exclusive job and no more than one group waiting?
    /// Then it may be all that waits, or come to be, and is not attached out of hand; see
    /// `settle_sole`. One load says no for anything that is not an acquire, which is nearly
    /// everything a tick pops, and a pool with several groups waiting comes no further than
    /// their count. The entry may be stale, and the rest is asked of the request itself there.
    #[inline]
    fn sole(&self, priority: Priority, entry: Entry) -> bool {
        self.shared.requests.get(entry.index).grant().sole()
            && priority >= Priority::Interactive
            && self.exclusive.is_none()
            && self.waiting() <= 1
            && self.shared.clock.get().is_some()
    }

    /// An acquire has been popped at `priority` while one group waits ahead of it and nothing
    /// else: a caller's own, an acquire's or a flight's, at that priority or above. If the
    /// acquire is all that was pushed, that group is tried now, and `true` if it went: the
    /// acquire is then all that waits, and `settle_sole` may leave it in the sole waiter's place.
    ///
    /// Two callers that share a slot rest on slots handed from hand to hand, one of them
    /// waiting as the sole waiter ([`acquire`](crate::acquire)). Once both waited with the
    /// scheduler, nothing took them back there: whoever gave the slot up and asked again
    /// found the other's rank marked, queued behind it, and was attached by the tick that
    /// would have granted the other, while that one still waited. So there were always two,
    /// and every slot went through a group.
    ///
    /// Nothing is passed by this. The group that waits came before the acquire, which was
    /// popped from a ring and not adopted from the sole waiter's place, and it waits at the
    /// acquire's priority or a higher one; nobody stands in the sole waiter's place. The take
    /// is the one the pass would have made a moment later, and gives way to more urgent work
    /// that has queued as that one does; if it finds no slot the group goes back where it was,
    /// and the pass tries it again.
    ///
    /// Only if no ring holds anything else: one more entry is popped to see, and waits in
    /// `behind` to be attached in its turn. With more to attach the acquire would not be left
    /// in the place, and the pass sends the group as soon.
    ///
    /// The rank that group was marked at stays marked, with nothing waiting there any more:
    /// `served` says so, to `settle_sole`, which asks this of an acquire popped while something
    /// waits, and clears the marks before it looks for a slot.
    ///
    /// Not while [the line](crate::acquire#the-line) is open: the one group that waits is in
    /// it then, and whoever gives a slot back may be handing it that slot at this instant. A
    /// tick gives nobody in line a slot before it has closed the line, and this is before
    /// that; the acquire is attached behind the group, and goes into the line the tick opens
    /// next. Out of line.
    #[cold]
    #[inline(never)]
    fn serve_one_ahead(
        &mut self,
        priority: Priority,
        left: &mut [usize; 4],
        behind: &mut Option<(Priority, Entry)>,
        now: &mut Now<'_>,
    ) -> bool {
        if self.exclusive.is_some()
            || self.lined.is_some()
            || self.waiting() != 1
            || self.shared.sole_waiter.waiter() != 0
        {
            return false;
        }
        let Some((ahead, group)) = Priority::ALL.into_iter().find_map(|rank| {
            let group = *self.waiting[rank.index()].front()?;
            Some((rank, group))
        }) else {
            return false;
        };
        let Some(info) = self.live(group, ahead) else {
            return false;
        };
        let (room, since) = ((info.cap, info.weight_cap), info.since);
        if !info.caller_runs || info.exclusive || ahead < priority {
            return false;
        }
        let linger = nanos(self.policy.batch_linger);
        if self
            .lingers_until(group, room, since, linger, now)
            .is_some()
        {
            return false;
        }
        if behind.is_none() {
            *behind = pop(&mut self.consumer, left);
        }
        if behind.is_some() {
            return false;
        }
        self.waiting[ahead.index()].pop_front();
        match self.attempt(group, ahead, false, now) {
            Attempt::Dispatched(work, RunBy::FlightLeader) => self.hand_flight(work, now),
            Attempt::Dispatched(work, runs) => {
                debug_assert!(runs == RunBy::Caller, "a caller's own group");
                hand_over(&self.shared, work, true, &mut |work| {
                    unreachable!("{work:?}: its caller runs it")
                });
            }
            // An acquire's own place in the queue, forgotten as it has its slot.
            Attempt::Handed {
                index,
                slot,
                weight,
            } => {
                probe!(Dispatched);
                if !hand_slot(&self.shared, index, slot) {
                    // Its caller gave up first, and it is finished: the slot goes back, for
                    // the acquire behind it to take.
                    self.shared.slots.release(slot);
                    self.shared.status.release(weight);
                }
            }
            Attempt::Reject | Attempt::Blocked => {
                self.waiting[ahead.index()].push_front(group);
                return false;
            }
        }
        self.early += 1;
        self.served = self.queued;
        true
    }

    /// An acquire that is the only thing waiting is not attached: it leads no group anybody
    /// joins, and with nothing to order it against, a group would only be something to retire.
    /// It is handed a slot now, bare, if the pool admits it, as the fast path would have taken
    /// one; and if there is none, it is left in the sole waiter's place
    /// ([`acquire`](crate::acquire)), where whoever gives a slot back hands it that slot with
    /// no tick. Either way its permit, when it comes, is as one the fast path took, and gives
    /// its slot back, or on, without the scheduler. So a pool with one waiter at a time comes
    /// to rest there whatever went before, and the scheduler sleeps.
    ///
    /// Only if nothing waits with the scheduler ([`nothing_waits`](Core::nothing_waits)),
    /// or one group did that has just gone ([`serve_one_ahead`](Core::serve_one_ahead)).
    /// Ranks may stand marked all the same, for whoever waited until a moment ago, in line or
    /// in a group: those marks are cleared here, before the look for a slot. That is asked
    /// here and not where the entry is popped, so the loop that attaches is as it would be
    /// without it. And only if nothing else is to be attached in this tick: one more entry is
    /// popped to see, and waits in `behind` while the acquire is attached first, in the order
    /// they came; and nobody may be waiting as the sole waiter, who came before an acquire
    /// that was pushed.
    ///
    /// `true` if the acquire has its slot or waits as the sole waiter. `false` if it is the
    /// scheduler's to attach after all: one of two; stale, cancelled, exclusive, or work the
    /// policy will not take; the leader of a flight that was moved up past its own priority,
    /// which waits on a group at the priority its word says, as the scheduler orders it; or not
    /// something a slot given back would serve, with the floor over it or more weight in flight
    /// than one holder leaving would clear, which the scheduler waits out as it always has; or
    /// a request that found the place taken, or a rank marked as it was left there.
    ///
    /// A slot may go back while this looks, and be gone again by the next look: whoever gave
    /// it back takes it again, since nothing is marked as waiting. An acquire attached for that
    /// would wait in a group with its rank marked, and the acquire that came next would find
    /// the mark and be attached behind it. With two tasks for one slot that is every handover
    /// through the scheduler for as long as they both keep asking, and it was seen: three
    /// times in 1,340 runs of two tasks on two processors, each from one such look. So it
    /// judges by the word that rejected its take, not by a later one, and when a slot goes
    /// back as the acquire is left in the place, it tries again, [`LOOKS`] times before it
    /// attaches the acquire.
    #[inline(never)]
    fn settle_sole(
        &mut self,
        priority: Priority,
        entry: Entry,
        adopted: bool,
        left: &mut [usize; 4],
        behind: &mut Option<(Priority, Entry)>,
        now: &mut Now<'_>,
    ) -> bool {
        // Alone, or behind one group that goes now. That is not asked of the waiter adopted
        // from the sole waiter's place, which came before whatever waits.
        if !self.nothing_waits() && (adopted || !self.serve_one_ahead(priority, left, behind, now))
        {
            return false;
        }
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
            || profile.priority() != priority
            || matches!(profile.access(), Access::Exclusive)
            || !self.policy.accepts(profile)
            || !node.grant().sole()
            || self.moved_up(entry.index, priority)
        {
            return false;
        }
        // The marks of whoever waited before would keep it out of the place, and whoever gives a
        // slot back from handing it on.
        if !self.clear_marks() {
            return false;
        }
        let weight = self.shared.requests.get(entry.index).weight();
        let limit = self.policy.limit(priority);
        for _ in 0..LOOKS {
            let rejected = match self.shared.status.take(priority, weight, limit) {
                Ok(prior)
                    if prior.queued() & !queued_bit(priority) != 0
                        && self.owed_ahead(prior, weight, priority) =>
                {
                    // Something more urgent has queued since the look at the rings: this one
                    // is attached, and the pass orders the two.
                    return false;
                }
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
                Err(rejected) => rejected,
            };
            // Would a slot given back serve it? By the pool that rejected the take.
            if rejected.busy() == 0
                || rejected.weight() < u32::from(weight)
                || !rejected.released(weight).admits(priority, limit)
            {
                return false;
            }
            match leave_sole_waiter(
                &self.shared,
                entry.index,
                priority,
                weight,
                entry.generation,
                queued_bit(priority) | self.served,
            ) {
                Settled::SoleWaiter => return true,
                // A slot went back in between, and the acquire is out of the place again.
                Settled::Room => {}
                Settled::Queue => return false,
            }
        }
        false
    }

    /// Does the request at `index`, whose own priority is `priority`, lead a flight that waits
    /// at a higher one: moved up, for a more urgent request joined to it? One look at its
    /// key's word, for the leader of a flight, and nothing for an acquire.
    #[cold]
    #[inline(never)]
    fn moved_up(&self, index: u16, priority: Priority) -> bool {
        let node = self.shared.requests.get(index);
        node.grant().leads_waiting_flight()
            && acquire::moved_up(&self.shared.flights, node.key(), priority)
    }

    /// Attach one popped entry, act on its promotion, or skip it as stale.
    #[inline]
    fn attach_entry(&mut self, priority: Priority, entry: Entry, now: &mut Now<'_>) {
        probe!(Attached);
        let index = entry.index;
        let Some((word, state)) = self.shared.requests.get(index).state_for(entry.generation)
        else {
            // The entry outlived its request: the index belongs to someone else now, or is
            // free.
            return;
        };
        match state {
            State::Queued => {
                if word.profile().priority() > priority {
                    // Promoted since: the higher ring has it.
                    return;
                }
                self.attach(index, word, now);
            }
            // A promotion of a request already in a group: the group moves up. One the
            // scheduler joined to a flight is in no group, and moves the flight up, if it
            // still waits.
            State::Scheduled => match word.group() {
                0 if word.role() == Role::Follower => {
                    self.raise_joined(index, word.profile().priority(), now);
                }
                group => self.raise(group, word.profile().priority(), now),
            },
            State::Rejected | State::Done => {}
        }
    }

    /// Attach a waiting request: an explicit follower in `attach_follower`, anything else in
    /// `join_or_lead`.
    ///
    /// A follower can come round before what it follows, which then still waits. That request's
    /// own entry is still to come: the follower was promoted past it into a higher ring, or it
    /// was promoted itself, so the entry in its first ring is left to the ring above, and that
    /// promotion's push has not landed. Then the follower is put off, in `first`, and what it
    /// follows is attached now, as its entry would have attached it; and if that is a follower
    /// of something that waits too, it is put off in turn, and so on down. Each follower put
    /// off is attached on the way back up, the deepest first. So every follower finds what it
    /// follows attached or finished, as it does when the rings hand them over in the order they
    /// were taken, and none is rejected for coming round early. The entries left behind find
    /// their requests attached or finished, and do what entries of such requests do: move a
    /// group up, or nothing.
    ///
    /// Down and back in this one loop, so a chain costs no stack however long it is, and a
    /// caller can make one as long as the slab. Each request on it is held by the claim of
    /// the follower above it, so none is released meanwhile, and only the scheduler attaches or
    /// rejects, so each still waits when its turn comes. How many are put off is counted
    /// here, so a request that puts nothing off, as nearly all do, looks at nothing more.
    fn attach(&mut self, mut index: u16, mut word: Request, now: &mut Now<'_>) {
        let mut put_off = 0_usize;
        loop {
            let target = self.shared.requests.get(index).leader();
            if target == 0 {
                self.join_or_lead(index, word, now);
            } else if !self.attach_follower(index, word, target, now) {
                // What it follows still waits: that first, then back to this.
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

    /// Attach a waiting request that follows nothing: join an open group for its key, or lead a
    /// new one. A cancelled request, or one the policy will not take, is rejected. A new group
    /// is stamped with the tick's time if anything will count from it: its starvation timeout,
    /// if it is background, or its linger, if it is a batch and the policy lets batches linger.
    /// Nothing else reads the clock here.
    fn join_or_lead(&mut self, index: u16, word: Request, now: &mut Now<'_>) {
        let profile = word.profile();
        let (key, weight, max_batch_size, max_batch_weight, caller_runs) = {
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
        let leads_flight = caller_runs
            && self
                .shared
                .requests
                .get(index)
                .grant()
                .leads_waiting_flight();
        if word.history().cancelled() || !self.policy.accepts(profile) {
            if leads_flight {
                self.abandon(index);
            }
            reject(&self.shared, index);
            return;
        }
        if leads_flight {
            self.lead_flight(index, word);
            return;
        }
        let open = if key != 0 {
            profile.sharing()
        } else {
            Sharing::Unshared
        };
        // Does this call have the key's slot reserved, for an entry in `open` it has yet to make?
        let mut reserved = false;
        if open != Sharing::Unshared {
            if let Some(group) = self.open.get(key) {
                if self.join(group, index, word, now) {
                    return;
                }
            } else {
                // No group of the scheduler's is open for the key. Reserve its slot: no caller
                // leads or joins a flight there from here, and the word that comes back
                // shows the one in the air, if any, for this request to join.
                reserved = true;
                let seen = self.shared.flights.reserve(key);
                if seen.leader() != 0 {
                    if self.follow_flight(seen, key, index, word, now) {
                        self.shared.flights.unreserve(key);
                        return;
                    }
                } else if seen.reserved() == 1
                    && caller_runs
                    && max_batch_size == u16::MAX
                    && self.leads_flights(profile)
                    && self
                        .shared
                        .flights
                        .yield_to(key, index, profile.priority().index() as u8)
                {
                    // Nothing in the slot but this reservation: the key goes back to its
                    // callers. This request leads the flight kept there, and waits for its slot
                    // of the pool as that flight's leader, so whoever comes for the key
                    // meanwhile joins it with no tick.
                    self.lead_flight(index, word);
                    return;
                }
            }
        }
        let Some(group) = self.claim_group() else {
            if reserved {
                self.shared.flights.unreserve(key);
            }
            reject(&self.shared, index);
            return;
        };
        self.shared
            .groups
            .get(group)
            .reset(Group::new(open, weight));
        if !attach_word(&self.shared, index, word, Role::Leader, group) {
            if reserved {
                self.shared.flights.unreserve(key);
            }
            self.shared.groups.release_alone(group);
            reject(&self.shared, index);
            return;
        }
        // Under a driver, as for every dispatch made without the scheduler: one ticked by hand
        // decides everything itself, and hands every acquire a group.
        let bare = caller_runs
            && !matches!(profile.access(), Access::Exclusive)
            && self.shared.requests.get(index).grant().bare()
            && self.shared.clock.get().is_some();
        let timed = profile.priority() == Priority::Background
            || (self.policy.batch_linger != Duration::ZERO && open.batches());
        self.groups[group as usize] = Some(GroupInfo {
            key,
            cap: max_batch_size,
            weight_cap: max_batch_weight,
            leader: index,
            last: index,
            priority: profile.priority(),
            since: timed.then(|| now.nanos(&self.shared)),
            started_at: None,
            exclusive: matches!(profile.access(), Access::Exclusive),
            caller_runs,
            bare,
            sent: None,
            flight: false,
            runs: false,
            late: 0,
            passed: false,
        });
        if open != Sharing::Unshared {
            // Keyed, or it would be unshared; and the table has room for every group's key.
            // One reservation of the key's slot for each key named here: this call's, which is
            // only taken while the key names no group.
            debug_assert!(!reserved || self.open.get(key).is_none());
            // The group the key named, which this request could not join, is passed.
            if let Some(was) = self.open.rename(key, group)
                && let Some(info) = self.groups[usize::from(was)].as_mut()
            {
                info.passed = true;
            }
        }
        self.waiting[profile.priority().index()].push_back(group);
        self.counters.waits(profile.priority());
    }

    /// May a request with this profile lead the flight in its key's slot while it waits for a
    /// slot of the pool? Work that coalesces and does not batch, that the scheduler would
    /// simply hold until a slot came: interactive or critical, not exclusive. Under a driver,
    /// whose clock the callers that join a flight read, and a policy that lets a follower of
    /// every priority join a group in flight. What `acquire::enter_flight` asks of a caller.
    fn leads_flights(&self, profile: crate::profile::Profile) -> bool {
        // The clock first: a scheduler ticked by hand has none, and asks nothing more.
        self.shared.clock.get().is_some()
            && profile.sharing() == Sharing::Coalesce
            && profile.priority() >= Priority::Interactive
            && !matches!(profile.access(), Access::Exclusive)
            && self.policy.coalesces_in_flight()
    }

    /// Attach the request at `index`, which leads the flight in its key's slot and found no
    /// slot of the pool: in a group of its own, which is only its place in the queue. The
    /// group names no key and nothing joins it: whoever comes for the key joins the flight,
    /// in its slot, with no tick, or is joined to it by the scheduler ([`follow_flight`]).
    /// When the group is dispatched the slot it took is handed to the leader, whose dispatch is
    /// then as one it formed itself, and the group is forgotten ([`hand_flight`]).
    ///
    /// Queued at the priority the flight's word says it waits at: the leader's, or that of
    /// the most urgent request the scheduler joined to the flight before the leader came
    /// round ([`raise_flight`](Core::raise_flight)).
    ///
    /// [`follow_flight`]: Core::follow_flight
    /// [`hand_flight`]: Core::hand_flight
    #[inline(never)]
    fn lead_flight(&mut self, index: u16, word: Request) {
        let group = self.claim_group().expect("a group for every leader");
        let shared = &self.shared;
        let node = shared.requests.get(index);
        shared
            .groups
            .get(group)
            .reset(Group::new(Sharing::Unshared, node.weight()));
        if !attach_word(shared, index, word, Role::Leader, group) {
            // Cancelled at this instant.
            shared.groups.release_alone(group);
            self.abandon(index);
            reject(&self.shared, index);
            return;
        }
        let mut priority = word.profile().priority();
        let seen = shared.flights.look(node.key());
        debug_assert!(
            seen.leader() == index && seen.waits() != 0,
            "it leads, and waits"
        );
        if seen.leader() == index && usize::from(seen.waits()) > priority.index() {
            priority = Priority::ALL[usize::from(seen.waits())];
        }
        self.groups[usize::from(group)] = Some(GroupInfo {
            key: 0,
            cap: u16::MAX,
            weight_cap: node.max_batch_weight(),
            leader: index,
            last: index,
            priority,
            since: None,
            started_at: None,
            exclusive: false,
            caller_runs: true,
            bare: false,
            sent: None,
            flight: true,
            runs: false,
            late: 0,
            passed: false,
        });
        self.leading[usize::from(index)] = group;
        self.waiting[priority.index()].push_back(group);
        self.counters.waits(priority);
    }

    /// The request at `index` led the flight in its key's slot and is rejected before any
    /// group: the flight is over before it left. Its list is closed, and whoever had joined
    /// is sent back to be attached afresh, as if it had found no flight, the first to have
    /// joined first.
    #[cold]
    #[inline(never)]
    fn abandon(&mut self, index: u16) {
        let key = self.shared.requests.get(index).key();
        acquire::send_on(&self.shared, self.shared.flights.end(key));
    }

    /// The request at `index`, which the scheduler is attaching under the reservation whose
    /// word is `seen`, finds a flight in its key's slot. If the flight is one it may follow, it
    /// is joined to it as its own caller would have joined it: attached as a follower of no
    /// group, linked, and swapped onto the flight's list, to be responded to and woken by
    /// whoever ends the flight. `true` if the request is decided, joined or rejected. `false`
    /// if the flight is not its to follow, or ended first, and the request leads a group
    /// instead.
    ///
    /// What `join` asks of a group in flight: the same key, whole; work that coalesces; nothing
    /// capped; and the coalesce window of the request's own priority, from the moment the
    /// flight left. A flight whose leader still waits for a slot is joined whatever the window,
    /// as a group that waits is, and moves up to the request's priority if that is higher
    /// ([`raise_flight`](Core::raise_flight)).
    ///
    /// The swap is from a word read under the reservation, and no caller joins a reserved slot,
    /// so it fails only if the flight moved on: its leader came to wait, which is looked for
    /// first; it ended; or it left on a slot somebody gave back, with no tick. A flight that
    /// left is still the flight the reservation showed, since nothing leads in a reserved slot,
    /// and the request is judged again by the moment it left.
    #[inline(never)]
    fn follow_flight(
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
            if !attach_word(shared, index, word, Role::Follower, 0) {
                reject(shared, index);
                return true;
            }
            node.set_next(seen.top());
            match shared.flights.join(key, seen, index) {
                Ok(()) => {
                    // Published: the request is the flight's from here, and may be finished
                    // and its index claimed again at any moment. Nothing more is read of it.
                    self.following[usize::from(index)] = leader;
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
                    // flight, since nothing leads here under a reservation, to be judged by its
                    // moment.
                    seen = moved;
                }
            }
        }
    }

    /// For tests: [`follow_flight`](Core::follow_flight) for the request at `index`, by
    /// `seen`, the word a reservation the test took returned. A reservation's word goes stale
    /// when whoever gives a slot back sends the flight off between the reservation and the
    /// join, which no tick by hand can stage.
    #[cfg(test)]
    fn follow_under(
        &mut self,
        seen: FlightView,
        key: u64,
        index: u16,
        mut clock: impl Clock,
    ) -> bool {
        let word = self.shared.requests.get(index).word().load();
        let mut now = Now::new(&mut clock);
        self.follow_flight(seen, key, index, word, &mut now)
    }

    /// The group a flight's leader waited on has started: the slot it took is handed to the
    /// leader, as the grant of a dispatch with no group, which the leader ends itself as it
    /// ends one it formed, responding to whoever joined the flight; and the group is forgotten.
    /// The moment the flight left is stamped in its key's slot first, for the coalesce window
    /// of whoever comes from here.
    ///
    /// A leader that gave up while it waited left word, and nobody will run the flight: it
    /// is ended here, its slot given back, and whoever joined reads no response, as the
    /// members of a group whose leader went before its grant do.
    #[inline(never)]
    fn hand_flight(&mut self, dispatch: Dispatch, now: &mut Now<'_>) {
        probe!(Dispatched);
        let (leader, group) = (dispatch.leader, dispatch.group);
        self.groups[usize::from(group)] = None;
        self.leading[usize::from(leader)] = 0;
        let shared = &self.shared;
        let weight = shared.groups.get(group).finish().weight();
        shared.groups.release_alone(group);
        let node = shared.requests.get(leader);
        let key = node.key();
        // The leader of no group again, as a caller that leads at once is.
        reattach(node, 0);
        shared.flights.start(key, acquire::stamp(now.nanos(shared)));
        if node
            .grant()
            .grant_flight(dispatch.slot, leader, dispatch.bypass)
        {
            probe!(WakeGrant);
            node.wake();
            return;
        }
        let followers = shared.flights.end(key);
        shared.slots.release(dispatch.slot);
        if dispatch.bypass {
            shared.status.release_bypass();
        } else {
            shared.status.release(weight);
        }
        acquire::finish_flight(shared, leader, key, followers);
        finish(shared, leader);
        // A slot is back that a group passed over in this tick may want.
        shared.park_state.notify();
    }

    /// Join `index` to `group` if the group admits its kind of sharing. `true` if it did.
    fn join(&mut self, group: u16, index: u16, word: Request, now: &mut Now<'_>) -> bool {
        let Some(info) = self.groups[group as usize].as_ref() else {
            return false;
        };
        let (cap, started_at, priority) = (info.cap, info.started_at, info.priority);
        let node = self.shared.requests.get(index);
        let profile = word.profile();
        let wants = profile.sharing();
        let cap = cap.min(node.max_batch_size());
        let weight_cap = info.weight_cap.min(node.max_batch_weight());
        for kind in [Sharing::Coalesce, Sharing::Batch] {
            // A follower adds no weight: no work is done for it. So a group weighs what its
            // leader and its batch do, which is settled when it starts, and the weight its
            // completion gives back is the weight its dispatch took.
            let (weight, most) = if kind == Sharing::Batch {
                (node.weight(), weight_cap)
            } else {
                (0, u16::MAX)
            };
            if !wants.covers(kind) {
                continue;
            }
            if let Some(at) = started_at
                && (kind != Sharing::Coalesce
                    || now.get().duration_since(at)
                        > self.policy.coalesce_window(profile.priority()))
            {
                continue;
            }
            // One load rejects what the group would reject anyway, a kind it is not open
            // to, no room left or too much weight, so only a runner closing it this instant
            // costs an attach and a detach.
            let seen = self.shared.groups.get(group).load();
            if !(seen.admits(kind, cap) && seen.fits_weight(weight, most)) {
                continue;
            }
            let role = if kind == Sharing::Coalesce {
                Role::Follower
            } else {
                Role::Member
            };
            // The attach comes before the join, so a cancel that lands here touches nothing
            // in the group: every member a group word counts is a member in its list.
            if !attach_word(&self.shared, index, word, role, group) {
                reject(&self.shared, index);
                return true;
            }
            if self
                .shared
                .groups
                .get(group)
                .join(kind, cap, weight, most)
                .is_err()
            {
                // Rejected: the group is full, closed by the member that filled it, or a
                // runner finished it this instant. The scheduler is the one actor on members,
                // so nothing else can. One `fetch_and` takes the attachment back, and the next
                // kind, or a new group, takes the request.
                node.word().detach();
                continue;
            }
            let info = self.groups[group as usize].as_mut().expect("checked above");
            if role == Role::Follower {
                // One more reader of the leader's cell, and whose it is. The leader is not
                // finished while its group stands, so it cannot be released under this add.
                // SAFETY: for this index's one claim through its leader, which it has not had:
                // a keyed request reads its own cell until now.
                unsafe {
                    self.shared
                        .requests
                        .get(info.leader)
                        .readers()
                        .add_unchecked()
                };
                node.set_leader(info.leader);
            }
            info.cap = cap;
            if kind == Sharing::Batch {
                info.weight_cap = weight_cap;
            }
            link(&self.shared, info, index);
            if started_at.is_none() && profile.priority() > priority {
                info.move_up(profile.priority(), now, &self.shared);
                self.waiting[profile.priority().index()].push_back(group);
                self.counters.moved_up(priority, profile.priority());
            }
            if role == Role::Follower {
                self.counters.coalesced();
            } else {
                self.counters.batched();
            }
            return true;
        }
        false
    }

    /// Attach an explicit follower of `target`, whose cell it already reads. First the follower
    /// is resolved to the cell `target` reads, if that is another's; see `resolve_target`. Then
    /// it goes by the request whose cell it reads now. If that request is attached, its group
    /// stands: the follower joins it, with no member counted in the group word, no weight and
    /// no window, to be finished with it, and moves it up to its own priority if that is
    /// higher, as a follower by key does. If it is done, its response is in the cell already:
    /// the follower is attached to the group it took, long since retired, and finished at once,
    /// so it reads done. If it was rejected, it has no response to read, and the follower is
    /// rejected, as it is for a cancel and by the policy. A rejection for anything but a cancel
    /// is marked in `rejected`, for a follower of this one: one plain store per follower, and
    /// no atomic.
    ///
    /// And if `target` still waits, nothing is decided and nothing moves: `false`, for `attach`
    /// to attach `target` first and come back. `true` once the follower is decided.
    fn attach_follower(
        &mut self,
        index: u16,
        word: Request,
        target: u16,
        now: &mut Now<'_>,
    ) -> bool {
        let shared = &self.shared;
        let (target_word, state) =
            resolve_target(shared, index, target, self.rejected[usize::from(target)]);
        if state == State::Queued {
            return false;
        }
        if state == State::Scheduled
            && target_word.group() == 0
            && target_word.role() == Role::Follower
        {
            // What it follows has joined a flight, and has yet to be told whose cell it reads.
            self.follow_beside(index, word, target, now);
            return true;
        }
        let cancelled = word.history().cancelled();
        // A request with a response of its own is in a group: attached or done, never rejected.
        let rejected = !cancelled
            && (!self.policy.accepts(word.profile()) || !target_word.role().own_response());
        self.rejected[usize::from(index)] = rejected;
        // A waiting follower's word is the scheduler's to attach, so the attach fails for a
        // cancel only, which marks nothing.
        if cancelled
            || rejected
            || !attach_word(shared, index, word, Role::Follower, target_word.group())
        {
            reject(shared, index);
        } else if state == State::Done {
            finish(shared, index);
        } else {
            // Attached to group zero is a direct dispatch, which has no group until something
            // comes to follow it: this does. If its end came first, its response is in its cell
            // already, put before the completion that ended it, and the follower reads it as
            // the follower of a finished request does.
            let group = match target_word.group() {
                0 => {
                    let owner = shared.requests.get(index).leader();
                    match self.adopt_followed(owner) {
                        Some(group) => group,
                        None => {
                            finish(&self.shared, index);
                            return true;
                        }
                    }
                }
                group => group,
            };
            let shared = &self.shared;
            let info = self.groups[group as usize]
                .as_mut()
                .expect("an attached request's group stands");
            // The first to join late says so in the group's word, and reads there whether
            // the runner has ended the group; whoever joins after it joins a list the
            // runner notifies the scheduler for already.
            if info.runs && info.late == 0 && shared.groups.get(group).join_late().progress().over()
            {
                // Its runner ended the group with no word of this follower, and notifies the
                // scheduler for nobody: but what the follower reads had its response before
                // that, or never will, so it is finished here, as the follower of a finished
                // request is.
                finish(shared, index);
                return true;
            }
            link(shared, info, index);
            // A follower queues at the priority of what it follows, so it is above its group
            // only if it was promoted since, and that promotion's entry found it waiting and
            // did nothing.
            let priority = word.profile().priority();
            if info.started_at.is_none() && priority > info.priority {
                let from = info.priority;
                info.move_up(priority, now, shared);
                self.waiting[priority.index()].push_back(group);
                self.counters.moved_up(from, priority);
            }
            self.counters.coalesced();
        }
        true
    }

    /// A member of `group` was promoted to `priority`: the group moves up if it is still waiting.
    fn raise(&mut self, group: u16, priority: Priority, now: &mut Now<'_>) {
        if let Some(info) = self.groups[group as usize].as_mut()
            && info.started_at.is_none()
            && priority > info.priority
        {
            let from = info.priority;
            info.move_up(priority, now, &self.shared);
            self.waiting[priority.index()].push_back(group);
            self.counters.moved_up(from, priority);
        }
    }

    /// Give waiting groups slots, most urgent first, background first when it has waited long
    /// enough. Each queue is scanned in order: stale entries go as they are met, a batch that
    /// lingers to grow is passed over, and the scan stops at the first group that cannot take a
    /// slot. The scan pops the front and puts back what it keeps, so nothing is removed from
    /// the middle and a warm scheduler allocates nothing. Returns how many were dispatched, and
    /// when to look again if nothing notifies the scheduler.
    fn dispatch_waiting(
        &mut self,
        now: &mut Now<'_>,
        dispatch: &mut dyn FnMut(Dispatch),
    ) -> (usize, Option<Instant>) {
        // A rank a submission marked for itself, having found no room
        // (`Shared::waits_unseen`), is this scheduler's to clear from here, as one it
        // marked: when nothing waits at it.
        self.queued |= self.shared.status.load().queued();
        if self.quiet() {
            // Nothing to send, nothing timed, and no mark to clear.
            return (0, None);
        }
        let mut dispatched = 0;
        let mut next = None;
        dispatched += self.drive_exclusive(now, dispatch, &mut next);
        let mut exclusive_active = self.shared.status.load().exclusive() != ExclusiveState::Open;
        let starvation_timeout = nanos(self.policy.starvation_timeout);
        let overdue = self.oldest_background().is_some_and(|since| {
            now.nanos(&self.shared) >= since.saturating_add(starvation_timeout)
        });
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
        let linger = nanos(self.policy.batch_linger);
        // What waits below this is rejected, not held: the lowest priority, which nothing is
        // below, unless the pool sheds.
        let shed = self.shed_floor();
        // The ranks left with a group waiting for a slot, to mark queued in the pool status.
        let mut blocked = 0;
        self.held = 0;
        for priority in order {
            let queue = priority.index();
            // An overdue background group goes before interactive work; see `ranks`.
            let overdue_here = overdue && priority == Priority::Background;
            // What stays, a lingering batch or the first group that cannot go, is parked in
            // the scratch and put back in front of the rest at the end, in order.
            while let Some(group) = self.waiting[queue].pop_front() {
                let Some(info) = self.live(group, priority) else {
                    continue;
                };
                let (exclusive, since) = (info.exclusive, info.since);
                let room = (info.cap, info.weight_cap);
                if priority < shed {
                    // Shed: whatever it is, a batch that lingers or an exclusive job that has
                    // yet to begin its drain, it is not kept waiting for a floor to come down.
                    self.reject_group(group, shed);
                    continue;
                }
                if exclusive {
                    if self.exclusive.is_some() || exclusive_active {
                        let ranks = self.ranks(priority, overdue_here);
                        blocked |= ranks;
                        self.mark(ranks);
                        self.scratch.push_back(group);
                        break;
                    }
                    self.exclusive = Some((group, now.get()));
                    exclusive_active = true;
                    self.shared.status.begin_drain();
                    self.counters.exclusive_drain();
                    dispatched += self.drive_exclusive(now, dispatch, &mut next);
                    continue;
                }
                if let Some(expiry) = self.lingers_until(group, room, since, linger, now) {
                    // Lingering to let the batch grow; the queue behind it is not.
                    sooner(&mut next, self.shared.at(expiry));
                    self.scratch.push_back(group);
                    self.open_batch(group);
                    continue;
                }
                let mut attempt = self.attempt(group, priority, exclusive_active, now);
                let mut ranks = queued_bit(priority);
                let again = match attempt {
                    // Marked just now. A release before the mark is in the pool status already,
                    // and one after it notifies the scheduler if the slot could serve this
                    // group; look once more, for the first kind.
                    Attempt::Blocked => {
                        ranks = self.ranks(priority, overdue_here);
                        self.mark(ranks)
                    }
                    // Best-effort work found no room. An acquire made without the scheduler
                    // adds before it looks and undoes what it should not have taken, so the
                    // count may have been one over for that moment: look once more before
                    // rejecting the work. An acquirer stopped between its add and its undo for
                    // longer still rejects it.
                    Attempt::Reject => true,
                    Attempt::Dispatched(..) | Attempt::Handed { .. } => false,
                };
                if again {
                    attempt = self.attempt(group, priority, exclusive_active, now);
                }
                match attempt {
                    Attempt::Dispatched(work, RunBy::FlightLeader) => {
                        self.hand_flight(work, now);
                        dispatched += 1;
                    }
                    Attempt::Dispatched(work, runs) => {
                        hand_over(&self.shared, work, runs == RunBy::Caller, dispatch);
                        dispatched += 1;
                        // Overdue background work that goes while interactive work waits
                        // went ahead of it. Not asked of a flight above: none waits as
                        // background work ([`leads_flights`](Core::leads_flights)).
                        if overdue_here {
                            self.counters.overdue_went();
                        }
                    }
                    Attempt::Handed {
                        index,
                        slot,
                        weight,
                    } => {
                        probe!(Dispatched);
                        if !hand_slot(&self.shared, index, slot) {
                            // Its caller gave up first, and it is finished: the slot goes back,
                            // and a group passed over in this tick may want it.
                            self.shared.slots.release(slot);
                            self.shared.status.release(weight);
                            self.shared.park_state.notify();
                        }
                        dispatched += 1;
                        if overdue_here {
                            self.counters.overdue_went();
                        }
                    }
                    // Best-effort work, which leads no flight: nobody joined it to be shed.
                    Attempt::Reject => self.reject_group(group, Priority::BestEffort),
                    Attempt::Blocked => {
                        blocked |= ranks;
                        self.held |= queued_bit(priority);
                        self.scratch.push_back(group);
                        self.notify_if_room(priority, exclusive_active);
                        break;
                    }
                }
            }
            while let Some(group) = self.scratch.pop_back() {
                self.waiting[queue].push_front(group);
            }
        }
        // Ranks marked before and with nothing waiting at them now: clear them, so acquires at
        // those ranks may go again, and releases stop notifying the scheduler for them.
        let stale = self.queued & !blocked;
        if stale != 0 {
            self.queued &= !stale;
            // A submission that marked one of those ranks for itself, and did not notify the
            // scheduler, may be in the rank's ring unseen: then tick again for it.
            if acquire::unmark(&self.shared.status, stale, |priority| {
                self.consumer.peek_from(priority).is_some()
            }) {
                self.shared.park_state.notify();
            }
        }
        // Background work still waiting after all that: when its starvation timeout runs out is
        // timed.
        if let Some(since) = self.oldest_background() {
            let deadline = since.saturating_add(starvation_timeout);
            if now.nanos(&self.shared) < deadline {
                sooner(&mut next, self.shared.at(deadline));
            }
        }
        self.open_line(overdue && !self.waiting[Priority::Background.index()].is_empty());
        (dispatched, next)
    }

    /// The groups counted as waiting are the groups that wait: a look at every group, for
    /// the end of every tick a test makes.
    #[cfg(all(test, feature = "metrics"))]
    fn check_waiting(&self) {
        let mut waiting = [0u16; 4];
        for info in self.groups.iter().flatten() {
            if info.started_at.is_none() {
                waiting[info.priority.index()] += 1;
            }
        }
        assert_eq!(
            self.counters.waiting(),
            waiting,
            "the count of groups that wait"
        );
    }

    /// The priority below which what waits is rejected: the pool's floor, if whoever raised
    /// it said to shed what is below it ([`Pool::shed_below`](crate::Pool::shed_below)), and
    /// otherwise the lowest priority, which nothing is below. One load of a byte nothing
    /// writes but the raising and lowering of the floor, and the pool status only if it is up:
    /// work is shed only where both say so; see [`Shared::is_shed`].
    fn shed_floor(&self) -> Priority {
        let byte = self
            .shared
            .shed_floor
            .load(core::sync::atomic::Ordering::Relaxed);
        if byte == 0 {
            return Priority::BestEffort;
        }
        let shed = Priority::ALL[byte.count_ones() as usize];
        shed.min(self.shared.status.load().floor())
    }

    /// The group, if it still waits in `priority`'s queue. An entry is stale, and `None`, once
    /// its group is gone, has started, or has moved up to a higher queue.
    fn live(&self, group: u16, priority: Priority) -> Option<&GroupInfo> {
        self.groups[group as usize]
            .as_ref()
            .filter(|info| info.started_at.is_none() && info.priority == priority)
    }

    /// `group` is a batch left lingering to grow: say so in its key's word, with the places it
    /// has left, so that a request that would only be attached to it takes a place there and
    /// does not notify the scheduler (`Shared::joined_open_batch`). Whoever takes the last
    /// place notifies it, and the tick that brings finds the batch full; the linger's end
    /// brings a tick of its own.
    ///
    /// Only a batch whose weight is not capped, which the word has no room to say. A batch
    /// the word cannot say, or a slot with another key's flight in it, is left as it was,
    /// and whoever comes for it notifies the scheduler.
    ///
    /// And only a group its key still names. A request for the key that could not join the
    /// batch leads a group of its own, which takes the key's name and, with it, the key's one
    /// reservation: that goes when the newer group does, rejected in this very pass perhaps,
    /// and a batch said to be open then would stand in a slot nobody reserves. Nor would a
    /// request that took a place in it be attached to it: the scheduler attaches by the name.
    fn open_batch(&mut self, group: u16) {
        let Some(info) = self.groups[usize::from(group)].as_ref() else {
            return;
        };
        if info.key == 0 || info.weight_cap != u16::MAX || info.passed {
            return;
        }
        let joined = self.shared.groups.get(group).load().members_up_to(info.cap);
        let room = info.cap.saturating_sub(joined);
        if room < 2 {
            // Whoever takes the last place notifies the scheduler, as it would with nothing said.
            return;
        }
        let rank = info.priority.index() as u8;
        if self
            .shared
            .flights
            .open_batch(info.key, rank, info.cap, room)
        {
            self.open_batches.push(info.key);
        }
    }

    /// Take back every word that says a batch is open, at the start of a tick, before the rings
    /// are looked at and before any group is retired: whoever took a place is in a ring by now,
    /// and is attached by this tick; whoever comes from here notifies the scheduler, until the
    /// tick says again which batches are open.
    fn close_batches(&mut self) {
        for key in self.open_batches.drain(..) {
            self.shared.flights.close_batch(key);
        }
    }

    /// When the linger of `group` is up, if it is a batch still lingering to grow: one with
    /// room, for another member under its cap and for more weight under its weight cap, stamped
    /// as it was attached, whose linger has not run out. A batch attached while the policy let
    /// none linger was not stamped, and does not linger.
    fn lingers_until(
        &self,
        group: u16,
        (cap, weight_cap): (u16, u16),
        since: Option<u64>,
        linger: u64,
        now: &mut Now<'_>,
    ) -> Option<u64> {
        if linger == 0 {
            return None;
        }
        let expiry = since?.saturating_add(linger);
        let word = self.shared.groups.get(group).load();
        (word.open().batches()
            && word.members_up_to(cap) < cap
            && word.weight() < weight_cap
            && now.nanos(&self.shared) < expiry)
            .then_some(expiry)
    }

    /// Send the exclusive group that began the drain, if it has not started, once the ordinary
    /// count has drained or the policy's drain timeout has run out, in which case it goes
    /// beside the stragglers. Returns how many were dispatched, and notes the drain deadline in
    /// `next` while it waits.
    fn drive_exclusive(
        &mut self,
        now: &mut Now<'_>,
        dispatch: &mut dyn FnMut(Dispatch),
        next: &mut Option<Instant>,
    ) -> usize {
        let Some((group, draining_since)) = self.exclusive else {
            return 0;
        };
        if self.groups[group as usize]
            .as_ref()
            .is_none_or(|info| info.started_at.is_some())
        {
            return 0;
        }
        let status = self.shared.status.load();
        if status.exclusive() == ExclusiveState::Draining
            && status.busy() != 0
            && now.get().saturating_duration_since(draining_since) < self.policy.drain_timeout
        {
            sooner(next, draining_since.checked_add(self.policy.drain_timeout));
            return 0;
        }
        // Drained, out of drain timeout, or held already and short of a slot index last time.
        if status.exclusive() == ExclusiveState::Draining && status.busy() != 0 {
            self.counters.drain_timeout();
        }
        self.shared.status.hold_exclusive();
        match self.start_group(group, now, true, false) {
            Some((work, runs)) => {
                debug_assert!(runs != RunBy::FlightLeader, "no flight is exclusive");
                hand_over(&self.shared, work, runs == RunBy::Caller, dispatch);
                1
            }
            None => 0,
        }
    }

    /// The ranks a group waiting at `priority` marks queued: its own, which a give-back that
    /// could let its take through notifies the scheduler for, and holds back acquires at that
    /// rank and below. An `overdue` background group goes before interactive work, so it marks
    /// the interactive rank too, holding back interactive acquires as well, but only while it
    /// is next in line: while one slot given back would let its take through, at the weight in
    /// flight as it stands, since what a give-back will weigh is not known ahead. Otherwise the
    /// slot an interactive acquire takes is one it could not use, as when background work's
    /// share is full of background work, and sending interactive acquires through the scheduler
    /// would cost them two hops each for no change in order: the scheduler admits interactive
    /// groups past a background group it cannot send. One load, for an overdue background group
    /// only.
    fn ranks(&self, priority: Priority, overdue: bool) -> u8 {
        let own = queued_bit(priority);
        if !overdue {
            return own;
        }
        let word = self.shared.status.load();
        let next_in_line = word.busy() > 0
            && word
                .released(0)
                .admits(priority, self.policy.limit(priority));
        if next_in_line {
            own | queued_bit(Priority::Interactive)
        } else {
            own
        }
    }

    /// A group at `priority` is left waiting: if the pool status has room for it after all,
    /// notify the scheduler, so the driver ticks again rather than sleeping. One load.
    ///
    /// The take adds before it looks closely and undoes what it should not have taken, as an
    /// acquire does. A give-back that lands between the add and the undo counts the add, may
    /// find no room this rank could use, and not notify the scheduler. The undo is then the
    /// release that leaves the room, and whoever undoes acts on it as a releaser would: an
    /// acquirer notifies the scheduler, or queues and notifies it; the scheduler notifies
    /// itself here. A give-back after the undo sees the mark and the room, and notifies the
    /// scheduler.
    fn notify_if_room(&self, priority: Priority, exclusive_active: bool) {
        if !exclusive_active
            && self
                .shared
                .status
                .load()
                .admits(priority, self.policy.limit(priority))
        {
            self.shared.park_state.notify();
        }
    }

    /// Mark `ranks`, a mask of [`queued_bit`]s, queued in the pool status, those this scheduler has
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

    /// Try to send `group`, waiting at `priority`: take an ordinary slot, with the weight the
    /// group has gathered, or a bypass one past the exclusive state if the policy lets the
    /// leader's profile past, then a slot index. An ordinary slot that is owed to work ahead of
    /// this is not taken; see [`owed_ahead`](Core::owed_ahead).
    fn attempt(
        &mut self,
        group: u16,
        priority: Priority,
        exclusive_active: bool,
        now: &mut Now<'_>,
    ) -> Attempt {
        let leader = self.groups[group as usize]
            .as_ref()
            .expect("a waiting group stands")
            .leader;
        let profile = self.shared.requests.get(leader).word().load().profile();
        // Settled: only this thread adds weight to a group, and none once it starts.
        let weight = self.shared.groups.get(group).load().weight();
        let taken: Result<bool, ()> = if exclusive_active {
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
            match self
                .shared
                .status
                .take(priority, weight, self.policy.limit(priority))
            {
                // One test of the word the take returned: a rank this pass has left waiting
                // is marked in it, and so is one that an acquire has queued at since.
                Ok(prior)
                    if prior.queued() & !queued_bit(priority) != 0
                        && self.owed_ahead(prior, weight, priority) =>
                {
                    // Given back. Best-effort work waits too, where with no room it would be
                    // rejected: there was room, and the tick after this one says whose.
                    return Attempt::Blocked;
                }
                Ok(_) => Ok(false),
                Err(_) => Err(()),
            }
        };
        match taken {
            // An acquire leads no group anybody joins, so its slot is handed to it bare, and it
            // gives the slot back, or on, without the scheduler.
            Ok(false)
                if self.groups[group as usize]
                    .as_ref()
                    .is_some_and(|info| info.bare) =>
            {
                let Some(slot) = self.shared.slots.claim() else {
                    self.shared.status.release(weight);
                    return Attempt::Blocked;
                };
                self.forget(group);
                Attempt::Handed {
                    index: leader,
                    slot,
                    weight,
                }
            }
            Ok(bypass) => match self.start_group(group, now, false, bypass) {
                Some((dispatch, runs)) => Attempt::Dispatched(dispatch, runs),
                None => {
                    // No slot index after all: give the count back and wait.
                    if bypass {
                        self.shared.status.release_bypass();
                    } else {
                        self.shared.status.release(weight);
                    }
                    Attempt::Blocked
                }
            },
            Err(()) if priority == Priority::BestEffort && !exclusive_active => Attempt::Reject,
            Err(()) => Attempt::Blocked,
        }
    }

    /// A take for work at `priority` has just counted a slot, of `weight`, in a pool that was
    /// `prior`, and `prior` shows another rank marked. Is the slot owed to work ahead of this
    /// ([`acquire::owed_ahead`])? Then it is given back here, and `true`.
    ///
    /// A pass tries the ranks in order, and a take reads the pool as it is then. So a slot given
    /// back while the pass goes on is found by whichever rank is tried next, though a rank
    /// tried a moment before, and left waiting for want of exactly that slot, comes first: one
    /// of `held` that `prior`, the pool the take found, would have admitted.
    ///
    /// And an acquire that has queued since this tick attached is in its ring, unseen, and may
    /// be more urgent than anything the pass holds. It marked its rank as it queued
    /// ([`acquire::push_marked`]), so `prior` shows that rank marked; a mark may also be one
    /// this scheduler has yet to clear, so the rank's ring is looked at, where its consumer
    /// reads it, and only an entry there holds the slot.
    ///
    /// Either way the work that found the slot stays where it waits, its caller notifies the
    /// scheduler since there is room, and the tick that follows attaches what was pushed and
    /// tries every rank in order, with the slot there to find.
    ///
    /// Judged by `prior`, the one word the take was decided by, so that a slot that went back
    /// and one that is counted here are the same slot: a rank whose share or weight limit still
    /// keeps its work out holds nothing back, as an overdue background group that cannot go
    /// holds back no interactive work.
    ///
    /// Out of line, and asked only if `prior` shows a rank marked that is not this work's own:
    /// a pool with work waiting at one priority, or none, tests the word it has in hand and
    /// comes no further. What has queued without marking its rank is not seen here: a
    /// submission pushed while the scheduler was awake, which waits in its ring for the next
    /// tick as it always has.
    #[cold]
    #[inline(never)]
    fn owed_ahead(&self, prior: PoolStatus, weight: u16, priority: Priority) -> bool {
        let owed = acquire::owed_ahead(
            prior,
            priority,
            self.held,
            |ahead| self.policy.limit(ahead),
            |ahead| self.consumer.peek_from(ahead).is_some(),
        );
        if owed {
            self.shared.status.release(weight);
        }
        owed
    }

    /// When the background group at the front of its queue began to count its starvation
    /// timeout, in nanoseconds since the pool began, dropping stale entries ahead of it. Every
    /// background group is stamped, as it is attached or as it becomes background, so `None` is
    /// an empty queue.
    fn oldest_background(&mut self) -> Option<u64> {
        let priority = Priority::Background;
        let queue = priority.index();
        while let Some(&group) = self.waiting[queue].front() {
            if let Some(info) = self.live(group, priority) {
                debug_assert!(info.since.is_some(), "background work is timed");
                return info.since;
            }
            self.waiting[queue].pop_front();
        }
        None
    }

    /// Claim a slot index, start the group on it, and describe it for the runner.
    fn start_group(
        &mut self,
        group: u16,
        now: &mut Now<'_>,
        exclusive: bool,
        bypass: bool,
    ) -> Option<(Dispatch, RunBy)> {
        // When it went is read only for the coalesce window, which only a request joining by
        // key asks after: an unkeyed group stamps the pool's epoch rather than read the clock.
        // Read before anything moves, so the group word and the group info never disagree on
        // whether it started, should the clock panic.
        let keyed = self.groups[group as usize]
            .as_ref()
            .is_some_and(|info| info.key != 0);
        let started_at = if keyed { now.get() } else { self.shared.epoch };
        let slot = self.shared.slots.claim()?;
        let Some(info) = self.groups[group as usize].as_mut() else {
            self.shared.slots.release(slot);
            return None;
        };
        let runs = match (info.caller_runs, info.flight) {
            (_, true) => RunBy::FlightLeader,
            (true, false) => RunBy::Caller,
            (false, false) => RunBy::Runner,
        };
        // A group still open to followers as it leaves may take one by its key at any moment,
        // and the scheduler finishes its members as it always has.
        info.runs = runs == RunBy::Runner
            && self.spare
            && !self
                .shared
                .groups
                .get(group)
                .load()
                .open()
                .without(Sharing::Batch)
                .covers(Sharing::Coalesce);
        // Before the word says it started: whoever completes a group reads this once the
        // word has told it so.
        self.shared.heads[usize::from(group)].store(
            sent_with(info.leader, info.last, info.runs),
            core::sync::atomic::Ordering::Relaxed,
        );
        self.shared.groups.get(group).start(slot);
        info.started_at = Some(started_at);
        self.counters.waits_no_longer(info.priority);
        let dispatch = Dispatch {
            group,
            slot,
            leader: info.leader,
            last: info.last,
            exclusive,
            bypass,
        };
        info.sent = Some(dispatch);
        Some((dispatch, runs))
    }

    /// Best-effort work that found no room, or work the pool sheds: the group is abandoned
    /// and each member taken off it and rejected, so it reads as rejected, not done; the
    /// group's progress says it never went. Detaching is the scheduler's alone, and comes
    /// first, so the finish that follows reads rejected.
    ///
    /// Best-effort work leads no flight, but work that is shed may: then the flight is over
    /// before it left, as for a leader found given up. Whoever had joined it is judged by its
    /// own priority, against `shed`, the floor below which the pool rejects: one below it is
    /// rejected here with its leader, and one at it or above is sent back to be attached
    /// afresh, and leads a group of its own.
    fn reject_group(&mut self, group: u16, shed: Priority) {
        let Some(gone) = self.groups[group as usize].take() else {
            return;
        };
        self.counters.waits_no_longer(gone.priority);
        if gone.flight {
            self.leading[usize::from(gone.leader)] = 0;
            let shared = &self.shared;
            let key = shared.requests.get(gone.leader).key();
            acquire::shed_on(shared, shared.flights.end(key), shed, |joined| {
                reject(shared, joined);
            });
        }
        self.shared.groups.get(group).finish();
        each_member(&self.shared, gone.leader, gone.last, |member| {
            self.shared.requests.get(member).word().detach();
            reject(&self.shared, member);
        });
        if gone.key != 0 && self.open.remove(gone.key, group) {
            self.shared.flights.unreserve(gone.key);
        }
        self.shared.groups.release_alone(group);
    }

    /// The scheduler goes, and the pool is closed for good: what [`Scheduler`]'s drop comes
    /// to.
    ///
    /// The policy takes nothing from here, and callers are told so where they ask
    /// ([`Shared::close`]). Then the core is left with the pool ([`Shared::bury`]), and
    /// ticked there once more, in the way it is ticked from now on
    /// ([`tick_closed`](Core::tick_closed)): everything that waits is rejected, and reads
    /// closed.
    ///
    /// It stays because the pool still needs what it knows. A group that is running when the
    /// scheduler goes ends later, and somebody has to retire it, and finish whoever joined
    /// it after it left; a request that was on its way in as the pool closed is in a ring,
    /// or in the sole waiter's place, and somebody has to tell it. Whoever notifies a closed
    /// pool does that, by a tick of this core ([`Shared::tick_closed`]).
    ///
    /// A scheduler dropped by a panic, of the clock or of a dispatch, may have left a tick
    /// half done, and the tick here may find that and panic in its turn. A panic out of a
    /// drop that a panic began is an abort, so that one is caught, and what it left is left:
    /// the pool is closed, and takes nothing more, whatever else.
    fn close(mut self) {
        let shared = Arc::clone(&self.shared);
        self.policy.accepts = nothing;
        shared
            .published
            .publish(self.policy.every_limit(), self.policy.accepts);
        shared.close();
        shared.bury(self);
        if std::thread::panicking() {
            let tick = core::panic::AssertUnwindSafe(|| shared.tick_closed());
            drop(std::panic::catch_unwind(tick));
        } else {
            shared.tick_closed();
        }
    }

    /// The pool this core holds, as [`Arc::as_ptr`] gives it.
    pub(crate) fn shared(&self) -> *const Shared<Req, Res> {
        Arc::as_ptr(&self.shared)
    }

    /// The core leaves the pool it was buried with, as that pool is dropped: everything of
    /// it is dropped here but its handle on the pool, which holds no count
    /// ([`Shared::bury`]) and so gives none back.
    pub(crate) fn exhume(self) {
        let Core { shared, .. } = self;
        core::mem::forget(shared);
    }

    /// A tick in the place of a scheduler that has gone, by whoever notified the closed pool
    /// and found nobody at it ([`Shared::tick_closed`]). What a tick does, for a policy that
    /// takes nothing and a pool that holds nothing back: whatever has ended is retired, and
    /// its late followers finished; whatever was pushed, or waits in the sole waiter's place,
    /// is rejected as it is attached; whatever waits for a slot is rejected; and no rank is
    /// left marked. Nothing is sent, the line and the rings stay closed, no batch is left
    /// open, and nothing is timed.
    ///
    /// In a tick's order, for a tick's reasons: the rings are closed and the batches' words
    /// taken back before anything is popped, so whoever went by either is in a ring by the
    /// pop; and the line is closed after the attaching and before anybody in it is rejected,
    /// so a slot that came back meanwhile went to whoever was first in it.
    pub(crate) fn tick_closed(&mut self) {
        let mut clock = Instant::now;
        let mut now = Now::new(&mut clock);
        (self.held, self.served) = (0, 0);
        if !self.close_rings() {
            // As a tick's: see `acquire::rests_on_mark`.
            fence(Ordering::SeqCst);
        }
        self.look_along_line();
        self.close_batches();
        if self.had_open_batches {
            self.had_open_batches = false;
            self.shared.published.publish_open_batches(false);
        }
        self.retire();
        self.attach_closed(&mut now);
        self.close_line();
        self.reject_waiting();
        if !self.clear_marks() {
            // Pushed by a mark that is gone now: tick again for it.
            self.shared.park_state.notify();
        }
        self.shared.metrics.flush(&mut self.counters);
        #[cfg(all(test, feature = "metrics"))]
        self.check_waiting();
    }

    /// [`attach_queued`](Core::attach_queued), for a closed pool: every entry is attached
    /// out of hand, which for anything that still waits is a rejection, the policy taking
    /// nothing; and so is whoever waits in the sole waiter's place, which nobody is left in.
    fn attach_closed(&mut self, now: &mut Now<'_>) {
        let mut left = self.shares;
        while let Some((priority, entry)) =
            pop(&mut self.consumer, &mut left).or_else(|| adopt_sole_waiter(&self.shared))
        {
            self.attach_entry(priority, entry, now);
        }
        if Priority::ALL.into_iter().any(|priority| {
            left[priority.index()] == 0 && self.consumer.peek_from(priority).is_some()
        }) {
            self.shared.park_state.notify();
        }
    }

    /// Reject every group that waits for a slot, as the pool closes: what
    /// `dispatch_waiting` does to a group the pool sheds, for all of them, whatever their
    /// rank. An exclusive job that had begun its drain and not started is one of them, and
    /// its drain is over.
    ///
    /// By the groups themselves and not by the queues, so that a group a tick left out of
    /// its queue as it panicked is found too. Whoever had joined a flight that waited is
    /// rejected with its leader, or sent on if it is critical, to be rejected by the tick its
    /// push brings.
    fn reject_waiting(&mut self) {
        if self.nothing_waits() && self.scratch.is_empty() {
            return;
        }
        for group in 1..self.groups.len() {
            if self.groups[group]
                .as_ref()
                .is_some_and(|info| info.started_at.is_none())
            {
                self.reject_group(group as u16, Priority::Critical);
            }
        }
        for queue in &mut self.waiting {
            queue.clear();
        }
        self.scratch.clear();
        if let Some((group, _)) = self.exclusive
            && self.groups[usize::from(group)].is_none()
        {
            self.exclusive = None;
            self.shared.status.end_exclusive();
        }
    }
}

/// Hand a started group to its runner: the dispatch closure, or the leader's caller, whose
/// grant word takes the grant and who is woken to run it. A caller that gave up before the
/// grant left `GONE` there, and nobody will run the group, so the scheduler completes it here,
/// as a runner with nothing to do: the slot goes straight back.
fn hand_over<Req, Res>(
    shared: &Shared<Req, Res>,
    work: Dispatch,
    caller_runs: bool,
    dispatch: &mut dyn FnMut(Dispatch),
) {
    probe!(Dispatched);
    if !caller_runs {
        dispatch(work);
        return;
    }
    // The leader is in the group and not finished, so its index is claimed and its grant word
    // is this claim's.
    let node = shared.requests.get(work.leader);
    let there = if node.grant().bare() {
        node.grant().grant_bare(node.waker(), &work)
    } else {
        let there = node.grant().grant(&work);
        if there {
            node.wake();
        }
        there
    };
    if there {
        probe!(WakeGrant);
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

/// The attached request at `node` belongs to `group` from here, in the role it has: for a
/// request whose dispatch the scheduler gives a group, or takes one from. A promotion or a
/// cancel may move the word meanwhile, each once. Returns its profile as the swap found it.
fn reattach(node: &crate::node::Node, group: u16) -> crate::profile::Profile {
    let mut word = node.word().load();
    loop {
        let attached = Request::try_new(word.profile(), word.history(), word.role(), group)
            .expect("an attachment to a group");
        match node.word().compare_exchange(word, attached) {
            Ok(_) => return word.profile(),
            Err(now) => word = now,
        }
    }
}

/// Attach `index` as `role` to `group`, retrying past promotions. `false` if the request was
/// cancelled or is no longer waiting.
fn attach_word<Req, Res>(
    shared: &Shared<Req, Res>,
    index: u16,
    mut word: Request,
    role: Role,
    group: u16,
) -> bool {
    let node = shared.requests.get(index);
    loop {
        if word.role().in_group() || word.history().cancelled() {
            return false;
        }
        match node.word().attach(word, role, group) {
            Ok(_) => return true,
            Err(now) => word = now,
        }
    }
}

/// `index`, an explicit follower the scheduler has come to, reads `target`'s cell. If `target`
/// has no response of its own, a follower or a request off a group, and reads another's cell,
/// move the follower's claim there: one add, one store, one leave, and no loop. Returns the
/// word and state of the request whose cell the follower reads now. Done before the follower is
/// attached or finished, so a caller that reads the follower in a group, or finished, reads the
/// new leader.
///
/// A `target` that still waits is not resolved, and nothing moves: its word and state come
/// back as they are, waiting, and the follower is resolved again once `target` is decided; see
/// `attach`.
///
/// So one step is enough: a target is decided before any follower of it is resolved past it. A
/// target attached as a follower was resolved in turn, or joined by key, so its leader owns its
/// response and reads its own cell; a target rejected was resolved before it was. A follower of
/// a follower is one link from a cell however it was taken. `release` walks any chain in a
/// loop.
///
/// A target that reads rejected on its own account, `rejected`, is not resolved: the follower
/// reads what the target reads, rejected, and keeps its claim on the target, given back as it
/// was taken, once. Only a follower is marked, as it is rejected, and a follower is decided
/// before it can read rejected, so the mark is that claim's. A mark left by an index's claim
/// before is read only of a keyed follower its group rejected, whose leader was rejected with
/// it, so resolving it reads rejected all the same. A target rejected for a cancel only,
/// dropped before it was popped, is resolved, as it would have been attached.
///
/// The add comes first: the follower holds a claim on `target`, so `target` is not released and
/// holds its claim on the leader, so the leader is not released under the add, finished or
/// not. The leave comes last, and may be the last out of a finished `target`, which this then
/// releases. The leader's word and state are the scheduler's to move, so they stay as read;
/// but for a leader whose caller dispatched it, which its runner may finish meanwhile, and
/// `attach_follower` asks its grant word which came first.
fn resolve_target<Req, Res>(
    shared: &Shared<Req, Res>,
    index: u16,
    target: u16,
    rejected: bool,
) -> (Request, State) {
    let node = shared.requests.get(target);
    let (word, state) = node.word_and_state();
    // Only the scheduler moves a request's claim, or a claimer once it is released, which the
    // follower's claim keeps it from: so this is what `target` reads, for as long as this runs.
    let leader = node.leader();
    if word.role().own_response()
        || leader == 0
        || state == State::Queued
        || (rejected && state == State::Rejected)
    {
        return (word, state);
    }
    let node = shared.requests.get(leader);
    // SAFETY: for the follower's one claim through its leader, made under the claim `target`
    // holds on `leader`, which the follower's claim on `target` keeps; the follower's claim on
    // `target` goes just after.
    unsafe { node.readers().add_unchecked() };
    shared.requests.get(index).set_leader(leader);
    leave(shared, target);
    node.word_and_state()
}

/// The next entry callers have pushed, the most urgent ring first, while its ring has share
/// left in this tick.
#[inline]
fn pop(consumer: &mut Consumer, left: &mut [usize; 4]) -> Option<(Priority, Entry)> {
    for priority in Priority::ALL.into_iter().rev() {
        let left = &mut left[priority.index()];
        if *left != 0
            && let Some(entry) = consumer.pop_from(priority)
        {
            *left -= 1;
            return Some((priority, entry));
        }
    }
    None
}

/// The acquire that waits as the sole waiter, if one does, as an entry of its rank's ring:
/// taken out of the place it wrote itself into and the scheduler's from here; see [`adopt`].
/// Every tick asks, once, when its rings have no more to give it, so such a waiter stands only
/// while the scheduler sleeps with nothing else to order, and whatever wakes the scheduler puts
/// it in the scheduler's hands: a second waiter's push, a release it could not be handed, a
/// floor lowered.
#[inline]
fn adopt_sole_waiter<Req, Res>(shared: &Shared<Req, Res>) -> Option<(Priority, Entry)> {
    let (index, priority, generation) = adopt(&shared.sole_waiter)?;
    Some((priority, Entry { index, generation }))
}

/// Is `request` on the list `top` heads, the latest to join first? For the scheduler, of the
/// list a reservation's word shows. The links are read as they stand, and the flight may end
/// meanwhile, its list turned round and its requests claimed again: the answer is good only if
/// a swap from that word then takes, and the walk is no longer than the slab.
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

/// Link `index` on as the latest to join `info`'s group. After the one before it, by that
/// one's link: but the first to join a group that has left for a runner that finishes whom it
/// was sent with heads a list of its own, since the one before it is that runner's to finish,
/// and its index may be another request's by now.
fn link<Req, Res>(shared: &Shared<Req, Res>, info: &mut GroupInfo, index: u16) {
    if info.runs && info.late == 0 {
        info.late = index;
    } else {
        shared.requests.get(info.last).set_next(index);
    }
    info.last = index;
}

/// Hand `act` each member of a group, from `leader` to `last`, in the order they joined. Each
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

/// Reject a request before any group: a finish with no attachment, which reads rejected. The
/// scheduler is the one party that attaches or rejects, so nothing can attach it meanwhile, and
/// no loop is needed to make sure.
fn reject<Req, Res>(shared: &Shared<Req, Res>, index: u16) {
    let word = shared.requests.get(index).word().load();
    debug_assert!(
        !word.role().in_group(),
        "a rejection is a finish with no attachment"
    );
    // A request whose caller gave it up is finished this way too, and is told nothing.
    if !word.history().cancelled() {
        shared.metrics.rejected();
    }
    finish(shared, index);
}
