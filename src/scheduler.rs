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
//!
//! The parts, each a module here:
//!
//! - [`attach`]: what callers pushed leads a group, joins one, or follows another by name;
//! - [`flight`] and [`direct`]: a key's flight as the scheduler meets it, and the dispatches
//!   callers formed that it takes on;
//! - [`dispatch`](mod@dispatch), [`batch`] and [`marks`]: slots for the groups that wait, the
//!   batches left open to grow, and the marks a waiting rank carries in the pool status;
//! - [`acquires`]: the acquires served with no group, by the sole waiter's place, the line and
//!   the rings;
//! - [`retire`]: the groups that have ended;
//! - [`publish`]: what callers that go without the scheduler go by;
//! - [`clock`]: where a tick gets the time;
//! - [`keys`]: the table from key to open group;
//! - [`closed`]: the scheduler goes, and the pool closes.

mod acquires;
mod attach;
mod batch;
mod clock;
mod closed;
mod direct;
mod dispatch;
mod flight;
mod keys;
mod marks;
mod publish;
mod retire;

use core::mem::ManuallyDrop;
use std::{
    collections::VecDeque,
    sync::Arc,
    time::{
        Duration,
        Instant,
    },
};

pub use clock::Clock;
use clock::Now;
#[cfg(test)]
pub(crate) use clock::still;
use keys::Keys;

#[cfg(test)]
use crate::flights::FlightView;
use crate::{
    acquire::adopt,
    metrics::SchedulerCounters,
    policy::Policy,
    pool::{
        Notifier,
        Shared,
        complete,
        finish,
    },
    profile::Priority,
    queue::{
        Consumer,
        Entry,
        StackConsumer,
    },
    request::{
        Request,
        Role,
    },
    status::Limit,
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
    ///
    /// [`queued_bit`]: crate::status::queued_bit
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
    /// The rank whose first groups are in [the line](crate::acquire::Line), while this
    /// scheduler has it open.
    lined: Option<Priority>,
    /// How many times this scheduler has opened the line.
    openings: u64,
    /// Which ranks' rings are open, while this scheduler does not pop them; see
    /// [the line](crate::acquire::Line).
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
