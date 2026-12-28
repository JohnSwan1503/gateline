//! The pool: what callers hold, what runners call back, and what the scheduler shares with
//! them.
//!
//! A caller [`submit`]s a payload and gets a [`Ticket`]. That is one slab claim, a few relaxed
//! stores, one handoff, one push and one notification, and no reference count and no clock:
//! wait-free. A request that finds no room while the scheduler sleeps notifies nobody: it marks its
//! rank, and whoever gives back a slot that rank may take notifies the scheduler for it; see
//! `submit`. The scheduler thread forms groups and takes slots, and hands each group to a runner as
//! a [`Dispatch`]. Under a driver that lets a caller call its dispatch, a submission that shares
//! nothing and finds room, with nothing waiting at its priority or above, skips the push and the
//! tick: its caller takes the slot and hands the dispatch over itself; see `submit`. The runner
//! walks its [`members`], takes each one's [`payload`], performs the group, [`respond`]s to each,
//! and calls [`complete`], which finishes and wakes the members it was sent with, gives the slot
//! back and puts the group where the scheduler retires it, and notifies the scheduler only if
//! something waits for the slot: wait-free too. The caller polls the ticket, which registers a
//! waker and reads the word, until it reads done or rejected, and gets its response as a
//! [`Response`]: a reference into the cell, which stays put. A follower reads its leader's cell the
//! same way, so a response is never copied and `Res` need not be `Clone`; it must be `Sync`, since
//! readers on different threads hold a reference to it each, at once. Dropping a ticket
//! cancels what is not finished. Every ticket and every response is a reader of the cell it
//! reads, counted on the request, and whoever is last out of a finished request empties its
//! cells and frees its index; see [`readers`](crate::readers). The last reader out of a
//! finished request leaves with one load rather than a `fetch_sub`, since nobody can add once it
//! is alone, and a ticket that has seen its request finished has nothing left to cancel.
//!
//! A ticket's waker stays registered across its polls, and whoever finishes the request wakes
//! it in place, by reference, so a ticket polled again by the same task registers nothing, and
//! the finish takes no reference to the task. Whoever frees the index takes the waker out and
//! drops it.
//!
//! The payload and response cells are [`Handoff`]s, one of each per request index, kept with the
//! request's node on a cache line of its own. Nobody waits on them: the request word says
//! whose turn it is.
//!
//! [`Handoff`]: crate::handoff::Handoff
//!
//! [`submit`]: Pool::submit
//! [`members`]: Pool::members
//! [`payload`]: Pool::payload
//! [`respond`]: Pool::respond
//! [`complete`]: Pool::complete
//!
//! ```
//! use std::{
//!     task::{
//!         Context,
//!         Poll,
//!         Waker,
//!     },
//!     time::Instant,
//! };
//!
//! use gateline::{
//!     Outcome,
//!     Policy,
//!     Pool,
//!     Submission,
//!     profile::Profile,
//! };
//!
//! let (pool, mut scheduler) = Pool::<&str, u32>::new(4, 64, Policy::for_slots(4));
//!
//! // Two callers submit identical reads; the second follows the first.
//! let mut a = pool.submit(Submission::new(Profile::read(), "row 7").with_key(7));
//! let mut b = pool.submit(Submission::new(Profile::read(), "row 7").with_key(7));
//!
//! // The scheduler's tick attaches both to one group and sends it.
//! let mut dispatches = Vec::new();
//! scheduler.tick(Instant::now(), &mut |dispatch| dispatches.push(dispatch));
//! assert_eq!(dispatches.len(), 1);
//! let members: Vec<u16> = pool.members(&dispatches[0]).collect();
//! assert_eq!(members, [a.index(), b.index()]);
//!
//! // The runner takes the leader's payload, performs the group, responds, and says so.
//! let leader = dispatches[0].leader;
//! assert_eq!(pool.payload(leader), Some("row 7"));
//! assert_eq!(pool.respond(leader, 42), Ok(()));
//! pool.complete(&dispatches[0]);
//!
//! // The next tick finishes both callers; the follower reads the leader's response in place.
//! scheduler.tick(Instant::now(), &mut |_| unreachable!());
//! let mut cx = Context::from_waker(Waker::noop());
//! let Poll::Ready(Outcome::Done(response)) = a.poll(&mut cx) else {
//!     panic!("responded to")
//! };
//! let Poll::Ready(Outcome::Done(shared)) = b.poll(&mut cx) else {
//!     panic!("the follower too")
//! };
//! assert_eq!((*response, *shared), (42, 42));
//! assert!(
//!     std::ptr::eq(&*response, &*shared),
//!     "one value, read by both"
//! );
//! ```

#[cfg(test)]
mod alloc_tests;
#[cfg(all(test, not(loom)))]
mod closed_tests;
#[cfg(all(test, not(loom)))]
mod dynamic_tests;
#[cfg(all(test, not(loom)))]
mod headroom_tests;
#[cfg(all(test, not(loom), feature = "metrics"))]
mod metrics_tests;
#[cfg(all(test, not(loom)))]
mod shed_tests;
#[cfg(test)]
mod tests;
#[cfg(test)]
mod weight_tests;

use core::{
    fmt,
    future::Future,
    iter,
    marker::PhantomData,
    mem::ManuallyDrop,
    ops::Deref,
    pin::Pin,
    ptr::NonNull,
    task::{
        Context,
        Poll,
    },
};
use std::{
    sync::{
        Arc,
        Mutex,
        OnceLock,
        PoisonError,
    },
    time::{
        Duration,
        Instant,
    },
};

use crate::{
    acquire::{
        self,
        Acquire,
        OwnedAcquire,
        OwnedPermit,
        Permit,
        PublishedPolicy,
    },
    cache_padded::CachePadded,
    enter::Enter,
    erased::Erased,
    flights::Flights,
    group::{
        AtomicGroup,
        Group,
    },
    metrics::Metrics,
    node::Submission,
    policy::Policy,
    profile::{
        Access,
        Priority,
        Profile,
        Sharing,
    },
    queue::{
        AtomicParkState,
        Entry,
        Queue,
        Stack,
    },
    record::Records,
    request::State,
    scheduler::{
        Core,
        Dispatch,
        Scheduler,
    },
    slab::Slab,
    status::{
        AtomicPoolStatus,
        ExclusiveState,
        PoolStatus,
        queued_bit,
    },
    sync::{
        Ordering,
        fence,
    },
};

/// What every party holds a reference to.
///
/// The two words that move, the pool status and the park state, have a cache line each, so the
/// scheduler's look at the park state on every tick and the callers' notifications do not take the
/// pool status's line, nor any other field's, from whoever reads it next. Everything else here is
/// written once, so the lines it shares stay in every reader's cache.
pub struct Shared<Req, Res> {
    /// Each request index's node, response cell and payload cell, on a line of their own.
    pub(crate) requests: Records<Req, Res>,
    pub(crate) groups: Slab<AtomicGroup>,
    pub(crate) slots: Slab<()>,
    pub(crate) status: AtomicPoolStatus,
    pub(crate) queue: Queue,
    /// What has ended, for the scheduler to retire; see [`Shared::retire`].
    pub(crate) retired: Arc<Stack>,
    pub(crate) park_state: CachePadded<AtomicParkState>,
    pub(crate) epoch: Instant,
    /// The scheduler's limits and `accepts`, for permits taken without it.
    pub(crate) published: PublishedPolicy,
    /// What the pool counts of itself, for `Pool::metrics`: no protocol reads it. In an
    /// allocation of its own, made with the pool: the counters are twenty-five cache lines,
    /// and a field so aligned is laid out ahead of every word here that a caller reads on its
    /// way in, which put those words three kilobytes on, across a page, and cost a caller
    /// that leads its own flight a nanosecond and a half. Whoever counts was off the fast
    /// path already, and pays one load of this pointer. In a build without the `metrics`
    /// feature there is nothing in the box, which is then no allocation, and nobody loads it.
    pub(crate) metrics: Box<Metrics>,
    /// The floor below which work is rejected, where under the pool status's floor alone it
    /// waits: a priority's discriminant, as the floor's field there is. Never above that
    /// floor for long: see [`Shared::is_shed`]. Written by whoever raises or lowers the
    /// floor, and by nobody else, so the line it is on stays in every reader's cache.
    pub(crate) shed_floor: core::sync::atomic::AtomicU8,
    /// By group index: the first member of the group as it started, whose cell its followers
    /// read; the last; and whether it went to a runner that finishes them itself
    /// ([`sent_with`]). Written by the scheduler before the group's word says it has
    /// started, so whoever moves that word and finds it started reads this group's.
    pub(crate) heads: Box<[core::sync::atomic::AtomicU64]>,
    /// The keys in flight in groups no scheduler formed, and who joined each; see
    /// [`flights`](crate::flights).
    pub(crate) flights: Flights,
    /// The acquire that waits as the sole waiter, if one does; see [`acquire`]. A line of its
    /// own: it moves at every handover when two callers share a slot, and whoever gives a
    /// slot back reads it, so it must not ride on a line that moves for other reasons.
    pub(crate) sole_waiter: CachePadded<acquire::SoleWaiter>,
    /// The acquires that go next, once the scheduler has several to order; see [`acquire`].
    /// On a line of its own for the reasons the sole waiter is.
    pub(crate) line: CachePadded<acquire::Line>,
    /// Did the scheduler's last tick leave the pool with no room for interactive work? A hint, for
    /// a submission to go by before it looks at anything that moves ([`Shared::push_submitted`]):
    /// the scheduler stores it when it changes, as a tick ends, and a submission that reads it
    /// wrong only notifies the scheduler where it need not have, or looks where it need not have. A
    /// line of its own, so that a pool that fills and empties takes no line from whoever reads the
    /// published policy.
    pub(crate) tight: CachePadded<core::sync::atomic::AtomicBool>,
    wake: OnceLock<Box<dyn Fn(Notifier) + Send + Sync>>,
    /// A driver's dispatch, for a thread that submits to call itself; see
    /// [`Pool::on_direct`].
    direct: OnceLock<Box<dyn Fn(Dispatch) + Send + Sync>>,
    /// The clock the driver ticks by, once it has handed it over; see [`Pool::hand_clock`].
    pub(crate) clock: OnceLock<fn() -> Instant>,
    /// What the scheduler left as it went, once the pool is closed; see [`Shared::bury`].
    /// Empty, and never locked, while there is a scheduler.
    tomb: Mutex<Option<Box<Core<Req, Res>>>>,
}

/// In [`Shared::shed_floor`], above a priority's bits: the pool is closed, and sheds work of
/// every priority, critical work too; see [`Shared::close`].
const CLOSED: u8 = 1 << 7;

/// What a submission asked for, less its payload, which is in its cell by the time the
/// request is pushed.
#[derive(Debug, Clone, Copy)]
pub(crate) struct RequestMeta {
    profile: Profile,
    key: u64,
    max_batch_size: u16,
    max_batch_weight: u16,
}

/// What the thread that notifies the scheduler does next, for a driver that would have it do the
/// scheduler's work: worth it for a notifier that only waits for what it notified for, not for one
/// with work of its own to get on with.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Notifier {
    /// The notifier waits next: a submission, a follower, a promotion, a queued acquire or an
    /// entry, whose caller awaits what it notified for; or a runner, which returns.
    Waits,
    /// The notifier runs on: a caller that gives a permit back, or finishes or loses a group it
    /// led.
    RunsOn,
}

impl<Req, Res> Shared<Req, Res> {
    /// Nanoseconds since the pool began.
    pub(crate) fn nanos(&self, now: Instant) -> u64 {
        now.saturating_duration_since(self.epoch).as_nanos() as u64
    }

    /// The moment `nanos` nanoseconds after the pool began, if an `Instant` can hold it. `u64::MAX`
    /// is never: it is where a duration of `Duration::MAX`, a starvation timeout that never runs
    /// out, saturates to, so it names no moment for a driver to wake at.
    pub(crate) fn at(&self, nanos: u64) -> Option<Instant> {
        if nanos == u64::MAX {
            return None;
        }
        self.epoch.checked_add(Duration::from_nanos(nanos))
    }

    /// Put `entry` on the stack of what has ended, for the scheduler to retire: a group's index,
    /// or with [`DIRECT`] its leader's, and the marks that say whose word it is.
    ///
    /// A [`Stack`] wants a place for each entry that nobody else puts at while the entry lies
    /// there. There are three rows of them, a place for every index in each, and whoever puts at
    /// one is alone in it. The first row is a runner's, by the group it completes: of all the
    /// completions of one group only the first to record the group over puts there, and the
    /// scheduler has popped it before the index names another group. The second is a leader's, by
    /// the group it ends or leaves, [`LED`] or [`LEADER_LOST`]: a group has one leader at a time,
    /// and the next is given the lead by the tick that popped the last one's entry. The third is
    /// for a dispatch its caller formed, by its leader: its grant word lets one side end it, once.
    /// So a runner's `complete` of a dispatch it was never handed, which safe code can write, lands
    /// in the first row whatever group it names, and never under a leader's own entry for that
    /// group.
    ///
    /// Inlined where it is called: left to the compiler, an entry that leads at once and ends
    /// read 86.3 ns against 84.7 before there was a stack, and 84.9 with this, in builds with
    /// functions and blocks aligned. It puts nothing on the stack, and ends beside a call that
    /// does.
    #[inline(always)]
    pub(crate) fn retire(&self, entry: u32) {
        let row = if entry & DIRECT != 0 {
            2
        } else if entry & (LED | LEADER_LOST) != 0 {
            1
        } else {
            0
        };
        // A group index is at least as large as any request's: see `Pool::new`.
        let places = usize::from(self.groups.capacity()) + 1;
        self.retired
            .push(row * places + usize::from(entry as u16), entry);
    }

    /// Queue the request at `index` for the scheduler, at `priority`: one push and one
    /// notification. By whoever holds the index, whose reset wrote the generation the entry
    /// carries.
    #[inline]
    pub(crate) fn push(&self, index: u16, priority: Priority) {
        let entry = Entry {
            index,
            generation: self.requests.get(index).generation(),
        };
        self.queue.push(priority, entry);
        self.notify_pushed(priority);
    }

    /// Notify the scheduler of what was just pushed at `priority`; and if the
    /// [line](acquire#the-line) stands at a rank below, mark this one, so that no slot goes along
    /// the line from here until the scheduler has ordered the two.
    ///
    /// Only critical work has a rank below it that a line may stand at. The fence makes the look
    /// at the line do: the scheduler has one of the same kind between its opening of a line and
    /// its last look at what it was notified of. If this one comes first, the scheduler finds
    /// the notification, and closes the line again. If the scheduler's does, this finds the
    /// line.
    #[inline]
    fn notify_pushed(&self, priority: Priority) {
        self.notify();
        if priority == Priority::Critical {
            fence(Ordering::SeqCst);
            if self.line.stands() {
                self.status.queue(queued_bit(priority));
            }
        }
    }

    /// Queue the submission at `index` for the scheduler: one push, and one notification unless the
    /// scheduler has nothing to decide for it until a slot comes back. By whoever holds
    /// the index.
    ///
    /// With room for its priority the scheduler has a dispatch to make, and is notified for it: one
    /// load says so, of the line every take moves. With no room, a tick could only attach the
    /// request to a group and leave the group waiting, if it is work the scheduler simply holds
    /// until a slot comes ([`waits_unseen`](Shared::waits_unseen)). Then the request marks its rank
    /// in the pool status, as the scheduler marks the rank of a group it leaves waiting, and does
    /// not notify the scheduler ([`acquire::push_quietly`]): whoever gives back a slot that lets
    /// the rank through notifies it, as for any marked rank, and the tick that notification brings
    /// pops the request, attaches it and sends it off, all in one.
    ///
    /// And a request that batches, while the policy lets batches linger to grow, has nothing to
    /// notify the scheduler for if a batch is open for its key with a place to spare
    /// ([`joined_open_batch`](Shared::joined_open_batch)): the tick that sends the batch off
    /// attaches it first.
    #[inline]
    pub(crate) fn push_submitted(&self, index: u16, asked: &RequestMeta, owed: bool) {
        let (profile, key) = (asked.profile, asked.key);
        let priority = profile.priority();
        // Whether a batch may be open for it: the policy lets batches linger, and the scheduler's
        // last tick left one open, for some key.
        let batches = key != 0
            && profile.sharing() == Sharing::Batch
            && self.published.lingers()
            && self.published.open_batches();
        // A take this caller undid owes the scheduler a notification, which only a push that
        // notifies settles. And a pool the last tick left with room has a dispatch to make, as far
        // as anyone can say without looking: push and notify, and read no word that moves. Unless a
        // batch is open: a batch lingers to grow while there is room.
        if owed || (!batches && !self.tight.load(core::sync::atomic::Ordering::Relaxed)) {
            self.push(index, priority);
            return;
        }
        let entry = Entry {
            index,
            generation: self.requests.get(index).generation(),
        };
        let limit = self.published.limit(priority);
        let quiet = acquire::push_quietly(
            acquire::Inbox {
                queue: &self.queue,
                park_state: &self.park_state,
                status: &self.status,
            },
            priority,
            entry,
            limit,
            |seen| self.waits_unseen(seen, profile, key),
            || batches && self.joined_open_batch(asked),
        );
        // A pool closed as this came to wait unseen has nobody to see it: see `close`.
        if !quiet || self.is_closed() {
            self.notify_pushed(priority);
        }
    }

    /// Queue the acquire at `index`, which the pool status refused a slot, for the scheduler:
    /// one push, and one notification unless the scheduler has nothing to decide for it until
    /// a slot comes back. The rule is [`push_submitted`](Shared::push_submitted)'s, for work
    /// that shares nothing, and a rank that is marked already is not marked again
    /// ([`acquire::rests_on_mark`]). `owed` is a notification the caller owes whatever it
    /// finds. By whoever holds the index.
    ///
    /// Its rank is marked from here either way. An acquire that rests found the mark, or made
    /// it; one that notifies the scheduler marks first, if `mark` says the word that refused
    /// its take showed none ([`acquire::push_marked`]).
    #[inline]
    pub(crate) fn push_acquire(&self, index: u16, profile: Profile, owed: bool, mark: bool) {
        let priority = profile.priority();
        let entry = Entry {
            index,
            generation: self.requests.get(index).generation(),
        };
        let limit = self.published.limit(priority);
        let quiet = acquire::push_marked(
            acquire::Inbox {
                queue: &self.queue,
                park_state: &self.park_state,
                status: &self.status,
            },
            priority,
            entry,
            mark,
            || {
                !owed
                    && self.may_wait_unseen(profile)
                    && (acquire::rests_on_mark(&self.status, priority, limit)
                        // A pool closed as this marked its rank has nobody to see it: asked
                        // after the mark; see `close`.
                        || (acquire::marks_quietly(
                            &self.park_state,
                            &self.status,
                            priority,
                            limit,
                        ) && !self.is_closed()))
            },
        );
        if !quiet {
            self.notify_pushed(priority);
        }
    }

    /// Does the request `asked` describes, pushed a moment ago, have a place in an open batch
    /// for its key, with more places left? Then the scheduler would only attach it to
    /// that batch, which it lets linger to grow, and nobody need notify the scheduler.
    ///
    /// Only work the scheduler would simply attach: work the policy takes, that is not
    /// exclusive, and that caps the batch's weight no further than the batch is capped,
    /// which the word does not say. The word says the rest
    /// ([`Flights::join_batch`](crate::flights::Flights::join_batch)). And only under a
    /// driver, whose tick comes when the batch's linger is up.
    #[cold]
    #[inline(never)]
    fn joined_open_batch(&self, asked: &RequestMeta) -> bool {
        let profile = asked.profile;
        self.published.lingers()
            && asked.max_batch_weight == u16::MAX
            && !matches!(profile.access(), Access::Exclusive)
            && self.clock.get().is_some()
            && self.published.accepts(profile)
            && self.flights.join_batch(
                asked.key,
                profile.priority().index() as u8,
                asked.max_batch_size,
            ) == crate::flights::BatchJoin::Joined
    }

    /// May a submission of `profile` and `key` that found no room, in the pool `seen`, wait
    /// for a slot without the scheduler having seen it?
    ///
    /// Only work the scheduler would do nothing for but hold it until a slot comes, so that a tick
    /// now and a tick then decide the same: interactive or critical, since background work is timed
    /// and best-effort work with no room is rejected; not exclusive, which starts the drain as it
    /// is attached; work the policy takes, since a rejection is owed at once; nothing that
    /// coalesces, which may join a group in flight and have its response from it; and nothing that
    /// batches while the policy lets batches linger to grow, since the linger counts from the tick
    /// that attaches the first of them. Only under a driver: a scheduler ticked by hand hears of
    /// everything. And only with the exclusive state open: what bypasses it is the scheduler's to
    /// decide.
    ///
    /// The order the scheduler attaches in is the order of the rings, as before. And nothing
    /// passes the request meanwhile that would not have: an acquire finds the rank marked, and
    /// goes to the scheduler behind it.
    #[cold]
    #[inline(never)]
    fn waits_unseen(&self, seen: PoolStatus, profile: Profile, key: u64) -> bool {
        let shares = key != 0 && profile.sharing() != Sharing::Unshared;
        !(shares && (profile.sharing() != Sharing::Batch || self.published.lingers()))
            && seen.exclusive() == ExclusiveState::Open
            && self.may_wait_unseen(profile)
    }

    /// [`waits_unseen`](Shared::waits_unseen), as far as the profile alone says, for work that
    /// shares nothing.
    #[inline]
    fn may_wait_unseen(&self, profile: Profile) -> bool {
        profile.priority() >= Priority::Interactive
            && !matches!(profile.access(), Access::Exclusive)
            && self.clock.get().is_some()
            && self.published.accepts(profile)
    }

    /// Claim a request for work at `priority`, among those its priority may use: the pool's
    /// first so many, by the policy's request limits, the rest being kept for more urgent
    /// work. One load of the limit, which only a change of policy writes, and the claim.
    #[inline(always)]
    pub(crate) fn claim_request(&self, priority: Priority) -> Option<u16> {
        self.requests
            .claim_within(self.published.request_limit(priority))
    }

    /// Does the shed floor lie above `priority`? One load, of a byte that only raising and
    /// lowering the floor write. Not yet that the pool sheds it: the pool status's floor says
    /// whether work at `priority` is held back at all, and this whether what is held back is
    /// rejected. Whoever has that word in hand asks this of it; see [`Shared::is_shed`] for
    /// whoever has not.
    #[inline(always)]
    pub(crate) fn sheds(&self, priority: Priority) -> bool {
        self.shed_floor.load(core::sync::atomic::Ordering::Relaxed) & !priority.discriminant() != 0
    }

    /// Is the pool shedding work at `priority`: would the scheduler reject it, were it sent
    /// there? For a caller about to claim a request, which then claims none.
    ///
    /// One load of the shed floor's byte, and nothing more while that is down, as it nearly
    /// always is. With it up, the pool status's floor is asked too. The two are raised and
    /// lowered by two writes, so a floor raised and one lowered at the same moment may leave
    /// the byte up over a floor that is down; work is shed only where both say so, and the
    /// next lowering clears the byte.
    #[inline(always)]
    pub(crate) fn is_shed(&self, priority: Priority) -> bool {
        self.sheds(priority) && self.below_floor(priority)
    }

    /// [`is_shed`](Shared::is_shed)'s second look. Out of line: a caller of a pool that sheds
    /// nothing goes nowhere near it.
    #[cold]
    #[inline(never)]
    fn below_floor(&self, priority: Priority) -> bool {
        self.is_closed() || priority < self.status.load().floor()
    }

    /// [`is_shed`](Shared::is_shed), by a caller with the pool status in hand: `pool`, which
    /// it has just loaded. One load of the byte, and neither a call nor a second load of the
    /// pool status: about 0.4 ns of the 6 an acquire pays to be told the pool sheds it.
    #[inline(always)]
    pub(crate) fn is_shed_by(&self, priority: Priority, pool: PoolStatus) -> bool {
        let byte = self.shed_floor.load(core::sync::atomic::Ordering::Relaxed);
        byte & !priority.discriminant() != 0 && (byte & CLOSED != 0 || priority < pool.floor())
    }

    /// Has the scheduler gone, and left the pool closed? One load, of the byte that says
    /// what the pool sheds, which a closed pool reads as everything: so a caller that finds
    /// the pool sheds nothing has asked this already, and nobody asks it before a take.
    #[inline]
    pub(crate) fn is_closed(&self) -> bool {
        self.shed_floor.load(core::sync::atomic::Ordering::Relaxed) & CLOSED != 0
    }

    /// Why the pool refused a request, as its caller is told: [`Error::Closed`] of a pool
    /// whose scheduler has gone, and [`Error::Rejected`] of any other. By whoever has a
    /// refusal in hand already.
    #[cold]
    #[inline(never)]
    pub(crate) fn refusal(&self) -> Error {
        if self.is_closed() {
            Error::Closed
        } else {
            Error::Rejected
        }
    }

    /// The scheduler goes: close the pool to its callers, before the last look at what
    /// waits. The byte that says everything is shed, so that whoever asks from here is
    /// refused where it asks ([`Shared::is_shed`]); the park state, so that nobody waits
    /// unseen beside a scheduler that sleeps, and whoever notifies ticks in its place
    /// ([`Shared::tick_closed`]); and then a move on the pool status.
    ///
    /// That move is for a caller that was on its way to wait unseen as this came, by what
    /// it had read before: one that marks its rank for itself, or one that writes itself in
    /// as the sole waiter. Each makes a move on the pool status once it has pushed or
    /// written, asks [`is_closed`](Shared::is_closed) after it, and notifies if the pool
    /// is. Of two moves on one word one comes first: if the caller's, what it pushed or
    /// wrote before it is there for the tick that follows this one; if this, the caller
    /// finds the byte, which was written before it.
    ///
    /// A caller that rests on a mark somebody else made asks nothing more. It pushed, and
    /// read the mark after a fence, and the tick that follows this clears every mark and
    /// looks at the rings again after a fence of its own, as any tick does
    /// ([`acquire::rests_on_mark`]): it finds the push, or the caller found the mark gone.
    /// And a mark made after that is made by somebody who notifies, and so brings another
    /// such tick.
    pub(crate) fn close(&self) {
        self.shed_floor
            .fetch_or(CLOSED, core::sync::atomic::Ordering::AcqRel);
        self.park_state.close();
        self.status.look();
    }

    /// Leave `core`, what a scheduler was, with the pool it has just closed: whoever
    /// notifies the pool from here ticks it ([`Shared::tick_closed`]).
    ///
    /// The core holds the pool, as every scheduler does, and a pool that held its own
    /// count would never be dropped. So the count the core held is given back here, and its
    /// handle stays as one that holds none: read only by a tick, whose caller holds the pool
    /// by a count of its own, and never dropped ([`Core::exhume`]), by the pool's own drop.
    pub(crate) fn bury(&self, core: Core<Req, Res>) {
        let core = Box::new(core);
        let held = core.shared();
        debug_assert!(core::ptr::eq(held, self), "buried with its own pool");
        *self.tomb.lock().unwrap_or_else(PoisonError::into_inner) = Some(core);
        // SAFETY: `held` is what `Arc::as_ptr` gives for the core's handle, an `Arc` that is
        // alive, and whoever calls holds another, so the count does not come to nothing
        // here. The one given back is the core's own, which from here is never given back
        // again: the handle is forgotten when the pool is dropped, and not before.
        unsafe { Arc::decrement_strong_count(held) };
    }

    /// Tick in the place of the scheduler that left this pool closed: by whoever notified it
    /// and found nobody at it, and by the scheduler itself as it goes. Until a tick ends
    /// with nothing notified since it looked, as a driver ticks.
    ///
    /// One caller at a time, by the park state: nobody else is told to come here until this
    /// one has parked it again. The lock is for the tick that panicked and left it so.
    #[cold]
    #[inline(never)]
    pub(crate) fn tick_closed(&self) {
        let mut tomb = self.tomb.lock().unwrap_or_else(PoisonError::into_inner);
        let Some(core) = tomb.as_mut() else {
            return;
        };
        loop {
            self.park_state.begin_closed();
            core.tick_closed();
            if self.park_state.park_closed() {
                return;
            }
        }
    }

    /// Notify the scheduler, and wake it if this notification is the one that should: the one that
    /// finds it parked. What waking it means is the driver's to say; see [`Pool::on_notify`].
    #[inline]
    pub(crate) fn notify(&self) {
        self.notify_as(Notifier::Waits);
    }

    /// [`notify`](Shared::notify), saying what the notifier does next.
    ///
    /// A closed pool has no scheduler to wake, and whoever would have woken one ticks in its
    /// place ([`Shared::tick_closed`]): one test more, of the word the notification
    /// returned, for the notifier that finds the scheduler parked.
    #[inline]
    pub(crate) fn notify_as(&self, notifier: Notifier) {
        probe!(Notify);
        if let Some(closed) = self.park_state.notify_closed() {
            if closed {
                self.tick_closed();
            } else if let Some(wake) = self.wake.get() {
                probe!(NotifyParked);
                wake(notifier);
            }
        }
    }
}

impl<Req, Res> Drop for Shared<Req, Res> {
    /// A closed pool drops what its scheduler left with it, which holds no count on the
    /// pool to give back; see [`Shared::bury`].
    fn drop(&mut self) {
        let tomb = self.tomb.get_mut().unwrap_or_else(PoisonError::into_inner);
        if let Some(core) = tomb.take() {
            core.exhume();
        }
    }
}

/// The callers' and runners' handle. Clone it freely; it is an `Arc`. `Req` is what a caller
/// hands the runner and `Res` what the runner hands back; followers read their leader's in place.
pub struct Pool<Req = (), Res = ()> {
    shared: Arc<Shared<Req, Res>>,
}

/// A pool for work of many kinds: one set of slots and one order, with payloads and responses of
/// whatever types each call names. Clone it freely, as a [`Pool`]; it is one.
///
/// A [`Pool<Req, Res>`](Pool) carries one type each way, which suits a pool with one kind of
/// work, or one whose callers only take permits. A service has many kinds: a count is a `u64`,
/// a user is a struct, a page of them a `Vec`. A `DynamicPool` stands behind all of them, so a
/// health check, a lookup and a migration wait in one order for the same slots.
/// [`share`](DynamicPool::share) and [`batch`](DynamicPool::batch) take their types from the
/// call, and work of different types shares nothing, whatever keys its callers chose.
///
/// The types are forgotten on the way in and recalled on the way out ([`Erased`]). For a value
/// of up to three words, aligned to no more than a word, that costs nothing: a number, a
/// `String`, a `Vec`, an `Arc`. A larger one is boxed, one allocation each time it goes in.
///
/// ```
/// use gateline::{
///     DynamicPool,
///     Submission,
///     profile::Profile,
/// };
/// # fn block_on<F: std::future::Future>(future: F) -> F::Output {
/// #     use std::{pin::pin, sync::Arc, task::{Context, Poll, Wake, Waker}, thread};
/// #     struct Unpark(thread::Thread);
/// #     impl Wake for Unpark {
/// #         fn wake(self: Arc<Self>) {
/// #             self.0.unpark();
/// #         }
/// #     }
/// #     let waker = Waker::from(Arc::new(Unpark(thread::current())));
/// #     let mut cx = Context::from_waker(&waker);
/// #     let mut future = pin!(future);
/// #     loop {
/// #         if let Poll::Ready(output) = future.as_mut().poll(&mut cx) {
/// #             return output;
/// #         }
/// #         thread::park();
/// #     }
/// # }
///
/// let (pool, scheduler) = DynamicPool::builder(4).spawn();
/// let read = Submission::new(Profile::read(), ()).with_key(42);
///
/// // Two kinds of work behind the same four slots: a count, and a name.
/// let orders = pool.share(read, |_slot| async { 17u64 });
/// let user = pool.share(read, |_slot| async { String::from("Ada") });
/// // The same key, and nothing shared: a count is no response to a question about a name.
/// assert_eq!(block_on(orders).unwrap(), 17);
/// assert_eq!(block_on(user).unwrap(), "Ada");
///
/// scheduler.stop();
/// scheduler.join().unwrap();
/// ```
#[derive(Clone)]
pub struct DynamicPool {
    inner: Pool<Erased, Erased>,
}

impl From<DynamicPool> for Pool<Erased, Erased> {
    /// The pool itself, for what takes a [`Pool`] of any types and reads no payload: a permit,
    /// the status, a tower layer that admits requests.
    fn from(pool: DynamicPool) -> Pool<Erased, Erased> {
        pool.inner
    }
}

impl fmt::Debug for DynamicPool {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("DynamicPool")
            .field("status", &self.status())
            .finish()
    }
}

impl DynamicPool {
    /// The dynamic pool that `inner` is.
    pub(crate) fn from_pool(inner: Pool<Erased, Erased>) -> DynamicPool {
        DynamicPool { inner }
    }

    /// The pool underneath, whose payloads and responses are erased.
    pub(crate) fn inner(&self) -> &Pool<Erased, Erased> {
        &self.inner
    }

    /// A permit for one slot; see [`Pool::acquire`]. A permit carries nothing, so it is the
    /// same permit whatever the pool carries.
    #[inline]
    pub fn acquire(&self, profile: Profile) -> Acquire<'_, Erased, Erased> {
        self.inner.acquire(profile)
    }

    /// [`acquire`](DynamicPool::acquire), for work that weighs `weight` rather than one; see
    /// [`Pool::acquire_weighted`].
    #[inline]
    pub fn acquire_weighted(&self, profile: Profile, weight: u16) -> Acquire<'_, Erased, Erased> {
        self.inner.acquire_weighted(profile, weight)
    }

    /// [`acquire`](DynamicPool::acquire), for a permit that holds a handle to the pool where a
    /// permit borrows it; see [`Pool::acquire_owned`]. The handle is to the pool underneath,
    /// which is what [`OwnedPermit::pool`](crate::OwnedPermit::pool) gives.
    pub fn acquire_owned(&self, profile: Profile) -> OwnedAcquire<Erased, Erased> {
        self.inner.acquire_owned(profile)
    }

    /// [`acquire_owned`](DynamicPool::acquire_owned), for work that weighs `weight` rather
    /// than one; see [`Pool::acquire_owned_weighted`].
    pub fn acquire_owned_weighted(
        &self,
        profile: Profile,
        weight: u16,
    ) -> OwnedAcquire<Erased, Erased> {
        self.inner.acquire_owned_weighted(profile, weight)
    }

    /// Tries to acquire a slot immediately without queueing. See [`Pool::try_acquire`].
    #[inline]
    pub fn try_acquire(
        &self,
        profile: Profile,
    ) -> Result<Permit<'_, Erased, Erased>, TryAcquireError> {
        self.inner.try_acquire(profile)
    }

    /// Tries to acquire a weighted slot immediately without queueing. See
    /// [`Pool::try_acquire_weighted`].
    #[inline]
    pub fn try_acquire_weighted(
        &self,
        profile: Profile,
        weight: u16,
    ) -> Result<Permit<'_, Erased, Erased>, TryAcquireError> {
        self.inner.try_acquire_weighted(profile, weight)
    }

    /// Tries to acquire an owned permit immediately without queueing. See
    /// [`Pool::try_acquire_owned`].
    #[inline]
    pub fn try_acquire_owned(
        &self,
        profile: Profile,
    ) -> Result<OwnedPermit<Erased, Erased>, TryAcquireError> {
        self.inner.try_acquire_owned(profile)
    }

    /// Tries to acquire a weighted owned permit immediately without queueing. See
    /// [`Pool::try_acquire_owned_weighted`].
    #[inline]
    pub fn try_acquire_owned_weighted(
        &self,
        profile: Profile,
        weight: u16,
    ) -> Result<OwnedPermit<Erased, Erased>, TryAcquireError> {
        self.inner.try_acquire_owned_weighted(profile, weight)
    }

    /// The pool as it stands; see [`Pool::status`].
    pub fn status(&self) -> PoolStatus {
        self.inner.status()
    }

    /// The pool as it stands and what it has done so far; see [`Pool::metrics`]. Only in a
    /// build with the `metrics` feature.
    #[cfg(feature = "metrics")]
    pub fn metrics(&self) -> crate::PoolMetrics {
        self.inner.metrics()
    }

    /// Admit nothing less urgent than `floor` from now on; see [`Pool::raise_floor`].
    pub fn raise_floor(&self, floor: Priority) -> PoolStatus {
        self.inner.raise_floor(floor)
    }

    /// Reject everything less urgent than `floor` from now on; see [`Pool::shed_below`].
    pub fn shed_below(&self, floor: Priority) -> PoolStatus {
        self.inner.shed_below(floor)
    }

    /// Admit everything at least as urgent as `floor` from now on; see [`Pool::lower_floor`].
    pub fn lower_floor(&self, floor: Priority) -> PoolStatus {
        self.inner.lower_floor(floor)
    }
}

/// Why the pool gave a caller nothing: what an acquire resolves to in place of a slot
/// ([`Pool::acquire`]), and shared work in place of its response ([`Pool::share`]).
///
/// More reasons may be added without a breaking release, so a `match` on this needs a wildcard
/// arm.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub enum Error {
    /// No slot was free, and the pool had no room for another request to wait for one: the moment
    /// to shed load, or to ask again later. [`Builder::max_requests`](crate::Builder::max_requests)
    /// sets the room.
    Full,
    /// The pool will not give this work a slot: best-effort work that found none free,
    /// which never waits; work the policy does not take
    /// ([`Policy::accepts`](crate::Policy::accepts)); or work below a floor that sheds
    /// ([`Pool::shed_below`]).
    Rejected,
    /// The pool is closed: its [`Scheduler`] has gone, stopped with its driver or dropped,
    /// and a pool gives nothing out without one. Said to whoever was waiting as it went,
    /// and to whoever asks after, whether or not a slot is free. A closed pool stays closed.
    Closed,
}

impl fmt::Display for Error {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Error::Full => "no slot free, and no room to wait for one",
            Error::Rejected => "rejected by the pool",
            Error::Closed => "the pool is closed: its scheduler was stopped or dropped",
        })
    }
}

impl std::error::Error for Error {}

/// Why [`Pool::try_acquire`] or [`Pool::try_acquire_owned`] did not immediately return a slot.
///
/// More reasons may be added without a breaking release, so a `match` on this needs a wildcard
/// arm.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub enum TryAcquireError {
    /// No slot could be taken immediately on the fast path: the pool is at its slot or weight
    /// limit for this priority, waiters are queued at or above this priority, a non-shedding
    /// floor is raised, an exclusive drain is active, or the profile requires the scheduler
    /// (such as [`Access::Exclusive`] or a drain bypass). Retry later or use [`Pool::acquire`].
    Busy,
    /// Refused by the pool: the priority is below a shedding floor ([`Pool::shed_below`]) or
    /// [`Policy::accepts`] returns `false`.
    Rejected,
    /// The pool is closed, since its [`Scheduler`] has gone: [`Error::Closed`]. No slot is
    /// taken from a closed pool, free or not.
    Closed,
}

impl fmt::Display for TryAcquireError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            TryAcquireError::Busy => "no slot available immediately",
            TryAcquireError::Rejected => "rejected by the pool",
            TryAcquireError::Closed => "the pool is closed: its scheduler was stopped or dropped",
        })
    }
}

impl core::error::Error for TryAcquireError {}

/// What a ticket resolves to.
pub enum Outcome<'a, Req, Res> {
    /// The group ran, and this is the response, read in place.
    Done(Response<'a, Req, Res>),
    /// The group ran, and the runner gave no response for this request.
    NoResponse,
    /// Rejected before any group: by the scheduler, or as it was submitted, if the pool was
    /// shedding work of its priority ([`Pool::shed_below`]). Then the pool never took it, and
    /// its payload was dropped there.
    Rejected,
    /// The pool is closed, since its [`Scheduler`] has gone: the request waited for a group
    /// as it went, or was submitted after. [`Error::Closed`], for a ticket.
    Closed,
    /// The pool had no room for another request in flight, and never took this one: its
    /// payload was dropped as it was submitted. Said by the ticket's first poll.
    Full,
}

impl<Req, Res> Outcome<'_, Req, Res> {
    /// What a request the pool refused resolves to: [`Outcome::Closed`] of a pool whose
    /// scheduler has gone, and [`Outcome::Rejected`] of any other; see [`Shared::refusal`].
    #[cold]
    pub(crate) fn refused(shared: &Shared<Req, Res>) -> Self {
        match shared.refusal() {
            Error::Closed => Outcome::Closed,
            _ => Outcome::Rejected,
        }
    }
}

impl<'a, Req, Res> Clone for Outcome<'a, Req, Res> {
    /// One more reader, if there is a response; no `Res: Clone` needed.
    ///
    /// ## Panics
    ///
    /// Panics if the response has 2^30 readers already: responses handed out and not dropped,
    /// tickets and followers.
    fn clone(&self) -> Outcome<'a, Req, Res> {
        match self {
            Outcome::Done(response) => Outcome::Done(response.clone()),
            Outcome::NoResponse => Outcome::NoResponse,
            Outcome::Rejected => Outcome::Rejected,
            Outcome::Closed => Outcome::Closed,
            Outcome::Full => Outcome::Full,
        }
    }
}

// Written out rather than derived: a derive would ask the same of `Req`, which no outcome holds.
impl<Req, Res: fmt::Debug> fmt::Debug for Outcome<'_, Req, Res> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Outcome::Done(response) => f.debug_tuple("Done").field(response).finish(),
            Outcome::NoResponse => f.write_str("NoResponse"),
            Outcome::Rejected => f.write_str("Rejected"),
            Outcome::Closed => f.write_str("Closed"),
            Outcome::Full => f.write_str("Full"),
        }
    }
}

impl<Req, Res: PartialEq> PartialEq for Outcome<'_, Req, Res> {
    fn eq(&self, other: &Outcome<'_, Req, Res>) -> bool {
        match (self, other) {
            (Outcome::Done(a), Outcome::Done(b)) => a == b,
            (Outcome::NoResponse, Outcome::NoResponse) => true,
            (Outcome::Rejected, Outcome::Rejected) => true,
            (Outcome::Closed, Outcome::Closed) => true,
            (Outcome::Full, Outcome::Full) => true,
            _ => false,
        }
    }
}

impl<Req, Res: Eq> Eq for Outcome<'_, Req, Res> {}

/// A runner's response, read in place. It is a reader of the cell it points into, counted on
/// the request, so the cell stays full while it lives: `Deref` is free, [`Clone`] is one
/// `fetch_add`, and dropping it is one load if it is the last reader of the finished request
/// and one `fetch_sub` otherwise, after which whoever was last out drops the value, and the
/// payload no runner took, and frees the index. [`try_unwrap`] takes the value out when nobody
/// else reads it.
///
/// [`try_unwrap`]: Response::try_unwrap
pub struct Response<'a, Req, Res> {
    /// The value, in its cell. A pointer rather than a reference, so that no reference into the
    /// cell is an argument of a call that frees it, as `try_unwrap` does.
    value: NonNull<Res>,
    shared: &'a Shared<Req, Res>,
    /// The request whose cell holds the value, and this response's claim: the ticket's own, or
    /// its leader's.
    index: u16,
    _value: PhantomData<&'a Res>,
}

// SAFETY: a response is a shared reference to the value, held as a pointer, and one to what
// every party shares. `Deref` hands out nothing more.
unsafe impl<'a, Req, Res> Send for Response<'a, Req, Res>
where
    &'a Res: Send,
    &'a Shared<Req, Res>: Send,
{
}

// SAFETY: as for `Send`.
unsafe impl<'a, Req, Res> Sync for Response<'a, Req, Res>
where
    &'a Res: Sync,
    &'a Shared<Req, Res>: Sync,
{
}

/// A caller's hold on a submitted request. Poll it, or await it, for the request's
/// [`Outcome`], which asks `Res: Sync`; see [`Ticket::poll`]. Dropping it cancels whatever has
/// not finished.
///
/// It borrows the pool it came from rather than counting a reference to it, so a request
/// costs no traffic on a shared line beyond its own. Keep the pool handle as long as the
/// ticket; a task that owns a clone of the pool can hold a ticket across its awaits.
pub struct Ticket<'a, Req, Res> {
    pool: &'a Pool<Req, Res>,
    /// The request, and what the ticket has seen of it.
    held: RawTicket,
}

/// What a [`Ticket`] holds beside its borrow of the pool, in one word, as a
/// [`RawPermit`](crate::acquire::RawPermit) is a permit's: the ticket is then a pointer and a
/// word, and comes back from a submission, and is moved to wherever it is awaited, in two
/// registers.
///
/// The request's index, or zero if the pool took none; what the ticket has seen of the
/// request, which says what dropping it owes; and, for a ticket of no request, the profile
/// that was asked for.
///
/// It is also a ticket with its borrow taken off, for a holder that owns its pool handle and
/// so cannot also borrow it. The request stays claimed until the ticket is put back together,
/// by [`Ticket::from_raw`], and dropped.
#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) struct RawTicket(u64);

impl RawTicket {
    /// The ticket has seen its request finished: a poll returned ready.
    const FINISHED: u64 = 1 << 16;
    /// There is no request: the pool had no room for one.
    const FULL: u64 = 1 << 17;
    /// There is no request: the pool was shedding work of its priority.
    const REJECTED: u64 = 1 << 18;
    /// Where the profile of a ticket of no request is kept, by its bits.
    const PROFILE: u32 = 32;

    /// The ticket of the request at `index`, which has seen nothing final of it.
    #[inline(always)]
    const fn live(index: u16) -> RawTicket {
        RawTicket(index as u64)
    }

    /// A ticket of no request, for want of room or because the pool shed it: `why`.
    #[inline(always)]
    const fn none(why: u64, profile: Profile) -> RawTicket {
        RawTicket(why | (profile.to_bits() as u64) << Self::PROFILE)
    }

    /// The request, or zero if the pool took none.
    #[inline(always)]
    const fn index(self) -> u16 {
        self.0 as u16
    }

    /// What the ticket has seen of its request.
    #[inline]
    fn phase(self) -> TicketPhase {
        if self.0 & (Self::FULL | Self::REJECTED) != 0 {
            // SAFETY: only `none` sets either mark, and it writes a profile's own bits here.
            let profile = unsafe { Profile::from_bits_unchecked((self.0 >> Self::PROFILE) as u32) };
            if self.0 & Self::FULL != 0 {
                TicketPhase::Full(profile)
            } else {
                TicketPhase::Rejected(profile)
            }
        } else if self.0 & Self::FINISHED != 0 {
            TicketPhase::Finished
        } else {
            TicketPhase::Live
        }
    }

    /// Has the ticket seen nothing final of a request it holds?
    #[inline(always)]
    const fn is_live(self) -> bool {
        self.0 >> 16 == 0
    }

    /// The word itself, which is never zero: a ticket names a request, or says why it names
    /// none. So zero is free to mean no ticket, to whoever keeps one or none in a word.
    #[cfg(feature = "tower")]
    #[inline(always)]
    pub(crate) const fn word(self) -> u64 {
        self.0
    }

    /// The ticket whose [`word`](RawTicket::word) this is, or none for zero.
    #[cfg(feature = "tower")]
    #[inline(always)]
    pub(crate) const fn of_word(word: u64) -> Option<RawTicket> {
        if word == 0 {
            None
        } else {
            Some(RawTicket(word))
        }
    }
}

/// What a ticket has seen of its request.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum TicketPhase {
    /// Nothing final yet: dropping it cancels and leaves.
    Live,
    /// Finished: a poll returned ready. Dropping it leaves, with no cancel, since a finished
    /// request has nothing left to cancel.
    Finished,
    /// There is no request: the pool had no room for one, when this profile was submitted.
    /// Dropping it owes nothing.
    Full(Profile),
    /// There is no request: the pool was shedding work of this profile's priority when it
    /// was submitted. Dropping it owes nothing.
    Rejected(Profile),
}

/// What crosses threads, pinned, since otherwise only the field types say. A payload is handed
/// over whole, so it need only be `Send`, as a `Cell` is. A response is `Send` to get to its
/// readers and `Sync` to be read, which [`Ticket::poll`] asks for.
const _: () = {
    const fn crosses<T: Send + Sync>() {}
    const fn moves<T: Send>() {}
    type Payload = core::cell::Cell<u8>;
    crosses::<Pool<Payload, u64>>();
    crosses::<Ticket<'static, Payload, u64>>();
    crosses::<Response<'static, Payload, u64>>();
    crosses::<Outcome<'static, Payload, u64>>();
    moves::<Scheduler<Payload, u64>>();
};

impl<Req, Res> Clone for Pool<Req, Res> {
    fn clone(&self) -> Pool<Req, Res> {
        Pool {
            shared: Arc::clone(&self.shared),
        }
    }
}

/// The pool, for a dispatch the pool itself keeps: a pointer to what its handles share, which
/// keeps nothing alive, where a [`Pool`] would make a ring of the two and neither would be
/// freed. And which counts nothing: a handle that was counted for each dispatch, as a weak
/// one upgraded would be, writes the count's line twice a dispatch from every thread that
/// dispatches.
#[cfg(feature = "tokio")]
pub(crate) struct LentPool<Req, Res> {
    shared: *const Shared<Req, Res>,
}

// SAFETY: `LentPool::pool` yields a borrowed `Pool` (`Arc<Shared>`) whose lifetime is guaranteed
// by the caller, and `&Pool` can be cloned into an owned `Pool` that may drop `Shared` on any
// thread; `Shared<Req, Res>: Send + Sync` is the exact bound `Arc<Shared<Req, Res>>` requires.
#[cfg(feature = "tokio")]
unsafe impl<Req, Res> Send for LentPool<Req, Res> where Shared<Req, Res>: Send + Sync {}
// SAFETY: as for `Send`.
#[cfg(feature = "tokio")]
unsafe impl<Req, Res> Sync for LentPool<Req, Res> where Shared<Req, Res>: Send + Sync {}

#[cfg(feature = "tokio")]
impl<Req, Res> LentPool<Req, Res> {
    /// The pool, as a handle that was not counted, and so is never dropped as one.
    ///
    /// ## Safety
    ///
    /// Something holds the pool for as long as what this returns is used: a handle, or the
    /// scheduler.
    pub(crate) unsafe fn pool(&self) -> ManuallyDrop<Pool<Req, Res>> {
        // SAFETY: the pointer is `Arc::as_ptr`'s of a handle to the pool, which by the
        // caller's promise is still alive. The handle made of it here adds nothing to the
        // count, and takes nothing from it: it is not dropped.
        let shared = unsafe { Arc::from_raw(self.shared) };
        ManuallyDrop::new(Pool { shared })
    }
}

impl<Req, Res> Pool<Req, Res> {
    /// A pool of `slots` slots with at most `requests` requests in flight at once, and the
    /// scheduler to drive it.
    ///
    /// Nothing drives the scheduler yet, and it is the caller's to keep and to tick, as after
    /// [`Builder::unstarted`](crate::Builder::unstarted): dropping it closes the pool. For a
    /// pool that runs by itself, start from [`Pool::builder`] and finish with a `spawn`.
    ///
    /// Everything the pool will ever use is allocated here. A request is in flight from its
    /// submission until it is finished and its ticket and every response read from it are dropped;
    /// a follower is one, and so is an acquire or an entry that waits for the scheduler. With
    /// `requests` of them in flight, the next is told the pool is full the first time it is polled:
    /// [`Outcome::Full`] for a submission or a follower, [`Entered::Full`](crate::Entered::Full)
    /// for an entry, and [`Error::Full`](crate::Error::Full) for an acquire.
    pub fn new(slots: u16, requests: u16, policy: Policy) -> (Pool<Req, Res>, Scheduler<Req, Res>) {
        let (queue, consumer) = Queue::new(2 * requests as usize);
        let groups = groups_for(requests, slots);
        let (retired, retired_head) = Stack::new(3 * (usize::from(groups) + 1));
        let shared = Arc::new(Shared {
            requests: Records::new(requests),
            groups: Slab::new(groups, |_| {
                AtomicGroup::new(Group::new(Sharing::Unshared, 0))
            }),
            // Spread over up to sixteen lines, so the threads that acquire slots without the
            // scheduler each claim and release on a line of their own.
            slots: Slab::spread(slots, usize::from(slots).div_ceil(16), |_| ()),
            status: AtomicPoolStatus::new(PoolStatus::new(slots)),
            queue,
            retired,
            park_state: CachePadded(AtomicParkState::new()),
            epoch: Instant::now(),
            published: {
                let published = PublishedPolicy::new(policy.every_limit(), policy.accepts);
                published.publish_reject_below_floor(policy.reject_below_floor);
                published
            },
            metrics: Box::new(Metrics::new()),
            shed_floor: core::sync::atomic::AtomicU8::new(0),
            heads: (0..=groups)
                .map(|_| core::sync::atomic::AtomicU64::new(0))
                .collect(),
            flights: Flights::for_requests(requests),
            sole_waiter: CachePadded(acquire::SoleWaiter::new()),
            line: CachePadded(acquire::Line::new(usize::from(requests))),
            tight: CachePadded(core::sync::atomic::AtomicBool::new(false)),
            wake: OnceLock::new(),
            direct: OnceLock::new(),
            clock: OnceLock::new(),
            tomb: Mutex::new(None),
        });
        shared
            .published
            .publish_coalesce_windows(policy.coalesce_windows());
        shared
            .published
            .publish_lingers(policy.batch_linger != Duration::ZERO);
        shared
            .published
            .publish_request_limits(policy.resolved_request_limits(requests));
        let scheduler = Scheduler::new(Arc::clone(&shared), policy, consumer, retired_head);
        (Pool { shared }, scheduler)
    }

    /// Submit work the callers run themselves, with no runner between. Await what this returns for
    /// the caller's [`Entered`](crate::Entered); if the pool has no room for another request in
    /// flight that is [`Entered::Full`](crate::Entered::Full), the first time it is polled, and the
    /// payload is dropped here. The request is attached as any other is, by its key: the first
    /// caller for a key leads the group, and its [`Enter`] resolves to an
    /// [`Entered::Leader`](crate::Entered::Leader), holding the slot. It runs the work for everyone
    /// who joined, puts their responses, and finishes. The rest resolve to their responses, read in
    /// place, as a [`Ticket`] does.
    ///
    /// A request entered and one submitted may share a group. Whoever leads it runs it: the
    /// caller, if the leader was entered, and the dispatch closure's runner if it was
    /// submitted, in which case an entered member resolves to its response like any other.
    ///
    /// Under a driver, the first caller for a key takes its slot itself, as an
    /// [acquire](Pool::acquire) does, and leads at once, with no tick and no wake. A caller that
    /// comes for the key while that work is in flight, within the policy's
    /// [coalesce window](Policy::coalesce_window), joins it there, and the leader responds to it
    /// and wakes it as it finishes, again with no tick; so such a leader finds itself alone among
    /// its [`members`](crate::Leader::members). With no room, a leader waits for its slot as any
    /// request does, and whoever comes for its key meanwhile joins it. Work that batches always
    /// waits for the scheduler, which is the one that gathers a batch; so does work that caps what
    /// it shares a group with, and keyed work under a policy with a coalesce window of zero.
    ///
    /// A leader that goes away before finishing loses the group, and the policy's
    /// [`on_leader_lost`](Policy::on_leader_lost) says whether the next entered member leads it or
    /// it ends with no response.
    ///
    /// ```
    /// use std::{
    ///     task::{
    ///         Context,
    ///         Poll,
    ///         Waker,
    ///     },
    ///     time::Instant,
    /// };
    ///
    /// use gateline::{
    ///     Entered,
    ///     Policy,
    ///     Pool,
    ///     Submission,
    ///     profile::Profile,
    /// };
    ///
    /// let (pool, mut scheduler) = Pool::<&str, usize>::new(1, 8, Policy::for_slots(1));
    /// let mut cx = Context::from_waker(Waker::noop());
    ///
    /// // Two callers want the same row. The first leads; the second follows.
    /// let read = || Submission::new(Profile::read(), "row 7").with_key(7);
    /// let mut first = pool.enter(read());
    /// let mut second = pool.enter(read());
    /// scheduler.tick(Instant::now(), &mut |_| {
    ///     unreachable!("nothing is dispatched")
    /// });
    ///
    /// let Poll::Ready(Entered::Leader(leader)) = first.poll(&mut cx) else {
    ///     panic!("the first caller leads")
    /// };
    /// assert!(second.poll(&mut cx).is_pending());
    ///
    /// // The leader does the work once, under the slot, in its own task.
    /// assert_eq!(leader.members().count(), 2);
    /// let row = leader.payload().expect("what it asked for, lent");
    /// leader.respond(row.len()).unwrap();
    /// leader.finish();
    ///
    /// // The follower reads the leader's response in place.
    /// scheduler.tick(Instant::now(), &mut |_| unreachable!());
    /// let Poll::Ready(Entered::Done(response)) = second.poll(&mut cx) else {
    ///     panic!("responded to")
    /// };
    /// assert_eq!(*response, 5);
    /// ```
    pub fn enter(&self, submission: Submission<Req>) -> Enter<'_, Req, Res> {
        let shared = &*self.shared;
        if shared.is_shed(submission.profile.priority()) {
            return Enter::new(Ticket::rejected(self, submission.profile));
        }
        let Some(index) = shared.claim_request(submission.profile.priority()) else {
            return Enter::new(Ticket::full(self, submission.profile));
        };
        let record = shared.requests.record(index);
        let node = &record.node;
        let priority = submission.profile.priority();
        node.reset_as(&submission, 0, true);
        // SAFETY: the claimer of an index is its payload cell's one giver.
        let put = unsafe { record.payload.put_owned(submission.payload) };
        debug_assert!(put.is_ok(), "empty, and nobody else has the index");
        // Work that coalesces by its key takes its place in the key's flight: it leads it, or
        // joins the one in the air, and the scheduler hears of it only if it must wait for a
        // slot; see `enter_flight`. Work that shares nothing leads at once with room and nothing
        // waiting at its priority or above; see `dispatch_direct`.
        let (profile, key, weight) = (submission.profile, submission.key, submission.weight);
        let settled = if acquire::shares(profile, key) {
            acquire::enter_flight(shared, index, profile, key, weight)
        } else {
            // The scheduler is notified for what an undone take owes by the push below, which
            // always notifies.
            acquire::dispatch_direct(shared, index, profile, weight, false)
                .map(drop)
                .map_err(drop)
        };
        if settled.is_err() {
            shared.push(index, priority);
        }
        Enter::new(Ticket::live(self, index))
    }

    /// How to wake the scheduler when it is parked. Set once, before anything is submitted;
    /// `thread::unpark` on the scheduler's handle, say. It runs on the thread whose notification
    /// found the scheduler parked: a caller's, a runner's, or a permit's as it is given back.
    pub fn on_notify(&self, wake: impl Fn() + Send + Sync + 'static) {
        let _ = self.shared.wake.set(Box::new(move |_| wake()));
    }

    /// As [`on_notify`](Pool::on_notify), for a driver that wakes the scheduler differently by
    /// what the notifier does next.
    #[cfg(feature = "tokio")]
    pub(crate) fn on_notify_as(&self, wake: impl Fn(Notifier) + Send + Sync + 'static) {
        let _ = self.shared.wake.set(Box::new(wake));
    }

    /// The clock the driver ticks by: handing it over lets callers form dispatches of their own,
    /// with no tick, and join one another's; see
    /// [`dispatch_direct`](crate::acquire::dispatch_direct) and
    /// [`enter_flight`](crate::acquire::enter_flight). A flight notes when it left by this clock, a
    /// caller that joins it reads this clock, and the scheduler reads the note by the one its ticks
    /// are given, so they must be one clock. Set once, by a driver, before anything is submitted. A
    /// scheduler nobody has handed a clock for decides everything in its ticks.
    pub(crate) fn hand_clock(&self, clock: fn() -> Instant) {
        let _ = self.shared.clock.set(clock);
    }

    /// How a thread that submits hands a dispatch it formed itself to the driver's dispatch,
    /// whatever other threads are doing the same. Set once, by a driver whose dispatch may
    /// run on callers' threads. Without it every submission goes through the scheduler.
    #[cfg(feature = "tokio")]
    pub(crate) fn on_direct(&self, dispatch: impl Fn(Dispatch) + Send + Sync + 'static) {
        let _ = self.shared.direct.set(Box::new(dispatch));
    }

    /// Submit a request. One slab claim, a few stores, one handoff, one push, at most one
    /// notification. No clock: background work's starvation timeout and a batch's linger count from
    /// the tick that attaches the request, which reads the time only for those.
    ///
    /// Await the [`Ticket`] for the request's [`Outcome`]. If the pool has no room for
    /// another request in flight, the payload is dropped here, the ticket holds no request,
    /// and it resolves to [`Outcome::Full`] the first time it is polled. A caller that means
    /// to submit again keeps a clone of what it submits. The same goes for work the pool is
    /// shedding ([`shed_below`](Pool::shed_below)), which resolves to [`Outcome::Rejected`]:
    /// one load of a byte says so, before anything is claimed.
    ///
    /// With no room for it while the scheduler sleeps, a request the scheduler would only hold
    /// until a slot comes back notifies nobody: it marks its rank in the pool status, as the
    /// scheduler marks the rank of a group it leaves waiting, and whoever gives back a slot that
    /// rank may take notifies the scheduler, as for any group the scheduler holds. That is
    /// interactive and critical work that shares nothing, or batches with no linger, under a
    /// driver, with the exclusive state open; anything else notifies the scheduler, and so does any
    /// request when the scheduler's last tick left room.
    ///
    /// And while the scheduler lets a batch linger to grow, a request it would only attach to that
    /// batch takes a place in the batch's key's word, by one compare-and-swap, and notifies nobody:
    /// the tick that sends the batch off, when its linger is up, attaches it first. The last place
    /// notifies the scheduler, since a full batch goes at once. That is a batch whose weight is not
    /// capped, under a driver, for work the policy takes and that is not exclusive.
    ///
    /// Under a driver whose dispatch a caller may call, the tokio driver's `spawn_combining`,
    /// a submission that shares nothing is dispatched here and now if there is room and nothing
    /// waits at its priority or above: the caller takes the slot, as an [acquire](Pool::acquire)
    /// does, and calls the dispatch itself, with no push, no tick and no wake, whoever else
    /// is calling it. Its [`Dispatch`] names no group, and its runner's
    /// [`complete`](Pool::complete) gives the slot back and finishes the request there and
    /// then.
    ///
    /// The index's cells are empty: whoever released it dropped a payload no runner took or
    /// a response no caller took. So the payload goes in with a load and two stores.
    pub fn submit(&self, submission: Submission<Req>) -> Ticket<'_, Req, Res> {
        let shared = &self.shared;
        if shared.is_shed(submission.profile.priority()) {
            return Ticket::rejected(self, submission.profile);
        }
        let Some(index) = shared.claim_request(submission.profile.priority()) else {
            return Ticket::full(self, submission.profile);
        };
        let record = shared.requests.record(index);
        let node = &record.node;
        node.reset(&submission, 0);
        debug_assert!(
            !record.response.is_full(),
            "a released index leaves its cells empty"
        );
        // SAFETY: the claimer of an index is its payload cell's one giver: only `submit` and
        // `enter` put into a payload cell, each for the index it claimed, which nobody else
        // holds.
        let put = unsafe { record.payload.put_owned(submission.payload) };
        debug_assert!(put.is_ok(), "empty, and nobody else has the index");
        // Work that shares nothing, with room and nothing waiting at its priority or above,
        // is dispatched here and now, if the driver lets its dispatch run on this thread; see
        // `dispatch_direct`.
        let profile = submission.profile;
        let mut owed = false;
        if (submission.key == 0 || profile.sharing() == Sharing::Unshared)
            && let Some(dispatch) = shared.direct.get()
        {
            match acquire::dispatch_direct(shared, index, profile, submission.weight, true) {
                Ok(slot) => {
                    dispatch(Dispatch {
                        group: 0,
                        slot,
                        leader: index,
                        last: index,
                        exclusive: false,
                        bypass: false,
                    });
                    return Ticket::live(self, index);
                }
                Err(owes) => owed = owes,
            }
        }
        shared.push_submitted(
            index,
            &RequestMeta {
                profile,
                key: submission.key,
                max_batch_size: submission.max_batch_size,
                max_batch_weight: submission.max_batch_weight,
            },
            owed,
        );
        Ticket::live(self, index)
    }

    /// A slot to run work under in the caller itself, with no runner between. Await what
    /// this returns for the [`Permit`](crate::Permit), or for why there is none: an
    /// [`Error`](crate::Error). The request takes its place in line here, not when
    /// it is first polled, so callers are served in the order they asked.
    ///
    /// If the pool status admits `profile`'s priority under the policy's limit, and the scheduler
    /// holds no group waiting at that priority or above, the slot is taken here and then: one
    /// `fetch_add` and one `fetch_or`, with no request index, no queue and no wake, and the
    /// [`Acquire`] is ready at once. Otherwise the request goes to the scheduler, at its
    /// priority, like any other, and its dispatch is granted to this caller rather than handed
    /// to the dispatch closure. If that route needs a request index and there is none, the
    /// [`Acquire`] holds nothing, and says [`Error::Full`](crate::Error::Full) the
    /// first time it is polled. If the pool is shedding work of this priority
    /// ([`shed_below`](Pool::shed_below)), it holds nothing either, takes no request index
    /// and goes nowhere near the scheduler, and says
    /// [`Error::Rejected`](crate::Error::Rejected). And a pool whose [`Scheduler`] has gone
    /// gives no slot at all, free or not: [`Error::Closed`](crate::Error::Closed), to an
    /// acquire that waited as it went and to every one after.
    ///
    /// One request that waits is not the scheduler's to attach. Under a driver whose scheduler
    /// sleeps with nothing to order, interactive or critical work that finds no room waits
    /// in a place of its own, and whoever next gives a slot back hands it that slot, count
    /// and all, if the scheduler would have: no tick, and no wake but the caller's. A second
    /// waiter puts both in the scheduler's hands, in the order they came. And an acquire the
    /// scheduler finds to be all that waits, it treats the same: a slot at once if there is
    /// one, with no group to retire, or that place to wait in. Either needs a request index
    /// too.
    ///
    /// The fast path does not jump groups the scheduler is holding at this priority or above: the
    /// scheduler marks their ranks in the pool status before it leaves them waiting, in the word
    /// the acquire adds to. What it can pass is what the scheduler has not yet seen: a request
    /// pushed and not yet popped, for at most the scheduler's next tick; and a batch that lingers
    /// to grow, which the scheduler lets the queue behind pass too. An exclusive job never takes
    /// the fast path, and nothing does while the exclusive state is active. An acquire that waits
    /// as the sole waiter passes less: it takes that place only once the scheduler has seen
    /// everything that notified it, and gives it up to the scheduler when anything more is pushed:
    /// at the push's notification, or at the next slot given back, which finds the rank the push
    /// marked.
    ///
    /// The fast path goes by the policy as of the scheduler's last tick: a change through
    /// [`Scheduler::policy_mut`] reaches it at the next tick, which a parked scheduler makes
    /// only when something notifies it or its deadline comes.
    ///
    /// An acquire shares nothing: it carries no key, so it coalesces and batches with nothing, and
    /// the fast path never needs the key table.
    ///
    /// ```
    /// use std::{
    ///     task::{
    ///         Context,
    ///         Poll,
    ///         Waker,
    ///     },
    ///     time::Instant,
    /// };
    ///
    /// use gateline::{
    ///     Policy,
    ///     Pool,
    ///     profile::Profile,
    /// };
    ///
    /// let (pool, mut scheduler) = Pool::<(), ()>::new(1, 8, Policy::for_slots(1));
    /// let mut cx = Context::from_waker(Waker::noop());
    ///
    /// // Room: the slot is taken at once, and the caller works under it.
    /// let Poll::Ready(Ok(permit)) = pool.acquire(Profile::write()).poll(&mut cx) else {
    ///     panic!("taken at once")
    /// };
    /// assert_eq!(permit.slot(), 1);
    ///
    /// // No room: the next acquire waits for the scheduler, in priority order with the rest.
    /// let mut next = pool.acquire(Profile::write());
    /// assert!(next.poll(&mut cx).is_pending());
    /// scheduler.tick(Instant::now(), &mut |_| {
    ///     unreachable!("acquires are not dispatched")
    /// });
    ///
    /// // The first permit drops, the scheduler grants the slot to the waiting caller.
    /// drop(permit);
    /// scheduler.tick(Instant::now(), &mut |_| unreachable!());
    /// let Poll::Ready(Ok(permit)) = next.poll(&mut cx) else {
    ///     panic!("granted")
    /// };
    /// assert_eq!(permit.slot(), 1);
    /// ```
    #[inline(always)]
    pub fn acquire(&self, profile: Profile) -> Acquire<'_, Req, Res> {
        self.acquire_weighted(profile, 1)
    }

    /// [`acquire`](Pool::acquire), for work that weighs `weight` rather than one: what it adds to
    /// the weight in flight while the permit is held, which the policy's weight limits are read
    /// against. One `fetch_add` still: the slot and the weight are taken together, and given
    /// back together.
    ///
    /// ```
    /// use std::{
    ///     task::{
    ///         Context,
    ///         Poll,
    ///         Waker,
    ///     },
    ///     time::Instant,
    /// };
    ///
    /// use gateline::{
    ///     Policy,
    ///     Pool,
    ///     profile::Profile,
    /// };
    ///
    /// // Four slots, and work goes while less than ten is in flight.
    /// let policy = Policy {
    ///     weight_limits: [10; 4],
    ///     ..Policy::for_slots(4)
    /// };
    /// let (pool, mut scheduler) = Pool::<(), ()>::new(4, 8, policy);
    /// let mut cx = Context::from_waker(Waker::noop());
    ///
    /// let Poll::Ready(Ok(heavy)) = pool.acquire_weighted(Profile::write(), 12).poll(&mut cx) else {
    ///     panic!("nothing was in flight")
    /// };
    /// assert_eq!(pool.status().weight(), 12);
    ///
    /// // Three slots are free, but the weight in flight is over the weight limit: the next one
    /// // waits.
    /// let mut next = pool.acquire(Profile::write());
    /// assert!(next.poll(&mut cx).is_pending());
    ///
    /// // It goes once the heavy work is done, by the scheduler's next tick.
    /// drop(heavy);
    /// assert_eq!(pool.status().weight(), 0);
    /// scheduler.tick(Instant::now(), &mut |_| unreachable!());
    /// assert!(next.poll(&mut cx).is_ready());
    /// ```
    // Always inline, as `acquire` is: what is left here is the take that finds room, a
    // `fetch_add` and a `fetch_or` and what decides them, and in the caller it is compiled with
    // the profile it was asked for and the poll and the drop that follow, in registers.
    // Everything else an acquire may do is a call from here.
    #[inline(always)]
    pub fn acquire_weighted(&self, profile: Profile, weight: u16) -> Acquire<'_, Req, Res> {
        match acquire::take(&self.shared, profile, weight) {
            Ok(slot) => {
                probe!(AcquireFast);
                Acquire::ready(self, slot, weight)
            }
            Err(failed) => self.acquire_queued(profile, weight, failed),
        }
    }

    /// An acquire the fast path took no slot for: it waits as the sole waiter or with the
    /// scheduler, or is told the pool is full or shedding. Out of line, so that the take
    /// before it is all a caller with room compiles in.
    #[inline(never)]
    fn acquire_queued(
        &self,
        profile: Profile,
        weight: u16,
        failed: acquire::TakeFailed,
    ) -> Acquire<'_, Req, Res> {
        let shared = &*self.shared;
        if failed.rejected {
            return self.acquire_rejected(failed.owed);
        }
        let owed = failed.owed;
        probe!(AcquireQueued);
        let Some(index) = shared.claim_request(profile.priority()) else {
            // The notification the fast path's undo owed, with no submission to make it; the caller
            // runs on with the error.
            if owed {
                shared.notify_as(Notifier::RunsOn);
            }
            return Acquire::full(self);
        };
        let node = shared.requests.get(index);
        node.reset_acquire(profile, weight);
        debug_assert!(
            !shared.requests.record(index).response.is_full()
                && !shared.requests.record(index).payload.is_full(),
            "a released index leaves its cells empty"
        );
        match acquire::wait_as_sole_waiter(shared, index, profile, weight, owed) {
            acquire::Wait::SoleWaiter => {}
            acquire::Wait::Took(slot) => {
                // Nobody ever saw the request.
                acquire::free(shared, index);
                return Acquire::ready(self, slot, weight);
            }
            acquire::Wait::Queue { owed } => {
                shared.push_acquire(index, profile, owed, failed.mark);
            }
        }
        Acquire::queued(self, index)
    }

    /// An acquire the pool is shedding: it claims no request and is never sent to the
    /// scheduler, which would only reject it. The notification the fast path's undo owed is
    /// made here, with no submission to make it.
    #[cold]
    #[inline(never)]
    fn acquire_rejected(&self, owed: bool) -> Acquire<'_, Req, Res> {
        if owed {
            self.shared.notify_as(Notifier::RunsOn);
        }
        Acquire::rejected(self)
    }

    /// [`acquire`](Pool::acquire), for a permit that holds a handle to the pool where a
    /// [`Permit`](crate::Permit) borrows it: an [`OwnedPermit`](crate::OwnedPermit), which has
    /// no lifetime, so it goes into a spawned task, or into a struct beside what it guards.
    ///
    /// It costs what `acquire` costs and one clone of the handle, made here: the permit takes
    /// the handle its acquire had. That is a write to the pool's count of handles as the slot
    /// is asked for and another as the permit drops, on a line every caller that takes an owned
    /// permit writes. Where a borrow will do, `acquire` makes neither.
    ///
    /// ```
    /// use std::{
    ///     task::{
    ///         Context,
    ///         Poll,
    ///         Waker,
    ///     },
    ///     thread,
    /// };
    ///
    /// use gateline::{
    ///     Pool,
    ///     profile::Profile,
    /// };
    ///
    /// let (pool, _scheduler) = Pool::slots(2).unstarted();
    /// let mut cx = Context::from_waker(Waker::noop());
    ///
    /// let Poll::Ready(Ok(permit)) = pool.acquire_owned(Profile::write()).poll(&mut cx) else {
    ///     panic!("taken at once")
    /// };
    /// assert_eq!(pool.status().busy(), 1);
    ///
    /// // It borrows nothing, so it goes to another thread, which works under the slot and
    /// // gives it back.
    /// let worker = thread::spawn(move || {
    ///     let slot = permit.slot();
    ///     drop(permit);
    ///     slot
    /// });
    /// assert!((1..=2).contains(&worker.join().unwrap()));
    /// assert_eq!(pool.status().busy(), 0);
    /// ```
    pub fn acquire_owned(&self, profile: Profile) -> OwnedAcquire<Req, Res> {
        self.acquire_owned_weighted(profile, 1)
    }

    /// [`acquire_owned`](Pool::acquire_owned), for work that weighs `weight` rather than one;
    /// see [`acquire_weighted`](Pool::acquire_weighted).
    pub fn acquire_owned_weighted(&self, profile: Profile, weight: u16) -> OwnedAcquire<Req, Res> {
        OwnedAcquire::new(self.clone(), profile, weight)
    }

    /// Tries to acquire a slot immediately on the lock-free fast path without queueing or
    /// claiming a request record.
    ///
    /// Returns [`TryAcquireError::Rejected`] if the pool is shedding this priority
    /// ([`Pool::shed_below`]) or [`Policy::accepts`] rejects `profile`. Returns
    /// [`TryAcquireError::Busy`] when no slot can be taken immediately — because slot or weight
    /// limits are reached, waiters are queued at or above this priority, a non-shedding floor is
    /// raised, an exclusive drain is active, or `profile` requires the scheduler (such as
    /// [`Access::Exclusive`] or a drain bypass). Returns [`TryAcquireError::Closed`] once the
    /// pool's [`Scheduler`] has gone, whether or not a slot is free.
    ///
    /// For the queueing counterpart, see [`Pool::acquire`].
    ///
    /// ```
    /// use gateline::{
    ///     Pool,
    ///     TryAcquireError,
    ///     profile::{
    ///         Priority,
    ///         Profile,
    ///     },
    /// };
    ///
    /// let (pool, _scheduler) = Pool::slots(1).unstarted();
    ///
    /// let permit = pool.try_acquire(Profile::interactive()).expect("slot free");
    /// assert_eq!(permit.slot(), 1);
    /// assert_eq!(
    ///     pool.try_acquire(Profile::interactive()).unwrap_err(),
    ///     TryAcquireError::Busy
    /// );
    ///
    /// drop(permit);
    /// pool.shed_below(Priority::Interactive);
    /// assert_eq!(
    ///     pool.try_acquire(Profile::background()).unwrap_err(),
    ///     TryAcquireError::Rejected
    /// );
    /// ```
    #[inline(always)]
    pub fn try_acquire(&self, profile: Profile) -> Result<Permit<'_, Req, Res>, TryAcquireError> {
        self.try_acquire_weighted(profile, 1)
    }

    /// Tries to acquire a slot with `weight` charged against weight limits immediately without
    /// queueing.
    ///
    /// See [`Pool::try_acquire`] for error conditions and [`Pool::acquire_weighted`] for the
    /// queueing counterpart and weight accounting.
    #[inline(always)]
    pub fn try_acquire_weighted(
        &self,
        profile: Profile,
        weight: u16,
    ) -> Result<Permit<'_, Req, Res>, TryAcquireError> {
        match acquire::take(&self.shared, profile, weight) {
            Ok(slot) => {
                probe!(AcquireFast);
                Ok(Permit::fast(&self.shared, slot, weight))
            }
            Err(failed) => Err(self.try_acquire_failed(profile, failed)),
        }
    }

    /// Tries to acquire an [`OwnedPermit`] immediately without queueing.
    ///
    /// Only clones the pool handle if a slot is actually acquired; failed calls do not touch the
    /// handle's reference count. See [`Pool::try_acquire`] for error conditions and
    /// [`Pool::acquire_owned`] for the queueing counterpart.
    #[inline(always)]
    pub fn try_acquire_owned(
        &self,
        profile: Profile,
    ) -> Result<OwnedPermit<Req, Res>, TryAcquireError> {
        self.try_acquire_owned_weighted(profile, 1)
    }

    /// Tries to acquire an [`OwnedPermit`] with `weight` charged against weight limits
    /// immediately without queueing.
    ///
    /// Only clones the pool handle if a slot is actually acquired; failed calls do not touch the
    /// handle's reference count. See [`Pool::try_acquire`] for error conditions and
    /// [`Pool::acquire_owned_weighted`] for the queueing counterpart.
    #[inline(always)]
    pub fn try_acquire_owned_weighted(
        &self,
        profile: Profile,
        weight: u16,
    ) -> Result<OwnedPermit<Req, Res>, TryAcquireError> {
        match acquire::take(&self.shared, profile, weight) {
            Ok(slot) => {
                probe!(AcquireFast);
                Ok(OwnedPermit::fast(self.clone(), slot, weight))
            }
            Err(failed) => Err(self.try_acquire_failed(profile, failed)),
        }
    }

    /// Slow path for [`try_acquire_weighted`](Pool::try_acquire_weighted) and
    /// [`try_acquire_owned_weighted`](Pool::try_acquire_owned_weighted): settles any
    /// notification owed by the fast-path undo, then classifies why no slot was taken.
    #[inline(never)]
    fn try_acquire_failed(&self, profile: Profile, failed: acquire::TakeFailed) -> TryAcquireError {
        if failed.owed {
            self.shared.notify_as(Notifier::RunsOn);
        }
        if failed.rejected || !self.shared.published.accepts(profile) {
            self.shared.metrics.rejected();
            if self.shared.is_closed() {
                TryAcquireError::Closed
            } else {
                TryAcquireError::Rejected
            }
        } else {
            TryAcquireError::Busy
        }
    }

    /// Another ticket for the response `of` will get: a follower of it, with no payload and no
    /// weight of its own. One slab claim, one reader added, a few stores, one push, one
    /// notification.
    ///
    /// The follower carries `of`'s profile, so it queues at `of`'s priority. The scheduler attaches
    /// it to `of`'s group if that still stands, to be finished with it, and finishes it at once if
    /// `of` already is; either way it resolves to the response `of` reads, or to no response if the
    /// runner gave none. A follower of a follower reads the response that one reads, even if that
    /// one was dropped meanwhile.
    ///
    /// It is rejected if `of` is, or if the policy will not take it, and for nothing else. A
    /// follower the scheduler comes to before `of`, because it was promoted past it, say, has `of`
    /// attached first.
    ///
    /// If the pool has no room for another request in flight, or had none for `of`, which
    /// then has no response to come, the follower resolves to [`Outcome::Full`].
    ///
    /// ## Panics
    ///
    /// Panics if `of` came from another pool, or if the response it reads has 2^30 readers
    /// already.
    pub fn follow(&self, of: &Ticket<'_, Req, Res>) -> Ticket<'_, Req, Res> {
        let shared = &self.shared;
        assert!(
            Arc::ptr_eq(shared, &of.pool.shared),
            "a ticket from another pool"
        );
        if of.index() == 0 {
            // The pool had no room for `of`, or was shedding it, and `of` has no response to
            // come: nor has this, for the same reason.
            return if of.is_rejected() {
                Ticket::rejected(self, of.profile())
            } else {
                Ticket::full(self, of.profile())
            };
        }
        let requests = &shared.requests;
        let of_node = requests.get(of.index());
        let word = of_node.word().load();
        // `of` holds a claim on the cell it reads until `of` is released, so that cell cannot be
        // released under this add. But the scheduler moves an explicit follower's claim when it
        // decides it: as it attaches it, before the attach, which this load acquires, or as it
        // rejects it, which leaves it off a group for good. So a leader is read only of an `of` on
        // a group, and an `of` off one is the target itself, which the scheduler resolves when it
        // attaches the follower. A keyed `of` gets its claim and its leader just after it is
        // attached, and the scheduler adds that claim before it finishes the leader, so an add that
        // finds that leader lands before the finish or after the claim, and the leader is not
        // released under it either way.
        let target = match of_node.leader() {
            leader if leader != 0 && word.role().in_group() => leader,
            _ => of.index(),
        };
        requests.get(target).readers().add();
        let Some(index) = shared.claim_request(word.profile().priority()) else {
            // Not the last out: `of` still reads it.
            requests.get(target).readers().leave();
            return Ticket::full(self, word.profile());
        };
        let profile = word.profile();
        let node = requests.get(index);
        node.reset(&Submission::new(profile, ()).with_weight(0), target);
        debug_assert!(
            !requests.payload(index).is_full() && !requests.response(index).is_full(),
            "a released index leaves its cells empty"
        );
        shared.push(index, profile.priority());
        Ticket::live(self, index)
    }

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

    /// The pool as it stands: how many slots are busy, the floor, the exclusive state. One load.
    pub fn status(&self) -> PoolStatus {
        self.shared.status.load()
    }

    /// The pool as it stands and what it has done so far: its status, how much of its room
    /// for requests is in use, how many groups wait at each priority, and running totals of
    /// what was coalesced, batched, rejected and turned away for want of room. For a
    /// dashboard or a log line; see [`PoolMetrics`](crate::PoolMetrics).
    ///
    /// Only in a build with the `metrics` feature. A build without it keeps no counter and
    /// counts nothing.
    ///
    /// Counting costs the paths that succeed nothing: a permit taken with room and work that
    /// leads at once count nothing, and the scheduler counts in fields of its own and
    /// stores them at the end of a tick that moved one. Reading is a load of each counter and
    /// one for every sixty-four requests the pool has room for, a few dozen in a pool of the
    /// default size: cheap enough for every scrape, and not for every request.
    ///
    /// ```
    /// use gateline::{
    ///     Pool,
    ///     profile::{
    ///         Priority,
    ///         Profile,
    ///     },
    /// };
    /// # use std::task::{Context, Waker};
    /// # let mut cx = Context::from_waker(Waker::noop());
    ///
    /// let (pool, mut scheduler) = Pool::slots(1).unstarted();
    /// let held = pool.acquire(Profile::interactive());
    /// // No room: this one waits, and a tick sees it wait.
    /// let mut waiting = pool.acquire(Profile::background());
    /// assert!(waiting.poll(&mut cx).is_pending());
    /// scheduler.tick(std::time::Instant::now(), &mut |_| unreachable!());
    ///
    /// let metrics = pool.metrics();
    /// assert_eq!(metrics.status.busy(), 1);
    /// assert_eq!(metrics.requests_in_use, 1);
    /// assert_eq!(metrics.waiting_for(Priority::Background), 1);
    /// assert_eq!(metrics.total_waiting(), 1);
    /// assert_eq!((metrics.rejected, metrics.full), (0, 0));
    /// # drop(held);
    /// ```
    #[cfg(feature = "metrics")]
    pub fn metrics(&self) -> crate::PoolMetrics {
        let shared = &*self.shared;
        let counted = shared.metrics.read();
        let mut waiting = counted.waiting;
        // An acquire that waits alone waits in no group, where no tick counts it.
        if let Some(priority) = shared.sole_waiter.waits_at() {
            waiting[priority.index()] = waiting[priority.index()].saturating_add(1);
        }
        crate::PoolMetrics {
            status: shared.status.load(),
            max_requests: shared.requests.capacity(),
            requests_in_use: shared.requests.in_use(),
            waiting,
            coalesced: counted.coalesced,
            batched: counted.batched,
            rejected: counted.rejected,
            full: counted.full,
            starvation_promotions: counted.starvation_promotions,
            exclusive_drains: counted.exclusive_drains,
            drain_timeouts: counted.drain_timeouts,
        }
    }

    /// Hold work back: admit nothing less urgent than `floor` from now on. One `fetch_or`; it
    /// never lowers the floor. Returns the pool as it was.
    ///
    /// Work below the floor is not rejected for it. Background and interactive groups wait for the
    /// floor to come down, and the groups behind them at their priority wait with them;
    /// best-effort work is rejected, as it is whenever it finds no room. Critical work is
    /// never below the floor, and what already holds a slot keeps it.
    ///
    /// Unless the policy says a raised floor rejects
    /// ([`Policy::reject_below_floor`](crate::Policy::reject_below_floor)): then this is
    /// [`shed_below`](Pool::shed_below).
    pub fn raise_floor(&self, floor: Priority) -> PoolStatus {
        if self.shared.published.reject_below_floor() {
            return self.shed_below(floor);
        }
        self.shared.status.raise_floor(floor)
    }

    /// Shed load: reject everything less urgent than `floor` from now on, until
    /// [`lower_floor`](Pool::lower_floor) lets it back in. It raises the floor, as
    /// [`raise_floor`](Pool::raise_floor) does, and never lowers it. Returns the pool as it
    /// was.
    ///
    /// Where a raised floor makes the work below it wait, this turns it away, so that an
    /// overloaded service answers "not now" at once and spends nothing on what it will not
    /// do. Work below the floor that arrives from here on is rejected where it arrives:
    /// [`Outcome::Rejected`], [`Entered::Rejected`](crate::Entered::Rejected) or
    /// [`Error::Rejected`], with no request claimed for it and nothing sent to the scheduler.
    /// Work below the floor that already waits is rejected by the scheduler, which this
    /// notifies: queued groups, a batch that lingers, an exclusive job that has not begun its
    /// drain, a caller waiting to lead its key. What already holds a slot keeps it, and
    /// critical work is never below the floor.
    ///
    /// Two writes, of two words, and a notification; and work is shed only where both words
    /// say so. A floor raised here while another caller lowers it is left as one of them
    /// would have it, or raised and not shedding: work below it then waits, as under
    /// `raise_floor`, until the floor is raised or lowered again.
    pub fn shed_below(&self, floor: Priority) -> PoolStatus {
        self.shared
            .shed_floor
            .fetch_or(floor.discriminant(), core::sync::atomic::Ordering::Release);
        let prior = self.shared.status.raise_floor(floor);
        self.shared.notify();
        prior
    }

    /// Let work back in: admit everything at least as urgent as `floor` from now on, and
    /// shed nothing that urgent. One `fetch_and` on each of the two floors, which never
    /// raises either, and one notification, so the scheduler sends what waited. Returns the
    /// pool as it was.
    pub fn lower_floor(&self, floor: Priority) -> PoolStatus {
        // The floor first, and then the byte that says what is below it is rejected, where
        // `shed_below` writes the byte first: so the byte is never left up over a floor that
        // came down, to turn the next floor raised into one that sheds.
        let prior = self.shared.status.lower_floor(floor);
        self.shared.shed_floor.fetch_and(
            floor.discriminant() | CLOSED,
            core::sync::atomic::Ordering::Release,
        );
        self.shared.notify();
        prior
    }

    #[cfg(test)]
    pub(crate) fn group(&self, group: u16) -> Group {
        self.shared.groups.get(group).load()
    }

    #[cfg(test)]
    pub(crate) fn park_state(&self) -> &AtomicParkState {
        &self.shared.park_state
    }

    /// The pool, for a dispatch it keeps; see [`LentPool`].
    #[cfg(feature = "tokio")]
    pub(crate) fn lend(&self) -> LentPool<Req, Res> {
        LentPool {
            shared: Arc::as_ptr(&self.shared),
        }
    }

    /// How many hold the pool: its handles, the scheduler, and whatever holds a handle of its
    /// own.
    #[cfg(test)]
    pub(crate) fn holders(&self) -> usize {
        Arc::strong_count(&self.shared)
    }

    pub(crate) fn shared(&self) -> &Shared<Req, Res> {
        &self.shared
    }
}

/// The mark, on an entry of what has ended, for a group whose leader went away before finishing
/// it: the scheduler retries it or ends it, by the policy. Above the group index's sixteen
/// bits.
pub(crate) const LEADER_LOST: u32 = 1 << 16;

/// The mark for a direct dispatch whose end is the scheduler's to make: one it gave a group for a
/// request that follows it by name, or a flight lost with requests that had joined it. The entry
/// names its leader, a request, where any other names a group. Beside [`LED`] if its caller led it,
/// and [`LEADER_LOST`] if that caller went away.
pub(crate) const DIRECT: u32 = 1 << 18;

/// The mark for a group completed from its caller's side: by the caller that ran it, or for it
/// by the scheduler. A runner's [`Pool::complete`] puts none. The scheduler
/// retires a group only on its own side's word, so a `complete` of a dispatch no runner was
/// handed, which is a bug but one safe code can write, never finishes the members of a group a
/// caller leads: their payloads may be lent to it; see [`enter`](crate::enter).
pub(crate) const LED: u32 = 1 << 17;

/// The caller leading `group` went away mid-flight. One put and one notification; the scheduler
/// does the rest on its next tick.
pub(crate) fn leader_lost<Req, Res>(shared: &Shared<Req, Res>, group: u16, notifier: Notifier) {
    shared.retire(u32::from(group) | LEADER_LOST);
    shared.notify_as(notifier);
}

/// A runner, or a permit's caller, or the scheduler for an acquire whose caller gave up, is done
/// with a group: close it, record it over, give the slot back, put it where the scheduler
/// finds it to retire, notify. The slot's index goes back before its count, so a take the
/// count admits finds an index, as a permit taken without the scheduler counts on. An ordinary
/// slot goes back with the weight it was taken with, the group's, which the word its finish
/// returns still holds: nothing adds weight to a group once it has started.
pub(crate) fn complete<Req, Res>(
    shared: &Shared<Req, Res>,
    dispatch: &Dispatch,
    notifier: Notifier,
) {
    conclude(shared, dispatch, LED, notifier);
}

/// What [`complete`] and a runner's [`Pool::complete`] both do, with the mark that says which
/// side it is from: [`LED`], or none.
///
/// A runner finishes the members it was sent with itself, and wakes them, if nobody can
/// still join the group by its key: [`finish_sent`]. Then the scheduler has only the group to
/// retire, whenever it next ticks, and is notified only for what cannot wait for that.
fn conclude<Req, Res>(
    shared: &Shared<Req, Res>,
    dispatch: &Dispatch,
    side: u32,
    notifier: Notifier,
) {
    if dispatch.group == 0 {
        // A dispatch its caller formed, with no group: its grant word says who ends it.
        acquire::end_direct(shared, dispatch, side != LED, false, notifier);
        return;
    }
    let group = shared.groups.get(dispatch.group);
    group.close();
    let (prior, late) = group.end();
    if side != LED && prior.progress().over() {
        // A runner's second `complete` of a group, or one that comes after the group's leader
        // ended it: over already. Whoever recorded that gave the slot back, and may still lie
        // where this would be put. A bug in whoever called, which a build that checks says.
        debug_assert!(false, "a group is completed once");
        return;
    }
    if side != LED && prior.progress().started() {
        // Read after the moves above found the group started, so it is this group's.
        let sent =
            shared.heads[usize::from(dispatch.group)].load(core::sync::atomic::Ordering::Relaxed);
        if sent & RUNS != 0 {
            finish_sent(shared, dispatch, sent, prior.weight(), late, notifier);
            return;
        }
    }
    shared.slots.release(dispatch.slot);
    if dispatch.exclusive {
        shared.status.end_exclusive();
    } else if dispatch.bypass {
        shared.status.release_bypass();
    } else {
        shared.status.release(prior.weight());
    }
    shared.retire(u32::from(dispatch.group) | side);
    shared.notify_as(notifier);
}

/// The mark, on an entry of what has ended, for a group whose runner finished the members it
/// was sent with: the scheduler finishes whoever joined after, and nobody else.
pub(crate) const DONE: u32 = 1 << 19;

/// In a group's word of [`Shared::heads`]: it went to a runner, which finishes the members it
/// was sent with as it completes the group.
pub(crate) const RUNS: u64 = 1 << 32;

/// What [`Shared::heads`] holds for a group sent with `leader` the first to join and `last` the
/// last.
#[inline]
pub(crate) const fn sent_with(leader: u16, last: u16, runs: bool) -> u64 {
    leader as u64 | (last as u64) << 16 | if runs { RUNS } else { 0 }
}

/// How many groups a pool of `requests` requests and `slots` slots keeps.
///
/// A group whose runner has finished its members stands until a tick retires it, while the
/// indices its members held may lead groups again: so a pool keeps more groups than
/// requests. Of the groups the scheduler has yet to retire, those that held a slot when it
/// last took what had ended are no more than slots, since a runner gives the slot back only
/// once it has put its group where the next take finds it. Any other started since, in the
/// tick that took, once that tick had attached all it attaches: so nothing attached since leads
/// from an index such a group's members freed, and those groups and the ones that stand each
/// have a leader of their own. A group for every request, then, and one more for every slot.
/// A pool so large that group indices would run out keeps one for each request, and its
/// scheduler finishes every member itself, as it always did.
pub(crate) fn groups_for(requests: u16, slots: u16) -> u16 {
    requests.checked_add(slots).unwrap_or(requests)
}

/// How many of a group's members whoever completes it wakes after the slot is back; the rest
/// it wakes as it finishes them.
const WAKES: usize = 16;

/// A runner is done with a group nobody can still join by its key: finish the members it was sent
/// with, `sent`, each by the one move that finishes a request; put the group where the scheduler
/// finds it to retire; give the slot back; wake the members; and notify the scheduler only if it
/// has something to do now.
///
/// The members are the pool's own record of the dispatch, not the caller's: a `Dispatch`
/// is plain data that safe code can write. They are finished before the group is put, so the
/// scheduler never retires a group a member still sits on. The slot goes back after the put,
/// which is what bounds the groups that stand with their members gone ([`groups_for`]). And
/// the members are woken after the slot is back, since a waker may take a while, and before
/// the notification, so that under a driver whose wake runs the scheduler next it is the scheduler
/// that runs next, with the slot to give away. A request is finished once its reader word
/// says so; the wake may come after its index has been freed and claimed again, as it may
/// for any finisher taken off its processor between the two, and then wakes the claimer for
/// nothing.
///
/// The notification is owed for what a permit given back owes it for ([`acquire::owed`]): a rank
/// marked that the slot lets through, an active exclusive state, an acquire that waits as the sole
/// waiter. And for a follower attached after the group left, which only the scheduler finishes:
/// `late`, read in the word this group's end returned. Otherwise the group waits where it lies for
/// the next tick, whatever brings it, and until then holds its index and its key, and nothing else.
#[inline]
fn finish_sent<Req, Res>(
    shared: &Shared<Req, Res>,
    dispatch: &Dispatch,
    sent: u64,
    weight: u16,
    late: bool,
    notifier: Notifier,
) {
    let (leader, last) = (sent as u16, (sent >> 16) as u16);
    let mut wakes = [0_u16; WAKES];
    let mut waking = 0;
    let mut member = leader;
    loop {
        let node = shared.requests.get(member);
        // Read first: finishing it may free its index, and a claim clears the link.
        let next = node.next();
        if node.readers().finish().deserted() {
            release(shared, member);
        } else if waking < WAKES {
            wakes[waking] = member;
            waking += 1;
        } else {
            probe!(WakeFinish);
            node.wake();
        }
        if member == last {
            break;
        }
        member = next;
    }
    shared.retire(u32::from(dispatch.group) | DONE);
    shared.slots.release(dispatch.slot);
    let owed = if dispatch.exclusive {
        shared.status.end_exclusive();
        true
    } else if dispatch.bypass {
        shared.status.release_bypass();
        true
    } else {
        acquire::owed(shared, shared.status.release(weight), weight)
    };
    for &member in &wakes[..waking] {
        probe!(WakeFinish);
        shared.requests.get(member).wake();
    }
    if owed || late {
        shared.notify_as(notifier);
    }
}

#[cfg(feature = "tower")]
impl<'a, Req, Res> Ticket<'a, Req, Res> {
    /// Take the borrow off. Nothing is cancelled or left: whoever has the raw ticket owes it.
    #[inline]
    pub(crate) fn into_raw(self) -> RawTicket {
        let raw = self.held;
        core::mem::forget(self);
        raw
    }

    /// Put the borrow back on.
    ///
    /// ## Safety
    ///
    /// `raw` came from [`into_raw`](Ticket::into_raw) on a ticket of `pool`, and is put back
    /// together once: the request it names has one poller, and is left once.
    #[inline]
    pub(crate) unsafe fn from_raw(
        pool: &'a Pool<Req, Res>,
        raw: RawTicket,
    ) -> Ticket<'a, Req, Res> {
        Ticket { pool, held: raw }
    }
}

impl<'a, Req, Res> Ticket<'a, Req, Res> {
    /// The ticket of the request at `index`, which the caller has claimed.
    #[inline]
    fn live(pool: &'a Pool<Req, Res>, index: u16) -> Ticket<'a, Req, Res> {
        Ticket {
            pool,
            held: RawTicket::live(index),
        }
    }

    /// A ticket for no request: the pool had no room for one, when `profile` was asked for.
    #[cold]
    fn full(pool: &'a Pool<Req, Res>, profile: Profile) -> Ticket<'a, Req, Res> {
        pool.shared.metrics.full();
        Ticket {
            pool,
            held: RawTicket::none(RawTicket::FULL, profile),
        }
    }

    /// A ticket for no request: the pool was shedding work of `profile`'s priority when it
    /// was asked for. The scheduler never hears of it.
    #[cold]
    fn rejected(pool: &'a Pool<Req, Res>, profile: Profile) -> Ticket<'a, Req, Res> {
        pool.shared.metrics.rejected();
        Ticket {
            pool,
            held: RawTicket::none(RawTicket::REJECTED, profile),
        }
    }

    /// Was the request rejected before it was claimed, which the first poll is yet to say?
    pub(crate) fn is_rejected(&self) -> bool {
        self.held.0 & RawTicket::REJECTED != 0
    }

    #[inline]
    pub(crate) fn pool(&self) -> &'a Pool<Req, Res> {
        self.pool
    }

    fn shared(&self) -> &'a Shared<Req, Res> {
        &self.pool.shared
    }

    /// The request's index, `1..=requests`: how a runner names it, in
    /// [`Pool::members`], [`Pool::payload`] and [`Pool::respond`]. The pool hands the index out
    /// again once the request is finished and nothing reads it. Zero, which names no request,
    /// if the pool had no room for this one.
    #[inline]
    pub fn index(&self) -> u16 {
        self.held.index()
    }

    #[cfg(test)]
    pub(crate) fn request(&self) -> crate::request::Request {
        self.shared().requests.get(self.index()).word().load()
    }

    /// The request's profile as it stands: as submitted, at the priority it has been promoted
    /// to since. One load.
    pub fn profile(&self) -> Profile {
        if let TicketPhase::Full(profile) | TicketPhase::Rejected(profile) = self.held.phase() {
            return profile;
        }
        self.shared()
            .requests
            .get(self.index())
            .word()
            .load()
            .profile()
    }

    /// Where the request is in its life. Two loads. Done and rejected are final: the scheduler
    /// sets them in the one move that finishes the request, so a caller that reads either may
    /// act on it at once. Queued and scheduled may be a moment old. A request the pool had no
    /// room for reads rejected: it was rejected before any group.
    pub fn state(&self) -> State {
        if self.index() == 0 {
            return State::Rejected;
        }
        self.shared().requests.get(self.index()).state()
    }

    /// Raise the request's priority. If this call is the one that raised it, the request is
    /// pushed again at the new priority and the scheduler notified. Nothing, if the ticket has seen
    /// the request finished: a finished request goes nowhere.
    pub fn promote(&self, priority: Priority) {
        if !self.held.is_live() {
            return;
        }
        let shared = self.shared();
        let node = shared.requests.get(self.index());
        let prior = node.word().promote(priority);
        if prior.profile().priority() < priority {
            shared.push(self.index(), priority);
        }
    }

    /// Register the waker, then read the state, in that order, so a finish between the two
    /// is not missed. A waker of the task this ticket registered last is kept as it is: one read
    /// and one comparison, and no atomic. Done hands out the response as one more reader of the
    /// cell it sits in, the ticket's own or its leader's: one load and one `fetch_add`. Polling
    /// again hands out another.
    ///
    /// Readers of a cell on different threads hold a reference into it each, at once, so this
    /// asks `Res: Sync`, and a response that is only `Send` does not compile; a boxed error wants
    /// `+ Sync`. A `Cell` here would be a data race:
    ///
    /// ```compile_fail,E0277
    /// use std::{
    ///     cell::Cell,
    ///     task::{
    ///         Context,
    ///         Waker,
    ///     },
    /// };
    ///
    /// use gateline::{
    ///     Policy,
    ///     Pool,
    ///     Submission,
    ///     profile::Profile,
    /// };
    ///
    /// let (pool, _scheduler) = Pool::<(), Cell<u64>>::new(1, 4, Policy::for_slots(1));
    /// let mut ticket = pool.submit(Submission::new(Profile::read(), ()));
    /// let _ = ticket.poll(&mut Context::from_waker(Waker::noop()));
    /// ```
    ///
    /// A ticket for a request the pool had no room for resolves at once, to
    /// [`Outcome::Full`], however often it is polled.
    ///
    /// ## Panics
    ///
    /// Panics if the response has 2^30 readers already: responses handed out and not dropped,
    /// tickets and followers.
    pub fn poll(&mut self, cx: &mut Context<'_>) -> Poll<Outcome<'a, Req, Res>>
    where
        Res: Sync,
    {
        if self.index() == 0 {
            return Poll::Ready(if self.is_rejected() {
                Outcome::refused(self.shared())
            } else {
                Outcome::Full
            });
        }
        let shared = self.shared();
        let node = shared.requests.get(self.index());
        // SAFETY: the ticket is the request's one poller: it holds the index until it is
        // dropped, and polling takes `&mut self`, so its own registrations come one after
        // another. What wrote the slot before them, the index's last release, freed the index
        // after it did, and the slab claim this ticket's index came from acquired that.
        unsafe { node.register(cx.waker()) };
        match node.state() {
            State::Done => {
                self.held.0 |= RawTicket::FINISHED;
                let at = match node.leader() {
                    0 => self.index(),
                    leader => leader,
                };
                // SAFETY: the ticket holds its own index, which holds a claim on `at` until it
                // is released, and the response handed out holds one of its own, so the cell
                // stays full and untaken while the response lives. The leader was written before
                // the finish, which `state` acquired.
                Poll::Ready(match unsafe { shared.requests.response(at).peek() } {
                    Some(value) => {
                        shared.requests.get(at).readers().add();
                        Outcome::Done(Response {
                            value: NonNull::from(value),
                            shared,
                            index: at,
                            _value: PhantomData,
                        })
                    }
                    None => Outcome::NoResponse,
                })
            }
            State::Rejected => {
                self.held.0 |= RawTicket::FINISHED;
                Poll::Ready(Outcome::refused(shared))
            }
            State::Queued | State::Scheduled => Poll::Pending,
        }
    }
}

impl<'a, Req, Res: Sync> Future for Ticket<'a, Req, Res> {
    type Output = Outcome<'a, Req, Res>;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Outcome<'a, Req, Res>> {
        Ticket::poll(self.get_mut(), cx)
    }
}

impl<Req, Res> Drop for Ticket<'_, Req, Res> {
    /// Cancel, then leave: one `fetch_or` on the word, so the scheduler rejects the request if
    /// it is still waiting, and one leave of the reader word. A ticket that has seen its
    /// request finished skips the cancel, and leaves with one load if it is the last reader. A
    /// leave that was the last out of a finished request releases it; if the request is not
    /// finished, the scheduler's finish will, or the last reader out after it. See `release`.
    fn drop(&mut self) {
        let index = self.index();
        if index == 0 {
            // No request, and so nothing to cancel or to leave.
            return;
        }
        let shared = self.shared();
        if self.held.is_live() {
            shared.requests.get(index).word().cancel();
        }
        leave(shared, index);
    }
}

impl<'a, Req, Res> Response<'a, Req, Res> {
    /// The response in the cell of the finished request at `index`, which the caller has
    /// read as full: read on the strength of a claim on that cell which the caller hands
    /// over to it, so that no reader is counted in and none out. No load.
    ///
    /// ## Safety
    ///
    /// The caller holds one claim on the cell at `index`, of a finished request, has read
    /// that cell as full since it held the claim, and gives the claim up to the response
    /// returned: it leaves that cell no more on its own account.
    #[inline]
    pub(crate) unsafe fn claimed(shared: &'a Shared<Req, Res>, index: u16) -> Self
    where
        Res: Sync,
    {
        // SAFETY: full, by the caller's word, and its claim keeps the cell so and untaken;
        // the response holds that claim from here.
        let value = unsafe { shared.requests.response(index).full() };
        Response {
            value: NonNull::from(value),
            shared,
            index,
            _value: PhantomData,
        }
    }
}

impl<Req, Res> Response<'_, Req, Res> {
    /// The response by value, if this is the one reader left of a finished request: one load,
    /// then one take and one release. Otherwise the response comes back as it was. A ticket
    /// that still lives is a reader too; awaiting it consumes it.
    pub fn try_unwrap(self) -> Result<Res, Self> {
        // Out of `self` first: the release below frees the index, and the next claimer's runner
        // may fill the cell before this returns, so nothing may be borrowed from the cell here.
        // The value is a pointer for the same reason: a reference in a by-value argument is
        // protected for the whole call, this one's or a caller's that moved the response.
        let this = ManuallyDrop::new(self);
        let (shared, index) = (this.shared, this.index);
        if !shared.requests.get(index).readers().load().last_out() {
            return Err(ManuallyDrop::into_inner(this));
        }
        // The one claim is ours, so nobody can add, and the request is finished, so nothing
        // more goes in: the cell is ours to take.
        let value = shared
            .requests
            .response(index)
            .take()
            .expect("full: this response read it");
        // Last out with no write, as `AtomicReaders::leave_frees` is.
        release(shared, index);
        Ok(value)
    }
}

impl<Req, Res> Deref for Response<'_, Req, Res> {
    type Target = Res;

    #[inline]
    fn deref(&self) -> &Res {
        // SAFETY: the response's claim keeps the cell full and untaken while the response lives,
        // and the borrow ends with the response's.
        unsafe { self.value.as_ref() }
    }
}

impl<'a, Req, Res> Clone for Response<'a, Req, Res> {
    /// One more reader. One `fetch_add`, on the strength of this one's claim.
    ///
    /// ## Panics
    ///
    /// Panics if the response has 2^30 readers already: responses handed out and not dropped,
    /// tickets and followers.
    fn clone(&self) -> Response<'a, Req, Res> {
        self.shared.requests.get(self.index).readers().add();
        Response { ..*self }
    }
}

impl<Req, Res> Drop for Response<'_, Req, Res> {
    /// One reader out. If it was the last out of the finished request, the value is dropped
    /// and the index freed.
    fn drop(&mut self) {
        leave(self.shared, self.index);
    }
}

impl<Req, Res: fmt::Debug> fmt::Debug for Response<'_, Req, Res> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        fmt::Debug::fmt(&**self, f)
    }
}

impl<Req, Res: PartialEq> PartialEq for Response<'_, Req, Res> {
    fn eq(&self, other: &Response<'_, Req, Res>) -> bool {
        **self == **other
    }
}

impl<Req, Res: Eq> Eq for Response<'_, Req, Res> {}

/// The request's group is over, or it never had one: whoever decides that is done with it. One
/// `fetch_or` on the reader word, the only move that finishes a request. If nobody was
/// reading, the request is released here, its waker with it; otherwise its caller is woken in
/// place, by reference, and whoever is last out releases it, waker and all. The wake holds the
/// waker slot while the waker's `wake_by_ref` runs; see `UniqueWaker`.
///
/// By the scheduler, of every request it attaches; and by whoever ends a direct dispatch nobody
/// joined, of its one request. One finisher a request either way.
///
/// An acquire that waits still is told so in its grant word, which is all it reads, and has the
/// request to itself from then on.
pub(crate) fn finish<Req, Res>(shared: &Shared<Req, Res>, index: u16) {
    let node = shared.requests.get(index);
    if node.grant().bare() && node.grant().refuse(node.waker()) {
        probe!(WakeFinish);
        return;
    }
    if node.readers().finish().deserted() {
        release(shared, index);
    } else {
        probe!(WakeFinish);
        node.wake();
    }
}

/// One reader out of `index`, by the holder of one claim on it: one load if that settles it,
/// as it does for the last reader of a finished request, and one `fetch_sub` otherwise; see
/// [`AtomicReaders::leave_frees`](crate::readers::AtomicReaders::leave_frees). If it was the
/// last out of a finished request, this releases it.
#[inline]
pub(crate) fn leave<Req, Res>(shared: &Shared<Req, Res>, index: u16) {
    if shared.requests.get(index).readers().leave_frees() {
        release(shared, index);
    }
}

/// The last reader is out of a finished request, or the scheduler finished it with nobody
/// reading: drop the payload no runner took and the response no caller took, leave the leader's
/// cell if the request read it, take the waker out, and free the index, last; then drop the
/// waker, so a waker's drop that panics cannot keep the index. If that leave was the last out
/// of the leader, release the leader the same way. An empty cell costs a load, and the leave a
/// load if the request was its leader's last reader. All of it is on the request's record,
/// which the releaser has just read, so it moves no line.
///
/// The waker is taken out here so it is not kept past its request: a task that registered at
/// the index and went away is not held alive by the pool, and a request finished before its
/// first poll does not wake the task the index served before. One case keeps it: the finish's
/// wake still holding the slot, which it does for the length of the waker's `wake_by_ref`, when
/// the last reader, who saw the finish without waiting for the wake, gets here. The take then
/// leaves the waker, and the index's next claimer replaces it with its first registration, or
/// keeps it if it wakes the same task, and the next release takes it; until a claim comes, it
/// stays, one waker per index at most, as long as the pool.
///
/// Exactly once, whoever calls it. The reader word reads finished with nobody reading after
/// exactly one move, a [`leave`] that was the last out or a finish that found nobody, and only
/// that move's maker calls this; so each thing here is done once, with no flag to say by
/// whom. Nothing else touches the cells by then: the finish comes after the runner is done,
/// if there was one, and no reader is left.
///
/// A loop, not a call back through `leave`, so the stack is the same however long the chain
/// of leaders. The scheduler keeps a chain to one link, bar a race (see its `resolve_target`), but
/// nothing here leans on that. The leader is read before the index is freed, since a claim
/// resets it.
#[inline]
pub(crate) fn release<Req, Res>(shared: &Shared<Req, Res>, mut index: u16) {
    loop {
        let record = shared.requests.record(index);
        record.payload.clear();
        record.response.clear();
        let leader = record.node.leader();
        let last_out = leader != 0 && shared.requests.get(leader).readers().leave_frees();
        // SAFETY: the last claim is out, so nobody polls the index, and the next claimer's
        // registrations come after the release below, which its claim acquires.
        let waker = unsafe { record.node.take_waker() };
        shared.requests.release(index);
        drop(waker);
        if !last_out {
            return;
        }
        index = leader;
    }
}
