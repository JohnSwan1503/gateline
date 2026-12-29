//! What every party holds a reference to: the pool's words, slabs and queues, and the moves on them
//! that callers, runners and the scheduler all make.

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

use super::{
    error::Error,
    finish::{
        DIRECT,
        LEADER_LOST,
        LED,
    },
};
use crate::{
    acquire,
    acquire::PublishedPolicy,
    cache_padded::CachePadded,
    flights::Flights,
    group::AtomicGroup,
    metrics::Metrics,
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
    scheduler::{
        Core,
        Dispatch,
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
    ///
    /// [`sent_with`]: super::finish::sent_with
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
    pub(super) wake: OnceLock<Box<dyn Fn(Notifier) + Send + Sync>>,
    /// A driver's dispatch, for a thread that submits to call itself; see
    /// [`Pool::on_direct`].
    ///
    /// [`Pool::on_direct`]: crate::Pool::on_direct
    pub(super) direct: OnceLock<Box<dyn Fn(Dispatch) + Send + Sync>>,
    /// The clock the driver ticks by, once it has handed it over; see [`Pool::hand_clock`].
    ///
    /// [`Pool::hand_clock`]: crate::Pool::hand_clock
    pub(crate) clock: OnceLock<fn() -> Instant>,
    /// What the scheduler left as it went, once the pool is closed; see [`Shared::bury`].
    /// Empty, and never locked, while there is a scheduler.
    pub(super) tomb: Mutex<Option<Box<Core<Req, Res>>>>,
}

/// In [`Shared::shed_floor`], above a priority's bits: the pool is closed, and sheds work of
/// every priority, critical work too; see [`Shared::close`].
pub(super) const CLOSED: u8 = 1 << 7;

/// What a submission asked for, less its payload, which is in its cell by the time the
/// request is pushed.
#[derive(Debug, Clone, Copy)]
pub(crate) struct RequestMeta {
    pub(super) profile: Profile,
    pub(super) key: u64,
    pub(super) max_batch_size: u16,
    pub(super) max_batch_weight: u16,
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
    /// [line](acquire::Line) stands at a rank below, mark this one, so that no slot goes along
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
    ///
    /// [`Pool::on_notify`]: crate::Pool::on_notify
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
