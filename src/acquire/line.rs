//! The line: the acquires that go next, in order, and a slot that goes along them from hand to hand
//! with no tick between.
//!
//! When several acquires wait, the scheduler orders them, and then gets out of the way. As a tick
//! ends with acquires at the front of the most urgent rank that waits, it writes them into the
//! [`Line`], in order, and opens it; and whoever gives a slot back hands it to the next in line
//! ([`hand_along`]), as it would to a sole waiter: the count and the slot's index stay taken, one
//! compare-and-swap claims the place, and the waiter's grant word says which slot.
//!
//! Where the line ends, the rank's own ring goes on. If everyone who waits at the rank is in line,
//! whoever is in the ring came after them, in the order they came; so the scheduler
//! [opens the ring](crate::queue::Queue) too, and when the line is used up a slot goes to whoever
//! is at the ring's front, by one compare-and-swap of its head. The more urgent rank's ring is
//! opened beside it, if nobody waits there, so that critical work pushed meanwhile has the next
//! slot. And so a pool of nothing but acquires of one weight is ordered by one tick, and then by
//! nobody, for as long as slots go from hand to hand.
//!
//! The order is the scheduler's. What is in line is the front of its rank's queue, so what came
//! later at that rank is behind it. Nothing else may be ahead: there is no line while an
//! exclusive job has the pool, or while background work has waited out its starvation timeout. What
//! comes later and is more urgent marks its rank as it is pushed, whether the scheduler is
//! awake to see it or not, and is looked for first. And whatever a slot cannot simply be handed to,
//! because it is not an acquire, or weighs something else, or the limit or the policy would not
//! let it through, stops the slot where it stands: that is [`Along::Ordered`], the slot goes back
//! to the pool, and the tick that brings decides.
//!
//! Who comes while the line stands is pushed, and finds its rank marked and no room. It moves
//! nothing and notifies nobody ([`rests_on_mark`]): the pool status, which every take and release
//! would move, is only read for as long as slots go from hand to hand.
//!
//! And when nobody is left, whoever gives the last slot back says so: it clears the marks by the
//! move that gives the slot back ([`give_back_unmarked`]), so the next to come takes a slot as if
//! nobody had ever waited, with no tick in between.
//!
//! A tick takes it all back. It closes the rings before it pops anything, and the line once it has
//! attached what it popped, so that slots go on along the line meanwhile; then it orders what is
//! left, and opens them again as it ends.
//!
//! Only under a driver, as for the sole waiter.
//!
//! [`rests_on_mark`]: super::queued::rests_on_mark

use core::sync::atomic::AtomicBool;

use super::{
    give_back::hand_slot,
    sole_waiter::SoleWaiter,
};
use crate::{
    pool::{
        Notifier,
        Shared,
    },
    profile::{
        Access,
        Priority,
    },
    queue::{
        Entry,
        ring,
    },
    status::{
        PoolStatus,
        queued_bit,
    },
    sync::{
        AtomicU16,
        AtomicU64,
        Ordering,
        fence,
    },
};

/// The most acquires a [`Line`] holds. Its two positions are bytes.
pub(crate) const LINE: usize = 128;

/// The acquires that go next, in order, for whoever gives a slot back to hand it to without the
/// scheduler; see [the line](self). One word, zero while the line is closed:
///
/// ```text
/// bits    field     meaning
///  0..8   next      the first place nobody has claimed
///  8..16  end       the places filled
/// 16..18  priority  the rank they all wait at
/// 18      goes on   the rank's ring is open, and goes on where the line ends
/// 19..64  opening   which opening of the line this is, from one
/// ```
///
/// The scheduler alone opens and closes it. The places and the weight are written while it is
/// closed, and published by the word. Whoever claims the place at `next` reads the place first
/// and then moves the word on by one compare-and-swap from the word it read: if that takes, the
/// line stood open, at that opening, the whole time between, so what it read is that opening's.
pub(crate) struct Line {
    pub(super) word: AtomicU64,
    /// What each of them weighs: a slot goes on with the weight it was taken with.
    weight: AtomicU16,
    /// Was the pool full when a take was last refused? A hint for the next to come, which looks
    /// before it moves the pool status while this is up; see `take::still_full`. Here because every
    /// take reads this line already, and it seldom moves.
    full: AtomicBool,
    /// The requests, in order.
    places: Box<[AtomicU16]>,
}

/// The front of an open [`Line`].
#[derive(Debug, Clone, Copy)]
pub(crate) struct Front {
    word: u64,
    pub(super) index: u16,
    weight: u16,
    /// Is this the place that, once claimed, leaves the line short enough to fill again?
    runs_low: bool,
}

impl Line {
    pub(super) const END: u32 = 8;
    const PRIORITY: u32 = 16;
    const GOES_ON: u32 = 18;
    const OPENING: u32 = 19;

    /// A closed line with room for `places`, and never more than [`LINE`].
    pub(crate) fn new(places: usize) -> Line {
        Line {
            word: AtomicU64::new(0),
            weight: AtomicU16::new(0),
            full: AtomicBool::new(false),
            places: (0..places.min(LINE)).map(|_| AtomicU16::new(0)).collect(),
        }
    }

    /// Was the pool full when somebody last found out? One load, of the line [`stands`](Line::stands)
    /// is on.
    #[inline(always)]
    pub(crate) fn was_full(&self) -> bool {
        self.full.load(core::sync::atomic::Ordering::Relaxed)
    }

    /// Say whether the pool is full. One store.
    pub(crate) fn set_full(&self, full: bool) {
        self.full.store(full, core::sync::atomic::Ordering::Relaxed);
    }

    /// How many it has room for.
    pub(crate) fn capacity(&self) -> usize {
        self.places.len()
    }

    /// Put `index` at `place`. By the scheduler, while the line is closed. One store.
    #[inline]
    pub(crate) fn put(&self, place: usize, index: u16) {
        self.places[place].store(index, Ordering::Relaxed);
    }

    /// Open the line on its first `end` places, for the `opening`th time. By the scheduler, once
    /// they are filled. Two stores.
    #[inline]
    pub(crate) fn open(
        &self,
        end: usize,
        priority: Priority,
        weight: u16,
        goes_on: bool,
        opening: u64,
    ) {
        debug_assert!(end > 0 && end <= self.places.len());
        self.weight.store(weight, Ordering::Relaxed);
        self.word.store(
            (end as u64) << Self::END
                | (priority.index() as u64) << Self::PRIORITY
                | u64::from(goes_on) << Self::GOES_ON
                | opening << Self::OPENING,
            Ordering::Release,
        );
    }

    /// Close the line: from here nobody claims from it. By the scheduler, which has everyone past
    /// the places claimed back. One swap. Returns how many were claimed, whose requests are
    /// their claimers' to see through.
    #[inline]
    pub(crate) fn close(&self) -> usize {
        (self.word.swap(0, Ordering::AcqRel) & 0xff) as usize
    }

    /// How many have been claimed so far. By the scheduler, of the line it has open. One load.
    #[inline]
    pub(crate) fn claimed(&self) -> usize {
        (self.word.load(Ordering::Acquire) & 0xff) as usize
    }

    /// Does the line stand: are slots given back handed along, by whoever gives them back? One load,
    /// of a word only the scheduler and whoever is in line move, which is all that a give-back
    /// or a take beside a closed line makes.
    #[inline(always)]
    pub(crate) fn stands(&self) -> bool {
        self.word.load(Ordering::Acquire) != 0
    }

    /// The word, if everyone in line has been claimed, or nobody was in it. One load.
    #[inline]
    pub(super) fn used_up(&self) -> Option<u64> {
        let word = self.word.load(Ordering::Acquire);
        (word & 0xff >= word >> Self::END & 0xff).then_some(word)
    }

    /// Who is next, if the line stands at `priority` and is not used up. Three loads.
    #[inline]
    pub(super) fn front(&self, priority: Priority) -> Option<Front> {
        let word = self.word.load(Ordering::Acquire);
        let (next, end) = (word & 0xff, word >> Self::END & 0xff);
        let stands = (word >> Self::PRIORITY) as usize & 0b11 == priority.index();
        (stands && next < end).then(|| Front {
            word,
            index: self.places[next as usize].load(Ordering::Relaxed),
            weight: self.weight.load(Ordering::Relaxed),
            // With a quarter of it left, and so while slots still go from hand to hand: filled
            // only once a slot had come back to nobody, it would leave slots idle for as long
            // as the scheduler takes to wake. A short line, as the last of it is claimed: the
            // tick that brings finds more to put in one, or clears the rank's mark. One that the
            // ring goes on from is not filled at all.
            runs_low: word >> Self::GOES_ON & 1 == 0 && end - next - 1 == end / 4,
        })
    }

    /// Claim `front`, if it is still next. One compare-and-swap. The request is the claimer's
    /// alone to grant or to finish if it takes.
    #[inline]
    pub(super) fn claim(&self, front: Front) -> bool {
        self.word
            .compare_exchange(
                front.word,
                front.word + 1,
                Ordering::AcqRel,
                Ordering::Relaxed,
            )
            .is_ok()
    }
}

/// What became of a slot that was to be [handed along](hand_along).
pub(super) enum Offered {
    /// It is somebody's, with its count and its weight: nothing was released and nothing taken.
    Handed,
    /// Nobody waited, and it is back in the pool, which was this, but for marks that stood for
    /// nobody and are cleared.
    Back(PoolStatus),
    /// It is still the giver's, to give back the ordinary way.
    Kept,
}

/// Hand a slot that is being given back to whoever is next, in [the line](self) or in
/// the open ring behind it, if the scheduler would grant it that slot. Whoever is next and has
/// given up is finished here, and the slot offered to the one behind. Whoever leaves a line
/// short that no ring goes on from notifies the scheduler, which fills it again; and whoever finds
/// that nobody waits any more clears the marks.
#[inline(never)]
pub(super) fn hand_along<Req, Res>(shared: &Shared<Req, Res>, slot: u16, weight: u16) -> Offered {
    let mut runs_low = false;
    let offered = loop {
        match look_along(shared, weight) {
            Along::Next(next) => {
                runs_low |= next.runs_low;
                if hand_slot(shared, next.index, slot) {
                    break Offered::Handed;
                }
            }
            Along::Nobody { pool, line } => {
                break give_back_unmarked(shared, slot, weight, pool, line);
            }
            Along::Ordered => break Offered::Kept,
        }
    };
    if runs_low {
        shared.notify_as(Notifier::RunsOn);
    }
    offered
}

/// What [`look_along`] finds.
enum Along {
    /// Claimed, and the caller's alone to resolve.
    Next(Next),
    /// Ranks are marked in `pool`, and nobody waits at them: neither with the scheduler, nor in
    /// line, whose word is `line`, nor in their rings.
    Nobody { pool: PoolStatus, line: u64 },
    /// Who goes next is the scheduler's to say.
    Ordered,
}

/// Whom [`look_along`] claimed.
struct Next {
    index: u16,
    /// The line is short now, and the scheduler is to fill it.
    runs_low: bool,
}

/// [`hand_along`]'s decision and its claim. One load of the pool says which ranks are marked, and
/// the most urgent of them goes first: the line, if it stands at that rank; then whoever waits
/// as the sole waiter; then the rank's ring, if the scheduler has opened it. That is the order
/// they came in. The scheduler opens a ring only while it holds nobody of that rank who is not in
/// line; and nobody comes to wait as the sole waiter beside a mark, nor does the line stand past
/// the moment its rank's mark is cleared, but used up.
///
/// The scheduler's to say, if a marked rank's ring is closed; or if whoever is next is not an
/// acquire of this very weight, or not to be admitted once this slot is counted back, under
/// the limit the scheduler last published. Then the slot goes back to the pool, and the marks see
/// to it that the scheduler is notified.
///
/// The ring is looked at first, and claimed last: a claim that takes says that the ring stood
/// open from the one to the other, and while it does nobody joins the line; and whoever is
/// found at the front of a ring was pushed after the sole waiter that is looked for then.
#[inline]
fn look_along<Req, Res>(shared: &Shared<Req, Res>, weight: u16) -> Along {
    'look: loop {
        let pool = shared.status.load();
        if pool.exclusive().is_active() {
            return Along::Ordered;
        }
        for priority in [Priority::Critical, Priority::Interactive] {
            let marked = pool.queued() & queued_bit(priority) != 0;
            let admitted = || {
                pool.released(weight)
                    .admits(priority, shared.published.limit(priority))
            };
            let ring = shared.queue.ring(priority);
            let behind = if marked {
                ring.front()
            } else {
                ring::Front::Empty
            };
            if marked && let Some(front) = shared.line.front(priority) {
                if front.weight != weight || !admitted() {
                    return Along::Ordered;
                }
                if shared.line.claim(front) {
                    return Along::Next(Next {
                        index: front.index,
                        runs_low: front.runs_low,
                    });
                }
                // Somebody else took that place, or the scheduler closed the line.
                continue 'look;
            }
            let waiter = shared.sole_waiter.waiter();
            if waiter != 0 {
                let (index, rank, wants) = SoleWaiter::read(waiter);
                if rank == priority {
                    if wants != weight || !admitted() {
                        return Along::Ordered;
                    }
                    if shared.sole_waiter.claim(waiter) {
                        return Along::Next(Next {
                            index,
                            runs_low: false,
                        });
                    }
                    continue 'look;
                }
            }
            match behind {
                ring::Front::Closed => return Along::Ordered,
                ring::Front::Empty => {}
                ring::Front::At(at) => {
                    let entry = Entry::from_bits(at.value);
                    if !takes_a_slot(shared, entry, weight) || !admitted() {
                        return Along::Ordered;
                    }
                    if ring.claim(at) {
                        return Along::Next(Next {
                            index: entry.index,
                            runs_low: false,
                        });
                    }
                    continue 'look;
                }
            }
        }
        let theirs = queued_bit(Priority::Critical) | queued_bit(Priority::Interactive);
        return match shared.line.used_up() {
            Some(line) if line != 0 && pool.queued() & !theirs == 0 => Along::Nobody { pool, line },
            _ => Along::Ordered,
        };
    }
}

/// Nobody waits at the ranks marked in `pool`, as [`look_along`] found: give the slot back and
/// clear the marks, by one move, so that the next to come takes a slot as if nobody ever had
/// waited, and no tick is made to say so. If the pool has moved since, the slot goes back the
/// ordinary way, and the marks stay.
///
/// Somebody may have been pushed meanwhile who rests on a mark ([`rests_on_mark`]), or the scheduler
/// may have begun to tick, and count on one. So this looks again, past a fence. Whoever was pushed
/// has one between its push and its look at the pool, and the scheduler one between its closing of
/// the rings and its look at the marks: of two such fences one comes first, and either this finds
/// the push, or the ring closed, or the other finds the mark gone. What this finds, it puts
/// right: the marks go back, and the scheduler is notified.
///
/// [`rests_on_mark`]: super::queued::rests_on_mark
fn give_back_unmarked<Req, Res>(
    shared: &Shared<Req, Res>,
    slot: u16,
    weight: u16,
    pool: PoolStatus,
    line: u64,
) -> Offered {
    shared.slots.release_home(slot);
    if !shared.status.release_unmarked(pool, weight) {
        return Offered::Back(shared.status.release(weight));
    }
    if !still_nobody(&shared.line, line, pool.queued(), |priority| {
        shared.queue.ring(priority).front()
    }) {
        shared.status.queue(pool.queued());
        shared.notify_as(Notifier::RunsOn);
    }
    Offered::Back(pool.with_queued(0))
}

/// [`give_back_unmarked`]'s second look: does the line stand as it did, used up, and is there
/// nobody in the open rings of the ranks `marks` says?
#[inline]
pub(super) fn still_nobody(
    line: &Line,
    word: u64,
    marks: u8,
    front: impl Fn(Priority) -> ring::Front,
) -> bool {
    fence(Ordering::SeqCst);
    line.word.load(Ordering::Acquire) == word
        && [Priority::Critical, Priority::Interactive]
            .into_iter()
            .all(|priority| {
                marks & queued_bit(priority) == 0 || front(priority) == ring::Front::Empty
            })
}

/// Is the request `entry` names an acquire that a slot taken with `weight` will do for, as it
/// is: one that shares the pool, and that the policy takes? Of the entry at the front of an
/// open ring, whose request stands for as long as nobody claims it. If somebody has, what this
/// reads may be another's, and the claim that follows fails.
#[inline]
fn takes_a_slot<Req, Res>(shared: &Shared<Req, Res>, entry: Entry, weight: u16) -> bool {
    let node = shared.requests.get(entry.index);
    let profile = node.word().load().profile();
    node.grant().bare()
        && node.generation() == entry.generation
        && node.weight() == weight
        && !matches!(profile.access(), Access::Exclusive)
        && shared.published.accepts(profile)
}
