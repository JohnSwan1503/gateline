//! The keys in flight in groups no scheduler formed.
//!
//! A caller that [enters](crate::Pool::enter) for a key leads that key's *flight* itself when
//! it can: it writes its request into the key's slot here, takes a slot of the pool as an
//! acquire does, and runs the work, with no group, no tick and no wake. A caller that finds a
//! flight for its key in the slot joins it there, by one compare-and-swap, and the leader
//! responds to it and wakes it as the flight ends. The scheduler's own table of open groups is its
//! alone, so what both sides need to know is kept here: two words for each of a fixed number
//! of slots, a key's slot picked by a hash of the key.
//!
//! ```text
//! bits    field      moves
//!  0..16  leader    the request leading the flight kept here, or zero; set by a
//!                   compare-and-swap from a word of zero, its caller's, or from the
//!                   scheduler's one reservation by the scheduler; cleared with the list as
//!                   the flight ends, by one fetch_and
//! 16..32  top       the request that joined the flight last, or zero; each joiner links
//!                   itself to the one before through its node, and swaps itself in
//! 32..48  reserved  how many keys that hash here the scheduler holds groups of its own
//!                   open for; fetch_add, fetch_sub
//! 48..50  waits     the priority the flight waits at, as its place in `Priority::ALL`,
//!                   while its leader waits for a slot of the pool, or zero; fetch_or by a
//!                   leader that found no room, or set with a leader the scheduler gives
//!                   the slot to; moved up by the scheduler, from a word it knows, for a
//!                   more urgent request it joins; cleared by whoever hands the leader its
//!                   slot, one fetch_and
//! 50..64  tag       fourteen more bits of the leader's key's hash, set with the leader
//! ```
//!
//! The second word is when the flight left, by the pool's clock, for the policy's coalesce
//! window. It reads [`CLOSED`] from the moment a flight's end begins until the next flight
//! in the slot has left: until its leader has its slot of the pool, at once or after a wait.
//!
//! ## Who may do what
//!
//! A caller leads only from a word of zero: no flight there, and nothing of the scheduler's.
//! A caller joins only a word that names a leader, carries its own key's tag, and has
//! nothing reserved: by a compare-and-swap from the word it read, so it is on the list exactly if
//! the flight had not ended, and nothing had been reserved, between its read and its swap. The
//! tag only saves a caller a wait on another key's flight: keys are compared whole by
//! whoever serves the list, before a request is given a response.
//!
//! Whether a caller may join is the policy's to say, and it is said of the word the caller
//! swaps from. A flight that waits says so there, with the priority it waits at, so a caller
//! that may join only a flight no less urgent than itself has judged the very flight its
//! swap puts it on: a request index led another flight a moment ago, perhaps, and the words
//! of the two differ if their priorities do. A flight that has left is judged by the second
//! word, read between the look and the swap. That read may be of an earlier flight whose
//! word was the same, bit for bit; it left no later than the one joined, so a caller in
//! time for it is in time for this one.
//!
//! Whoever ends the flight closes the list in the one instruction that frees the slot: a
//! `fetch_and` that clears the leader, the list and the tag, and returns them. Every request
//! on the list it returns is that party's to finish, and nothing joins after. So a flight is
//! always ended by its leader, or for it by the scheduler if it never got a slot, and a reservation
//! never changes that.
//!
//! The scheduler reserves a key's slot, one `fetch_add`, before it leads a group of its own for
//! a key it has no group open for. From then on no caller leads or joins there, and the word
//! that returns shows the flight in the air at that instant, if any: the scheduler joins a
//! request to it on the caller's behalf, as the caller would have, or leads a group of its
//! own beside it. With its reservation the only thing in the word, it may give the slot to a
//! request it is attaching, which then leads the flight kept there and waits for its slot, so
//! a key that came to the scheduler goes back to its callers with the next flight.
//!
//! ## An open batch
//!
//! A slot with no flight in it has its leader's field at zero, and the scheduler, which reserves
//! the key of every group it has open, may say more there of one such group: a batch it
//! lets linger. The field of the latest joiner then counts the places the batch has
//! left, in its low byte, with the batch's cap in its high byte; the field of the priority a
//! flight waits at says the batch's; and the tag is its key's.
//!
//! A tick could do nothing for a request that joins such a batch but attach it. So the request,
//! pushed for the scheduler as ever, takes a place by one compare-and-swap and does not notify the
//! scheduler; whoever takes the last place does, since a full batch leaves. The scheduler takes
//! the word back at the start of every tick, by the one `fetch_and` that ends a flight, before it
//! looks at its rings, and says it again as it leaves the batch to linger. A request that took its
//! place before that pushed before it did, so it is in the ring by then; one that comes after
//! finds no place, and notifies the scheduler.
//!
//! No flight begins in such a slot: the word is not zero, and not the one reservation a slot is
//! given away from. And no flight is there when the scheduler says a batch is open: it says
//! so from a word that holds nothing but reservations.
//!
//! ## The moves
//!
//! Every move on the word is one instruction: a compare-and-swap from a word already known,
//! a `fetch_add`, a `fetch_sub` or a `fetch_and`. A first look is itself a compare-and-swap
//! that fails, the claim's, or one of zero for zero for a request that may not lead. There is
//! no load ahead of a write, since loom orders what it explores by the last access to a word
//! and would not see such a write race.

#[cfg(all(test, loom))]
mod loom_tests;
#[cfg(all(test, not(loom)))]
mod tests;

use crate::sync::{
    AtomicU64,
    Ordering,
};

/// The leader's bits.
const LEADER: u64 = 0xFFFF;
/// Where the latest joiner's bits begin.
const TOP_SHIFT: u32 = 16;
const TOP: u64 = 0xFFFF << TOP_SHIFT;
/// Where the scheduler's count of keys reserved begins.
const RESERVED_SHIFT: u32 = 32;
/// One key reserved by the scheduler.
const RESERVED: u64 = 1 << RESERVED_SHIFT;
const RESERVED_FIELD: u64 = 0xFFFF << RESERVED_SHIFT;
/// Where the priority a waiting leader waits at begins.
const WAITS_SHIFT: u32 = 48;
const WAITS: u64 = 0b11 << WAITS_SHIFT;
/// Where the key's tag begins.
const TAG_SHIFT: u32 = 50;
/// How many bits of a key's hash the tag is.
const TAG_BITS: u32 = u64::BITS - TAG_SHIFT;
/// 2^64 over the golden ratio, as the scheduler's own table hashes.
const GOLDEN: u64 = 0x9E37_79B9_7F4A_7C15;

/// When a flight left, from the moment its end begins until the next flight in the slot has
/// left: no moment to join by, any more or yet.
pub(crate) const CLOSED: u64 = u64::MAX;

/// A slot's word as some party found it, with the tag of the key it was found for.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct FlightView {
    word: u64,
    tag: u64,
}

impl FlightView {
    /// Nothing there at all: no flight, and nothing of the scheduler's.
    #[inline]
    pub(crate) fn free(self) -> bool {
        self.word == 0
    }

    /// The request leading the flight there, or zero.
    #[inline]
    pub(crate) fn leader(self) -> u16 {
        (self.word & LEADER) as u16
    }

    /// The request that joined it last, or zero.
    #[inline]
    pub(crate) fn top(self) -> u16 {
        ((self.word & TOP) >> TOP_SHIFT) as u16
    }

    /// How many keys the scheduler reserves there.
    #[inline]
    pub(crate) fn reserved(self) -> u16 {
        ((self.word & RESERVED_FIELD) >> RESERVED_SHIFT) as u16
    }

    /// The priority the flight's leader waits for a slot of the pool at, as its place in
    /// `Priority::ALL`, or zero: the flight has left, or its leader has yet to learn whether
    /// it must wait, which the moment in the slot tells apart.
    #[inline]
    pub(crate) fn waits(self) -> u8 {
        ((self.word & WAITS) >> WAITS_SHIFT) as u8
    }

    /// Is a flight there whose key has this key's tag?
    #[inline]
    pub(crate) fn has_flight(self) -> bool {
        self.word & LEADER != 0 && self.word >> TAG_SHIFT == self.tag
    }

    /// May a caller join the flight there: one with this key's tag, and nothing reserved?
    #[inline]
    pub(crate) fn open(self) -> bool {
        self.has_flight() && self.word & RESERVED_FIELD == 0
    }

    /// Is a batch for this key open there, with a place left?
    #[inline]
    pub(crate) fn batch_open(self) -> bool {
        self.word & LEADER == 0 && self.batch_room() != 0 && self.word >> TAG_SHIFT == self.tag
    }

    /// The places an open batch has left, or [`PLENTY`] for one that takes whoever comes.
    #[inline]
    fn batch_room(self) -> u8 {
        (self.word >> TOP_SHIFT) as u8
    }

    /// The most an open batch carries: no request that asks for fewer may join it by
    /// the word, since the scheduler would have to say the places again.
    #[inline]
    fn batch_cap(self) -> u16 {
        match (self.word >> CAP_SHIFT) as u8 {
            PLENTY => u16::MAX,
            cap => u16::from(cap),
        }
    }

    /// This word once `joiner` has joined the flight it shows: what [`Flights::join`]
    /// leaves there.
    #[inline]
    pub(crate) fn joined(self, joiner: u16) -> FlightView {
        FlightView {
            word: (self.word & !TOP) | u64::from(joiner) << TOP_SHIFT,
            tag: self.tag,
        }
    }
}

/// Where an open batch's cap begins: the high byte of the latest joiner's field.
const CAP_SHIFT: u32 = TOP_SHIFT + 8;
/// A batch with no cap, as its cap and as its places, which then never run out.
const PLENTY: u8 = u8::MAX;
/// How often a request tries for a place while others take theirs.
const TRIES: usize = 4;

/// How a request fared at the open batch for its key.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum BatchJoin {
    /// It has a place, and others are left: nobody need notify the scheduler for it.
    Joined,
    /// It has the last place: the batch is full, and leaves when the scheduler hears.
    Last,
    /// No batch is open for its key, or not one it may join by the word.
    No,
}

/// What a request may do about a flight it found for its key, by the policy.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Admits {
    /// Join it: swap itself onto its list, from the word this was said of.
    Join,
    /// Look at the slot again: the flight is between its leader's claim and its leaving, or
    /// at its end, a few instructions either way.
    Look,
    /// Not this request's to join: the scheduler attaches it.
    No,
}

/// A slot its leader has just claimed, for the leader to say when the flight left without
/// finding the slot again.
pub(crate) struct Claimed<'a>(&'a KeySlot);

impl Claimed<'_> {
    /// The flight left at `nanos`, says its leader, which has its slot of the pool. One
    /// store; see [`Flights::stamp`].
    #[inline]
    pub(crate) fn stamp(self, nanos: u64) {
        self.0.since.store(nanos, Ordering::Release);
    }
}

impl core::fmt::Debug for Claimed<'_> {
    fn fmt(&self, f: &mut core::fmt::Formatter<'_>) -> core::fmt::Result {
        f.debug_struct("Claimed").finish_non_exhaustive()
    }
}

/// One slot: its word, and when the flight in it left.
struct KeySlot {
    word: AtomicU64,
    since: AtomicU64,
}

/// The slots, a power of two of them.
pub(crate) struct Flights {
    slots: Box<[KeySlot]>,
    /// How far to shift a hash right to leave an index into `slots`.
    shift: u32,
}

impl Flights {
    /// Slots for a pool of `requests` requests: four times as many, rounded up to a power of
    /// two, so two keys in flight seldom share one.
    pub(crate) fn for_requests(requests: u16) -> Flights {
        let len = (4 * usize::from(requests)).next_power_of_two().max(4);
        Flights {
            slots: (0..len)
                .map(|_| KeySlot {
                    word: AtomicU64::new(0),
                    since: AtomicU64::new(CLOSED),
                })
                .collect(),
            shift: u64::BITS - len.trailing_zeros(),
        }
    }

    /// `key`'s slot, and its tag: the bits of its hash below those that pick the slot.
    #[inline]
    fn slot(&self, key: u64) -> (&KeySlot, u64) {
        let hash = key.wrapping_mul(GOLDEN);
        let tag = (hash >> (self.shift - TAG_BITS)) & ((1 << TAG_BITS) - 1);
        (&self.slots[(hash >> self.shift) as usize], tag)
    }

    /// Lead the flight in `key`'s slot, as `leader`. One compare-and-swap, from a word of
    /// zero. `Ok` is the slot, for the leader to stamp. `Err` is the word that stood there
    /// instead: a flight, for this key or another, or something of the scheduler's.
    #[inline]
    pub(crate) fn claim(&self, key: u64, leader: u16) -> Result<Claimed<'_>, FlightView> {
        let (slot, tag) = self.slot(key);
        slot.word
            .compare_exchange(
                0,
                u64::from(leader) | tag << TAG_SHIFT,
                Ordering::AcqRel,
                Ordering::Acquire,
            )
            .map(|_| Claimed(slot))
            .map_err(|word| FlightView { word, tag })
    }

    /// The word in `key`'s slot, for a request that may not lead: a compare-and-swap of
    /// zero for zero, so that no party's look is a load ahead of its own write.
    #[inline]
    pub(crate) fn look(&self, key: u64) -> FlightView {
        let (slot, tag) = self.slot(key);
        let word = match slot
            .word
            .compare_exchange(0, 0, Ordering::AcqRel, Ordering::Acquire)
        {
            Ok(word) | Err(word) => word,
        };
        FlightView { word, tag }
    }

    /// The word in `key`'s slot, by a move that changes nothing: one `fetch_or` of no bits.
    /// Unlike a [`look`](Flights::look), which is a load when the slot is not empty, it has
    /// a place among the word's moves: every move before it is in the word it returns, and
    /// whoever moves the word after it has acquired, with that move, whatever the looker
    /// wrote before it looked. For a leader that has written itself where the scheduler
    /// looks only after it has [moved the flight up](Flights::raise): one of the two sees
    /// the other.
    #[inline]
    pub(crate) fn look_after(&self, key: u64) -> FlightView {
        let (slot, tag) = self.slot(key);
        FlightView {
            word: slot.word.fetch_or(0, Ordering::AcqRel),
            tag,
        }
    }

    /// Join the flight `seen` shows in `key`'s slot, as `joiner`, whose link already names
    /// [`seen.top()`](FlightView::top). One compare-and-swap from that word. `Err` is the word
    /// that stood there instead, and the request is on no list.
    #[inline]
    pub(crate) fn join(&self, key: u64, seen: FlightView, joiner: u16) -> Result<(), FlightView> {
        let (slot, tag) = self.slot(key);
        slot.word
            .compare_exchange(
                seen.word,
                seen.joined(joiner).word,
                Ordering::AcqRel,
                Ordering::Acquire,
            )
            .map(drop)
            .map_err(|word| FlightView { word, tag })
    }

    /// The flight `seen` shows in `key`'s slot, which waits, waits from here at the priority
    /// whose place is `rank`, a higher one: says the scheduler, which reserves the key and has
    /// joined a request that urgent to the flight. One compare-and-swap from that word, so
    /// it takes only on a flight that waited all the while. `false` if the word moved on:
    /// the flight left or ended at that instant, and has nothing to move up.
    ///
    /// The word is where the flight's priority is kept because every party reads it there. A
    /// caller joins by it; the scheduler queues the leader's group by it, when the leader comes
    /// for one; and a leader that waits where no tick finds it looks at it once it is there
    /// ([`look_after`](Flights::look_after)), and notifies the scheduler if it was moved up
    /// meanwhile.
    #[inline]
    pub(crate) fn raise(&self, key: u64, seen: FlightView, rank: u8) -> bool {
        debug_assert!(
            seen.waits() != 0 && seen.waits() < rank && rank <= 3,
            "up, for a flight that waits"
        );
        let (slot, _) = self.slot(key);
        let raised = (seen.word & !WAITS) | u64::from(rank) << WAITS_SHIFT;
        slot.word
            .compare_exchange(seen.word, raised, Ordering::AcqRel, Ordering::Acquire)
            .is_ok()
    }

    /// May a request whose priority has the place `rank` in `Priority::ALL` join the flight
    /// `seen` shows in `key`'s slot, which is [open](FlightView::open) to it? What a caller asks
    /// between its look and its swap from that word, and the answer is good for the flight
    /// the swap puts it on; see the module's words on who may do what.
    ///
    /// A flight that waits for its slot of the pool takes whoever is no more urgent than it
    /// waits at, whenever they come: its place in the scheduler's queue is theirs too, and
    /// a more urgent request must move it up, which is the scheduler's to do. A flight that
    /// has left takes a request while `in_time` says so of the moment it left, which is the
    /// policy's coalesce window for the request, by a clock the caller reads if it is asked.
    #[inline]
    pub(crate) fn admits(
        &self,
        key: u64,
        seen: FlightView,
        rank: u8,
        in_time: impl FnOnce(u64) -> bool,
    ) -> Admits {
        debug_assert!(seen.open(), "asked of a flight a caller may join");
        match seen.waits() {
            0 => match self.since(key) {
                CLOSED => Admits::Look,
                left if in_time(left) => Admits::Join,
                _ => Admits::No,
            },
            waits if rank <= waits => Admits::Join,
            _ => Admits::No,
        }
    }

    /// The flight in `key`'s slot is over, says whoever ends it: its leader, or the
    /// scheduler for a leader that never got a slot. Its moment is closed first, then one
    /// `fetch_and` frees the slot of all but the scheduler's reservations. Returns the request that
    /// joined last, the head of the list of those the caller must now finish, or zero.
    #[inline]
    pub(crate) fn end(&self, key: u64) -> u16 {
        let (slot, _) = self.slot(key);
        slot.since.store(CLOSED, Ordering::Release);
        let prior = slot.word.fetch_and(RESERVED_FIELD, Ordering::AcqRel);
        debug_assert!(prior & LEADER != 0, "ended a flight nobody led");
        ((prior & TOP) >> TOP_SHIFT) as u16
    }

    /// The flight in `key`'s slot is lost, says its leader, which went away before
    /// finishing: if anyone has joined it is the scheduler's to lead again or to end. One
    /// `fetch_add` reserves the key in the scheduler's name, and then one `fetch_and` frees the
    /// slot of the flight, in that order, so that no caller leads a flight there in between.
    /// Returns the head of the list, or zero. The moment the flight left stays in the slot,
    /// for the scheduler to read, and the reservation stays too: whoever called gives both up
    /// ([`stamp`](Flights::stamp) with [`CLOSED`], and [`unreserve`](Flights::unreserve)) if
    /// nobody had joined, and otherwise the scheduler does as it takes the flight on.
    #[inline]
    pub(crate) fn lose(&self, key: u64) -> u16 {
        let (slot, _) = self.slot(key);
        slot.word.fetch_add(RESERVED, Ordering::AcqRel);
        let prior = slot.word.fetch_and(RESERVED_FIELD, Ordering::AcqRel);
        debug_assert!(prior & LEADER != 0, "lost a flight nobody led");
        ((prior & TOP) >> TOP_SHIFT) as u16
    }

    /// When the flight in `key`'s slot left, in nanoseconds since the pool began, or
    /// [`CLOSED`]. One load. For a word that shows a flight that does not wait, read after
    /// that word and before a compare-and-swap from it: if the swap takes, the moment is
    /// that flight's, or that of an earlier one whose word was the same, which left no later.
    #[inline]
    pub(crate) fn since(&self, key: u64) -> u64 {
        self.slot(key).0.since.load(Ordering::Acquire)
    }

    /// The flight in `key`'s slot left at `nanos`, says its leader, which claimed the slot
    /// and has its slot of the pool; or its moment is [`CLOSED`], says whoever gives up a
    /// flight that was lost. One store.
    #[inline]
    pub(crate) fn stamp(&self, key: u64, nanos: u64) {
        self.slot(key).0.since.store(nanos, Ordering::Release);
    }

    /// The leader of the flight in `key`'s slot found no slot of the pool, it says, and
    /// waits for one at the priority whose place in `Priority::ALL` is `rank`, which is not
    /// the first. One `fetch_or`. From here a caller joins the flight by that priority, and
    /// not by a moment: the slot's still reads [`CLOSED`].
    #[inline]
    pub(crate) fn wait(&self, key: u64, rank: u8) {
        debug_assert!(
            (1..=3).contains(&rank),
            "a rank a waiting flight's word can say"
        );
        let prior = self
            .slot(key)
            .0
            .word
            .fetch_or(u64::from(rank) << WAITS_SHIFT, Ordering::AcqRel);
        debug_assert!(
            prior & LEADER != 0 && prior & WAITS == 0,
            "a flight that waits is one that has a leader, and waits once"
        );
    }

    /// The flight in `key`'s slot, whose leader waited, leaves at `nanos`, says the
    /// scheduler, which hands the leader its slot of the pool next. The moment first, one
    /// store, then one `fetch_and` that takes the wait out of the word: a caller that finds
    /// the flight no longer waits finds its moment there.
    #[inline]
    pub(crate) fn start(&self, key: u64, nanos: u64) {
        let (slot, _) = self.slot(key);
        slot.since.store(nanos, Ordering::Release);
        let prior = slot.word.fetch_and(!WAITS, Ordering::AcqRel);
        debug_assert!(
            prior & LEADER != 0 && prior & WAITS != 0,
            "only a flight that waits leaves this way"
        );
    }

    /// The scheduler reserves `key`: it has, or is about to have, a group of its own open for
    /// it. One `fetch_add`. Returns the word as the reservation left it: its flight, if one is
    /// there, stands until its end, and no caller joins it or leads there from here.
    #[inline]
    pub(crate) fn reserve(&self, key: u64) -> FlightView {
        let (slot, tag) = self.slot(key);
        let word = slot.word.fetch_add(RESERVED, Ordering::AcqRel) + RESERVED;
        FlightView { word, tag }
    }

    /// The scheduler reserves `key` no longer. One `fetch_sub`.
    #[inline]
    pub(crate) fn unreserve(&self, key: u64) {
        let prior = self.slot(key).0.word.fetch_sub(RESERVED, Ordering::AcqRel);
        debug_assert!(
            prior & RESERVED_FIELD != 0,
            "let go of a key nobody reserved"
        );
    }

    /// The scheduler, whose one reservation is all `key`'s slot has, gives the slot to `leader`, a
    /// request it is attaching: that request leads the flight kept there, which waits at the
    /// priority whose place is `rank` ([`wait`](Flights::wait)), and the reservation is gone, in
    /// one compare-and-swap. `false` if anything else is there, with nothing changed.
    #[inline]
    pub(crate) fn yield_to(&self, key: u64, leader: u16, rank: u8) -> bool {
        debug_assert!(
            (1..=3).contains(&rank),
            "a rank a waiting flight's word can say"
        );
        let (slot, tag) = self.slot(key);
        slot.word
            .compare_exchange(
                RESERVED,
                u64::from(leader) | u64::from(rank) << WAITS_SHIFT | tag << TAG_SHIFT,
                Ordering::AcqRel,
                Ordering::Acquire,
            )
            .is_ok()
    }

    /// A batch for `key` is open, says the scheduler, which reserves the key for the group it
    /// lets linger: one that waits at the priority whose place is `rank`, carries at
    /// most `cap`, and has `room` of those left. One compare-and-swap, from a word with
    /// nothing in it but reservations. `false`, with nothing changed, if a flight for another key
    /// is in the slot, or the batch is one the word cannot say: capped past a byte.
    #[inline]
    pub(crate) fn open_batch(&self, key: u64, rank: u8, cap: u16, room: u16) -> bool {
        let said = match cap {
            u16::MAX => Some((PLENTY, PLENTY)),
            cap if cap < u16::from(PLENTY) && (1..=cap).contains(&room) => {
                Some((cap as u8, room as u8))
            }
            _ => None,
        };
        let Some((cap, room)) = said else {
            return false;
        };
        let (slot, tag) = self.slot(key);
        let seen = self.look(key);
        if seen.word & !RESERVED_FIELD != 0 || seen.reserved() == 0 {
            return false;
        }
        let opened = seen.word
            | u64::from(room) << TOP_SHIFT
            | u64::from(cap) << CAP_SHIFT
            | u64::from(rank) << WAITS_SHIFT
            | tag << TAG_SHIFT;
        slot.word
            .compare_exchange(seen.word, opened, Ordering::AcqRel, Ordering::Acquire)
            .is_ok()
    }

    /// The batch for `key` is open no longer, says the scheduler, which said it was. One
    /// `fetch_and`, which leaves the reservations. Whoever took a place before it pushed its
    /// request before that, and whoever comes after it finds no place.
    #[inline]
    pub(crate) fn close_batch(&self, key: u64) {
        let prior = self
            .slot(key)
            .0
            .word
            .fetch_and(RESERVED_FIELD, Ordering::AcqRel);
        debug_assert!(
            prior & LEADER == 0 && prior & RESERVED_FIELD != 0,
            "a batch is open in a slot the scheduler reserved, with no flight"
        );
    }

    /// Take a place in the open batch for `key`, for a request already pushed for
    /// the scheduler: one whose priority has the place `rank`, and which will share with
    /// `max_batch_size` at most. One compare-and-swap from the word it read, again while others
    /// take theirs.
    ///
    /// Only a request the scheduler would simply attach to that batch: no more urgent than
    /// the batch waits at, which would move it up, and asking for no fewer in it than the
    /// batch carries, which would change its places.
    #[inline]
    pub(crate) fn join_batch(&self, key: u64, rank: u8, max_batch_size: u16) -> BatchJoin {
        let (slot, tag) = self.slot(key);
        let mut seen = self.look(key);
        for _ in 0..TRIES {
            if !seen.batch_open() || rank > seen.waits() || max_batch_size < seen.batch_cap() {
                return BatchJoin::No;
            }
            let left = match seen.batch_room() {
                PLENTY => PLENTY,
                room => room - 1,
            };
            let taken = (seen.word & !(0xFF << TOP_SHIFT)) | u64::from(left) << TOP_SHIFT;
            match slot
                .word
                .compare_exchange(seen.word, taken, Ordering::AcqRel, Ordering::Acquire)
            {
                Ok(_) if left == 0 => return BatchJoin::Last,
                Ok(_) => return BatchJoin::Joined,
                Err(word) => seen = FlightView { word, tag },
            }
        }
        BatchJoin::No
    }

    /// The word for `key`, for tests: its leader, the latest to join, and the reservations.
    #[cfg(test)]
    pub(crate) fn load(&self, key: u64) -> (u16, u16, u16) {
        let (slot, tag) = self.slot(key);
        let seen = FlightView {
            word: slot.word.load(Ordering::Acquire),
            tag,
        };
        (seen.leader(), seen.top(), seen.reserved())
    }
}
