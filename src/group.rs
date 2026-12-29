//! A group is what takes a slot: a leader's work and whoever shares it. The leader's
//! [`Profile`](crate::profile::Profile) says what the work is; the group word says who may
//! still join, how far along it is, how many have joined and how heavy they are, and which
//! slot it holds.
//!
//! A request that joins no open group leads a fresh one, so every attached request is in exactly
//! one group and an unshared request is a group of one. Groups live in a
//! [`Slab`](crate::slab::Slab), indexed by the `u16` in the request word's group field, with zero
//! reserved to mean none.
//!
//! ## The word
//!
//! ```text
//! bits    field      moves
//!  0..8   open      who may still join, a Sharing; narrows only (fetch_and). Batching ends
//!                   at dispatch, coalescing when the policy's window does
//!  8..16  progress  0b01 started, 0b10 over; each recorded once (fetch_or). And 0b100
//!                   beside them, which no `Group` carries: somebody joined after the group
//!                   left, whom its runner was not sent with; see `AtomicGroup::join_late`
//! 16..32  members   one place per member, the leader's first; fetch_add by joiners
//! 32..48  weight    what the leader and the batch weigh; fetch_add by joiners. A follower
//!                   adds none
//! 48..64  slot      the slot it holds; written once, with started
//! ```
//!
//! Joining is one `fetch_add`, and the word it returns is the joiner's place. The place is good if
//! that word still admitted the joiner: open to its kind, not over, and below the cap. A
//! place that is not good is void. It costs nothing and is never undone, and the member who
//! fills the group closes it, so a flood stops at the next load rather than the next add. The
//! members are therefore the places below the cap, and the exact figure at any moment is in
//! the word a field operation returns.
//!
//! Open and progress are monotone, so like the request word they bound the changes they can
//! make. Members and weight are not, until the group closes, so a compare-and-swap loop on a
//! forming group retries once per join. Nothing here needs one: dispatch is a narrowing then
//! a record, two instructions, and the word is valid between them.
#![cfg_attr(feature = "internals", doc = "```")]
#![cfg_attr(not(feature = "internals"), doc = "```ignore")]
//! use gateline::{
//!     internals::{
//!         AtomicGroup,
//!         Progress,
//!         Group,
//!     },
//!     profile::Sharing,
//! };
//!
//! let cap = 8;
//! // A leader whose work may be followed or batched, weighing 2.
//! let group = AtomicGroup::new(Group::new(Sharing::Any, 2));
//!
//! // Two callers join: one follows, one batches. Each is one fetch_add.
//! assert_eq!(group.join(Sharing::Coalesce, cap, 0, u16::MAX), Ok(1));
//! assert_eq!(group.join(Sharing::Batch, cap, 3, u16::MAX), Ok(2));
//! assert!(
//!     group.join(Sharing::Batch, cap, 3, 7).is_err(),
//!     "it would weigh more than this joiner will share"
//! );
//!
//! // The scheduler took slot 7 and sends it off. Batching ends here; coalescing may go on.
//! let before = group.start(7);
//! assert_eq!(before.members_up_to(cap), 3);
//! assert_eq!(group.progress(), Progress::Underway);
//! assert!(
//!     group.join(Sharing::Batch, cap, 1, u16::MAX).is_err(),
//!     "a batch never joins one in flight"
//! );
//! assert_eq!(
//!     group.join(Sharing::Coalesce, cap, 0, u16::MAX),
//!     Ok(3),
//!     "a follower may, within the window"
//! );
//!
//! // The window closed.
//! group.narrow(Sharing::Coalesce);
//! assert!(group.join(Sharing::Coalesce, cap, 0, u16::MAX).is_err());
//!
//! // The group is over, and the weight it took its slot with is the weight to give back.
//! assert_eq!(group.finish().weight(), 5);
//! assert_eq!(group.progress(), Progress::Done);
//! ```

pub mod progress;

#[cfg(all(test, not(loom)))]
mod tests;

use core::{
    fmt,
    hint::cold_path,
};

pub use progress::Progress;

use crate::{
    profile::Sharing,
    sync::{
        AtomicU64,
        Ordering,
    },
};

/// Who may still join, how far along, how many have joined, how heavy, and which slot: eight
/// bytes, open, progress, members, weight, slot, in that order in memory, so
/// [`Group::to_bits`] is free and an [`AtomicGroup`] can hold one and move it in place.
///
/// A group exists only if it holds a slot exactly when it has started, and is not open to
/// batching once it has.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
#[repr(C)]
pub struct Group {
    /// Who may still join. Only ever narrows.
    open: Sharing,
    /// What has happened that cannot unhappen. Only ever recorded.
    progress: Progress,
    /// Members so far, the leader's place first. Only ever grows.
    members: u16,
    /// What the leader and the members batched with it weigh. Settled at dispatch.
    weight: u16,
    /// The slot it holds. Written once, with started; zero means none.
    slot: u16,
}

const _: () = {
    assert!(size_of::<Group>() == 8, "a group is one word");
    assert!(
        align_of::<Group>() == 2,
        "and no stricter than its widest field"
    );
};

// Constructors
impl Group {
    /// A group of one, the leader, who weighs `weight`, open to whatever the leader's work
    /// may share.
    pub const fn new(open: Sharing, weight: u16) -> Group {
        Group {
            open,
            progress: Progress::Pending,
            members: 1,
            weight,
            slot: 0,
        }
    }

    /// `None` unless `slot` is set exactly when `progress` has started, and `open` does not
    /// batch once it has.
    #[inline(always)]
    pub const fn try_new(
        open: Sharing,
        progress: Progress,
        members: u16,
        weight: u16,
        slot: u16,
    ) -> Option<Group> {
        let started = progress.started();
        if started == (slot != 0) && (!started || !open.batches()) {
            Some(Group {
                open,
                progress,
                members,
                weight,
                slot,
            })
        } else {
            None
        }
    }

    /// The same group, no longer open to these ways of joining.
    #[cfg(any(test, feature = "internals"))]
    pub const fn narrowed(self, sharing: Sharing) -> Group {
        Group {
            open: self.open.without(sharing),
            ..self
        }
    }

    /// The same group, open to no one.
    #[cfg(any(test, feature = "internals"))]
    pub const fn closed(self) -> Group {
        self.narrowed(Sharing::Any)
    }

    /// One more place handed out.
    #[cfg(any(test, feature = "internals"))]
    pub const fn with_member(self) -> Group {
        Group {
            members: self.members + 1,
            ..self
        }
    }

    /// `weight` more in it.
    #[cfg(any(test, feature = "internals"))]
    pub const fn weighed(self, weight: u16) -> Group {
        Group {
            weight: self.weight.saturating_add(weight),
            ..self
        }
    }

    /// Started on `slot`. Batching ends; coalescing is the window's business.
    ///
    /// ## Panics
    ///
    /// Panics if `slot` is zero or the group has already started. In a `const` that panic is
    /// a build error.
    #[cfg(any(test, feature = "internals"))]
    #[inline]
    pub const fn started(self, slot: u16) -> Group {
        assert!(slot != 0, "slot zero means none");
        assert!(!self.progress.started(), "a group starts once");
        Group {
            open: self.open.without(Sharing::Batch),
            progress: self.progress.record(Progress::Underway),
            slot,
            ..self
        }
    }

    /// Over: done if it started, abandoned if not.
    #[cfg(any(test, feature = "internals"))]
    pub const fn finished(self) -> Group {
        Group {
            progress: self.progress.record(Progress::Abandoned),
            ..self
        }
    }
}

// Bits
impl Group {
    /// The group's bytes as one 64bit word. memory order: open, progress, members, weight,
    /// slot.
    #[inline(always)]
    pub const fn to_bits(self) -> u64 {
        let [t0, t1] = self.members.to_ne_bytes();
        let [w0, w1] = self.weight.to_ne_bytes();
        let [s0, s1] = self.slot.to_ne_bytes();
        u64::from_ne_bytes([
            self.open.discriminant(),
            self.progress.discriminant(),
            t0,
            t1,
            w0,
            w1,
            s0,
            s1,
        ])
    }

    /// `None` unless open and progress name variants and the group holds together; see
    /// [`Group::try_new`].
    #[inline(always)]
    pub const fn from_bits(bits: u64) -> Option<Group> {
        let [open, progress, t0, t1, w0, w1, s0, s1] = bits.to_ne_bytes();
        if let Some(open) = Sharing::try_from_discriminant(open)
            && let Some(progress) = Progress::try_from_discriminant(progress)
            && let Some(group) = Group::try_new(
                open,
                progress,
                u16::from_ne_bytes([t0, t1]),
                u16::from_ne_bytes([w0, w1]),
                u16::from_ne_bytes([s0, s1]),
            )
        {
            Some(group)
        } else {
            cold_path();
            None
        }
    }

    /// Reinterpret a word as a group. Free.
    ///
    /// ## Safety
    ///
    /// `bits` must decode under [`Group::from_bits`]. A word from [`Group::to_bits`] qualifies,
    /// and so does one that has since had open bits cleared, progress bits OR'd in, members or
    /// weight added within their fields, a slot OR'd in once with started after batching was
    /// cleared, or a whole `Group` swapped in, which is all an [`AtomicGroup`] ever does to one.
    #[inline(always)]
    pub const unsafe fn from_bits_unchecked(bits: u64) -> Group {
        debug_assert!(Group::from_bits(bits).is_some());
        // SAFETY: `Group` is `repr(C)`, eight bytes with no padding, and the caller promises
        // every field holds a value its type admits.
        unsafe { core::mem::transmute(bits) }
    }
}

// Getters
impl Group {
    pub const fn open(&self) -> Sharing {
        self.open
    }

    pub const fn progress(&self) -> Progress {
        self.progress
    }

    pub const fn member_count(&self) -> u16 {
        self.members
    }

    /// What the members weigh together: what the group takes its slot with, and gives back.
    pub const fn weight(&self) -> u16 {
        self.weight
    }

    #[cfg(any(test, feature = "internals"))]
    pub const fn slot(&self) -> u16 {
        self.slot
    }

    /// How many have joined: the places below `cap`.
    #[inline(always)]
    pub const fn members_up_to(&self, cap: u16) -> u16 {
        if self.members < cap {
            self.members
        } else {
            cap
        }
    }

    /// Would a joiner of this `kind`, [`Sharing::Coalesce`] or [`Sharing::Batch`], get a good
    /// place? Open to it, not over, and room below `cap`.
    #[inline(always)]
    pub const fn admits(&self, kind: Sharing, cap: u16) -> bool {
        !self.progress.over() && self.open.covers(kind) && self.members < cap
    }

    /// Would the group weigh at most `most` with `weight` more in it? What keeps a batch
    /// under its members' weight cap, and the weight within its field.
    #[inline(always)]
    pub const fn fits_weight(&self, weight: u16, most: u16) -> bool {
        self.weight as u32 + weight as u32 <= most as u32
    }
}

/// The word with only these open bits set, to clear from a packed group.
const fn open_field(sharing: Sharing) -> u64 {
    u64::from_ne_bytes([sharing.discriminant(), 0, 0, 0, 0, 0, 0, 0])
}

/// The word with only this progress recorded, to OR into a packed group.
const fn progress_field(progress: Progress) -> u64 {
    u64::from_ne_bytes([0, progress.discriminant(), 0, 0, 0, 0, 0, 0])
}

/// The word with only `members` in the members field, to add to a packed group.
const fn members_field(members: u16) -> u64 {
    let [t0, t1] = members.to_ne_bytes();
    u64::from_ne_bytes([0, 0, t0, t1, 0, 0, 0, 0])
}

/// The word with only `weight` in the weight field, to add to a packed group.
const fn weight_field(weight: u16) -> u64 {
    let [w0, w1] = weight.to_ne_bytes();
    u64::from_ne_bytes([0, 0, 0, 0, w0, w1, 0, 0])
}

/// Somebody joined after the group left: a bit beside the progress field's two, which no
/// [`Group`] carries and every [`AtomicGroup`] read takes off. Whoever ends the group reads it in
/// the word its end returns ([`AtomicGroup::end`]), and whoever sets it reads there whether
/// the group had ended ([`AtomicGroup::join_late`]): each moves the word once, so of an end
/// and a late join at the same instant one sees the other.
const LATE: u64 = u64::from_ne_bytes([0, 0b100, 0, 0, 0, 0, 0, 0]);

/// The word with only `slot` in the slot field, to OR into a packed group.
const fn slot_field(slot: u16) -> u64 {
    let [s0, s1] = slot.to_ne_bytes();
    u64::from_ne_bytes([0, 0, 0, 0, 0, 0, s0, s1])
}

/// A group that can change while others read it. Every field moves by one instruction, and
/// every word ever stored is a valid group.
///
/// [`join`] is one `fetch_add` of a place and the joiner's weight. [`narrow`] and [`close`]
/// are one `fetch_and` on the open field. [`start`] is a narrowing then a record; [`finish`]
/// is a record. Each returns the group as it was, so the caller sees the members and weight at
/// that moment. Members must stay within their field, which is the caller's cap to keep; the
/// weight does, since a joiner the group cannot bear is rejected.
///
/// [`join`]: AtomicGroup::join
/// [`narrow`]: AtomicGroup::narrow
/// [`close`]: AtomicGroup::close
/// [`start`]: AtomicGroup::start
/// [`finish`]: AtomicGroup::finish
pub struct AtomicGroup(AtomicU64);

impl AtomicGroup {
    #[cfg(not(loom))]
    pub const fn new(group: Group) -> AtomicGroup {
        AtomicGroup(AtomicU64::new(group.to_bits()))
    }

    /// Under loom, whose atomics are made at run time.
    #[cfg(loom)]
    pub fn new(group: Group) -> AtomicGroup {
        AtomicGroup(AtomicU64::new(group.to_bits()))
    }

    #[inline]
    pub fn load(&self) -> Group {
        Self::decode(self.0.load(Ordering::Acquire))
    }

    #[cfg(any(test, feature = "internals"))]
    pub fn open(&self) -> Sharing {
        self.load().open()
    }

    #[cfg(any(test, feature = "internals"))]
    pub fn progress(&self) -> Progress {
        self.load().progress()
    }

    /// Start over as `group`. For the slab's claimer only, before the index is published:
    /// nothing else may be looking.
    #[inline]
    pub fn reset(&self, group: Group) {
        self.0.store(group.to_bits(), Ordering::Release);
    }
}

// Open field
impl AtomicGroup {
    /// No longer open to these ways of joining. One `fetch_and`; never widens. Returns the
    /// group as it was.
    #[inline]
    pub fn narrow(&self, sharing: Sharing) -> Group {
        Self::decode(self.0.fetch_and(!open_field(sharing), Ordering::AcqRel))
    }

    /// Open to no one. One `fetch_and`. Returns the group as it was, so `prior.members_up_to(cap)`
    /// counts the members that will travel.
    #[inline]
    pub fn close(&self) -> Group {
        self.narrow(Sharing::Any)
    }
}

// Members and weight
impl AtomicGroup {
    /// Join as a `kind` of member, [`Sharing::Coalesce`] or [`Sharing::Batch`], weighing `weight`,
    /// if the group admits one, see [`Group::admits`], and would weigh at most `most` with it,
    /// see [`Group::fits_weight`].
    ///
    /// One load to reject what cannot join, then one `fetch_add` of the place and the
    /// weight together, whose returned word is the place. `Ok` carries a good place's number.
    /// `Err` carries the word that rejected the joiner, and the place, if one was taken,
    /// is void: it stays, and its weight is taken back, one `fetch_sub`. The member who fills
    /// the group closes it, as does a void place past the cap, so a flood stops at the load.
    ///
    /// The weight is asked of the load alone. The scheduler is the one joiner there is, and a
    /// runner that closes or finishes a group under a join moves no weight, so what the load
    /// bears the add bears.
    #[inline]
    pub fn join(&self, kind: Sharing, cap: u16, weight: u16, most: u16) -> Result<u16, Group> {
        debug_assert!(
            matches!(kind, Sharing::Coalesce | Sharing::Batch),
            "one kind at a time"
        );
        let seen = self.load();
        if !(seen.admits(kind, cap) && seen.fits_weight(weight, most)) {
            return Err(seen);
        }
        let joiner = members_field(1) | weight_field(weight);
        let prior = Self::decode(self.0.fetch_add(joiner, Ordering::AcqRel));
        debug_assert!(prior.fits_weight(weight, most), "one joiner at a time");
        if !prior.admits(kind, cap) {
            if weight != 0 {
                self.0.fetch_sub(weight_field(weight), Ordering::AcqRel);
            }
            if prior.member_count() >= cap {
                self.close();
            }
            return Err(prior);
        }
        if prior.member_count() >= cap - 1 {
            // Admitted, so `cap` is at least one: this member filled the group.
            self.close();
        }
        Ok(prior.member_count())
    }
}

// Progress field
impl AtomicGroup {
    /// Start on `slot`. Ends batching with one `fetch_and`, then records started and the
    /// slot with one `fetch_or`; the word is valid between them. Returns the group as it was
    /// just before starting, so `prior.members_up_to(cap)` counts the members that batched.
    ///
    /// ## Panics
    ///
    /// Panics if `slot` is zero. A group starts once; a second dispatch is a bug, caught in
    /// debug builds.
    #[inline]
    pub fn start(&self, slot: u16) -> Group {
        assert!(slot != 0, "slot zero means none");
        self.narrow(Sharing::Batch);
        let prior = Self::decode(self.0.fetch_or(
            progress_field(Progress::Underway) | slot_field(slot),
            Ordering::AcqRel,
        ));
        debug_assert!(!prior.progress().started(), "a group starts once");
        prior
    }

    /// Over. One `fetch_or` of the over bit, which reads as `Abandoned` in a group that never
    /// started and `Done` on one that did. Returns the group as it was.
    #[inline]
    pub fn finish(&self) -> Group {
        self.end().0
    }

    /// Over, as [`finish`](AtomicGroup::finish) is, the same one `fetch_or`; and whether
    /// somebody had joined after it left ([`join_late`](AtomicGroup::join_late)), whom
    /// whoever ends the group was not sent with and owes the scheduler word of.
    #[inline]
    pub fn end(&self) -> (Group, bool) {
        let prior = self
            .0
            .fetch_or(progress_field(Progress::Abandoned), Ordering::AcqRel);
        (Self::decode(prior), prior & LATE != 0)
    }

    /// Somebody joins a group that has left, by the scheduler's hand. One `fetch_or`, which
    /// returns the group as it was. If it was not over, whoever ends it reads of the joiner
    /// in the word its [`end`](AtomicGroup::end) returns. If it was, nobody will: the joiner
    /// is the scheduler's to see to.
    #[inline]
    pub fn join_late(&self) -> Group {
        Self::decode(self.0.fetch_or(LATE, Ordering::AcqRel))
    }
}

// Whole word
impl AtomicGroup {
    fn decode(bits: u64) -> Group {
        // SAFETY: the word was written by `new` or `reset` from a `Group`, then only ever had
        // open bits cleared, progress bits OR'd in, members or weight added within their
        // fields, the slot OR'd in by `start` after it cleared batching, or a whole `Group`
        // swapped in, or the bit for a late joiner OR'd in, which is taken off here. Every
        // two-bit value is a sharing and a progress, the number fields admit anything, and
        // started and the slot are only ever set together.
        unsafe { Group::from_bits_unchecked(bits & !LATE) }
    }
}

impl fmt::Debug for AtomicGroup {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        fmt::Debug::fmt(&Self::decode(self.0.load(Ordering::Relaxed)), f)
    }
}

#[cfg(all(test, loom))]
mod loom_tests {
    use loom::{
        sync::{
            Arc,
            atomic::AtomicU64 as Cell,
        },
        thread,
    };

    use super::*;

    /// The scheduler attaches a follower to a group that has left, by name, as its runner ends the
    /// group having finished whom it was sent with. One of the two sees the other: the
    /// runner reads of the follower in the word its end returns, and notifies the scheduler
    /// to finish it; or the scheduler reads that the group is over in the word its late join
    /// returns, and finishes the follower there and then, with the response the runner put
    /// before the end there to read. Never neither, which strands the follower, and never
    /// both, which finishes it twice.
    #[test]
    fn loom_a_follower_that_joins_as_its_group_ends_is_seen_by_one_side() {
        loom::model(|| {
            let group = Arc::new(AtomicGroup::new(Group::new(Sharing::Unshared, 1)));
            group.start(3);
            let response = Arc::new(Cell::new(0));
            let runner = {
                let (group, response) = (Arc::clone(&group), Arc::clone(&response));
                thread::spawn(move || {
                    response.store(7, Ordering::Relaxed);
                    group.close();
                    let (prior, late) = group.end();
                    assert!(!prior.progress().over(), "ended once");
                    late
                })
            };
            let over = group.join_late().progress().over();
            if over {
                assert_eq!(
                    response.load(Ordering::Relaxed),
                    7,
                    "the response is there to read"
                );
            }
            let notified = runner.join().unwrap();
            assert!(
                over != notified,
                "seen by one side: over {over}, notified {notified}"
            );
            assert_eq!(group.load().progress(), Progress::Done);
        });
    }
}
