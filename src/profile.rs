//! A pool does not care what a request is *called*; it cares how the request will behave once
//! it has a slot. A [`Profile`] is that behaviour in four knobs: what the request changes
//! ([`Access`]), how long it keeps the slot ([`Hold`]), whether others may share the group
//! ([`Sharing`]), and how soon it needs one ([`Priority`]). Translating a caller's own domain
//! enum (say `Commit` / `Read`) into a profile is the caller's job.
//!
//! The test for whether two kinds of work need separate variants in *your* enum: do they map to
//! different profiles, or do you want separate metrics or per-class knobs for them? If neither,
//! admission will not tell them apart anyway.
//!
//! ## The word
//!
//! A profile is one byte per knob, and each byte is a bit-set whose bits mean something on
//! their own, so the pool decides by masking the word rather than decoding it:
//!
//! ```text
//! byte      bit    set when
//! access    0b001  the pool is needed whole, so the response cannot be shared (withholds COALESCE)
//!           0b010  the pool is needed whole, so nor can the group             (withholds BATCH)
//!           0b100  state changes
//! hold      0b001  the slot cannot be followed                                (withholds COALESCE)
//!           0b010  the slot cannot be batched                                 (withholds BATCH)
//!           0b100  the caller, not the resource, ends the hold
//! sharing   0b001  the request wants to coalesce                              (needs COALESCE)
//!           0b010  the request wants to batch                                 (needs BATCH)
//! priority  0b001  it must run
//!           0b010  someone is waiting
//!           0b100  it is the pool's own
//! ```
//!
//! The low two bits of access, hold and sharing are one field: access and hold say what they
//! withhold there and sharing says what it needs, so a profile holds together exactly when
//! nothing it needs is withheld, `sharing & (access | hold) == 0`. [`Profile::try_new`] and
//! [`Profile::from_bits`] are that one mask. Bit 2 is each knob's own property. Access and
//! priority are thermometer codes: each level keeps the bits of the one below, so the OR of two
//! is the higher and `>=` is "at least". Hold is not a chain, so its bits are plain properties.
//!
//! Access, hold and sharing are fixed for the life of a request. Priority only rises, by one
//! `fetch_or` on the request word that holds the profile.

mod access;
mod hold;
mod priority;
mod sharing;

#[cfg(all(test, not(loom)))]
mod tests;

use core::hint::cold_path;

pub use access::Access;
pub use hold::Hold;
pub use priority::Priority;
pub use sharing::Sharing;

/// What a request does with a slot, and how urgently it wants one. Four bytes: access, hold,
/// sharing, priority, in that order in memory, so [`Profile::to_bits`] is free and a request
/// word can hold one and move it in place.
///
/// A profile exists only if what its access and hold allow covers what its sharing needs, so
/// a table scan that batches or a shared exclusive cannot be built. A write that coalesces can:
/// it is the caller's word that identical writes may share one response.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
#[repr(C)]
pub struct Profile {
    /// How does this request affect the resource? Fixed for the life of the request.
    access: Access,
    /// How long does it keep the slot? Fixed for the life of the request.
    hold: Hold,
    /// May others share the group? Only ever narrows.
    sharing: Sharing,
    /// How soon does it need to run? Only ever rises.
    priority: Priority,
}

// Constructors
impl Profile {
    /// `None` if `sharing` asks for more than `access` and `hold` allow.
    #[inline(always)]
    pub const fn try_new(
        access: Access,
        hold: Hold,
        sharing: Sharing,
        priority: Priority,
    ) -> Option<Profile> {
        let profile = Profile {
            access,
            hold,
            sharing,
            priority,
        };
        if profile.allows().covers(profile.sharing) {
            Some(profile)
        } else {
            None
        }
    }

    /// A profile of these four.
    ///
    /// ## Panics
    ///
    /// Panics if `sharing` asks for more than `access` and `hold` allow. In a `const` that panic
    /// is a build error:
    ///
    /// ```compile_fail
    /// use gateline::profile::{
    ///     Access,
    ///     Hold,
    ///     Profile,
    ///     Sharing,
    ///     Priority
    /// };
    /// let _ = const {
    ///     Profile::new(
    ///         Access::Write,
    ///         Hold::Long,
    ///         Sharing::Batch,
    ///         Priority::Background
    ///     )
    /// };
    /// ```
    ///
    /// A write that coalesces builds; it is the caller's claim that identical writes may share a
    /// response:
    ///
    /// ```
    /// use gateline::profile::{
    ///     Access,
    ///     Hold,
    ///     Priority,
    ///     Profile,
    ///     Sharing,
    /// };
    /// let _ = const {
    ///     Profile::new(
    ///         Access::Write,
    ///         Hold::Brief,
    ///         Sharing::Coalesce,
    ///         Priority::Interactive,
    ///     )
    /// };
    /// ```
    #[inline]
    pub const fn new(access: Access, hold: Hold, sharing: Sharing, priority: Priority) -> Profile {
        let Some(profile) = Profile::try_new(access, hold, sharing, priority) else {
            panic!("inconsistent profile: sharing needs more than access and hold allow")
        };
        profile
    }

    /// A point read someone is waiting on: read, brief, coalesce, interactive. Callers waiting
    /// together share one group; following a group already under way is the policy's call.
    #[inline]
    pub const fn read() -> Profile {
        Profile::new(
            Access::Read,
            Hold::Brief,
            Sharing::Coalesce,
            Priority::Interactive,
        )
    }

    /// A single write someone is waiting on: write, brief, unshared, interactive.
    #[inline]
    pub const fn write() -> Profile {
        Profile::new(
            Access::Write,
            Hold::Brief,
            Sharing::Unshared,
            Priority::Interactive,
        )
    }

    /// A read someone is waiting on that may share a group with other reads to the same key,
    /// each with a response of its own: lookups by id that one query can serve together.
    /// [`read`](Profile::read) is for callers who all want the same response.
    #[inline]
    pub const fn read_batched() -> Profile {
        Profile::new(
            Access::Read,
            Hold::Brief,
            Sharing::Batch,
            Priority::Interactive,
        )
    }

    /// A write someone is waiting on that may share a group with others to the same key.
    #[inline]
    pub const fn write_batched() -> Profile {
        Profile::new(
            Access::Write,
            Hold::Brief,
            Sharing::Batch,
            Priority::Interactive,
        )
    }

    /// The pool's own housekeeping, by a caller that takes a slot and does it: read, brief,
    /// unshared, critical. A health check, a lease renewal. It queues behind nothing but other
    /// critical work, and the default policy lets it past an exclusive job in a bypass slot.
    #[inline]
    pub const fn critical() -> Profile {
        Profile::at(Priority::Critical)
    }

    /// Work someone is waiting on that shares nothing: read, brief, unshared, interactive. What
    /// a permit is usually taken for.
    #[inline]
    pub const fn interactive() -> Profile {
        Profile::at(Priority::Interactive)
    }

    /// Work nobody is waiting on, which must still run: read, brief, unshared, background. It
    /// goes after interactive work until it has waited the policy's starvation timeout.
    #[inline]
    pub const fn background() -> Profile {
        Profile::at(Priority::Background)
    }

    /// Work that need not run: read, brief, unshared, best-effort. It is rejected, not queued,
    /// when it finds no room.
    #[inline]
    pub const fn best_effort() -> Profile {
        Profile::at(Priority::BestEffort)
    }

    /// A job that needs the pool to itself, someone waiting on it: exclusive, long, unshared,
    /// interactive. A migration, an index rebuild. The pool drains for it, and admits nothing
    /// ordinary until it is done.
    #[inline]
    pub const fn exclusive() -> Profile {
        Profile::new(
            Access::Exclusive,
            Hold::Long,
            Sharing::Unshared,
            Priority::Interactive,
        )
    }

    /// A brief hold that shares nothing, at `priority`: what the four profiles named for a
    /// priority are, and what a [`Priority`] turns into.
    #[inline]
    const fn at(priority: Priority) -> Profile {
        Profile::new(Access::Read, Hold::Brief, Sharing::Unshared, priority)
    }

    /// The same work at `priority`, higher or lower.
    #[inline]
    pub const fn with_priority(self, priority: Priority) -> Profile {
        Profile { priority, ..self }
    }

    /// Raise priority to `priority` if that is higher. Never lowers it.
    #[inline]
    pub const fn promoted(self, priority: Priority) -> Profile {
        if priority.discriminant() > self.priority.discriminant() {
            self.with_priority(priority)
        } else {
            self
        }
    }

    /// The same work, giving up these ways of sharing. Needing less never fails.
    #[inline]
    pub const fn narrowed(self, sharing: Sharing) -> Profile {
        Profile {
            sharing: self.sharing.without(sharing),
            ..self
        }
    }

    /// The same work, sharing nothing.
    #[inline]
    pub const fn unshared(self) -> Profile {
        self.narrowed(Sharing::Any)
    }
}

// Bits
impl Profile {
    /// The profile's bytes as one 32bit word. memory order: access, hold, sharing, priority.
    #[inline(always)]
    pub const fn to_bits(self) -> u32 {
        u32::from_ne_bytes([
            self.access.discriminant(),
            self.hold.discriminant(),
            self.sharing.discriminant(),
            self.priority.discriminant(),
        ])
    }

    /// `None` unless every byte names a variant and nothing the sharing needs is withheld.
    #[inline(always)]
    pub const fn from_bits(bits: u32) -> Option<Profile> {
        let [access, hold, sharing, priority] = bits.to_ne_bytes();
        if let (Some(access), Some(hold), Some(sharing), Some(priority)) = (
            Access::try_from_discriminant(access),
            Hold::try_from_discriminant(hold),
            Sharing::try_from_discriminant(sharing),
            Priority::try_from_discriminant(priority),
        ) && let Some(profile) = Profile::try_new(access, hold, sharing, priority)
        {
            Some(profile)
        } else {
            cold_path();
            None
        }
    }

    /// Reinterpret a word as a profile. Free.
    ///
    /// ## Safety
    ///
    /// `bits` must decode under [`Profile::from_bits`]: every byte a variant, and nothing the
    /// sharing needs withheld. A word from [`Profile::to_bits`] qualifies, and so does one that
    /// has since had priority bits OR'd in, which is all a request word ever does to one short
    /// of swapping in another whole profile.
    #[inline(always)]
    pub const unsafe fn from_bits_unchecked(bits: u32) -> Profile {
        debug_assert!(Profile::from_bits(bits).is_some());
        // SAFETY: `Profile` is `repr(C)` with four one-byte fields, so it is exactly a `u32`
        // with no padding, and the caller promises every byte is a valid discriminant.
        unsafe { core::mem::transmute(bits) }
    }
}

// Getters
impl Profile {
    /// What the work does to the resource.
    #[inline]
    pub const fn access(&self) -> Access {
        self.access
    }

    /// How long it keeps its slot.
    #[inline]
    pub const fn hold(&self) -> Hold {
        self.hold
    }

    /// What it may share a group with.
    #[inline]
    pub const fn sharing(&self) -> Sharing {
        self.sharing
    }

    /// How soon it needs a slot.
    #[inline]
    pub const fn priority(&self) -> Priority {
        self.priority
    }

    /// What the access and hold together let callers share.
    #[inline]
    pub const fn allows(&self) -> Sharing {
        self.access.allows().and(self.hold.allows())
    }
}

impl From<Priority> for Profile {
    /// A brief hold that shares nothing, at `priority`: [`Profile::critical`],
    /// [`interactive`](Profile::interactive), [`background`](Profile::background) or
    /// [`best_effort`](Profile::best_effort), by the priority.
    fn from(priority: Priority) -> Profile {
        Profile::at(priority)
    }
}

/// The word with only the priority byte set, to OR into a packed profile.
pub(crate) const fn priority_bits(priority: Priority) -> u32 {
    u32::from_ne_bytes([0, 0, 0, priority.discriminant()])
}
