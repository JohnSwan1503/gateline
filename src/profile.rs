//! A pool does not care what a request is *called*; it cares how the request will behave once
//! it has a slot. A [`Profile`] is that behaviour in four knobs: what the request changes
//! ([`Effect`]), how long it keeps the slot ([`Hold`]), whether others may share the trip
//! ([`Sharing`]), and how soon it needs one ([`Urgency`]). Translating a caller's own domain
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
//! byte      bit     set when
//! effect    0b001   the pool is needed whole, so the answer cannot be shared  (withholds RIDE)
//!           0b010   the pool is needed whole, so nor can the trip             (withholds BATCH)
//!           0b100   state changes
//! hold      0b001   the slot cannot be ridden                                 (withholds RIDE)
//!           0b010   the slot cannot be batched                                (withholds BATCH)
//!           0b100   the caller, not the resource, ends the hold
//! sharing   0b001   the request wants to ride                                 (needs RIDE)
//!           0b010   the request wants to batch                                (needs BATCH)
//! urgency   0b001   it must run
//!           0b010   someone is waiting
//!           0b100   it is the pool's own
//! ```
//!
//! The low two bits of effect, hold and sharing are one lane: effect and hold say what they
//! withhold there and sharing says what it needs, so a profile holds together exactly when
//! nothing it needs is withheld, `sharing & (effect | hold) == 0`. [`Profile::try_new`] and
//! [`Profile::from_bits`] are that one mask. Bit 2 is each knob's own property. Effect and
//! urgency are thermometer codes: each level keeps the bits of the one below, so the OR of two
//! is the higher and `>=` is "at least". Hold is not a chain, so its bits are plain properties.
//!
//! Effect, hold and sharing are fixed for the life of a request. Urgency only rises, by one
//! `fetch_or` on the request word that holds the profile.

mod effect;
mod grant;
mod hold;
mod sharing;
mod urgency;

#[cfg(test)]
mod tests;

use core::hint::cold_path;

pub use effect::Effect;
pub use grant::Grant;
pub use hold::Hold;
pub use sharing::Sharing;
pub use urgency::Urgency;

/// What a request does with a slot, and how urgently it wants one. Four bytes: effect, hold,
/// sharing, urgency, in that order in memory, so [`Profile::to_bits`] is free and a request
/// word can hold one and move it in place.
///
/// A profile exists only if what its effect and hold grant covers what its sharing needs, so
/// a batchable table scan or a shared exclusive cannot be built. A rideable write can: it is
/// the caller's word that identical writes may share one answer.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
#[repr(C)]
pub struct Profile {
    /// How does this request affect the resource? Fixed for the life of the request.
    effect: Effect,
    /// How long does it keep the slot? Fixed for the life of the request.
    hold: Hold,
    /// May others share the trip? Only ever narrows.
    sharing: Sharing,
    /// How soon does it need to run? Only ever rises.
    urgency: Urgency,
}

// Constructors
impl Profile {
    /// `None` if `sharing` asks for more than `effect` and `hold` grant.
    #[inline(always)]
    pub const fn try_new(
        effect: Effect,
        hold: Hold,
        sharing: Sharing,
        urgency: Urgency,
    ) -> Option<Profile> {
        let profile = Profile {
            effect,
            hold,
            sharing,
            urgency,
        };
        if profile.grants().covers(profile.needs()) {
            Some(profile)
        } else {
            None
        }
    }

    /// A profile of these four.
    ///
    /// ## Panics
    ///
    /// Panics if `sharing` asks for more than `effect` and `hold` grant. In a `const` that panic
    /// is a build error:
    ///
    /// ```compile_fail
    /// use gateline::profile::{
    ///     Effect,
    ///     Hold,
    ///     Profile,
    ///     Sharing,
    ///     Urgency
    /// };
    /// let _ = const {
    ///     Profile::new(
    ///         Effect::Write,
    ///         Hold::Long,
    ///         Sharing::Batchable,
    ///         Urgency::Deferred
    ///     )
    /// };
    /// ```
    ///
    /// A rideable write builds; it is the caller's claim that identical writes may share an
    /// answer:
    ///
    /// ```
    /// use gateline::profile::{
    ///     Effect,
    ///     Hold,
    ///     Profile,
    ///     Sharing,
    ///     Urgency,
    /// };
    /// let _ = const {
    ///     Profile::new(
    ///         Effect::Write,
    ///         Hold::Brief,
    ///         Sharing::Rideable,
    ///         Urgency::Interactive,
    ///     )
    /// };
    /// ```
    #[inline]
    pub const fn new(effect: Effect, hold: Hold, sharing: Sharing, urgency: Urgency) -> Profile {
        let Some(profile) = Profile::try_new(effect, hold, sharing, urgency) else {
            panic!("inconsistent profile: sharing needs more than effect and hold grant")
        };
        profile
    }

    /// A point read someone is waiting on: read-only, brief, rideable, interactive. Callers
    /// waiting together share one trip; riding a trip already under way is the policy's call.
    #[inline]
    pub const fn read() -> Profile {
        Profile::new(
            Effect::ReadOnly,
            Hold::Brief,
            Sharing::Rideable,
            Urgency::Interactive,
        )
    }

    /// A single write someone is waiting on: write, brief, singular, interactive.
    #[inline]
    pub const fn write() -> Profile {
        Profile::new(
            Effect::Write,
            Hold::Brief,
            Sharing::Singular,
            Urgency::Interactive,
        )
    }

    /// A read someone is waiting on that may share a trip with other reads to the same key,
    /// each with an answer of its own: lookups by id that one query can serve together.
    /// [`read`](Profile::read) is for callers who all want the same answer.
    #[inline]
    pub const fn read_batched() -> Profile {
        Profile::new(
            Effect::ReadOnly,
            Hold::Brief,
            Sharing::Batchable,
            Urgency::Interactive,
        )
    }

    /// A write someone is waiting on that may share a trip with others to the same key.
    #[inline]
    pub const fn write_batched() -> Profile {
        Profile::new(
            Effect::Write,
            Hold::Brief,
            Sharing::Batchable,
            Urgency::Interactive,
        )
    }

    /// The same work at `urgency`, higher or lower.
    #[inline]
    pub const fn with_urgency(self, urgency: Urgency) -> Profile {
        Profile { urgency, ..self }
    }

    /// Raise urgency to `urgency` if that is higher. Never lowers it.
    #[inline]
    pub const fn promoted(self, urgency: Urgency) -> Profile {
        if urgency.discriminant() > self.urgency.discriminant() {
            self.with_urgency(urgency)
        } else {
            self
        }
    }

    /// The same work, giving up these ways of sharing. Needing less never fails.
    #[inline]
    pub const fn narrowed(self, grant: Grant) -> Profile {
        Profile {
            sharing: self.sharing.without(grant),
            ..self
        }
    }

    /// The same work, sharing nothing.
    #[inline]
    pub const fn solo(self) -> Profile {
        self.narrowed(Grant::Both)
    }
}

// Bits
impl Profile {
    /// The profile's bytes as one 32bit word. memory order: effect, hold, sharing, urgency.
    #[inline(always)]
    pub const fn to_bits(self) -> u32 {
        u32::from_ne_bytes([
            self.effect.discriminant(),
            self.hold.discriminant(),
            self.sharing.discriminant(),
            self.urgency.discriminant(),
        ])
    }

    /// `None` unless every byte names a variant and nothing the sharing needs is withheld.
    #[inline(always)]
    pub const fn from_bits(bits: u32) -> Option<Profile> {
        let [effect, hold, sharing, urgency] = bits.to_ne_bytes();
        if let (Some(effect), Some(hold), Some(sharing), Some(urgency)) = (
            Effect::try_from_discriminant(effect),
            Hold::try_from_discriminant(hold),
            Sharing::try_from_discriminant(sharing),
            Urgency::try_from_discriminant(urgency),
        ) && let Some(profile) = Profile::try_new(effect, hold, sharing, urgency)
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
    /// has since had urgency bits OR'd in, which is all a request word ever does to one short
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
    pub const fn effect(&self) -> Effect {
        self.effect
    }

    /// How long it keeps its slot.
    pub const fn hold(&self) -> Hold {
        self.hold
    }

    /// What it may share a trip with.
    pub const fn sharing(&self) -> Sharing {
        self.sharing
    }

    /// How soon it needs a slot.
    pub const fn urgency(&self) -> Urgency {
        self.urgency
    }

    /// What the effect and hold together let callers share.
    #[inline]
    pub const fn grants(&self) -> Grant {
        self.effect.grants().and(self.hold.grants())
    }

    /// What the sharing asks for.
    #[inline]
    pub const fn needs(&self) -> Grant {
        self.sharing.needs()
    }
}

/// The word with only the urgency byte set, to OR into a packed profile.
pub(crate) const fn urgency_bits(urgency: Urgency) -> u32 {
    u32::from_ne_bytes([0, 0, 0, urgency.discriminant()])
}
