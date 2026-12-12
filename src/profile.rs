//! Request profiles: four orthogonal axes describing how work uses a pool slot.
//!
//! A pool does not care what an operation is called in your domain; it schedules based on how
//! the operation behaves once admitted:
//!
//! - [`Access`]: whether the request reads, writes, or requires exclusive access to the pool.
//! - [`Hold`]: how long the slot is held and whether the caller controls release.
//! - [`Sharing`]: whether matching keyed requests may coalesce into one response or batch into
//!   one run.
//! - [`Priority`]: admission urgency, queue ordering, and load-shedding tier.
//!
//! # Bit layout
//!
//! [`Profile`] is `#[repr(C)]` with four 1-byte fields (`access`, `hold`, `sharing`, `priority`),
//! allowing lock-free packing into a `u32` ([`Profile::to_bits`], [`Profile::from_bits`]):
//!
//! ```text
//! byte      bit    meaning
//! access    0b001  exclusive (withholds COALESCE)
//!           0b010  exclusive (withholds BATCH)
//!           0b100  mutates state
//! hold      0b001  cannot be followed (withholds COALESCE)
//!           0b010  cannot be batched  (withholds BATCH)
//!           0b100  caller releases slot explicitly
//! sharing   0b001  wants COALESCE
//!           0b010  wants BATCH
//! priority  0b001  must run (Background+)
//!           0b010  caller waiting (Interactive+)
//!           0b100  pool housekeeping (Critical)
//! ```
//!
//! A profile is valid iff `sharing & (access | hold) == 0`. `Access` and `Priority` use
//! thermometer encodings, so bitwise OR yields the higher level and `>=` means "at least".

mod access;
mod hold;
mod priority;
mod sharing;

#[cfg(test)]
mod tests;

use core::hint::cold_path;

pub use access::Access;
pub use hold::Hold;
pub use priority::Priority;
pub use sharing::Sharing;

/// Describes how a request behaves once admitted to a slot: its [`Access`], [`Hold`],
/// [`Sharing`], and [`Priority`].
///
/// Packed as four bytes (`access`, `hold`, `sharing`, `priority`) so it fits in a `u32` via
/// [`Profile::to_bits`]. Every `Profile` is guaranteed valid: its `sharing` mode never asks for
/// more than its `access` and `hold` allow.
///
/// Use the shorthand constructors ([`Profile::read`], [`Profile::write`],
/// [`Profile::read_batched`], [`Profile::interactive`], [`Profile::background`],
/// [`Profile::best_effort`], [`Profile::critical`], [`Profile::exclusive`]) for common cases, or
/// [`Profile::new`] / [`Profile::try_new`] for custom combinations.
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
    /// Builds a [`Profile`] if `access` and `hold` permit `sharing`, returning `None` otherwise.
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

    /// Builds a [`Profile`] from its four components.
    ///
    /// # Panics
    ///
    /// Panics if `sharing` asks for more than `access` and `hold` allow. In a `const` context,
    /// an invalid combination fails to compile:
    ///
    /// ```compile_fail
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
    ///         Hold::Long,
    ///         Sharing::Batch,
    ///         Priority::Background,
    ///     )
    /// };
    /// ```
    ///
    /// Idempotent writes may coalesce if the caller opts in:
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

    /// Returns a coalescing interactive read profile (`Read`, `Brief`, `Coalesce`, `Interactive`).
    ///
    /// Standard preset for keyed single-flight reads via [`Pool::share`](crate::Pool::share) or
    /// [`DynamicPool::share`](crate::DynamicPool::share).
    #[inline]
    pub const fn read() -> Profile {
        Profile::new(
            Access::Read,
            Hold::Brief,
            Sharing::Coalesce,
            Priority::Interactive,
        )
    }

    /// Returns an unshared interactive write profile (`Write`, `Brief`, `Unshared`, `Interactive`).
    #[inline]
    pub const fn write() -> Profile {
        Profile::new(
            Access::Write,
            Hold::Brief,
            Sharing::Unshared,
            Priority::Interactive,
        )
    }

    /// Returns a batching interactive read profile (`Read`, `Brief`, `Batch`, `Interactive`).
    ///
    /// Standard preset for DataLoader-style lookups via [`Pool::batch`](crate::Pool::batch) or
    /// [`DynamicPool::batch`](crate::DynamicPool::batch).
    #[inline]
    pub const fn read_batched() -> Profile {
        Profile::new(
            Access::Read,
            Hold::Brief,
            Sharing::Batch,
            Priority::Interactive,
        )
    }

    /// Returns a batching interactive write profile (`Write`, `Brief`, `Batch`, `Interactive`).
    #[inline]
    pub const fn write_batched() -> Profile {
        Profile::new(
            Access::Write,
            Hold::Brief,
            Sharing::Batch,
            Priority::Interactive,
        )
    }

    /// Returns an unshared critical profile (`Read`, `Brief`, `Unshared`, `Critical`).
    ///
    /// Intended for health probes, lease renewals, and housekeeping. Under the default policy,
    /// bypasses active exclusive drains via bypass slots.
    #[inline]
    pub const fn critical() -> Profile {
        Profile::at(Priority::Critical)
    }

    /// Returns an unshared interactive profile (`Read`, `Brief`, `Unshared`, `Interactive`).
    ///
    /// Standard preset for user-facing requests taking a permit via
    /// [`Pool::acquire`](crate::Pool::acquire).
    #[inline]
    pub const fn interactive() -> Profile {
        Profile::at(Priority::Interactive)
    }

    /// Returns an unshared background profile (`Read`, `Brief`, `Unshared`, `Background`).
    ///
    /// Queues behind interactive work until promoted by
    /// [`Policy::starvation_timeout`](crate::Policy::starvation_timeout).
    #[inline]
    pub const fn background() -> Profile {
        Profile::at(Priority::Background)
    }

    /// Returns an unshared best-effort profile (`Read`, `Brief`, `Unshared`, `BestEffort`).
    ///
    /// Rejected immediately rather than queued when no slot is free.
    #[inline]
    pub const fn best_effort() -> Profile {
        Profile::at(Priority::BestEffort)
    }

    /// Returns an exclusive maintenance profile (`Exclusive`, `Long`, `Unshared`, `Interactive`).
    ///
    /// Drains in-flight work before running alone (for migrations, index rebuilds, or
    /// checkpoints).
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

    /// Returns a copy of this profile with its priority set to `priority` (higher or lower).
    #[inline]
    pub const fn with_priority(self, priority: Priority) -> Profile {
        Profile { priority, ..self }
    }

    /// Returns a copy of this profile with its priority raised to at least `priority`.
    ///
    /// Never lowers the priority.
    #[inline]
    pub const fn promoted(self, priority: Priority) -> Profile {
        if priority.discriminant() > self.priority.discriminant() {
            self.with_priority(priority)
        } else {
            self
        }
    }

    /// Returns a copy of this profile with the sharing modes in `sharing` cleared.
    #[inline]
    pub const fn narrowed(self, sharing: Sharing) -> Profile {
        Profile {
            sharing: self.sharing.without(sharing),
            ..self
        }
    }

    /// Returns a copy of this profile with [`Sharing::Unshared`].
    #[inline]
    pub const fn unshared(self) -> Profile {
        self.narrowed(Sharing::Any)
    }
}

// Bits
impl Profile {
    /// Packs the profile into a native-endian `u32` (`[access, hold, sharing, priority]`).
    #[inline(always)]
    pub const fn to_bits(self) -> u32 {
        u32::from_ne_bytes([
            self.access.discriminant(),
            self.hold.discriminant(),
            self.sharing.discriminant(),
            self.priority.discriminant(),
        ])
    }

    /// Decodes a packed `u32` produced by [`Profile::to_bits`], returning `None` if any byte is
    /// invalid or if `sharing` exceeds what `access` and `hold` allow.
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

    /// Reinterprets a packed `u32` as a [`Profile`] without validation.
    ///
    /// # Safety
    ///
    /// `bits` must be a valid encoding for which [`Profile::from_bits`] returns `Some` (for
    /// example, a value returned by [`Profile::to_bits`] or one with valid priority bits OR'd
    /// into its priority byte).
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
    /// Returns the profile's [`Access`] level.
    #[inline]
    pub const fn access(&self) -> Access {
        self.access
    }

    /// Returns the profile's [`Hold`] duration/release class.
    #[inline]
    pub const fn hold(&self) -> Hold {
        self.hold
    }

    /// Returns the profile's [`Sharing`] mode.
    #[inline]
    pub const fn sharing(&self) -> Sharing {
        self.sharing
    }

    /// Returns the profile's [`Priority`].
    #[inline]
    pub const fn priority(&self) -> Priority {
        self.priority
    }

    /// Returns the maximum [`Sharing`] modes permitted by this profile's `access` and `hold`.
    #[inline]
    pub const fn allows(&self) -> Sharing {
        self.access.allows().and(self.hold.allows())
    }
}

impl From<Priority> for Profile {
    /// Creates an unshared brief read profile at `priority` (`Profile::critical`, `interactive`,
    /// `background`, or `best_effort`).
    fn from(priority: Priority) -> Profile {
        Profile::at(priority)
    }
}

/// The word with only the priority byte set, to OR into a packed profile.
pub(crate) const fn priority_bits(priority: Priority) -> u32 {
    u32::from_ne_bytes([0, 0, 0, priority.discriminant()])
}
