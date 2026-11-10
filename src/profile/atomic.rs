use core::{
    fmt,
    sync::atomic::{
        AtomicU32,
        Ordering,
    },
};

use crate::profile::{
    Grant,
    Profile,
    Sharing,
    Urgency,
    sharing_bits,
    urgency_bits,
};

/// ## Atomic Profile
///
/// A profile that can change while others read it, at the cost of one atomic instruction per
/// change and nothing per read.
///
/// The word is a packed [`Profile`], and every word ever stored is a valid one. [`promote`]
/// ORs urgency bits in, and because urgency is a thermometer code the result is the higher of
/// the two. [`narrow`] clears sharing bits, and a sharing that needs less is still covered;
/// [`solo`] clears them all. They touch different bytes, so they commute; none of them loops,
/// and none decodes. Each returns the profile it replaced, so the caller that actually moved it
/// can tell it did.
///
/// [`compare_exchange`] swaps one whole profile for another, for a decision that must see the
/// rest of the profile unchanged: claiming a batchable request only while it is still batchable
/// and still at the urgency it was queued under, say. It keeps no discipline of its own; a
/// caller that swaps in a lower urgency gets a lower urgency.
///
/// [`promote`]: AtomicProfile::promote
/// [`narrow`]: AtomicProfile::narrow
/// [`solo`]: AtomicProfile::solo
/// [`compare_exchange`]: AtomicProfile::compare_exchange
pub struct AtomicProfile(AtomicU32);

const _: () = assert!(
    Sharing::Singular.discriminant() == 0,
    "going solo clears the sharing byte"
);

impl AtomicProfile {
    pub const fn new(profile: Profile) -> AtomicProfile {
        AtomicProfile(AtomicU32::new(profile.to_bits()))
    }

    pub fn load(&self) -> Profile {
        Self::decode(self.0.load(Ordering::Acquire))
    }

    pub fn urgency(&self) -> Urgency {
        self.load().urgency()
    }

    pub fn sharing(&self) -> Sharing {
        self.load().sharing()
    }

    /// Raise urgency to at least `urgency`. One `fetch_or`; never lowers.
    ///
    /// Returns the profile as it was, so `prior.urgency() < urgency` means this call is the
    /// one that raised it.
    pub fn promote(&self, urgency: Urgency) -> Profile {
        Self::decode(self.0.fetch_or(urgency_bits(urgency), Ordering::AcqRel))
    }

    /// Give up these ways of sharing from now on. One `fetch_and`; never widens.
    ///
    /// Returns the profile as it was, so `prior.needs().and(grant) != Grant::None` means this
    /// call is the one that gave them up.
    pub fn narrow(&self, grant: Grant) -> Profile {
        Self::decode(self.0.fetch_and(!sharing_bits(grant), Ordering::AcqRel))
    }

    /// Share nothing from now on. One `fetch_and`.
    ///
    /// Returns the profile as it was, so `prior.sharing() != Sharing::Singular` means this
    /// call is the one that sealed it.
    pub fn solo(&self) -> Profile {
        self.narrow(Grant::Both)
    }

    /// Store `new` if the profile is still `current`. One compare-and-swap.
    ///
    /// `Ok` carries the profile that was replaced, which is `current`; `Err` carries what was
    /// found instead.
    pub fn compare_exchange(&self, current: Profile, new: Profile) -> Result<Profile, Profile> {
        self.0
            .compare_exchange(
                current.to_bits(),
                new.to_bits(),
                Ordering::AcqRel,
                Ordering::Acquire,
            )
            .map(Self::decode)
            .map_err(Self::decode)
    }

    /// [`compare_exchange`](AtomicProfile::compare_exchange) that may also fail spuriously,
    /// for loops that retry anyway.
    pub fn compare_exchange_weak(
        &self,
        current: Profile,
        new: Profile,
    ) -> Result<Profile, Profile> {
        self.0
            .compare_exchange_weak(
                current.to_bits(),
                new.to_bits(),
                Ordering::AcqRel,
                Ordering::Acquire,
            )
            .map(Self::decode)
            .map_err(Self::decode)
    }

    /// Replace the profile with `f` of it, retrying until the swap sticks. `f` returning `None`
    /// stops with `Err` of the profile it declined.
    ///
    /// This is the loop [`promote`](AtomicProfile::promote) and [`narrow`](AtomicProfile::narrow)
    /// avoid; reach for it only when the change depends on the whole profile.
    pub fn try_update<F>(&self, mut f: F) -> Result<Profile, Profile>
    where
        F: FnMut(Profile) -> Option<Profile>,
    {
        self.0
            .try_update(Ordering::AcqRel, Ordering::Acquire, |bits| {
                f(Self::decode(bits)).map(Profile::to_bits)
            })
            .map(Self::decode)
            .map_err(Self::decode)
    }

    /// The profile itself, for when nobody else can be looking.
    pub fn get_mut(&mut self) -> &mut Profile {
        // SAFETY: the word is a valid profile (see `decode`); `Profile` is four bytes with
        // alignment one, so a `u32`'s address suits it; and through `&mut Profile` only a
        // `Profile` can be written, so the word stays valid.
        unsafe { &mut *core::ptr::from_mut(self.0.get_mut()).cast::<Profile>() }
    }

    pub fn into_inner(self) -> Profile {
        Self::decode(self.0.into_inner())
    }

    fn decode(bits: u32) -> Profile {
        // SAFETY: the word was written by `new` from a `Profile`, then only ever had urgency
        // bits OR'd in by `promote`, sharing bits cleared by `narrow`, or a whole `Profile`
        // swapped in. Thermometer codes are closed under OR and a sharing that needs less is
        // still covered, so it still decodes.
        unsafe { Profile::from_bits_unchecked(bits) }
    }
}

impl From<Profile> for AtomicProfile {
    fn from(profile: Profile) -> AtomicProfile {
        AtomicProfile::new(profile)
    }
}

impl fmt::Debug for AtomicProfile {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        fmt::Debug::fmt(&Self::decode(self.0.load(Ordering::Relaxed)), f)
    }
}
