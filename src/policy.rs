//! The knobs. Plain data indexed by [`Urgency::index`], plus two predicates a pool may
//! replace, so a decision is a table lookup or a function call and never a lock.

use core::time::Duration;

use crate::profile::{
    Effect,
    Hold,
    Profile,
    Urgency,
};

/// ## Lost
///
/// What becomes of a trip whose leader, a caller running it under
/// [`Pool::enter`](crate::Pool::enter), went away before finishing it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Lost {
    /// The next member still waiting leads it, on the slot it holds.
    Relead,
    /// The trip ends, and members the leader had not answered read unanswered: the work may or
    /// may not have applied.
    Unanswered,
}

/// ## Policy
///
/// What the scheduler consults. Build one with [`Policy::for_slots`] and change fields.
#[derive(Debug, Clone, Copy)]
pub struct Policy {
    /// Ordinary slots each urgency may hold at once, by [`Urgency::index`]. Lower urgencies
    /// get a smaller share, so the pool keeps room for what matters when it is busy.
    pub limits: [u16; 4],
    /// How long steady foreground traffic may keep deferred work waiting before deferred work
    /// goes first. It counts from the scheduler's pass that admits the work, not from its
    /// submission, which reads no clock: a wake of the scheduler later, at most, and up to a
    /// pass earlier for work pushed while that pass runs. Work promoted to deferred counts from
    /// the pass that moves it.
    pub patience: Duration,
    /// How long after a trip departs a rider may still join it, by the rider's urgency. Its
    /// answer may then predate its arrival by this much.
    pub ride_window: [Duration; 4],
    /// How long a batch that still has room is held back to let it grow. It counts from the
    /// scheduler's pass that admits the batch's first request, as `patience` does; a batch
    /// admitted while the hold was zero is not held.
    pub batch_hold: Duration,
    /// Slots that work the fence lets past may hold beside an exclusive job.
    pub beside: u16,
    /// How long an exclusive job waits for the ordinary slots to drain. Once it has waited
    /// this long the scheduler holds the fence and sends it anyway, beside the stragglers,
    /// which is this policy's call to make: the job then runs alongside whatever had not
    /// finished. `Duration::MAX` waits for ever.
    pub fence_patience: Duration,
    /// May this profile take a general slot at all? The default keeps open-ended holds out.
    pub may_take: fn(Profile) -> bool,
    /// May this profile go past a raised fence? The default lets brief critical work past.
    pub passes_fence: fn(Profile) -> bool,
    /// What becomes of a trip of this profile, the leader's, when a caller leading it goes away
    /// mid-flight. The default re-leads reads, and ends anything that changes state, since
    /// running a write again may apply it twice.
    pub on_lost: fn(Profile) -> Lost,
}

impl Policy {
    /// Sensible knobs for a pool of `slots` slots: opportunistic work may hold half of them,
    /// deferred three quarters, interactive and critical all, and never none; a tenth of a
    /// second of patience; a millisecond's ride window; no batch hold; one slot beside an
    /// exclusive job, which waits for the drain for ever.
    pub const fn for_slots(slots: u16) -> Policy {
        Policy {
            limits: [
                at_least_one(slots / 2),
                at_least_one(slots / 4 * 3),
                slots,
                slots,
            ],
            patience: Duration::from_millis(100),
            ride_window: [Duration::from_millis(1); 4],
            batch_hold: Duration::ZERO,
            beside: 1,
            fence_patience: Duration::MAX,
            may_take: |profile| !matches!(profile.hold(), Hold::OpenEnded),
            passes_fence: |profile| {
                matches!(profile.urgency(), Urgency::Critical)
                    && matches!(profile.hold(), Hold::Brief)
                    && !matches!(profile.effect(), Effect::Exclusive)
            },
            on_lost: |profile| match profile.effect() {
                Effect::ReadOnly => Lost::Relead,
                _ => Lost::Unanswered,
            },
        }
    }

    #[inline]
    pub const fn limit(&self, urgency: Urgency) -> u16 {
        self.limits[urgency.index()]
    }

    #[inline]
    pub const fn ride_window(&self, urgency: Urgency) -> Duration {
        self.ride_window[urgency.index()]
    }

    #[inline]
    pub fn may_take(&self, profile: Profile) -> bool {
        (self.may_take)(profile)
    }

    #[inline]
    pub fn passes_fence(&self, profile: Profile) -> bool {
        (self.passes_fence)(profile)
    }
}

/// A share of the slots, but never none: a tiny pool still serves every urgency.
const fn at_least_one(slots: u16) -> u16 {
    if slots == 0 { 1 } else { slots }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::profile::Sharing;

    #[test]
    fn defaults_keep_room_and_let_the_right_work_past() {
        let policy = Policy::for_slots(8);
        assert_eq!(policy.limits, [4, 6, 8, 8]);
        assert_eq!(
            Policy::for_slots(1).limits,
            [1, 1, 1, 1],
            "never a share of none"
        );
        assert_eq!(Policy::for_slots(2).limits, [1, 1, 2, 2]);
        assert_eq!(policy.limit(Urgency::Opportunistic), 4);
        assert_eq!(policy.limit(Urgency::Critical), 8);
        assert!(policy.may_take(Profile::read()));
        let feed = Profile::new(
            Effect::ReadOnly,
            Hold::OpenEnded,
            Sharing::Rideable,
            Urgency::Interactive,
        );
        assert!(
            !policy.may_take(feed),
            "open-ended holds stay out of general slots"
        );
        let probe = Profile::read().with_urgency(Urgency::Critical);
        assert!(policy.passes_fence(probe), "brief critical work passes");
        assert!(
            !policy.passes_fence(Profile::read()),
            "interactive does not"
        );
        let migration = Profile::new(
            Effect::Exclusive,
            Hold::Brief,
            Sharing::Singular,
            Urgency::Critical,
        );
        assert!(!policy.passes_fence(migration), "nor another exclusive job");
        assert_eq!(
            policy.ride_window(Urgency::Deferred),
            Duration::from_millis(1)
        );
        assert_eq!(policy.fence_patience, Duration::MAX, "waits for the drain");
    }
}
