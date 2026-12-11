//! The knobs. Plain data indexed by [`Priority::index`], plus two predicates a pool may
//! replace, so a decision is a table lookup or a function call and never a lock.

use core::time::Duration;

use crate::{
    profile::{
        Access,
        Hold,
        Priority,
        Profile,
    },
    status::Limit,
};

/// What becomes of a group whose leader, a caller running it under
/// [`Pool::enter`](crate::Pool::enter), went away before finishing it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum LeaderLost {
    /// The next member still waiting leads it, on the slot it holds.
    Retry,
    /// The group ends, and members the leader had not responded to read no response: the work may
    /// or may not have applied.
    Abort,
}

/// What the scheduler consults. Build one with [`Policy::for_slots`] and change fields.
#[derive(Debug, Clone, Copy)]
pub struct Policy {
    /// Ordinary slots each priority may hold at once, by [`Priority::index`]. Lower priorities
    /// get a smaller share, so the pool keeps room for what matters when it is busy.
    pub slot_limits: [u16; 4],
    /// The weight in flight at which each priority stops being admitted, by [`Priority::index`]:
    /// work at a priority goes while the weight of the work that holds ordinary slots, a
    /// [`Submission`](crate::Submission)'s `weight` each, is below its weight limit. A high-water
    /// mark: what is admitted is not weighed against it, so the weight in flight passes a limit by
    /// less than one group's weight, and a hard bound is a limit that much lower. `u32::MAX` is no
    /// limit, and no limit is above [`Limit::WEIGHT_MAX`], 2^30. Work that bypasses the exclusive
    /// state, and the exclusive job behind it, is not weighed.
    pub weight_limits: [u32; 4],
    /// How long steady foreground traffic may keep background work waiting before background work
    /// goes first. It counts from the scheduler's tick that attaches the work, not from its
    /// submission, which reads no clock: a wake of the scheduler later, at most, and up to a
    /// tick earlier for work pushed while that tick runs. Work promoted to background counts from
    /// the tick that moves it.
    pub starvation_timeout: Duration,
    /// How long after a group starts a follower may still join it, by the follower's priority. Its
    /// response may then predate its arrival by this much.
    pub coalesce_window: [Duration; 4],
    /// How long a batch that still has room lingers to grow. It counts from the scheduler's tick
    /// that attaches the batch's first request, as `starvation_timeout` does; a batch whose first
    /// request was attached while the linger was zero does not linger.
    pub batch_linger: Duration,
    /// Slots that work bypassing the exclusive state may hold.
    pub bypass_slots: u8,
    /// How long an exclusive job waits for the ordinary slots to drain. Once it has waited
    /// this long the scheduler holds exclusive and sends it anyway, beside the stragglers,
    /// which is this policy's call to make: the job then runs alongside whatever had not
    /// finished. `Duration::MAX` waits for ever.
    pub drain_timeout: Duration,
    /// Does a raised floor reject the work below it, where by default it holds it back?
    /// `false` by default: [`Pool::raise_floor`](crate::Pool::raise_floor) makes work below
    /// the floor wait, and it goes once the floor comes down. With `true`, `raise_floor` sheds
    /// as [`Pool::shed_below`](crate::Pool::shed_below) does: work below the floor is told so
    /// at once, and what waits already is rejected. Read as the floor is raised, by the policy
    /// the scheduler last ticked with: a change leaves a floor that stands as it was raised.
    pub reject_below_floor: bool,
    /// May this profile take a general slot at all? The default keeps open-ended holds out.
    pub accepts: fn(Profile) -> bool,
    /// May this profile bypass the exclusive state? The default lets brief critical work bypass it.
    pub bypasses_exclusive: fn(Profile) -> bool,
    /// What becomes of a group of this profile, the leader's, when a caller leading it goes away
    /// mid-flight. The default retries reads, and ends anything that changes state, since
    /// running a write again may apply it twice.
    pub on_leader_lost: fn(Profile) -> LeaderLost,
}

impl Policy {
    /// Sensible knobs for a pool of `slots` slots: best-effort work may hold half of them,
    /// background three quarters, interactive and critical all, and never none; no weight limits; a
    /// tenth of a second of starvation timeout; a millisecond's coalesce window; no batch linger;
    /// one bypass slot beside an exclusive job, which waits for the drain for ever.
    pub const fn for_slots(slots: u16) -> Policy {
        Policy {
            slot_limits: [
                at_least_one(slots / 2),
                at_least_one(slots / 4 * 3),
                slots,
                slots,
            ],
            weight_limits: [u32::MAX; 4],
            starvation_timeout: Duration::from_millis(100),
            coalesce_window: [Duration::from_millis(1); 4],
            batch_linger: Duration::ZERO,
            bypass_slots: 1,
            drain_timeout: Duration::MAX,
            reject_below_floor: false,
            accepts: |profile| !matches!(profile.hold(), Hold::OpenEnded),
            bypasses_exclusive: |profile| {
                matches!(profile.priority(), Priority::Critical)
                    && matches!(profile.hold(), Hold::Brief)
                    && !matches!(profile.access(), Access::Exclusive)
            },
            on_leader_lost: |profile| match profile.access() {
                Access::Read => LeaderLost::Retry,
                _ => LeaderLost::Abort,
            },
        }
    }

    /// What `priority` may hold: its slots and its weight limit.
    #[inline]
    pub const fn limit(&self, priority: Priority) -> Limit {
        Limit::new(
            self.slot_limits[priority.index()],
            self.weight_limits[priority.index()],
        )
    }

    /// Every priority's limit, by [`Priority::index`].
    pub(crate) fn every_limit(&self) -> [Limit; 4] {
        Priority::ALL.map(|priority| self.limit(priority))
    }

    /// May a follower of every priority join a group in flight, for some while?
    pub(crate) fn coalesces_in_flight(&self) -> bool {
        self.coalesce_window.iter().all(|window| !window.is_zero())
    }

    /// Each priority's coalesce window in whole nanoseconds, by its index, for callers that join
    /// a flight without the scheduler: saturating, and never zero for a window that is not.
    pub(crate) fn coalesce_windows(&self) -> [u64; 4] {
        self.coalesce_window.map(|window| {
            let nanos = u64::try_from(window.as_nanos()).unwrap_or(u64::MAX);
            if window.is_zero() { 0 } else { nanos.max(1) }
        })
    }

    /// How long after a group starts a follower at `priority` may still join it.
    #[inline]
    pub const fn coalesce_window(&self, priority: Priority) -> Duration {
        self.coalesce_window[priority.index()]
    }

    /// May `profile` take a general slot at all? Calls the [`accepts`](Policy::accepts)
    /// field.
    #[inline]
    pub fn accepts(&self, profile: Profile) -> bool {
        (self.accepts)(profile)
    }

    /// May `profile` bypass the exclusive state? Calls the
    /// [`bypasses_exclusive`](Policy::bypasses_exclusive) field.
    #[inline]
    pub fn bypasses_exclusive(&self, profile: Profile) -> bool {
        (self.bypasses_exclusive)(profile)
    }
}

/// A share of the slots, but never none: a tiny pool still serves every priority.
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
        assert_eq!(policy.slot_limits, [4, 6, 8, 8]);
        assert_eq!(
            Policy::for_slots(1).slot_limits,
            [1, 1, 1, 1],
            "never a share of none"
        );
        assert_eq!(Policy::for_slots(2).slot_limits, [1, 1, 2, 2]);
        assert_eq!(policy.limit(Priority::BestEffort), Limit::slots(4));
        assert_eq!(policy.limit(Priority::Critical), Limit::slots(8));
        let limited = Policy {
            weight_limits: [10, 20, u32::MAX, u32::MAX],
            ..policy
        };
        assert_eq!(limited.limit(Priority::Background), Limit::new(6, 20));
        assert_eq!(
            limited.every_limit(),
            [
                Limit::new(4, 10),
                Limit::new(6, 20),
                Limit::slots(8),
                Limit::slots(8)
            ]
        );
        assert!(policy.accepts(Profile::read()));
        let feed = Profile::new(
            Access::Read,
            Hold::OpenEnded,
            Sharing::Coalesce,
            Priority::Interactive,
        );
        assert!(
            !policy.accepts(feed),
            "open-ended holds stay out of general slots"
        );
        let probe = Profile::read().with_priority(Priority::Critical);
        assert!(
            policy.bypasses_exclusive(probe),
            "brief critical work bypasses"
        );
        assert!(
            !policy.bypasses_exclusive(Profile::read()),
            "interactive does not"
        );
        let migration = Profile::new(
            Access::Exclusive,
            Hold::Brief,
            Sharing::Unshared,
            Priority::Critical,
        );
        assert!(
            !policy.bypasses_exclusive(migration),
            "nor another exclusive job"
        );
        assert_eq!(
            policy.coalesce_window(Priority::Background),
            Duration::from_millis(1)
        );
        assert_eq!(policy.drain_timeout, Duration::MAX, "waits for the drain");
    }
}
