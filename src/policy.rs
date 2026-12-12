//! Scheduling policy: limits, timeouts, and admission predicates consulted by the scheduler.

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

/// Action taken when the leader of a caller-driven group ([`Pool::enter`](crate::Pool::enter))
/// drops or panics before calling [`Leader::finish`](crate::Leader::finish).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum LeaderLost {
    /// Promote the next waiting member in the group to lead on the already-held slot.
    Retry,
    /// End the group immediately; members without a response resolve to
    /// [`Entered::NoResponse`](crate::Entered::NoResponse).
    Abort,
}

/// Configuration controlling admission limits, fairness, coalescing, batching, and exclusive
/// drains.
///
/// Start from [`Policy::for_slots`] and override individual fields, or configure via
/// [`Builder`](crate::Builder). Per-priority arrays are indexed by [`Priority::index`].
#[derive(Debug, Clone, Copy)]
pub struct Policy {
    /// Maximum ordinary busy slots each priority may occupy, indexed by [`Priority::index`].
    ///
    /// Lower priorities default to smaller shares so urgent work always has room.
    pub slot_limits: [u16; 4],
    /// In-flight weight high-water mark per priority, indexed by [`Priority::index`].
    ///
    /// Requests at a priority are admitted while current in-flight weight is strictly below this
    /// limit (before adding the incoming request's weight). Values above [`Limit::WEIGHT_MAX`]
    /// (`2^30`, including `u32::MAX`) mean unbounded. Bypass and exclusive work are not weighed.
    pub weight_limits: [u32; 4],
    /// How long [`Priority::Background`] work waits behind [`Priority::Interactive`] work before
    /// being promoted ahead of it.
    ///
    /// Measured from the scheduler tick that attaches the request (or promotes it to background).
    pub starvation_timeout: Duration,
    /// How long after a coalescing group starts that latecomers at each priority may still join
    /// it, indexed by [`Priority::index`].
    ///
    /// A coalesced response may predate the latecomer's arrival by up to this duration.
    pub coalesce_window: [Duration; 4],
    /// How long a non-full batch waits for additional callers before dispatching.
    ///
    /// Measured from the scheduler tick that attaches the batch's first request. `Duration::ZERO`
    /// disables lingering.
    pub batch_linger: Duration,
    /// Number of slots that work bypassing an exclusive drain may hold concurrently.
    pub bypass_slots: u8,
    /// Maximum time an exclusive request waits for in-flight ordinary work to drain.
    ///
    /// If the timeout expires before busy slots reach zero, the scheduler enters
    /// [`ExclusiveState::Held`](crate::ExclusiveState::Held) and dispatches the exclusive job
    /// alongside any remaining stragglers. `Duration::MAX` waits indefinitely.
    pub drain_timeout: Duration,
    /// Maximum request-table prefix each priority may claim, indexed by [`Priority::index`].
    ///
    /// Requests at a priority can only claim a record within the first `limit` entries of the
    /// request table, leaving the remainder as guaranteed headroom for higher priorities. `None`
    /// uses the defaults computed by [`Policy::resolved_request_limits`].
    pub request_limits: [Option<u16>; 4],
    /// When `true`, [`Pool::raise_floor`](crate::Pool::raise_floor) rejects lower-priority work
    /// immediately (like [`Pool::shed_below`](crate::Pool::shed_below)) instead of queueing it.
    ///
    /// Defaults to `false`.
    pub reject_below_floor: bool,
    /// Predicate deciding whether a [`Profile`] may enter the pool at all.
    ///
    /// Defaults to rejecting [`Hold::OpenEnded`] so long-lived subscriptions do not pin general
    /// pool slots.
    pub accepts: fn(Profile) -> bool,
    /// Predicate deciding whether a [`Profile`] may use bypass slots during an exclusive drain.
    ///
    /// Defaults to brief, non-exclusive [`Priority::Critical`] requests.
    pub bypasses_exclusive: fn(Profile) -> bool,
    /// Callback deciding whether to retry or abort a caller-led group when its leader drops
    /// without calling [`Leader::finish`](crate::Leader::finish).
    ///
    /// Defaults to [`LeaderLost::Retry`] for [`Access::Read`] and [`LeaderLost::Abort`] for
    /// mutating access modes.
    pub on_leader_lost: fn(Profile) -> LeaderLost,
}

impl Policy {
    /// Returns a default [`Policy`] scaled for a pool with `slots` concurrency slots:
    ///
    /// - `slot_limits`: 50% best-effort, 75% background, 100% interactive and critical (minimum 1)
    /// - `weight_limits`: unbounded (`u32::MAX`)
    /// - `starvation_timeout`: 100 ms
    /// - `coalesce_window`: 1 ms for all priorities
    /// - `batch_linger`: `Duration::ZERO`
    /// - `bypass_slots`: 1, `drain_timeout`: `Duration::MAX`
    /// - `accepts`: rejects [`Hold::OpenEnded`]
    /// - `bypasses_exclusive`: allows brief non-exclusive [`Priority::Critical`]
    /// - `on_leader_lost`: retries reads, aborts writes and exclusive jobs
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
            request_limits: [None; 4],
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

    /// Returns the combined slot and weight [`Limit`] for `priority`.
    #[inline]
    pub const fn limit(&self, priority: Priority) -> Limit {
        Limit::new(
            self.slot_limits[priority.index()],
            self.weight_limits[priority.index()],
        )
    }

    /// Resolves [`Policy::request_limits`] against a request table of `capacity` entries,
    /// indexed by [`Priority::index`].
    ///
    /// Explicit overrides are clamped to `capacity`. Unset entries default to `50%`
    /// (best-effort), `75%` (background), `capacity - max(capacity / 16, 2)` (interactive), and
    /// `100%` (critical), or `capacity` for all priorities when `capacity < 8`.
    pub const fn resolved_request_limits(&self, capacity: u16) -> [u16; 4] {
        // In `u32`, where three times any capacity fits.
        let room = capacity as u32;
        let default = if capacity < 8 {
            [capacity; 4]
        } else {
            let kept = if room / 16 > 2 { room / 16 } else { 2 };
            [
                (room / 2) as u16,
                (room * 3 / 4) as u16,
                (room - kept) as u16,
                capacity,
            ]
        };
        let mut limits = default;
        let mut priority = 0;
        while priority < 4 {
            if let Some(limit) = self.request_limits[priority] {
                limits[priority] = if limit < capacity { limit } else { capacity };
            }
            priority += 1;
        }
        limits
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

    /// Returns the in-flight coalescing window for `priority`.
    #[inline]
    pub const fn coalesce_window(&self, priority: Priority) -> Duration {
        self.coalesce_window[priority.index()]
    }

    /// Evaluates [`Policy::accepts`] for `profile`.
    #[inline]
    pub fn accepts(&self, profile: Profile) -> bool {
        (self.accepts)(profile)
    }

    /// Evaluates [`Policy::bypasses_exclusive`] for `profile`.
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
        assert_eq!(policy.request_limits, [None; 4], "worked out from the room");
        assert!(!policy.reject_below_floor, "a raised floor holds work back");
    }

    #[test]
    fn each_priority_s_share_of_the_room_is_worked_out_from_the_room_unless_set() {
        let policy = Policy::for_slots(4);
        // Too little room to keep any back.
        for room in 0..8 {
            assert_eq!(policy.resolved_request_limits(room), [room; 4]);
        }
        // A half, three quarters, all but a sixteenth and at least all but two, and all.
        assert_eq!(policy.resolved_request_limits(8), [4, 6, 6, 8]);
        assert_eq!(policy.resolved_request_limits(32), [16, 24, 30, 32]);
        assert_eq!(policy.resolved_request_limits(48), [24, 36, 45, 48]);
        assert_eq!(policy.resolved_request_limits(64), [32, 48, 60, 64]);
        assert_eq!(policy.resolved_request_limits(256), [128, 192, 240, 256]);
        assert_eq!(
            policy.resolved_request_limits(u16::MAX),
            [32_767, 49_151, 61_440, u16::MAX],
            "with no overflow on the way"
        );
        for room in 8..=u16::MAX {
            let [best_effort, background, interactive, critical] =
                policy.resolved_request_limits(room);
            assert!(best_effort <= background && background <= interactive);
            assert!(interactive + 2 <= critical && critical == room, "{room}");
        }
        // Set, a limit is as set, and never more than the room.
        let set = Policy {
            request_limits: [Some(0), None, Some(1_000), Some(50)],
            ..policy
        };
        assert_eq!(set.resolved_request_limits(100), [0, 75, 100, 50]);
        assert_eq!(set.resolved_request_limits(4), [0, 4, 4, 4]);
        const AT_COMPILE_TIME: [u16; 4] = Policy::for_slots(4).resolved_request_limits(64);
        assert_eq!(AT_COMPILE_TIME, [32, 48, 60, 64]);
    }
}
