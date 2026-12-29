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
    ///
    /// `Duration::MAX` never closes: a follower joins for as long as the work is in flight. Where
    /// every priority's is that, a caller that starts shared work reads no clock for it, which
    /// is about half of what the call costs it when nobody else asks.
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
    /// How much of the pool's room for requests each priority may use, by
    /// [`Priority::index`]: work at a priority is taken only while one of the pool's first
    /// so many requests is free, and is told the pool is full otherwise. What lies past a
    /// priority's limit is headroom for the priorities above it, which nothing at that
    /// priority or below can use up: a flood of background work cannot leave the pool with no
    /// room for a critical request to wait in.
    ///
    /// `None`, the default, takes the limit from the pool's room: half of it for best-effort
    /// work, three quarters for background work, all but a sixteenth, and at least all but
    /// two, for interactive work, and all of it for critical work; and all of it for every
    /// priority in a pool with room for fewer than eight. A limit past the pool's room is
    /// the pool's room. See [`resolved_request_limits`](Policy::resolved_request_limits).
    pub request_limits: [Option<u16>; 4],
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

    /// What `priority` may hold: its slots and its weight limit.
    #[inline]
    pub const fn limit(&self, priority: Priority) -> Limit {
        Limit::new(
            self.slot_limits[priority.index()],
            self.weight_limits[priority.index()],
        )
    }

    /// [`request_limits`](Policy::request_limits) for a pool with room for `capacity`
    /// requests, by [`Priority::index`]: each priority's limit as set, and no more than the
    /// capacity; or, where none is set, half the capacity, three quarters of it, all but a
    /// sixteenth and at least all but two, and all of it, from the least urgent up. A pool
    /// with room for fewer than eight keeps none of it back.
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

#[cfg(all(test, not(loom)))]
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
