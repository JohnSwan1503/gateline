//! What the scheduler publishes for callers that go without it: its limits and what else of the
//! policy they go by, and whether a tick leaves the pool with no room.

use std::time::Duration;

use super::Core;
use crate::profile::Priority;

impl<Req, Res> Core<Req, Res> {
    /// Say whether this tick leaves the pool with no room for interactive work, if that
    /// has changed: what a submission goes by before it looks for itself. One load of the
    /// pool status, and a store when the pool has filled or emptied since the last tick.
    #[inline]
    pub(super) fn publish_tight(&mut self) {
        let limit = self.published.0[Priority::Interactive.index()];
        let tight = !self
            .shared
            .status
            .load()
            .admits(Priority::Interactive, limit);
        if tight != self.tight {
            self.tight = tight;
            self.shared
                .tight
                .store(tight, core::sync::atomic::Ordering::Relaxed);
        }
    }

    /// Permits taken without the scheduler go by its limits and `accepts`: store them again if
    /// the policy has changed since. One test of a flag when nobody has had the policy to
    /// change, as on nearly every tick.
    #[inline]
    pub(super) fn publish_policy(&mut self) {
        if self.policy_lent {
            self.policy_lent = false;
            self.publish_changes();
        }
    }

    /// [`publish_policy`](Core::publish_policy), once the policy has been lent out: what
    /// callers go by is worked out again, and stored if it is not what was stored last.
    ///
    /// A give-back decides whether to notify the scheduler by the limits, read after the pool
    /// status word it moved; see `acquire::wanted`. So once new limits are stored, the marks
    /// already in the pool status are marked again, one `fetch_or` that changes no bit: a
    /// give-back whose word comes after it reads the new limits, and one whose word came before
    /// is in the word this tick takes by.
    #[cold]
    #[inline(never)]
    fn publish_changes(&mut self) {
        let (limits, may_take) = (self.policy.every_limit(), self.policy.accepts);
        let windows = self.policy.coalesce_windows();
        let lingers = self.policy.batch_linger != Duration::ZERO;
        let rejects = self.policy.reject_below_floor;
        // As set, not as resolved: the pool's room does not change, so the limits as set say
        // whether the resolved ones would.
        let room = self.policy.request_limits;
        if limits != self.published.0
            || !core::ptr::fn_addr_eq(may_take, self.published.1)
            || windows != self.published.2
            || lingers != self.published.3
            || rejects != self.published.4
            || room != self.published.5
        {
            self.shared.published.publish(limits, may_take);
            self.shared.published.publish_coalesce_windows(windows);
            self.shared.published.publish_lingers(lingers);
            self.shared.published.publish_reject_below_floor(rejects);
            self.shared.published.publish_request_limits(
                self.policy
                    .resolved_request_limits(self.shared.requests.capacity()),
            );
            self.published = (limits, may_take, windows, lingers, rejects, room);
            if self.queued != 0 {
                self.shared.status.queue(self.queued);
            }
        }
    }
}
