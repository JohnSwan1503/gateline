//! What the scheduler publishes for callers that go without it: its limits, its `accepts` and what
//! else of the policy they go by, as of its last tick.

use core::sync::atomic::{
    AtomicBool,
    AtomicPtr,
};

use crate::{
    profile::{
        Priority,
        Profile,
    },
    status::Limit,
    sync::{
        AtomicU64,
        Ordering,
    },
};

/// What a caller acquiring without the scheduler goes by: the scheduler's limits and `accepts`,
/// as of its last tick. Plain atomics; the scheduler stores them, callers load them. The limits
/// go through `sync`, so loom checks that a give-back reads the ones its decision to notify needs;
/// see [`wanted`].
///
/// [`wanted`]: super::give_back::wanted
pub(crate) struct PublishedPolicy {
    /// `Policy::limit` for each priority, by its index, each packed into a word of its own: an
    /// acquire loads its own rank's, and a give-back those of the ranks that wait.
    limits: [AtomicU64; 4],
    /// `Policy::accepts`, as a pointer.
    accepts: AtomicPtr<()>,
    /// Does the policy let a follower of every priority join a group in flight, for some while?
    /// Only then may work that coalesces start without the scheduler: whoever asks for the
    /// same while it is in flight can still join it.
    coalesces_in_flight: AtomicBool,
    /// `Policy::coalesce_window` for each priority, by its index, in nanoseconds: how long after a
    /// flight left a caller at that priority may still join it.
    windows: [core::sync::atomic::AtomicU64; 4],
    /// Does no priority's window ever close? Then nobody counts from the moment a flight
    /// left, and nobody reads the clock for it; see `flight::leaves`.
    windows_never_close: AtomicBool,
    /// Does the policy let a batch linger? Then a batch's linger counts from the tick
    /// that attaches its first request, and a request that batches notifies the scheduler for that
    /// tick. `true` until the scheduler has said.
    lingers: AtomicBool,
    /// Does some batch say in its key's word that it is open? A hint, for a request that
    /// batches to go by before it looks at that word, which the scheduler moves for every
    /// group of the key: the scheduler stores it as a tick ends, when it has changed.
    open_batches: AtomicBool,
    /// `Policy::reject_below_floor`: does raising the floor shed what is below it? Read by
    /// whoever raises it.
    reject_below_floor: core::sync::atomic::AtomicBool,
    /// `Policy::resolved_request_limits`: the last request index work at each priority may
    /// claim, by the priority's index. Read by whoever claims one.
    request_limits: [core::sync::atomic::AtomicU16; 4],
}

impl PublishedPolicy {
    pub(crate) fn new(limits: [Limit; 4], may_take: fn(Profile) -> bool) -> PublishedPolicy {
        PublishedPolicy {
            limits: limits.map(|limit| AtomicU64::new(limit.to_bits())),
            accepts: AtomicPtr::new(may_take as *mut ()),
            coalesces_in_flight: AtomicBool::new(false),
            windows: [const { core::sync::atomic::AtomicU64::new(0) }; 4],
            windows_never_close: AtomicBool::new(false),
            lingers: AtomicBool::new(true),
            open_batches: AtomicBool::new(false),
            reject_below_floor: core::sync::atomic::AtomicBool::new(false),
            request_limits: [const { core::sync::atomic::AtomicU16::new(u16::MAX) }; 4],
        }
    }

    /// How much of the pool's room for requests each priority may use. Stored as the limits
    /// are.
    pub(crate) fn publish_request_limits(&self, limits: [u16; 4]) {
        for (stored, limit) in self.request_limits.iter().zip(limits) {
            stored.store(limit, core::sync::atomic::Ordering::Relaxed);
        }
    }

    /// The last request index work at `priority` may claim: one load.
    #[inline(always)]
    pub(crate) fn request_limit(&self, priority: Priority) -> u16 {
        self.request_limits[priority.index()].load(core::sync::atomic::Ordering::Relaxed)
    }

    /// Whether a raised floor rejects what is below it. Stored as the limits are.
    pub(crate) fn publish_reject_below_floor(&self, reject: bool) {
        self.reject_below_floor
            .store(reject, core::sync::atomic::Ordering::Relaxed);
    }

    #[inline]
    pub(crate) fn reject_below_floor(&self) -> bool {
        self.reject_below_floor
            .load(core::sync::atomic::Ordering::Relaxed)
    }

    /// Whether the policy lets batches linger. Stored as the limits are.
    pub(crate) fn publish_lingers(&self, lingers: bool) {
        self.lingers
            .store(lingers, core::sync::atomic::Ordering::Relaxed);
    }

    #[inline]
    pub(crate) fn lingers(&self) -> bool {
        self.lingers.load(core::sync::atomic::Ordering::Relaxed)
    }

    /// Whether some batch may say in its key's word that it is open. Stored by the scheduler
    /// as a tick ends, when it has changed; a request that reads it wrong only notifies the
    /// scheduler where it need not have, or looks where it need not have.
    pub(crate) fn publish_open_batches(&self, open_batches: bool) {
        self.open_batches
            .store(open_batches, core::sync::atomic::Ordering::Relaxed);
    }

    #[inline]
    pub(crate) fn open_batches(&self) -> bool {
        self.open_batches
            .load(core::sync::atomic::Ordering::Relaxed)
    }

    /// What a flight goes by besides: each priority's coalesce window, in nanoseconds, and with
    /// them whether the policy lets followers of every priority join in flight at all. Stored as
    /// the limits are.
    pub(crate) fn publish_coalesce_windows(&self, windows: [u64; 4]) {
        for (stored, window) in self.windows.iter().zip(windows) {
            stored.store(window, core::sync::atomic::Ordering::Relaxed);
        }
        self.coalesces_in_flight.store(
            windows.iter().all(|&window| window != 0),
            core::sync::atomic::Ordering::Relaxed,
        );
        self.windows_never_close.store(
            windows.iter().all(|&window| window == u64::MAX),
            core::sync::atomic::Ordering::Relaxed,
        );
    }

    /// How long after a flight left a caller at `priority` may still join it, in nanoseconds.
    #[inline]
    pub(super) fn window(&self, priority: Priority) -> u64 {
        self.windows[priority.index()].load(core::sync::atomic::Ordering::Relaxed)
    }

    #[inline]
    pub(super) fn coalesces_in_flight(&self) -> bool {
        self.coalesces_in_flight
            .load(core::sync::atomic::Ordering::Relaxed)
    }

    #[inline]
    pub(super) fn windows_never_close(&self) -> bool {
        self.windows_never_close
            .load(core::sync::atomic::Ordering::Relaxed)
    }

    /// Store the new published policy. For the scheduler, at the start of a tick that finds its
    /// policy changed since it last stored it; so a change waits for the next tick, which a parked
    /// scheduler makes only when something notifies it or its deadline comes.
    pub(crate) fn publish(&self, limits: [Limit; 4], may_take: fn(Profile) -> bool) {
        for (stored, limit) in self.limits.iter().zip(limits) {
            stored.store(limit.to_bits(), Ordering::Relaxed);
        }
        self.accepts
            .store(may_take as *mut (), core::sync::atomic::Ordering::Release);
    }

    /// `priority`'s limit: one load.
    #[inline]
    pub(crate) fn limit(&self, priority: Priority) -> Limit {
        Limit::from_bits(self.limits[priority.index()].load(Ordering::Relaxed))
    }

    #[inline]
    pub(crate) fn accepts(&self, profile: Profile) -> bool {
        let may_take = self.accepts.load(core::sync::atomic::Ordering::Acquire);
        // SAFETY: only `new` and `publish` store here, each a `fn(Profile) -> bool` cast to a
        // pointer, so this is that function pointer back.
        let may_take = unsafe { core::mem::transmute::<*mut (), fn(Profile) -> bool>(may_take) };
        may_take(profile)
    }
}
