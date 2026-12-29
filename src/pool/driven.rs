//! What a driver that runs on a runtime asks of the pool beside its ticks: to be woken its own way,
//! to be handed the dispatches callers form, and the pool itself, lent.

use core::mem::ManuallyDrop;
use std::sync::Arc;

use super::{
    Pool,
    shared::{
        Notifier,
        Shared,
    },
};
use crate::scheduler::Dispatch;

/// The pool, for a dispatch the pool itself keeps: a pointer to what its handles share, which
/// keeps nothing alive, where a [`Pool`] would make a ring of the two and neither would be
/// freed. And which counts nothing: a handle that was counted for each dispatch, as a weak
/// one upgraded would be, writes the count's line twice a dispatch from every thread that
/// dispatches.
pub(crate) struct LentPool<Req, Res> {
    shared: *const Shared<Req, Res>,
}

// SAFETY: `LentPool::pool` yields a borrowed `Pool` (`Arc<Shared>`) whose lifetime is guaranteed
// by the caller, and `&Pool` can be cloned into an owned `Pool` that may drop `Shared` on any
// thread; `Shared<Req, Res>: Send + Sync` is the exact bound `Arc<Shared<Req, Res>>` requires.
unsafe impl<Req, Res> Send for LentPool<Req, Res> where Shared<Req, Res>: Send + Sync {}
// SAFETY: as for `Send`.
unsafe impl<Req, Res> Sync for LentPool<Req, Res> where Shared<Req, Res>: Send + Sync {}

impl<Req, Res> LentPool<Req, Res> {
    /// The pool, as a handle that was not counted, and so is never dropped as one.
    ///
    /// ## Safety
    ///
    /// Something holds the pool for as long as what this returns is used: a handle, or the
    /// scheduler.
    pub(crate) unsafe fn pool(&self) -> ManuallyDrop<Pool<Req, Res>> {
        // SAFETY: the pointer is `Arc::as_ptr`'s of a handle to the pool, which by the
        // caller's promise is still alive. The handle made of it here adds nothing to the
        // count, and takes nothing from it: it is not dropped.
        let shared = unsafe { Arc::from_raw(self.shared) };
        ManuallyDrop::new(Pool { shared })
    }
}

impl<Req, Res> Pool<Req, Res> {
    /// As [`on_notify`](Pool::on_notify), for a driver that wakes the scheduler differently by
    /// what the notifier does next.
    pub(crate) fn on_notify_as(&self, wake: impl Fn(Notifier) + Send + Sync + 'static) {
        let _ = self.shared.wake.set(Box::new(wake));
    }

    /// How a thread that submits hands a dispatch it formed itself to the driver's dispatch,
    /// whatever other threads are doing the same. Set once, by a driver whose dispatch may
    /// run on callers' threads. Without it every submission goes through the scheduler.
    pub(crate) fn on_direct(&self, dispatch: impl Fn(Dispatch) + Send + Sync + 'static) {
        let _ = self.shared.direct.set(Box::new(dispatch));
    }

    /// The pool, for a dispatch it keeps; see [`LentPool`].
    pub(crate) fn lend(&self) -> LentPool<Req, Res> {
        LentPool {
            shared: Arc::as_ptr(&self.shared),
        }
    }
}
