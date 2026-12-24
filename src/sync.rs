//! Atomics and cells from `core`, or from `loom` under `--cfg loom`, so the lock-free parts can be
//! model-checked as the code they ship as. Only the primitives loom checks go through here: the
//! park state, the ring, the stack, the waker, the handoff, the readers, the node's generation,
//! leader and link, which loom checks against the reader word, the node's grant word, the pool
//! status, which loom checks against the park state for acquires, the limits acquires go by, which
//! loom checks against the pool status, and the group word, which loom checks for a follower that
//! joins as its runner ends the group. The other words use `core` directly.
//!
//! One instruction is not the one shipped: the read of the top that a put on the stack begins
//! with is a load, and under loom a `fetch_or` of no bits, since loom cannot follow a load
//! ahead of a compare-and-swap. Any value serves a put there, as `queue::stack` says.
//!
//! Check with:
//!
//! ```text
//! RUSTFLAGS="--cfg loom" cargo test -p gateline --lib loom_
//! ```

#[cfg(not(loom))]
pub(crate) use core::sync::atomic::{
    AtomicU8,
    AtomicU16,
    AtomicU32,
    AtomicU64,
    AtomicUsize,
    Ordering,
    fence,
};

#[cfg(loom)]
pub(crate) use loom::{
    cell::UnsafeCell,
    sync::atomic::{
        AtomicU8,
        AtomicU16,
        AtomicU32,
        AtomicU64,
        AtomicUsize,
        Ordering,
        fence,
    },
};

/// `core::cell::UnsafeCell` with loom's shape: every access goes through a closure, so the
/// same code can be checked and shipped.
#[cfg(not(loom))]
pub(crate) struct UnsafeCell<T>(core::cell::UnsafeCell<T>);

#[cfg(not(loom))]
impl<T> UnsafeCell<T> {
    pub(crate) const fn new(value: T) -> UnsafeCell<T> {
        UnsafeCell(core::cell::UnsafeCell::new(value))
    }

    #[inline(always)]
    pub(crate) fn with<R>(&self, f: impl FnOnce(*const T) -> R) -> R {
        f(self.0.get())
    }

    #[inline(always)]
    pub(crate) fn with_mut<R>(&self, f: impl FnOnce(*mut T) -> R) -> R {
        f(self.0.get())
    }
}
