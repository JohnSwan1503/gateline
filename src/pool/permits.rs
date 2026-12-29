//! Slots a caller runs its own work under: `acquire` and its kin.

use super::{
    Pool,
    error::TryAcquireError,
    shared::Notifier,
};
use crate::{
    acquire,
    acquire::{
        Acquire,
        OwnedAcquire,
        OwnedPermit,
        Permit,
    },
    profile::Profile,
};

impl<Req, Res> Pool<Req, Res> {
    /// A slot to run work under in the caller itself, with no runner between. Await what
    /// this returns for the [`Permit`](crate::Permit), or for why there is none: an
    /// [`Error`](crate::Error). The request takes its place in line here, not when
    /// it is first polled, so callers are served in the order they asked.
    ///
    /// If the pool status admits `profile`'s priority under the policy's limit, and the scheduler
    /// holds no group waiting at that priority or above, the slot is taken here and then: one
    /// `fetch_add` and one `fetch_or`, with no request index, no queue and no wake, and the
    /// [`Acquire`] is ready at once. Otherwise the request goes to the scheduler, at its
    /// priority, like any other, and its dispatch is granted to this caller rather than handed
    /// to the dispatch closure. If that route needs a request index and there is none, the
    /// [`Acquire`] holds nothing, and says [`Error::Full`](crate::Error::Full) the
    /// first time it is polled. If the pool is shedding work of this priority
    /// ([`shed_below`](Pool::shed_below)), it holds nothing either, takes no request index
    /// and goes nowhere near the scheduler, and says
    /// [`Error::Rejected`](crate::Error::Rejected). And a pool whose [`Scheduler`] has gone
    /// gives no slot at all, free or not: [`Error::Closed`](crate::Error::Closed), to an
    /// acquire that waited as it went and to every one after.
    ///
    /// One request that waits is not the scheduler's to attach. Under a driver whose scheduler
    /// sleeps with nothing to order, interactive or critical work that finds no room waits
    /// in a place of its own, and whoever next gives a slot back hands it that slot, count
    /// and all, if the scheduler would have: no tick, and no wake but the caller's. A second
    /// waiter puts both in the scheduler's hands, in the order they came. And an acquire the
    /// scheduler finds to be all that waits, it treats the same: a slot at once if there is
    /// one, with no group to retire, or that place to wait in. Either needs a request index
    /// too.
    ///
    /// The fast path does not jump groups the scheduler is holding at this priority or above: the
    /// scheduler marks their ranks in the pool status before it leaves them waiting, in the word
    /// the acquire adds to. What it can pass is what the scheduler has not yet seen: a request
    /// pushed and not yet popped, for at most the scheduler's next tick; and a batch that lingers
    /// to grow, which the scheduler lets the queue behind pass too. An exclusive job never takes
    /// the fast path, and nothing does while the exclusive state is active. An acquire that waits
    /// as the sole waiter passes less: it takes that place only once the scheduler has seen
    /// everything that notified it, and gives it up to the scheduler when anything more is pushed:
    /// at the push's notification, or at the next slot given back, which finds the rank the push
    /// marked.
    ///
    /// The fast path goes by the policy as of the scheduler's last tick: a change through
    /// [`Scheduler::policy_mut`] reaches it at the next tick, which a parked scheduler makes
    /// only when something notifies it or its deadline comes.
    ///
    /// An acquire shares nothing: it carries no key, so it coalesces and batches with nothing, and
    /// the fast path never needs the key table.
    ///
    /// ```
    /// use std::{
    ///     task::{
    ///         Context,
    ///         Poll,
    ///         Waker,
    ///     },
    ///     time::Instant,
    /// };
    ///
    /// use gateline::{
    ///     Policy,
    ///     Pool,
    ///     profile::Profile,
    /// };
    ///
    /// let (pool, mut scheduler) = Pool::<(), ()>::new(1, 8, Policy::for_slots(1));
    /// let mut cx = Context::from_waker(Waker::noop());
    ///
    /// // Room: the slot is taken at once, and the caller works under it.
    /// let Poll::Ready(Ok(permit)) = pool.acquire(Profile::write()).poll(&mut cx) else {
    ///     panic!("taken at once")
    /// };
    /// assert_eq!(permit.slot(), 1);
    ///
    /// // No room: the next acquire waits for the scheduler, in priority order with the rest.
    /// let mut next = pool.acquire(Profile::write());
    /// assert!(next.poll(&mut cx).is_pending());
    /// scheduler.tick(Instant::now(), &mut |_| {
    ///     unreachable!("acquires are not dispatched")
    /// });
    ///
    /// // The first permit drops, the scheduler grants the slot to the waiting caller.
    /// drop(permit);
    /// scheduler.tick(Instant::now(), &mut |_| unreachable!());
    /// let Poll::Ready(Ok(permit)) = next.poll(&mut cx) else {
    ///     panic!("granted")
    /// };
    /// assert_eq!(permit.slot(), 1);
    /// ```
    ///
    /// [`Scheduler`]: crate::Scheduler
    /// [`Scheduler::policy_mut`]: crate::Scheduler::policy_mut
    #[inline(always)]
    pub fn acquire(&self, profile: Profile) -> Acquire<'_, Req, Res> {
        self.acquire_weighted(profile, 1)
    }

    /// [`acquire`](Pool::acquire), for work that weighs `weight` rather than one: what it adds to
    /// the weight in flight while the permit is held, which the policy's weight limits are read
    /// against. One `fetch_add` still: the slot and the weight are taken together, and given
    /// back together.
    ///
    /// ```
    /// use std::{
    ///     task::{
    ///         Context,
    ///         Poll,
    ///         Waker,
    ///     },
    ///     time::Instant,
    /// };
    ///
    /// use gateline::{
    ///     Policy,
    ///     Pool,
    ///     profile::Profile,
    /// };
    ///
    /// // Four slots, and work goes while less than ten is in flight.
    /// let policy = Policy {
    ///     weight_limits: [10; 4],
    ///     ..Policy::for_slots(4)
    /// };
    /// let (pool, mut scheduler) = Pool::<(), ()>::new(4, 8, policy);
    /// let mut cx = Context::from_waker(Waker::noop());
    ///
    /// let Poll::Ready(Ok(heavy)) = pool.acquire_weighted(Profile::write(), 12).poll(&mut cx) else {
    ///     panic!("nothing was in flight")
    /// };
    /// assert_eq!(pool.status().weight(), 12);
    ///
    /// // Three slots are free, but the weight in flight is over the weight limit: the next one
    /// // waits.
    /// let mut next = pool.acquire(Profile::write());
    /// assert!(next.poll(&mut cx).is_pending());
    ///
    /// // It goes once the heavy work is done, by the scheduler's next tick.
    /// drop(heavy);
    /// assert_eq!(pool.status().weight(), 0);
    /// scheduler.tick(Instant::now(), &mut |_| unreachable!());
    /// assert!(next.poll(&mut cx).is_ready());
    /// ```
    // Always inline, as `acquire` is: what is left here is the take that finds room, a
    // `fetch_add` and a `fetch_or` and what decides them, and in the caller it is compiled with
    // the profile it was asked for and the poll and the drop that follow, in registers.
    // Everything else an acquire may do is a call from here.
    #[inline(always)]
    pub fn acquire_weighted(&self, profile: Profile, weight: u16) -> Acquire<'_, Req, Res> {
        match acquire::take(&self.shared, profile, weight) {
            Ok(slot) => {
                probe!(AcquireFast);
                Acquire::ready(self, slot, weight)
            }
            Err(failed) => self.acquire_queued(profile, weight, failed),
        }
    }

    /// An acquire the fast path took no slot for: it waits as the sole waiter or with the
    /// scheduler, or is told the pool is full or shedding. Out of line, so that the take
    /// before it is all a caller with room compiles in.
    #[inline(never)]
    fn acquire_queued(
        &self,
        profile: Profile,
        weight: u16,
        failed: acquire::TakeFailed,
    ) -> Acquire<'_, Req, Res> {
        let shared = &*self.shared;
        if failed.rejected {
            return self.acquire_rejected(failed.owed);
        }
        let owed = failed.owed;
        probe!(AcquireQueued);
        let Some(index) = shared.claim_request(profile.priority()) else {
            // The notification the fast path's undo owed, with no submission to make it; the caller
            // runs on with the error.
            if owed {
                shared.notify_as(Notifier::RunsOn);
            }
            return Acquire::full(self);
        };
        let node = shared.requests.get(index);
        node.reset_acquire(profile, weight);
        debug_assert!(
            !shared.requests.record(index).response.is_full()
                && !shared.requests.record(index).payload.is_full(),
            "a released index leaves its cells empty"
        );
        match acquire::wait_as_sole_waiter(shared, index, profile, weight, owed) {
            acquire::Wait::SoleWaiter => {}
            acquire::Wait::Took(slot) => {
                // Nobody ever saw the request.
                acquire::free(shared, index);
                return Acquire::ready(self, slot, weight);
            }
            acquire::Wait::Queue { owed } => {
                shared.push_acquire(index, profile, owed, failed.mark);
            }
        }
        Acquire::queued(self, index)
    }

    /// An acquire the pool is shedding: it claims no request and is never sent to the
    /// scheduler, which would only reject it. The notification the fast path's undo owed is
    /// made here, with no submission to make it.
    #[cold]
    #[inline(never)]
    fn acquire_rejected(&self, owed: bool) -> Acquire<'_, Req, Res> {
        if owed {
            self.shared.notify_as(Notifier::RunsOn);
        }
        Acquire::rejected(self)
    }

    /// [`acquire`](Pool::acquire), for a permit that holds a handle to the pool where a
    /// [`Permit`](crate::Permit) borrows it: an [`OwnedPermit`](crate::OwnedPermit), which has
    /// no lifetime, so it goes into a spawned task, or into a struct beside what it guards.
    ///
    /// It costs what `acquire` costs and one clone of the handle, made here: the permit takes
    /// the handle its acquire had. That is a write to the pool's count of handles as the slot
    /// is asked for and another as the permit drops, on a line every caller that takes an owned
    /// permit writes. Where a borrow will do, `acquire` makes neither.
    ///
    /// ```
    /// use std::{
    ///     task::{
    ///         Context,
    ///         Poll,
    ///         Waker,
    ///     },
    ///     thread,
    /// };
    ///
    /// use gateline::{
    ///     Pool,
    ///     profile::Profile,
    /// };
    ///
    /// let (pool, _scheduler) = Pool::slots(2).unstarted();
    /// let mut cx = Context::from_waker(Waker::noop());
    ///
    /// let Poll::Ready(Ok(permit)) = pool.acquire_owned(Profile::write()).poll(&mut cx) else {
    ///     panic!("taken at once")
    /// };
    /// assert_eq!(pool.status().busy(), 1);
    ///
    /// // It borrows nothing, so it goes to another thread, which works under the slot and
    /// // gives it back.
    /// let worker = thread::spawn(move || {
    ///     let slot = permit.slot();
    ///     drop(permit);
    ///     slot
    /// });
    /// assert!((1..=2).contains(&worker.join().unwrap()));
    /// assert_eq!(pool.status().busy(), 0);
    /// ```
    pub fn acquire_owned(&self, profile: Profile) -> OwnedAcquire<Req, Res> {
        self.acquire_owned_weighted(profile, 1)
    }

    /// [`acquire_owned`](Pool::acquire_owned), for work that weighs `weight` rather than one;
    /// see [`acquire_weighted`](Pool::acquire_weighted).
    pub fn acquire_owned_weighted(&self, profile: Profile, weight: u16) -> OwnedAcquire<Req, Res> {
        OwnedAcquire::new(self.clone(), profile, weight)
    }

    /// Tries to acquire a slot immediately on the lock-free fast path without queueing or
    /// claiming a request record.
    ///
    /// Returns [`TryAcquireError::Rejected`] if the pool is shedding this priority
    /// ([`Pool::shed_below`]) or [`Policy::accepts`] rejects `profile`. Returns
    /// [`TryAcquireError::Busy`] when no slot can be taken immediately — because slot or weight
    /// limits are reached, waiters are queued at or above this priority, a non-shedding floor is
    /// raised, an exclusive drain is active, or `profile` requires the scheduler (such as
    /// [`Access::Exclusive`] or a drain bypass). Returns [`TryAcquireError::Closed`] once the
    /// pool's [`Scheduler`] has gone, whether or not a slot is free.
    ///
    /// For the queueing counterpart, see [`Pool::acquire`].
    ///
    /// ```
    /// use gateline::{
    ///     Pool,
    ///     TryAcquireError,
    ///     profile::{
    ///         Priority,
    ///         Profile,
    ///     },
    /// };
    ///
    /// let (pool, _scheduler) = Pool::slots(1).unstarted();
    ///
    /// let permit = pool.try_acquire(Profile::interactive()).expect("slot free");
    /// assert_eq!(permit.slot(), 1);
    /// assert_eq!(
    ///     pool.try_acquire(Profile::interactive()).unwrap_err(),
    ///     TryAcquireError::Busy
    /// );
    ///
    /// drop(permit);
    /// pool.shed_below(Priority::Interactive);
    /// assert_eq!(
    ///     pool.try_acquire(Profile::background()).unwrap_err(),
    ///     TryAcquireError::Rejected
    /// );
    /// ```
    ///
    /// [`Access::Exclusive`]: crate::profile::Access::Exclusive
    /// [`Policy::accepts`]: crate::Policy::accepts
    /// [`Scheduler`]: crate::Scheduler
    #[inline(always)]
    pub fn try_acquire(&self, profile: Profile) -> Result<Permit<'_, Req, Res>, TryAcquireError> {
        self.try_acquire_weighted(profile, 1)
    }

    /// Tries to acquire a slot with `weight` charged against weight limits immediately without
    /// queueing.
    ///
    /// See [`Pool::try_acquire`] for error conditions and [`Pool::acquire_weighted`] for the
    /// queueing counterpart and weight accounting.
    #[inline(always)]
    pub fn try_acquire_weighted(
        &self,
        profile: Profile,
        weight: u16,
    ) -> Result<Permit<'_, Req, Res>, TryAcquireError> {
        match acquire::take(&self.shared, profile, weight) {
            Ok(slot) => {
                probe!(AcquireFast);
                Ok(Permit::fast(&self.shared, slot, weight))
            }
            Err(failed) => Err(self.try_acquire_failed(profile, failed)),
        }
    }

    /// Tries to acquire an [`OwnedPermit`] immediately without queueing.
    ///
    /// Only clones the pool handle if a slot is actually acquired; failed calls do not touch the
    /// handle's reference count. See [`Pool::try_acquire`] for error conditions and
    /// [`Pool::acquire_owned`] for the queueing counterpart.
    #[inline(always)]
    pub fn try_acquire_owned(
        &self,
        profile: Profile,
    ) -> Result<OwnedPermit<Req, Res>, TryAcquireError> {
        self.try_acquire_owned_weighted(profile, 1)
    }

    /// Tries to acquire an [`OwnedPermit`] with `weight` charged against weight limits
    /// immediately without queueing.
    ///
    /// Only clones the pool handle if a slot is actually acquired; failed calls do not touch the
    /// handle's reference count. See [`Pool::try_acquire`] for error conditions and
    /// [`Pool::acquire_owned_weighted`] for the queueing counterpart.
    #[inline(always)]
    pub fn try_acquire_owned_weighted(
        &self,
        profile: Profile,
        weight: u16,
    ) -> Result<OwnedPermit<Req, Res>, TryAcquireError> {
        match acquire::take(&self.shared, profile, weight) {
            Ok(slot) => {
                probe!(AcquireFast);
                Ok(OwnedPermit::fast(self.clone(), slot, weight))
            }
            Err(failed) => Err(self.try_acquire_failed(profile, failed)),
        }
    }

    /// Slow path for [`try_acquire_weighted`](Pool::try_acquire_weighted) and
    /// [`try_acquire_owned_weighted`](Pool::try_acquire_owned_weighted): settles any
    /// notification owed by the fast-path undo, then classifies why no slot was taken.
    #[inline(never)]
    fn try_acquire_failed(&self, profile: Profile, failed: acquire::TakeFailed) -> TryAcquireError {
        if failed.owed {
            self.shared.notify_as(Notifier::RunsOn);
        }
        if failed.rejected || !self.shared.published.accepts(profile) {
            self.shared.metrics.rejected();
            if self.shared.is_closed() {
                TryAcquireError::Closed
            } else {
                TryAcquireError::Rejected
            }
        } else {
            TryAcquireError::Busy
        }
    }
}
