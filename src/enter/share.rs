//! Shared work: the same whoever asks, and done once however many ask at once.

use core::future::Future;

use super::{
    Enter,
    Entered,
    work_error::WorkError,
};
use crate::{
    Submission,
    pool::{
        Error,
        Pool,
    },
};

impl<Req, Res> Pool<Req, Res> {
    /// Work that is the same whoever asks, done once however many ask at once: the first
    /// caller for a key runs `work`, holding a slot, and everyone who asks for that key while
    /// it runs is handed a clone of what it returned. Single-flight, in the pool's order and
    /// within its slots. `work` is told the slot it holds, `1..=slots`: which connection, say,
    /// to go through.
    ///
    /// This is [`enter`](Pool::enter) with each [`Entered`] handled for the caller, for work that
    /// [coalesces](crate::profile::Sharing::Coalesce): `asked` says how urgent it is and gives the
    /// key, by [`Submission::with_key`] or [`with_hashed_key`](Submission::with_hashed_key). The
    /// caller takes its place in line here, not when the future is first polled.
    ///
    /// - A caller that asks up to the policy's [`coalesce_window`](crate::Policy::coalesce_window)
    ///   after the work began is still handed its response, which may then be that much older
    ///   than the question. A caller that asks later runs the work again.
    /// - If the caller running the work goes away before it is done, its future dropped or
    ///   `work` panicking, one of those waiting runs its own `work` in its place, or they all
    ///   ask again, as the policy's [`on_leader_lost`](crate::Policy::on_leader_lost) says. Nobody
    ///   is left waiting.
    /// - Nothing is kept once the work is done and its response read: this shares work under
    ///   way, and is not a cache.
    /// - With no key, or a profile that does not coalesce, nothing is shared: each caller runs
    ///   its own `work`, under a slot.
    ///
    /// The future resolves to the response, or to why the pool gave none: [`Error::Full`] if it
    /// had no room for another request in flight, [`Error::Rejected`] if it rejected the
    /// caller, [`Error::Closed`] if its scheduler has gone.
    ///
    /// ```
    /// use std::sync::atomic::{
    ///     AtomicUsize,
    ///     Ordering,
    /// };
    ///
    /// use gateline::{
    ///     Pool,
    ///     Submission,
    ///     profile::Profile,
    /// };
    /// # fn block_on<F: std::future::Future>(future: F) -> F::Output {
    /// #     use std::{pin::pin, sync::Arc, task::{Context, Poll, Wake, Waker}, thread};
    /// #     struct Unpark(thread::Thread);
    /// #     impl Wake for Unpark {
    /// #         fn wake(self: Arc<Self>) {
    /// #             self.0.unpark();
    /// #         }
    /// #     }
    /// #     let waker = Waker::from(Arc::new(Unpark(thread::current())));
    /// #     let mut cx = Context::from_waker(&waker);
    /// #     let mut future = pin!(future);
    /// #     loop {
    /// #         if let Poll::Ready(output) = future.as_mut().poll(&mut cx) {
    /// #             return output;
    /// #         }
    /// #         thread::park();
    /// #     }
    /// # }
    ///
    /// let (pool, scheduler) = Pool::<(), String>::builder(4)
    ///     // A caller may be handed the response of work that began up to a second before.
    ///     .coalesce_window(std::time::Duration::from_secs(1))
    ///     .spawn();
    /// let fetches = &AtomicUsize::new(0);
    /// let page = |url: &'static str| {
    ///     pool.share(
    ///         Submission::new(Profile::read(), ()).with_hashed_key(url),
    ///         move |_slot| async move {
    ///             fetches.fetch_add(1, Ordering::Relaxed);
    ///             format!("<the page at {url}>")
    ///         },
    ///     )
    /// };
    ///
    /// // Two callers ask for the same page at once. Both are in line before either is polled.
    /// let (first, second) = (page("/home"), page("/home"));
    /// assert_eq!(block_on(first).unwrap(), "<the page at /home>");
    /// assert_eq!(block_on(second).unwrap(), "<the page at /home>");
    /// assert_eq!(fetches.load(Ordering::Relaxed), 1, "fetched once");
    ///
    /// scheduler.stop();
    /// scheduler.join().unwrap();
    /// ```
    pub fn share<F, Fut>(
        &self,
        asked: Submission<Req>,
        work: F,
    ) -> impl Future<Output = Result<Res, Error>>
    where
        Req: Clone,
        Res: Clone + Sync,
        F: FnOnce(u16) -> Fut,
        Fut: Future<Output = Res>,
    {
        // Entered here, so callers wait in the order they asked.
        let mut enter = self.enter(asked.clone());
        async move {
            loop {
                match enter.await {
                    Entered::Leader(leader) => {
                        let response = work(leader.slot()).await;
                        // Rejected only if a caller that ran this before responded and then
                        // went away: what it put is what the others read.
                        let _ = leader.respond(response.clone());
                        leader.finish();
                        return Ok(response);
                    }
                    Entered::Done(response) => return Ok(Res::clone(&response)),
                    // Whoever ran it went away before responding, and the policy ended the
                    // work there: ask again, and perhaps run it.
                    Entered::NoResponse => enter = self.enter(asked.clone()),
                    Entered::Rejected => return Err(Error::Rejected),
                    Entered::Closed => return Err(Error::Closed),
                    Entered::Full => return Err(Error::Full),
                }
            }
        }
    }

    /// [`share`](Pool::share), for work that may fail. What `work` returns in `Ok` is shared as
    /// `share` shares it. An `Err` is not: the caller that ran the work is handed it, as
    /// [`WorkError::Work`], and whoever waited on that run asks again, so one of them runs the
    /// work itself. A failure is never handed to a caller that did not see it happen.
    ///
    /// ```
    /// use gateline::{
    ///     Pool,
    ///     Submission,
    ///     WorkError,
    ///     profile::Profile,
    /// };
    /// # fn block_on<F: std::future::Future>(future: F) -> F::Output {
    /// #     use std::{pin::pin, sync::Arc, task::{Context, Poll, Wake, Waker}, thread};
    /// #     struct Unpark(thread::Thread);
    /// #     impl Wake for Unpark {
    /// #         fn wake(self: Arc<Self>) {
    /// #             self.0.unpark();
    /// #         }
    /// #     }
    /// #     let waker = Waker::from(Arc::new(Unpark(thread::current())));
    /// #     let mut cx = Context::from_waker(&waker);
    /// #     let mut future = pin!(future);
    /// #     loop {
    /// #         if let Poll::Ready(output) = future.as_mut().poll(&mut cx) {
    /// #             return output;
    /// #         }
    /// #         thread::park();
    /// #     }
    /// # }
    ///
    /// let (pool, scheduler) = Pool::<(), u64>::builder(4).spawn();
    /// let row = |id: u64| {
    ///     pool.try_share(
    ///         Submission::new(Profile::read(), ()).with_key(id),
    ///         move |_slot| async move {
    ///             if id < 100 {
    ///                 Ok(id * 2)
    ///             } else {
    ///                 Err("no such row")
    ///             }
    ///         },
    ///     )
    /// };
    /// assert_eq!(block_on(row(7)), Ok(14));
    /// assert_eq!(block_on(row(700)), Err(WorkError::Work("no such row")));
    ///
    /// scheduler.stop();
    /// scheduler.join().unwrap();
    /// ```
    pub fn try_share<E, F, Fut>(
        &self,
        asked: Submission<Req>,
        work: F,
    ) -> impl Future<Output = Result<Res, WorkError<E>>>
    where
        Req: Clone,
        Res: Clone + Sync,
        F: FnOnce(u16) -> Fut,
        Fut: Future<Output = Result<Res, E>>,
    {
        // Entered here, so callers wait in the order they asked.
        let enter = self.enter(asked.clone());
        share_as(
            self,
            enter,
            move || asked.clone(),
            work,
            Res::clone,
            |response| Some(Res::clone(response)),
        )
    }
}

/// The caller's side of shared work that may fail, from its entry on: what
/// [`Pool::try_share`] is, and what a pool that erases its types builds its own on.
///
/// `asked` is what to enter with again, if whoever ran the work put no response. `put` makes
/// what goes in the cell the others read, from what the work returned, and `read` a caller's
/// own copy of what it finds there: `None` if that is not the kind of response it asked for,
/// which only a pool that erases its types can find, and which asks again.
pub(crate) async fn share_as<Req, Res, T, E, Fut>(
    pool: &Pool<Req, Res>,
    mut enter: Enter<'_, Req, Res>,
    asked: impl Fn() -> Submission<Req>,
    work: impl FnOnce(u16) -> Fut,
    put: impl FnOnce(&T) -> Res,
    read: impl Fn(&Res) -> Option<T>,
) -> Result<T, WorkError<E>>
where
    Res: Sync,
    Fut: Future<Output = Result<T, E>>,
{
    loop {
        match enter.await {
            Entered::Leader(leader) => {
                let worked = work(leader.slot()).await;
                if let Ok(response) = &worked {
                    // Rejected only if a caller that ran this before responded and then went
                    // away: what it put is what the others read.
                    let _ = leader.respond(put(response));
                }
                // With nothing put, whoever waited on this run reads no response.
                leader.finish();
                return worked.map_err(WorkError::Work);
            }
            Entered::Done(response) => {
                if let Some(own) = read(&response) {
                    return Ok(own);
                }
                // Another kind of response under this key: left, and asked for again.
                drop(response);
                enter = pool.enter(asked());
            }
            // Whoever ran it failed, or went away before responding: ask again, and perhaps
            // run it.
            Entered::NoResponse => enter = pool.enter(asked()),
            Entered::Rejected => return Err(WorkError::Rejected),
            Entered::Closed => return Err(WorkError::Closed),
            Entered::Full => return Err(WorkError::Full),
        }
    }
}
