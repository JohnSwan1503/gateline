//! Batches: work of one kind for many callers at once, each with a question of its own.

use core::{
    convert::Infallible,
    fmt,
    future::Future,
};

use super::{
    Enter,
    Entered,
    leader::{
        Leader,
        Member,
    },
    work_error::{
        WorkError,
        pool_error,
    },
};
use crate::{
    Submission,
    pool::{
        Error,
        Pool,
    },
    profile::Sharing,
};

/// A batch, as the caller that leads it sees it: the slot it holds, and the members to do the
/// work for, its own request among them. What [`Pool::batch`] and [`Pool::try_batch`] hand
/// `work`.
pub struct Batch<'a, Req, Res> {
    pub(super) leader: &'a Leader<'a, Req, Res>,
}

impl<'a, Req, Res> Batch<'a, Req, Res> {
    /// The slot held, `1..=slots`: which connection, say, the one query goes through.
    pub fn slot(&self) -> u16 {
        self.leader.slot()
    }

    /// The members, in the order they joined; see [`Leader::members`]. Each lends what it
    /// asked for and takes a response of its own, for work that responds to them one by one.
    pub fn members(&self) -> impl Iterator<Item = Member<'a, Req, Res>> + 'a {
        self.leader.members()
    }

    /// What each member asked for, lent, in the order they joined: the ids for the one query.
    pub fn payloads(&self) -> impl Iterator<Item = &'a Req> + 'a
    where
        Req: Sync,
    {
        self.leader.members().filter_map(|member| member.payload())
    }

    /// A response for each member, made from what it asked for. A member that has one already,
    /// put by a caller that led the batch before and went away, keeps it and is not asked
    /// about.
    pub fn respond_each(&self, mut respond: impl FnMut(&Req) -> Res)
    where
        Req: Sync,
    {
        for member in self.leader.members() {
            if !member.responded()
                && let Some(asked) = member.payload()
            {
                let _ = member.respond(respond(asked));
            }
        }
    }
}

impl<Req, Res> fmt::Debug for Batch<'_, Req, Res> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Batch")
            .field("slot", &self.slot())
            .field("members", &self.leader.members().count())
            .finish()
    }
}

impl<Req, Res> Pool<Req, Res> {
    /// Work of one kind for many callers at once, each with a question and a response of its
    /// own: lookups by id that one query serves together. The callers that ask for a key
    /// while they wait for a slot form a [`Batch`]; the first runs `work` for all of them,
    /// under one slot, and puts a response for each; and every caller is handed its own, by
    /// value. The dataloader pattern, in the pool's order and within its slots.
    ///
    /// This is [`enter`](Pool::enter) with each [`Entered`] handled for the caller, for work
    /// that [batches](Sharing::Batch): `asked` carries this caller's question as its payload,
    /// and the key that says which questions may share a query. A batch gathers while it waits
    /// for a slot, and for the policy's [`batch_linger`](crate::Policy::batch_linger) if it
    /// has one; [`with_max_batch_size`](Submission::with_max_batch_size) caps it.
    ///
    /// - `work` is told the slot it holds and handed the [`Batch`]. It responds to the members
    ///   all alike, by [`Batch::respond_each`], or one by one, by [`Batch::members`].
    /// - A response is moved to its caller, not cloned, so `Res` need not be `Clone`. That
    ///   takes a response nobody else reads, so a batch never coalesces: asked for with a
    ///   profile that would, as [`Sharing::Any`] does, the work batches only.
    /// - A member `work` puts no response for asks again, and is in the next batch.
    /// - If the caller running the work goes away before it is done, one of those waiting
    ///   runs its own `work` for the batch, or they all ask again, as the policy's
    ///   [`on_leader_lost`](crate::Policy::on_leader_lost) says.
    ///
    /// The future resolves to the caller's own response, or to why the pool gave none.
    ///
    /// ```
    /// use std::{
    ///     sync::atomic::{
    ///         AtomicUsize,
    ///         Ordering,
    ///     },
    ///     time::Duration,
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
    /// let (pool, scheduler) = Pool::<u64, String>::builder(4)
    ///     // A batch waits for more to join it, here until it is full.
    ///     .batch_linger(Duration::from_secs(60))
    ///     .spawn();
    /// let queries = &AtomicUsize::new(0);
    /// let name = |id: u64| {
    ///     pool.batch(
    ///         // Every lookup of a user's name may share a query, two to a query at most.
    ///         Submission::new(Profile::read_batched(), id)
    ///             .with_hashed_key("users by id")
    ///             .with_max_batch_size(2),
    ///         async move |_slot, batch| {
    ///             // One query for every id asked for, and each caller its own row.
    ///             queries.fetch_add(1, Ordering::Relaxed);
    ///             batch.respond_each(|id| format!("user {id}"));
    ///         },
    ///     )
    /// };
    ///
    /// // Two callers ask at once. Both are in line before either is polled.
    /// let (first, second) = (name(7), name(8));
    /// assert_eq!(block_on(first).unwrap(), "user 7");
    /// assert_eq!(block_on(second).unwrap(), "user 8");
    /// assert_eq!(queries.load(Ordering::Relaxed), 1, "one query for both");
    ///
    /// scheduler.stop();
    /// scheduler.join().unwrap();
    /// ```
    ///
    /// ## Panics
    ///
    /// The future panics if `work` returns having put no response for the caller that ran it.
    /// The batch is finished first: the other members read what was put for them.
    pub fn batch<F>(
        &self,
        asked: Submission<Req>,
        work: F,
    ) -> impl Future<Output = Result<Res, Error>>
    where
        Req: Clone + Sync,
        Res: Sync,
        F: AsyncFnOnce(u16, &Batch<'_, Req, Res>),
    {
        let batched = self.try_batch(asked, async move |slot, batch: &Batch<'_, Req, Res>| {
            work(slot, batch).await;
            Ok::<(), Infallible>(())
        });
        async move { batched.await.map_err(pool_error) }
    }

    /// [`batch`](Pool::batch), for work that may fail. An `Err` from `work` is handed to the
    /// caller that ran it, as [`WorkError::Work`]. The members it had put responses for read
    /// them; the rest ask again, and are in the next batch.
    ///
    /// ## Panics
    ///
    /// The future panics if `work` returns `Ok` having put no response for the caller that ran
    /// it. The batch is finished first: the other members read what was put for them.
    pub fn try_batch<E, F>(
        &self,
        asked: Submission<Req>,
        work: F,
    ) -> impl Future<Output = Result<Res, WorkError<E>>>
    where
        Req: Clone + Sync,
        Res: Sync,
        F: AsyncFnOnce(u16, &Batch<'_, Req, Res>) -> Result<(), E>,
    {
        let asked = batched_only(asked);
        // Entered here, so callers wait in the order they asked.
        let enter = self.enter(asked.clone());
        batch_as(self, enter, move || asked.clone(), work, Some)
    }
}

/// `asked`, giving up coalescing. A batch hands each response to its caller by value, so
/// nobody else may read one: the work batches, and never follows another's.
pub(crate) fn batched_only<Req>(asked: Submission<Req>) -> Submission<Req> {
    Submission {
        profile: asked.profile.narrowed(Sharing::Coalesce),
        ..asked
    }
}

/// The caller's side of batched work that may fail, from its entry on: what
/// [`Pool::try_batch`] is, and what a pool that erases its types builds its own on.
///
/// `asked` is what to enter with again, for a member nothing was put for. `own` makes the
/// caller's response of what was put for it, taken out of its cell: `None` if that is not the
/// kind it asked for, as for [`share_as`].
///
/// ## Panics
///
/// Panics if `work` returns `Ok` having put nothing its own caller can take. The batch is
/// finished first.
///
/// [`share_as`]: super::share::share_as
pub(crate) async fn batch_as<Req, Res, Own, E>(
    pool: &Pool<Req, Res>,
    mut enter: Enter<'_, Req, Res>,
    asked: impl Fn() -> Submission<Req>,
    work: impl AsyncFnOnce(u16, &Batch<'_, Req, Res>) -> Result<(), E>,
    own: impl Fn(Res) -> Option<Own>,
) -> Result<Own, WorkError<E>>
where
    Res: Sync,
{
    loop {
        match enter.await {
            Entered::Leader(leader) => {
                let worked = work(leader.slot(), &Batch { leader: &leader }).await;
                // Its own response, out of its own cell before the batch is finished: nobody
                // else reads a member's, and nothing reads this one after.
                let put = pool.shared().requests.response(leader.index()).take();
                leader.finish();
                return match worked {
                    Ok(()) => Ok(put
                        .and_then(&own)
                        .expect("the work put a response for its own caller")),
                    Err(error) => Err(WorkError::Work(error)),
                };
            }
            Entered::Done(response) => {
                // By value if nobody else reads it, which work that only batches does not
                // let happen. Otherwise, or if it is another kind of response, it is left and
                // asked for again.
                if let Some(own) = response.try_unwrap().ok().and_then(&own) {
                    return Ok(own);
                }
                enter = pool.enter(asked());
            }
            // Whoever ran the batch put nothing for this caller, or went away: ask again, and
            // perhaps run the next.
            Entered::NoResponse => enter = pool.enter(asked()),
            Entered::Rejected => return Err(WorkError::Rejected),
            Entered::Closed => return Err(WorkError::Closed),
            Entered::Full => return Err(WorkError::Full),
        }
    }
}
