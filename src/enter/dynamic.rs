//! Shared and batched work on a pool of many kinds, whose types each call names.

use core::{
    any::TypeId,
    convert::Infallible,
    fmt,
    future::Future,
    hash::{
        Hash,
        Hasher,
    },
    marker::PhantomData,
};

use super::{
    batch::{
        Batch,
        batch_as,
        batched_only,
    },
    leader::{
        Leader,
        Member,
    },
    share::share_as,
    work_error::{
        WorkError,
        pool_error,
    },
};
use crate::{
    Submission,
    erased::Erased,
    pool::{
        DynamicPool,
        Error,
    },
};

/// `asked`, with the kind of work `Kind` names mixed into its key, if it has one. On a pool
/// that erases its types a key alone does not say what the work is: two calls that name
/// different types are different work, and must share nothing, whatever keys their callers
/// chose. With no key there is nothing to share, and nothing to mix.
///
/// Mixed by an exclusive or with the type's identifier, which is a hash already and a
/// constant where this is compiled: one instruction, where hashing the pair anew was the
/// process's hasher run for every keyed call. Two keys of one type stay two keys. Two types
/// come to one key only if their callers' keys differ by exactly what the two identifiers
/// do, and work that meets another type's by such an accident finds a response it cannot
/// read as its own, reads none, and asks again, as it always did.
#[inline]
pub(crate) fn keyed_for<Kind: 'static, Req>(asked: Submission<Req>) -> Submission<Req> {
    match asked.key {
        0 => asked,
        key => asked.with_key(match key ^ kind_of::<Kind>() {
            // Zero is no key.
            0 => 1,
            mixed => mixed,
        }),
    }
}

/// `Kind`'s identifier as one word: what its [`TypeId`] gives a hasher, kept as it is given.
#[inline]
fn kind_of<Kind: 'static>() -> u64 {
    /// Keeps the words it is fed, folded together if there are several.
    struct Kept(u64);
    impl Hasher for Kept {
        fn finish(&self) -> u64 {
            self.0
        }

        fn write(&mut self, bytes: &[u8]) {
            for chunk in bytes.chunks(8) {
                let mut word = [0; 8];
                word[..chunk.len()].copy_from_slice(chunk);
                self.write_u64(u64::from_ne_bytes(word));
            }
        }

        fn write_u64(&mut self, word: u64) {
            self.0 = self.0.rotate_left(5) ^ word;
        }
    }
    let mut kept = Kept(0);
    TypeId::of::<Kind>().hash(&mut kept);
    kept.finish()
}

/// A [`Batch`] of a [`DynamicPool`], as the caller that leads it sees it: the slot it holds,
/// and the members to do the work for, its own request among them, each asking with a `P` and
/// taking an `R`. What [`DynamicPool::batch`] and [`DynamicPool::try_batch`] hand `work`.
pub struct DynamicBatch<'a, P, R> {
    leader: &'a Leader<'a, Erased, Erased>,
    _carries: PhantomData<fn(&P) -> R>,
}

impl<'a, P, R> DynamicBatch<'a, P, R>
where
    P: 'static,
    R: Send + Sync + 'static,
{
    /// The slot held, `1..=slots`: which connection, say, the one query goes through.
    pub fn slot(&self) -> u16 {
        self.leader.slot()
    }

    /// The members, in the order they joined. Each lends what it asked for and takes a
    /// response of its own, for work that responds to them one by one.
    pub fn members(&self) -> impl Iterator<Item = DynamicMember<'a, P, R>> + 'a {
        self.leader.members().map(|member| DynamicMember {
            member,
            _carries: PhantomData,
        })
    }

    /// What each member asked for, lent, in the order they joined: the ids for the one query.
    pub fn payloads(&self) -> impl Iterator<Item = &'a P> + 'a {
        self.members().filter_map(|member| member.payload())
    }

    /// A response for each member, made from what it asked for. A member that has one already,
    /// put by a caller that led the batch before and went away, keeps it and is not asked
    /// about.
    pub fn respond_each(&self, mut respond: impl FnMut(&P) -> R) {
        for member in self.members() {
            if !member.member.responded()
                && let Some(asked) = member.payload()
            {
                let _ = member.respond(respond(asked));
            }
        }
    }
}

impl<P, R> fmt::Debug for DynamicBatch<'_, P, R> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("DynamicBatch")
            .field("slot", &self.leader.slot())
            .field("members", &self.leader.members().count())
            .finish()
    }
}

/// A member of a [`DynamicBatch`]: one request of the batch, as its leader sees it.
pub struct DynamicMember<'a, P, R> {
    member: Member<'a, Erased, Erased>,
    _carries: PhantomData<fn(&P) -> R>,
}

impl<'a, P, R> DynamicMember<'a, P, R>
where
    P: 'static,
    R: Send + Sync + 'static,
{
    /// What the member asked for, lent; see [`Member::payload`].
    pub fn payload(&self) -> Option<&'a P> {
        self.member.payload()?.downcast_ref()
    }

    /// The response for this member. `Err` hands it back if one is there already, as when a
    /// leader before this one responded and then went away.
    pub fn respond(&self, response: R) -> Result<(), R> {
        self.member
            .respond(Erased::new(response))
            .map_err(|back| back.downcast().expect("handed back what was put: an `R`"))
    }
}

impl<P, R> fmt::Debug for DynamicMember<'_, P, R> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("DynamicMember")
            .field("index", &self.member.index())
            .finish()
    }
}

impl DynamicPool {
    /// [`Pool::share`], for a response of whatever type `work` returns: work that is the same
    /// whoever asks, done once however many ask at once.
    ///
    /// `asked` says how urgent the work is and gives its key, as a [`Submission`] with no
    /// payload; a [`Profile`](crate::profile::Profile) alone, or a
    /// [`Priority`](crate::profile::Priority), does for work with no key, which shares
    /// nothing. The response's type is part of what the work is: two calls share a run only if
    /// their keys are equal and they name the same `T`. So a user and an order may both be
    /// asked for by the number 42, and neither is ever handed the other.
    ///
    /// Everything else is as [`Pool::share`] has it. See [`DynamicPool`] for an example.
    ///
    /// [`Pool::share`]: crate::Pool::share
    pub fn share<T, F, Fut>(
        &self,
        asked: impl Into<Submission<()>>,
        work: F,
    ) -> impl Future<Output = Result<T, Error>>
    where
        T: Clone + Send + Sync + 'static,
        F: FnOnce(u16) -> Fut,
        Fut: Future<Output = T>,
    {
        let shared = self.try_share(asked, move |slot| {
            let work = work(slot);
            async move { Ok::<T, Infallible>(work.await) }
        });
        async move { shared.await.map_err(pool_error) }
    }

    /// [`share`](DynamicPool::share), for work that may fail; see [`Pool::try_share`]. An
    /// `Err` is handed to the caller that ran the work, as [`WorkError::Work`], and whoever
    /// waited on that run asks again.
    ///
    /// [`Pool::try_share`]: crate::Pool::try_share
    pub fn try_share<T, E, F, Fut>(
        &self,
        asked: impl Into<Submission<()>>,
        work: F,
    ) -> impl Future<Output = Result<T, WorkError<E>>>
    where
        T: Clone + Send + Sync + 'static,
        F: FnOnce(u16) -> Fut,
        Fut: Future<Output = Result<T, E>>,
    {
        let asked = keyed_for::<T, _>(asked.into());
        let erased = move || asked.carrying(Erased::new(()));
        let pool = self.inner();
        // Entered here, so callers wait in the order they asked.
        let enter = pool.enter(erased());
        share_as(
            pool,
            enter,
            erased,
            work,
            |response: &T| Erased::new(response.clone()),
            |put: &Erased| put.downcast_ref::<T>().cloned(),
        )
    }

    /// [`Pool::batch`], for questions and responses of whatever types `work` takes: work of
    /// one kind for many callers at once, each with a question and a response of its own.
    ///
    /// `asked` carries this caller's question, a `P`, and the key that says which questions
    /// may share a query. The types are part of what the work is: two calls are batched
    /// together only if their keys are equal and they name the same `P` and `R`. `work` is
    /// handed a [`DynamicBatch`], which lends each member's `P` and takes its `R`.
    ///
    /// A response is moved to its caller, so `R` need not be `Clone`. Everything else is as
    /// [`Pool::batch`] has it.
    ///
    /// ```
    /// use std::time::Duration;
    ///
    /// use gateline::{
    ///     DynamicPool,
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
    /// /// A row that is nobody's to copy.
    /// #[derive(Debug, PartialEq)]
    /// struct User(u64, String);
    ///
    /// let (pool, scheduler) = DynamicPool::builder(4)
    ///     // A batch waits for more to join it, here until it is full.
    ///     .batch_linger(Duration::from_secs(60))
    ///     .spawn();
    /// let user = |id: u64| {
    ///     pool.batch(
    ///         Submission::new(Profile::read_batched(), id)
    ///             .with_hashed_key("users by id")
    ///             .with_max_batch_size(2),
    ///         // One query for every id asked for, and each caller its own row.
    ///         async |_slot, batch| batch.respond_each(|&id| User(id, format!("user {id}"))),
    ///     )
    /// };
    ///
    /// let (first, second) = (user(7), user(8));
    /// assert_eq!(block_on(first).unwrap(), User(7, "user 7".into()));
    /// assert_eq!(block_on(second).unwrap(), User(8, "user 8".into()));
    ///
    /// scheduler.stop();
    /// scheduler.join().unwrap();
    /// ```
    ///
    /// ## Panics
    ///
    /// The future panics if `work` returns having put no response for the caller that ran it.
    /// The batch is finished first: the other members read what was put for them.
    ///
    /// [`Pool::batch`]: crate::Pool::batch
    pub fn batch<P, R, F>(
        &self,
        asked: Submission<P>,
        work: F,
    ) -> impl Future<Output = Result<R, Error>>
    where
        P: Clone + Send + Sync + 'static,
        R: Send + Sync + 'static,
        F: AsyncFnOnce(u16, &DynamicBatch<'_, P, R>),
    {
        let batched = self.try_batch(asked, async move |slot, batch: &DynamicBatch<'_, P, R>| {
            work(slot, batch).await;
            Ok::<(), Infallible>(())
        });
        async move { batched.await.map_err(pool_error) }
    }

    /// [`batch`](DynamicPool::batch), for work that may fail; see [`Pool::try_batch`]. An
    /// `Err` from `work` is handed to the caller that ran it, as [`WorkError::Work`]. The
    /// members it had put responses for read them; the rest ask again.
    ///
    /// ## Panics
    ///
    /// The future panics if `work` returns `Ok` having put no response for the caller that ran
    /// it. The batch is finished first: the other members read what was put for them.
    ///
    /// [`Pool::try_batch`]: crate::Pool::try_batch
    pub fn try_batch<P, R, E, F>(
        &self,
        asked: Submission<P>,
        work: F,
    ) -> impl Future<Output = Result<R, WorkError<E>>>
    where
        P: Clone + Send + Sync + 'static,
        R: Send + Sync + 'static,
        F: AsyncFnOnce(u16, &DynamicBatch<'_, P, R>) -> Result<(), E>,
    {
        // What is asked, apart from the question, which is cloned for each entry: the first,
        // and any made again.
        let (asked, question) = keyed_for::<(P, R), _>(batched_only(asked)).parted();
        let erased = move || asked.carrying(Erased::new(question.clone()));
        let pool = self.inner();
        // Entered here, so callers wait in the order they asked.
        let enter = pool.enter(erased());
        batch_as(
            pool,
            enter,
            erased,
            async move |slot, batch: &Batch<'_, Erased, Erased>| {
                let typed = DynamicBatch {
                    leader: batch.leader,
                    _carries: PhantomData,
                };
                work(slot, &typed).await
            },
            |put: Erased| put.downcast::<R>().ok(),
        )
    }
}
