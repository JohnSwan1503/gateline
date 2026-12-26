//! [`Share`]: one call for every request that asks for the same thing at once, through
//! [`Pool::enter`].

use core::{
    fmt,
    future::Future,
    mem,
    pin::Pin,
    task::{
        Context,
        Poll,
        ready,
    },
};

use pin_project_lite::pin_project;
use tower_layer::Layer;
use tower_service::Service;

use super::Error;
use crate::{
    DynamicPool,
    Entered,
    Erased,
    Pool,
    Submission,
    enter::{
        Enter,
        Leader,
        RawEnter,
        RawLeader,
        keyed_for,
    },
};

mod sealed {
    use crate::{
        Pool,
        Submission,
    };

    /// What [`Share`](super::Share) asks of the pool behind it, for a service that responds
    /// with `Res`: the pool itself, and how a request and a response go into it and come out.
    pub trait Sealed<Res> {
        /// What a request of the pool carries.
        type Carried;
        /// What the pool keeps of a response, for whoever shares it to read.
        type Kept: Sync;

        /// The pool.
        fn inner(&self) -> &Pool<Self::Carried, Self::Kept>;

        /// What a request that asks `asked` enters the pool with.
        fn enters(asked: Submission<()>) -> Submission<Self::Carried>;

        /// `response`, as the pool keeps it.
        fn keeps(response: &Res) -> Self::Kept;

        /// The response in what the pool kept, or `None` if what it kept is no `Res`.
        fn reads(kept: &Self::Kept) -> Option<Res>;
    }
}

/// A pool that may stand behind [`Share`] for a service that responds with `Res`. There are
/// two, and the trait is sealed:
///
/// - a [`Pool<(), Res>`](Pool), whose responses are the service's own. `Res` must be `Clone`
///   and `Sync`.
/// - a [`DynamicPool`], whose responses are of whatever type each caller names. `Res` must be
///   `Clone`, `Send`, `Sync` and `'static`. The response's type is mixed into each key, as
///   [`DynamicPool::share`] mixes it, so services that respond with different types stand
///   behind one pool and share its slots, and never a call.
pub trait SharePool<Res>: sealed::Sealed<Res> {}

impl<Res: Clone + Sync> sealed::Sealed<Res> for Pool<(), Res> {
    type Carried = ();
    type Kept = Res;

    #[inline]
    fn inner(&self) -> &Pool<(), Res> {
        self
    }

    #[inline]
    fn enters(asked: Submission<()>) -> Submission<()> {
        asked
    }

    #[inline]
    fn keeps(response: &Res) -> Res {
        response.clone()
    }

    #[inline]
    fn reads(kept: &Res) -> Option<Res> {
        Some(kept.clone())
    }
}

impl<Res: Clone + Sync> SharePool<Res> for Pool<(), Res> {}

impl<Res: Clone + Send + Sync + 'static> sealed::Sealed<Res> for DynamicPool {
    type Carried = Erased;
    type Kept = Erased;

    #[inline]
    fn inner(&self) -> &Pool<Erased, Erased> {
        DynamicPool::inner(self)
    }

    /// The response's type is part of what the work is, as in [`DynamicPool::share`]: a call
    /// of that and a request of a service share a run, if they name one key and one type.
    #[inline]
    fn enters(asked: Submission<()>) -> Submission<Erased> {
        keyed_for::<Res, _>(asked).carrying(Erased::new(()))
    }

    #[inline]
    fn keeps(response: &Res) -> Erased {
        Erased::new(response.clone())
    }

    /// `None` only if two kinds of work came to one key, which mixing the type in leaves to
    /// a collision of the hash: the request asks again, as one with no response to read.
    #[inline]
    fn reads(kept: &Erased) -> Option<Res> {
        kept.downcast_ref::<Res>().cloned()
    }
}

impl<Res: Clone + Send + Sync + 'static> SharePool<Res> for DynamicPool {}

/// Wraps a service in [`Share`]: requests that carry the same key at once share one call of
/// the service, under one slot of `pool`. See the [module](super#sharing-a-call).
pub struct ShareLayer<C, P> {
    pool: P,
    classify: C,
}

impl<C, P> ShareLayer<C, P> {
    /// A layer over `pool`: a [`Pool<(), Res>`](Pool) whose responses are the service's
    /// responses, or a [`DynamicPool`], which stands behind services of any response types at
    /// once ([`SharePool`]). `classify` is asked of each request what it asks of the pool, its
    /// key among it: a [`Submission`], or whatever turns into one.
    pub fn new(pool: P, classify: C) -> ShareLayer<C, P> {
        ShareLayer { pool, classify }
    }
}

impl<C: Clone, P: Clone> Clone for ShareLayer<C, P> {
    fn clone(&self) -> ShareLayer<C, P> {
        ShareLayer {
            pool: self.pool.clone(),
            classify: self.classify.clone(),
        }
    }
}

impl<C, P> fmt::Debug for ShareLayer<C, P> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ShareLayer").finish_non_exhaustive()
    }
}

impl<S, C: Clone, P: Clone> Layer<S> for ShareLayer<C, P> {
    type Service = Share<S, C, P>;

    fn layer(&self, inner: S) -> Share<S, C, P> {
        Share::new(inner, self.pool.clone(), self.classify.clone())
    }
}

/// A service whose requests that carry the same key at once share one call: the first takes a
/// slot of the pool and calls the service, and the rest are handed clones of its response.
/// See the [module](super#sharing-a-call).
pub struct Share<S, C, P> {
    inner: S,
    pool: P,
    classify: C,
}

impl<S, C, P> Share<S, C, P> {
    /// `inner` behind `pool`: a [`Pool<(), Res>`](Pool) whose responses are its responses, or a
    /// [`DynamicPool`] ([`SharePool`]). `classify` is asked of each request what it asks of
    /// the pool, its key among it: a [`Submission`], or whatever turns into one.
    pub fn new(inner: S, pool: P, classify: C) -> Share<S, C, P> {
        Share {
            inner,
            pool,
            classify,
        }
    }

    /// The service behind the pool.
    pub fn get_ref(&self) -> &S {
        &self.inner
    }

    /// The service behind the pool, to change.
    pub fn get_mut(&mut self) -> &mut S {
        &mut self.inner
    }

    /// The service, without the pool in front.
    pub fn into_inner(self) -> S {
        self.inner
    }
}

impl<S: Clone, C: Clone, P: Clone> Clone for Share<S, C, P> {
    fn clone(&self) -> Share<S, C, P> {
        Share {
            inner: self.inner.clone(),
            pool: self.pool.clone(),
            classify: self.classify.clone(),
        }
    }
}

impl<S: fmt::Debug, C, P> fmt::Debug for Share<S, C, P> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Share")
            .field("inner", &self.inner)
            .finish_non_exhaustive()
    }
}

impl<S, C, T, ServiceRequest, P> Service<ServiceRequest> for Share<S, C, P>
where
    S: Service<ServiceRequest> + Clone,
    C: Fn(&ServiceRequest) -> T,
    T: Into<Submission<()>>,
    P: SharePool<S::Response>,
{
    type Error = Error<S::Error>;
    type Future = ShareFuture<S, ServiceRequest, P>;
    type Response = S::Response;

    #[inline]
    fn poll_ready(&mut self, cx: &mut Context<'_>) -> Poll<Result<(), Error<S::Error>>> {
        self.inner.poll_ready(cx).map_err(Error::Service)
    }

    #[inline]
    fn call(&mut self, request: ServiceRequest) -> ShareFuture<S, ServiceRequest, P> {
        let asked: Submission<()> = (self.classify)(&request).into();
        // The service that was polled ready goes with the request, and a clone takes its
        // place, as in `Admit`: this request may be the one that calls it.
        let clone = self.inner.clone();
        let service = mem::replace(&mut self.inner, clone);
        let pool = self.pool.inner().clone();
        // Entered here, not at the first poll, so requests wait in the order they were made.
        // And the guard is made where it is kept, of what the entry came back as: one made
        // empty and then entered through is written in halves and moved whole.
        let held = Held::Entered(pool.enter(P::enters(asked)).into_raw());
        ShareFuture {
            state: State::Entered { service, request },
            guard: ShareGuard { pool, held },
            asked,
        }
    }
}

/// What a response's future holds of the pool, as plain data beside the handle it came from,
/// as `Admit`'s does: an entry that waits, or the leader of a group. Whatever is held when it
/// drops is given up: an entry leaves the queue, and a group led is lost, for the policy to
/// lead again or end.
///
/// The handle is to the pool itself, whichever kind stands behind the service: `Carried` and
/// `Kept` are what that pool's requests carry and what it keeps of a response
/// ([`SharePool`]).
struct ShareGuard<Carried, Kept> {
    pool: Pool<Carried, Kept>,
    held: Held,
}

enum Held {
    Nothing,
    /// An entry, not yet resolved.
    Entered(RawEnter),
    /// The leader of a group: its slot, and everyone in it waiting on this caller.
    Leading(RawLeader),
}

/// What an entry resolved to, with nothing borrowed.
enum EnteredOwned<Res> {
    /// This caller leads, and the guard has the leader.
    Leader,
    /// Someone else led: a clone of its response.
    Done(Res),
    /// Whoever led gave no response: its service failed it, or it went away.
    NoResponse,
    Rejected,
    /// The pool is closed.
    Closed,
    /// The pool had no room for the request.
    Full,
}

impl<Carried, Kept> ShareGuard<Carried, Kept> {
    /// Enter the pool as `asked`.
    #[inline]
    fn enter(&mut self, asked: Submission<Carried>) {
        debug_assert!(matches!(self.held, Held::Nothing));
        self.held = Held::Entered(self.pool.enter(asked).into_raw());
    }

    /// Poll the entry, of a request that reads a `Res` out of a pool of the kind `P`.
    #[inline]
    fn poll<Res, P>(&mut self, cx: &mut Context<'_>) -> Poll<EnteredOwned<Res>>
    where
        P: SharePool<Res, Carried = Carried, Kept = Kept>,
        Kept: Sync,
    {
        let Held::Entered(entered) = mem::replace(&mut self.held, Held::Nothing) else {
            panic!("polled with nothing entered");
        };
        // SAFETY: `entered` came from an `Enter` of this pool, in `enter` or below, and is
        // put back on here once: `held` was emptied of it above.
        let mut enter = unsafe { Enter::from_raw(&self.pool, entered) };
        match enter.poll(cx) {
            Poll::Pending => {
                self.held = Held::Entered(enter.into_raw());
                Poll::Pending
            }
            Poll::Ready(Entered::Leader(leader)) => {
                self.held = Held::Leading(leader.into_raw());
                Poll::Ready(EnteredOwned::Leader)
            }
            // Cloned out of the cell the leader put it in, and the cell left.
            Poll::Ready(Entered::Done(response)) => Poll::Ready(match P::reads(&response) {
                Some(response) => EnteredOwned::Done(response),
                None => EnteredOwned::NoResponse,
            }),
            Poll::Ready(Entered::NoResponse) => Poll::Ready(EnteredOwned::NoResponse),
            Poll::Ready(Entered::Rejected) => Poll::Ready(EnteredOwned::Rejected),
            Poll::Ready(Entered::Closed) => Poll::Ready(EnteredOwned::Closed),
            Poll::Ready(Entered::Full) => Poll::Ready(EnteredOwned::Full),
        }
    }

    /// The group this caller leads is done: `response` for everyone in it, if the service gave
    /// one, and the slot back.
    #[inline]
    fn finish<Res, P>(&mut self, response: Option<&Res>)
    where
        P: SharePool<Res, Carried = Carried, Kept = Kept>,
    {
        let Held::Leading(leading) = mem::replace(&mut self.held, Held::Nothing) else {
            return;
        };
        // SAFETY: `leading` came from a `Leader` of this pool, in `poll`, and is put back on
        // once.
        let leader = unsafe { Leader::from_raw(&self.pool, leading) };
        if let Some(response) = response {
            // Rejected only if a leader before this one responded and then went away: what it
            // put is what the others read.
            let _ = leader.respond(P::keeps(response));
        }
        leader.finish();
    }

    /// Give up whatever is held.
    #[inline]
    fn release(&mut self) {
        match mem::replace(&mut self.held, Held::Nothing) {
            Held::Nothing => {}
            // SAFETY: as in `poll`: from an `Enter` of this pool, and put back on once.
            Held::Entered(entered) => drop(unsafe { Enter::from_raw(&self.pool, entered) }),
            // SAFETY: as in `finish`: from a `Leader` of this pool, and put back on once.
            Held::Leading(leading) => drop(unsafe { Leader::from_raw(&self.pool, leading) }),
        }
    }
}

impl<Carried, Kept> Drop for ShareGuard<Carried, Kept> {
    #[inline]
    fn drop(&mut self) {
        self.release();
    }
}

pin_project! {
    /// The response of a service behind [`Share`]: the service's own if this request leads,
    /// and a clone of the leader's if another does. Dropping it gives up: a request still
    /// waiting leaves the queue, and one that leads loses its group, which the pool's policy
    /// hands to the next request in it or ends.
    #[must_use = "a response does nothing unless polled; dropping it gives up"]
    pub struct ShareFuture<S, ServiceRequest, P = Pool<(), <S as Service<ServiceRequest>>::Response>>
    where
        S: Service<ServiceRequest>,
        P: SharePool<S::Response>,
    {
        #[pin]
        state: State<S, ServiceRequest>,
        guard: ShareGuard<P::Carried, P::Kept>,
        // What the request asked, to ask again if whoever led it gives no response.
        asked: Submission<()>,
    }
}

pin_project! {
    #[project = StateProj]
    #[project_replace = StateOwn]
    enum State<S, ServiceRequest>
    where
        S: Service<ServiceRequest>,
    {
        /// Entered, with the service that was polled ready: it leads, or reads a leader's
        /// response.
        Entered { service: S, request: ServiceRequest },
        /// Leading: under the slot, for everyone in the group.
        Leading {
            #[pin]
            response: S::Future,
        },
        Done,
    }
}

impl<S, ServiceRequest, P> Future for ShareFuture<S, ServiceRequest, P>
where
    S: Service<ServiceRequest>,
    P: SharePool<S::Response>,
{
    type Output = Result<S::Response, Error<S::Error>>;

    /// ## Panics
    ///
    /// Panics if polled again after it resolved.
    #[inline]
    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let mut this = self.project();
        loop {
            match this.state.as_mut().project() {
                StateProj::Entered { .. } => match ready!(this.guard.poll::<S::Response, P>(cx)) {
                    EnteredOwned::Leader => {
                        let StateOwn::Entered {
                            mut service,
                            request,
                        } = this.state.as_mut().project_replace(State::Done)
                        else {
                            unreachable!("matched as entered")
                        };
                        let response = service.call(request);
                        this.state.set(State::Leading { response });
                    }
                    EnteredOwned::Done(response) => {
                        this.state.set(State::Done);
                        return Poll::Ready(Ok(response));
                    }
                    // Nothing to read: the leader's service failed it, or the leader went
                    // away and the policy ended its group. This request asks again, and may
                    // lead: it still has its own service and request.
                    EnteredOwned::NoResponse => this.guard.enter(P::enters(*this.asked)),
                    EnteredOwned::Rejected => {
                        this.state.set(State::Done);
                        return Poll::Ready(Err(Error::Rejected));
                    }
                    EnteredOwned::Closed => {
                        this.state.set(State::Done);
                        return Poll::Ready(Err(Error::Closed));
                    }
                    EnteredOwned::Full => {
                        this.state.set(State::Done);
                        return Poll::Ready(Err(Error::Full));
                    }
                },
                StateProj::Leading { response } => {
                    let output = ready!(response.poll(cx));
                    // The response's future goes first, and whatever it held, then the group.
                    this.state.set(State::Done);
                    this.guard.finish::<S::Response, P>(output.as_ref().ok());
                    return Poll::Ready(output.map_err(Error::Service));
                }
                StateProj::Done => panic!("polled after it resolved"),
            }
        }
    }
}

impl<S, ServiceRequest, P> fmt::Debug for ShareFuture<S, ServiceRequest, P>
where
    S: Service<ServiceRequest>,
    P: SharePool<S::Response>,
{
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let state = match self.state {
            State::Entered { .. } => "entered",
            State::Leading { .. } => "leading",
            State::Done => "done",
        };
        f.debug_struct("ShareFuture")
            .field("state", &state)
            .finish()
    }
}

/// A layer, a service and a response cross threads when what they are made of does, as
/// `Admit`'s do.
const _: () = {
    const fn crosses<T: Send + Sync>() {}
    #[derive(Clone)]
    struct Echo;
    impl Service<u32> for Echo {
        type Error = ();
        type Future = core::future::Ready<Result<u32, ()>>;
        type Response = u32;

        fn poll_ready(&mut self, _: &mut Context<'_>) -> Poll<Result<(), ()>> {
            Poll::Ready(Ok(()))
        }

        fn call(&mut self, request: u32) -> Self::Future {
            core::future::ready(Ok(request))
        }
    }
    type Classify = fn(&u32) -> Submission<()>;
    crosses::<ShareLayer<Classify, Pool<(), u32>>>();
    crosses::<Share<Echo, Classify, Pool<(), u32>>>();
    crosses::<ShareFuture<Echo, u32>>();
    crosses::<ShareLayer<Classify, DynamicPool>>();
    crosses::<Share<Echo, Classify, DynamicPool>>();
    crosses::<ShareFuture<Echo, u32, DynamicPool>>();
};
