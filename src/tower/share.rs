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
    Entered,
    Pool,
    Submission,
    enter::{
        Enter,
        Leader,
        RawEnter,
        RawLeader,
    },
};

/// Wraps a service in [`Share`]: requests that carry the same key at once share one call of
/// the service, under one slot of `pool`. See the [module](super#sharing-a-call).
pub struct ShareLayer<C, Res> {
    pool: Pool<(), Res>,
    classify: C,
}

impl<C, Res> ShareLayer<C, Res> {
    /// A layer over `pool`, whose responses are the service's responses. `classify` is asked of
    /// each request what it asks of the pool, its key among it: a [`Submission`], or whatever
    /// turns into one.
    pub fn new(pool: Pool<(), Res>, classify: C) -> ShareLayer<C, Res> {
        ShareLayer { pool, classify }
    }
}

// Written out rather than derived: a derive would ask `Res: Clone`.
impl<C: Clone, Res> Clone for ShareLayer<C, Res> {
    fn clone(&self) -> ShareLayer<C, Res> {
        ShareLayer {
            pool: self.pool.clone(),
            classify: self.classify.clone(),
        }
    }
}

impl<C, Res> fmt::Debug for ShareLayer<C, Res> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ShareLayer").finish_non_exhaustive()
    }
}

impl<S, C: Clone, Res> Layer<S> for ShareLayer<C, Res> {
    type Service = Share<S, C, Res>;

    fn layer(&self, inner: S) -> Share<S, C, Res> {
        Share::new(inner, self.pool.clone(), self.classify.clone())
    }
}

/// A service whose requests that carry the same key at once share one call: the first takes a
/// slot of the pool and calls the service, and the rest are handed clones of its response.
/// See the [module](super#sharing-a-call).
pub struct Share<S, C, Res> {
    inner: S,
    pool: Pool<(), Res>,
    classify: C,
}

impl<S, C, Res> Share<S, C, Res> {
    /// `inner` behind `pool`, whose responses are its responses. `classify` is asked of each
    /// request what it asks of the pool, its key among it: a [`Submission`], or whatever turns
    /// into one.
    pub fn new(inner: S, pool: Pool<(), Res>, classify: C) -> Share<S, C, Res> {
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

impl<S: Clone, C: Clone, Res> Clone for Share<S, C, Res> {
    fn clone(&self) -> Share<S, C, Res> {
        Share {
            inner: self.inner.clone(),
            pool: self.pool.clone(),
            classify: self.classify.clone(),
        }
    }
}

impl<S: fmt::Debug, C, Res> fmt::Debug for Share<S, C, Res> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Share")
            .field("inner", &self.inner)
            .finish_non_exhaustive()
    }
}

impl<S, C, T, ServiceRequest, Res> Service<ServiceRequest> for Share<S, C, Res>
where
    S: Service<ServiceRequest, Response = Res> + Clone,
    C: Fn(&ServiceRequest) -> T,
    T: Into<Submission<()>>,
    Res: Clone + Sync,
{
    type Error = Error<S::Error>;
    type Future = ShareFuture<S, ServiceRequest>;
    type Response = Res;

    fn poll_ready(&mut self, cx: &mut Context<'_>) -> Poll<Result<(), Error<S::Error>>> {
        self.inner.poll_ready(cx).map_err(Error::Service)
    }

    fn call(&mut self, request: ServiceRequest) -> ShareFuture<S, ServiceRequest> {
        let asked: Submission<()> = (self.classify)(&request).into();
        // The service that was polled ready goes with the request, and a clone takes its
        // place, as in `Admit`: this request may be the one that calls it.
        let clone = self.inner.clone();
        let service = mem::replace(&mut self.inner, clone);
        let mut guard = ShareGuard {
            pool: self.pool.clone(),
            held: Held::Nothing,
        };
        // Entered here, not at the first poll, so requests wait in the order they were made.
        guard.enter(asked);
        ShareFuture {
            state: State::Entered { service, request },
            guard,
            asked,
        }
    }
}

/// What a response's future holds of the pool, as plain data beside the handle it came from,
/// as `Admit`'s does: an entry that waits, or the leader of a group. Whatever is held when it
/// drops is given up: an entry leaves the queue, and a group led is lost, for the policy to
/// lead again or end.
struct ShareGuard<Res> {
    pool: Pool<(), Res>,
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
    /// The pool had no room for the request.
    Full,
}

impl<Res> ShareGuard<Res> {
    /// Enter the pool as `asked`.
    fn enter(&mut self, asked: Submission<()>) {
        debug_assert!(matches!(self.held, Held::Nothing));
        self.held = Held::Entered(self.pool.enter(asked).into_raw());
    }

    /// Poll the entry.
    fn poll(&mut self, cx: &mut Context<'_>) -> Poll<EnteredOwned<Res>>
    where
        Res: Clone + Sync,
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
            Poll::Ready(Entered::Done(response)) => {
                Poll::Ready(EnteredOwned::Done(Res::clone(&response)))
            }
            Poll::Ready(Entered::NoResponse) => Poll::Ready(EnteredOwned::NoResponse),
            Poll::Ready(Entered::Rejected) => Poll::Ready(EnteredOwned::Rejected),
            Poll::Ready(Entered::Full) => Poll::Ready(EnteredOwned::Full),
        }
    }

    /// The group this caller leads is done: `response` for everyone in it, if the service gave
    /// one, and the slot back.
    fn finish(&mut self, response: Option<&Res>)
    where
        Res: Clone,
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
            let _ = leader.respond(response.clone());
        }
        leader.finish();
    }

    /// Give up whatever is held.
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

impl<Res> Drop for ShareGuard<Res> {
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
    pub struct ShareFuture<S, ServiceRequest>
    where
        S: Service<ServiceRequest>,
    {
        #[pin]
        state: State<S, ServiceRequest>,
        guard: ShareGuard<S::Response>,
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

impl<S, ServiceRequest> Future for ShareFuture<S, ServiceRequest>
where
    S: Service<ServiceRequest>,
    S::Response: Clone + Sync,
{
    type Output = Result<S::Response, Error<S::Error>>;

    /// ## Panics
    ///
    /// Panics if polled again after it resolved.
    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let mut this = self.project();
        loop {
            match this.state.as_mut().project() {
                StateProj::Entered { .. } => match ready!(this.guard.poll(cx)) {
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
                    EnteredOwned::NoResponse => this.guard.enter(*this.asked),
                    EnteredOwned::Rejected => {
                        this.state.set(State::Done);
                        return Poll::Ready(Err(Error::Rejected));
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
                    this.guard.finish(output.as_ref().ok());
                    return Poll::Ready(output.map_err(Error::Service));
                }
                StateProj::Done => panic!("polled after it resolved"),
            }
        }
    }
}

impl<S, ServiceRequest> fmt::Debug for ShareFuture<S, ServiceRequest>
where
    S: Service<ServiceRequest>,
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
    crosses::<ShareLayer<Classify, u32>>();
    crosses::<Share<Echo, Classify, u32>>();
    crosses::<ShareFuture<Echo, u32>>();
};
