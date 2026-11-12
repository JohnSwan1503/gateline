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
    Full,
    Pool,
    Submission,
    Turn,
    enter::{
        Entering,
        Lead,
        RawEntering,
        RawLead,
    },
};

/// Wraps a service in [`Share`]: requests that carry the same key at once share one call of
/// the service, under one slot of `pool`. See the [module](super#sharing-a-call).
pub struct ShareLayer<D, R> {
    pool: Pool<(), R>,
    describe: D,
}

impl<D, R> ShareLayer<D, R> {
    /// A layer over `pool`, whose answers are the service's responses. `describe` is asked of
    /// each request what it asks of the pool, its key among it: a [`Submission`], or whatever
    /// turns into one.
    pub fn new(pool: Pool<(), R>, describe: D) -> ShareLayer<D, R> {
        ShareLayer { pool, describe }
    }
}

// Written out rather than derived: a derive would ask `R: Clone`.
impl<D: Clone, R> Clone for ShareLayer<D, R> {
    fn clone(&self) -> ShareLayer<D, R> {
        ShareLayer {
            pool: self.pool.clone(),
            describe: self.describe.clone(),
        }
    }
}

impl<D, R> fmt::Debug for ShareLayer<D, R> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ShareLayer").finish_non_exhaustive()
    }
}

impl<S, D: Clone, R> Layer<S> for ShareLayer<D, R> {
    type Service = Share<S, D, R>;

    fn layer(&self, inner: S) -> Share<S, D, R> {
        Share::new(inner, self.pool.clone(), self.describe.clone())
    }
}

/// A service whose requests that carry the same key at once share one call: the first takes a
/// slot of the pool and calls the service, and the rest are handed clones of its response.
/// See the [module](super#sharing-a-call).
pub struct Share<S, D, R> {
    inner: S,
    pool: Pool<(), R>,
    describe: D,
}

impl<S, D, R> Share<S, D, R> {
    /// `inner` behind `pool`, whose answers are its responses. `describe` is asked of each
    /// request what it asks of the pool, its key among it: a [`Submission`], or whatever turns
    /// into one.
    pub fn new(inner: S, pool: Pool<(), R>, describe: D) -> Share<S, D, R> {
        Share {
            inner,
            pool,
            describe,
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

impl<S: Clone, D: Clone, R> Clone for Share<S, D, R> {
    fn clone(&self) -> Share<S, D, R> {
        Share {
            inner: self.inner.clone(),
            pool: self.pool.clone(),
            describe: self.describe.clone(),
        }
    }
}

impl<S: fmt::Debug, D, R> fmt::Debug for Share<S, D, R> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Share")
            .field("inner", &self.inner)
            .finish_non_exhaustive()
    }
}

impl<S, D, T, Request, R> Service<Request> for Share<S, D, R>
where
    S: Service<Request, Response = R> + Clone,
    D: Fn(&Request) -> T,
    T: Into<Submission<()>>,
    R: Clone + Sync,
{
    type Error = Error<S::Error>;
    type Future = ShareFuture<S, Request>;
    type Response = R;

    fn poll_ready(&mut self, cx: &mut Context<'_>) -> Poll<Result<(), Error<S::Error>>> {
        self.inner.poll_ready(cx).map_err(Error::Service)
    }

    fn call(&mut self, request: Request) -> ShareFuture<S, Request> {
        let asked: Submission<()> = (self.describe)(&request).into();
        // The service that was polled ready goes with the request, and a clone takes its
        // place, as in `Admit`: this request may be the one that calls it.
        let clone = self.inner.clone();
        let service = mem::replace(&mut self.inner, clone);
        let mut hold = Hold {
            pool: self.pool.clone(),
            held: Held::Nothing,
        };
        // Entered here, not at the first poll, so requests wait in the order they were made.
        let state = match hold.enter(asked) {
            Ok(()) => State::Entered { service, request },
            Err(Full) => State::Full,
        };
        ShareFuture { state, hold, asked }
    }
}

/// What a response's future holds of the pool, as plain data beside the handle it came from,
/// as `Admit`'s does: an entry that waits, or the lead of a trip. Whatever is held when it
/// drops is given up: an entry leaves the queue, and a trip led is lost, for the policy to
/// lead again or end.
struct Hold<R> {
    pool: Pool<(), R>,
    held: Held,
}

enum Held {
    Nothing,
    /// An entry, not yet resolved.
    Entered(RawEntering),
    /// The lead of a trip: its slot, and everyone aboard waiting on this caller.
    Leading(RawLead),
}

/// What an entry resolved to, with nothing borrowed.
enum Turned<R> {
    /// This caller leads, and the hold has the lead.
    Lead,
    /// Someone else led: a clone of its response.
    Done(R),
    /// Whoever led answered nothing: its service failed it, or it went away.
    Unanswered,
    Refused,
}

impl<R> Hold<R> {
    /// Enter the pool as `asked`.
    fn enter(&mut self, asked: Submission<()>) -> Result<(), Full> {
        debug_assert!(matches!(self.held, Held::Nothing));
        let entered = self.pool.enter(asked).map(Entering::into_raw)?;
        self.held = Held::Entered(entered);
        Ok(())
    }

    /// Poll the entry.
    fn poll(&mut self, cx: &mut Context<'_>) -> Poll<Turned<R>>
    where
        R: Clone + Sync,
    {
        let Held::Entered(entered) = mem::replace(&mut self.held, Held::Nothing) else {
            panic!("polled with nothing entered");
        };
        // SAFETY: `entered` came from an `Entering` of this pool, in `enter` or below, and is
        // put back on here once: `held` was emptied of it above.
        let mut entering = unsafe { Entering::from_raw(&self.pool, entered) };
        match entering.poll(cx) {
            Poll::Pending => {
                self.held = Held::Entered(entering.into_raw());
                Poll::Pending
            }
            Poll::Ready(Turn::Lead(lead)) => {
                self.held = Held::Leading(lead.into_raw());
                Poll::Ready(Turned::Lead)
            }
            // Cloned out of the cell the leader put it in, and the cell left.
            Poll::Ready(Turn::Done(answer)) => Poll::Ready(Turned::Done(R::clone(&answer))),
            Poll::Ready(Turn::Unanswered) => Poll::Ready(Turned::Unanswered),
            Poll::Ready(Turn::Refused) => Poll::Ready(Turned::Refused),
        }
    }

    /// The trip this caller leads is done: `response` for everyone aboard, if the service gave
    /// one, and the slot back.
    fn finish(&mut self, response: Option<&R>)
    where
        R: Clone,
    {
        let Held::Leading(leading) = mem::replace(&mut self.held, Held::Nothing) else {
            return;
        };
        // SAFETY: `leading` came from a `Lead` of this pool, in `poll`, and is put back on
        // once.
        let lead = unsafe { Lead::from_raw(&self.pool, leading) };
        if let Some(response) = response {
            // Refused only if a leader before this one answered and then went away: what it
            // put is what the others read.
            let _ = lead.answer(response.clone());
        }
        lead.finish();
    }

    /// Give up whatever is held.
    fn release(&mut self) {
        match mem::replace(&mut self.held, Held::Nothing) {
            Held::Nothing => {}
            // SAFETY: as in `poll`: from an `Entering` of this pool, and put back on once.
            Held::Entered(entered) => drop(unsafe { Entering::from_raw(&self.pool, entered) }),
            // SAFETY: as in `finish`: from a `Lead` of this pool, and put back on once.
            Held::Leading(leading) => drop(unsafe { Lead::from_raw(&self.pool, leading) }),
        }
    }
}

impl<R> Drop for Hold<R> {
    fn drop(&mut self) {
        self.release();
    }
}

pin_project! {
    /// The response of a service behind [`Share`]: the service's own if this request leads,
    /// and a clone of the leader's if another does. Dropping it gives up: a request still
    /// waiting leaves the queue, and one that leads loses its trip, which the pool's policy
    /// hands to the next request aboard or ends.
    #[must_use = "a response does nothing unless polled; dropping it gives up"]
    pub struct ShareFuture<S, Request>
    where
        S: Service<Request>,
    {
        #[pin]
        state: State<S, Request>,
        hold: Hold<S::Response>,
        // What the request asked, to ask again if whoever led it answers nothing.
        asked: Submission<()>,
    }
}

pin_project! {
    #[project = StateProj]
    #[project_replace = StateOwn]
    enum State<S, Request>
    where
        S: Service<Request>,
    {
        /// Entered, with the service that was polled ready: it leads, or reads a leader's
        /// answer.
        Entered { service: S, request: Request },
        /// Leading: under the slot, for everyone aboard.
        Leading {
            #[pin]
            response: S::Future,
        },
        /// The pool had no room for the request.
        Full,
        Done,
    }
}

impl<S, Request> Future for ShareFuture<S, Request>
where
    S: Service<Request>,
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
                StateProj::Entered { .. } => match ready!(this.hold.poll(cx)) {
                    Turned::Lead => {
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
                    Turned::Done(response) => {
                        this.state.set(State::Done);
                        return Poll::Ready(Ok(response));
                    }
                    // Nothing to read: the leader's service failed it, or the leader went
                    // away and the policy ended its trip. This request asks again, and may
                    // lead: it still has its own service and request.
                    Turned::Unanswered => {
                        if this.hold.enter(*this.asked).is_err() {
                            this.state.set(State::Done);
                            return Poll::Ready(Err(Error::Full));
                        }
                    }
                    Turned::Refused => {
                        this.state.set(State::Done);
                        return Poll::Ready(Err(Error::Refused));
                    }
                },
                StateProj::Leading { response } => {
                    let output = ready!(response.poll(cx));
                    // The response's future goes first, and whatever it held, then the trip.
                    this.state.set(State::Done);
                    this.hold.finish(output.as_ref().ok());
                    return Poll::Ready(output.map_err(Error::Service));
                }
                StateProj::Full => {
                    this.state.set(State::Done);
                    return Poll::Ready(Err(Error::Full));
                }
                StateProj::Done => panic!("polled after it resolved"),
            }
        }
    }
}

impl<S, Request> fmt::Debug for ShareFuture<S, Request>
where
    S: Service<Request>,
{
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let state = match self.state {
            State::Entered { .. } => "entered",
            State::Leading { .. } => "leading",
            State::Full => "full",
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
    type Describe = fn(&u32) -> Submission<()>;
    crosses::<ShareLayer<Describe, u32>>();
    crosses::<Share<Echo, Describe, u32>>();
    crosses::<ShareFuture<Echo, u32>>();
};
