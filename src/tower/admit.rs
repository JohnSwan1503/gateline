//! [`Admit`]: a slot for each request, through [`Pool::lease`].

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
    Pool,
    Submission,
    lease::{
        Lease,
        Leasing,
        RawLease,
        RawLeasing,
    },
    profile::Profile,
};

/// Wraps a service in [`Admit`]: each request takes a slot of `pool` before the service is
/// called. See the [module](super).
pub struct AdmitLayer<D, P, A> {
    pool: Pool<P, A>,
    describe: D,
}

impl<D, P, A> AdmitLayer<D, P, A> {
    /// A layer over `pool`. `describe` is asked of each request what it asks of the pool: a
    /// [`Profile`], a profile and a weight, or a [`Submission`].
    pub fn new(pool: Pool<P, A>, describe: D) -> AdmitLayer<D, P, A> {
        AdmitLayer { pool, describe }
    }
}

// Written out rather than derived: a derive would ask `P: Clone` and `A: Clone`.
impl<D: Clone, P, A> Clone for AdmitLayer<D, P, A> {
    fn clone(&self) -> AdmitLayer<D, P, A> {
        AdmitLayer {
            pool: self.pool.clone(),
            describe: self.describe.clone(),
        }
    }
}

impl<D, P, A> fmt::Debug for AdmitLayer<D, P, A> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("AdmitLayer").finish_non_exhaustive()
    }
}

impl<S, D: Clone, P, A> Layer<S> for AdmitLayer<D, P, A> {
    type Service = Admit<S, D, P, A>;

    fn layer(&self, inner: S) -> Admit<S, D, P, A> {
        Admit::new(inner, self.pool.clone(), self.describe.clone())
    }
}

/// A service whose requests each take a slot of a pool before it is called, in the pool's
/// order, and give it back as the response comes. See the [module](super).
pub struct Admit<S, D, P, A> {
    inner: S,
    pool: Pool<P, A>,
    describe: D,
}

impl<S, D, P, A> Admit<S, D, P, A> {
    /// `inner` behind `pool`. `describe` is asked of each request what it asks of the pool: a
    /// [`Profile`], a profile and a weight, or a [`Submission`].
    pub fn new(inner: S, pool: Pool<P, A>, describe: D) -> Admit<S, D, P, A> {
        Admit {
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

impl<S: Clone, D: Clone, P, A> Clone for Admit<S, D, P, A> {
    fn clone(&self) -> Admit<S, D, P, A> {
        Admit {
            inner: self.inner.clone(),
            pool: self.pool.clone(),
            describe: self.describe.clone(),
        }
    }
}

impl<S: fmt::Debug, D, P, A> fmt::Debug for Admit<S, D, P, A> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Admit")
            .field("inner", &self.inner)
            .finish_non_exhaustive()
    }
}

impl<S, D, T, Request, P, A> Service<Request> for Admit<S, D, P, A>
where
    S: Service<Request> + Clone,
    D: Fn(&Request) -> T,
    T: Into<Submission<()>>,
{
    type Error = Error<S::Error>;
    type Future = AdmitFuture<S, Request, P, A>;
    type Response = S::Response;

    fn poll_ready(&mut self, cx: &mut Context<'_>) -> Poll<Result<(), Error<S::Error>>> {
        self.inner.poll_ready(cx).map_err(Error::Service)
    }

    fn call(&mut self, request: Request) -> AdmitFuture<S, Request, P, A> {
        let asked: Submission<()> = (self.describe)(&request).into();
        // The service that was polled ready goes with the request, and a clone takes its
        // place: a clone need not be ready, and the next `poll_ready` is asked of it.
        let clone = self.inner.clone();
        let service = mem::replace(&mut self.inner, clone);
        let pool = self.pool.clone();
        // Asked for here, not at the first poll, so requests wait in the order they were made.
        let asking = pool
            .lease_weighing(asked.profile, asked.weight)
            .map(Leasing::into_raw);
        match asking {
            Ok(asking) => AdmitFuture {
                state: State::Waiting { service, request },
                hold: Hold {
                    pool,
                    held: Held::Asking(asking),
                },
            },
            Err(crate::Full) => AdmitFuture {
                state: State::Full,
                hold: Hold {
                    pool,
                    held: Held::Nothing,
                },
            },
        }
    }
}

/// What a response's future holds of the pool, as plain data beside the handle it came from:
/// a future that owns its pool cannot also borrow it, as a [`Leasing`] and a [`Lease`] do.
/// Whatever is held when it drops goes back.
struct Hold<P, A> {
    pool: Pool<P, A>,
    held: Held,
}

enum Held {
    Nothing,
    /// A lease asked for, and not yet polled out.
    Asking(RawLeasing),
    /// A slot.
    Slot(RawLease),
}

impl<P, A> Hold<P, A> {
    /// Poll the lease asked for: `true` with a slot now held, `false` if the pool refused.
    fn poll(&mut self, cx: &mut Context<'_>) -> Poll<bool> {
        let Held::Asking(asking) = mem::replace(&mut self.held, Held::Nothing) else {
            panic!("polled with no lease asked for");
        };
        // SAFETY: `asking` came from a `Leasing` of this pool, in `call` or below, and is
        // put back on here once: `held` was emptied of it above.
        let mut leasing = unsafe { Leasing::from_raw(&self.pool, asking) };
        match leasing.poll(cx) {
            Poll::Pending => {
                self.held = Held::Asking(leasing.into_raw());
                Poll::Pending
            }
            Poll::Ready(None) => Poll::Ready(false),
            Poll::Ready(Some(lease)) => {
                self.held = Held::Slot(lease.into_raw());
                Poll::Ready(true)
            }
        }
    }

    /// Give back whatever is held: a slot, or the place in the queue.
    fn release(&mut self) {
        match mem::replace(&mut self.held, Held::Nothing) {
            Held::Nothing => {}
            // SAFETY: as in `poll`: from a `Leasing` of this pool, and put back on once.
            Held::Asking(asking) => drop(unsafe { Leasing::from_raw(&self.pool, asking) }),
            // SAFETY: from a `Lease` of this pool, in `poll`, and put back on once.
            Held::Slot(slot) => drop(unsafe { Lease::from_raw(&self.pool, slot) }),
        }
    }
}

impl<P, A> Drop for Hold<P, A> {
    fn drop(&mut self) {
        self.release();
    }
}

pin_project! {
    /// The response of a service behind [`Admit`]: it waits for its slot, calls the service
    /// under it, and gives the slot back as the response comes. Dropping it gives up: a
    /// request still waiting leaves the queue, and one under way gives its slot back.
    #[must_use = "a response does nothing unless polled; dropping it gives up"]
    pub struct AdmitFuture<S, Request, P, A>
    where
        S: Service<Request>,
    {
        #[pin]
        state: State<S, Request>,
        hold: Hold<P, A>,
    }
}

pin_project! {
    #[project = StateProj]
    #[project_replace = StateOwn]
    enum State<S, Request>
    where
        S: Service<Request>,
    {
        /// Waiting for a slot, with the service that was polled ready.
        Waiting { service: S, request: Request },
        /// Under the slot.
        Running {
            #[pin]
            response: S::Future,
        },
        /// The pool had no room for the request.
        Full,
        Done,
    }
}

impl<S, Request, P, A> Future for AdmitFuture<S, Request, P, A>
where
    S: Service<Request>,
{
    type Output = Result<S::Response, Error<S::Error>>;

    /// ## Panics
    ///
    /// Panics if polled again after it resolved.
    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let mut this = self.project();
        loop {
            match this.state.as_mut().project() {
                StateProj::Waiting { .. } => {
                    let admitted = ready!(this.hold.poll(cx));
                    let StateOwn::Waiting {
                        mut service,
                        request,
                    } = this.state.as_mut().project_replace(State::Done)
                    else {
                        unreachable!("matched as waiting")
                    };
                    if !admitted {
                        return Poll::Ready(Err(Error::Refused));
                    }
                    let response = service.call(request);
                    this.state.set(State::Running { response });
                }
                StateProj::Running { response } => {
                    let output = ready!(response.poll(cx));
                    // The response's future goes first, and whatever it held, then the slot.
                    this.state.set(State::Done);
                    this.hold.release();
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

impl<S, Request, P, A> fmt::Debug for AdmitFuture<S, Request, P, A>
where
    S: Service<Request>,
{
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let state = match self.state {
            State::Waiting { .. } => "waiting",
            State::Running { .. } => "running",
            State::Full => "full",
            State::Done => "done",
        };
        f.debug_struct("AdmitFuture")
            .field("state", &state)
            .finish()
    }
}

/// A layer, a service and a response cross threads when what they are made of does: a pool's
/// handle, and plain data in place of the lease.
const _: () = {
    const fn crosses<T: Send + Sync>() {}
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
    type Describe = fn(&u32) -> Profile;
    type Payload = core::cell::Cell<u8>;
    crosses::<AdmitLayer<Describe, Payload, u64>>();
    crosses::<Admit<Echo, Describe, Payload, u64>>();
    crosses::<AdmitFuture<Echo, u32, Payload, u64>>();
};
