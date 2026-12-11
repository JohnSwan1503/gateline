//! [`Admit`]: a slot for each request, through [`Pool::acquire`].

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
    acquire::{
        Acquire,
        Permit,
        RawAcquire,
        RawPermit,
    },
    profile::Profile,
};

/// Wraps a service in [`Admit`]: each request takes a slot of `pool` before the service is
/// called. See the [module](super).
pub struct AdmitLayer<C, Req, Res> {
    pool: Pool<Req, Res>,
    classify: C,
}

impl<C, Req, Res> AdmitLayer<C, Req, Res> {
    /// A layer over `pool`: a [`Pool`], or what turns into one, as a
    /// [`DynamicPool`](crate::DynamicPool) does. `classify` is asked of each request what it
    /// asks of the pool: a [`Profile`], a profile and a weight, or a [`Submission`].
    pub fn new(pool: impl Into<Pool<Req, Res>>, classify: C) -> AdmitLayer<C, Req, Res> {
        AdmitLayer {
            pool: pool.into(),
            classify,
        }
    }
}

// Written out rather than derived: a derive would ask `Req: Clone` and `Res: Clone`.
impl<C: Clone, Req, Res> Clone for AdmitLayer<C, Req, Res> {
    fn clone(&self) -> AdmitLayer<C, Req, Res> {
        AdmitLayer {
            pool: self.pool.clone(),
            classify: self.classify.clone(),
        }
    }
}

impl<C, Req, Res> fmt::Debug for AdmitLayer<C, Req, Res> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("AdmitLayer").finish_non_exhaustive()
    }
}

impl<S, C: Clone, Req, Res> Layer<S> for AdmitLayer<C, Req, Res> {
    type Service = Admit<S, C, Req, Res>;

    fn layer(&self, inner: S) -> Admit<S, C, Req, Res> {
        Admit::new(inner, self.pool.clone(), self.classify.clone())
    }
}

/// A service whose requests each take a slot of a pool before it is called, in the pool's
/// order, and give it back as the response comes. See the [module](super).
pub struct Admit<S, C, Req, Res> {
    inner: S,
    pool: Pool<Req, Res>,
    classify: C,
}

impl<S, C, Req, Res> Admit<S, C, Req, Res> {
    /// `inner` behind `pool`: a [`Pool`], or what turns into one, as a
    /// [`DynamicPool`](crate::DynamicPool) does. `classify` is asked of each request what it
    /// asks of the pool: a [`Profile`], a profile and a weight, or a [`Submission`].
    pub fn new(inner: S, pool: impl Into<Pool<Req, Res>>, classify: C) -> Admit<S, C, Req, Res> {
        Admit {
            inner,
            pool: pool.into(),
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

impl<S: Clone, C: Clone, Req, Res> Clone for Admit<S, C, Req, Res> {
    fn clone(&self) -> Admit<S, C, Req, Res> {
        Admit {
            inner: self.inner.clone(),
            pool: self.pool.clone(),
            classify: self.classify.clone(),
        }
    }
}

impl<S: fmt::Debug, C, Req, Res> fmt::Debug for Admit<S, C, Req, Res> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Admit")
            .field("inner", &self.inner)
            .finish_non_exhaustive()
    }
}

impl<S, C, T, ServiceRequest, Req, Res> Service<ServiceRequest> for Admit<S, C, Req, Res>
where
    S: Service<ServiceRequest> + Clone,
    C: Fn(&ServiceRequest) -> T,
    T: Into<Submission<()>>,
{
    type Error = Error<S::Error>;
    type Future = AdmitFuture<S, ServiceRequest, Req, Res>;
    type Response = S::Response;

    #[inline]
    fn poll_ready(&mut self, cx: &mut Context<'_>) -> Poll<Result<(), Error<S::Error>>> {
        self.inner.poll_ready(cx).map_err(Error::Service)
    }

    #[inline]
    fn call(&mut self, request: ServiceRequest) -> AdmitFuture<S, ServiceRequest, Req, Res> {
        let asked: Submission<()> = (self.classify)(&request).into();
        // The service that was polled ready goes with the request, and a clone takes its
        // place: a clone need not be ready, and the next `poll_ready` is asked of it.
        let clone = self.inner.clone();
        let service = mem::replace(&mut self.inner, clone);
        let pool = self.pool.clone();
        // Asked for here, not at the first poll, so requests wait in the order they were made.
        let asking = pool
            .acquire_weighted(asked.profile, asked.weight)
            .into_raw();
        AdmitFuture {
            state: State::Waiting { service, request },
            guard: AdmitGuard {
                pool,
                held: Held::Asking(asking),
            },
        }
    }
}

/// What a response's future holds of the pool, as plain data beside the handle it came from:
/// a future that owns its pool cannot also borrow it, as an [`Acquire`] and a [`Permit`] do.
/// Whatever is held when it drops goes back.
struct AdmitGuard<Req, Res> {
    pool: Pool<Req, Res>,
    held: Held,
}

enum Held {
    Nothing,
    /// An acquire asked for, and not yet polled out.
    Asking(RawAcquire),
    /// A slot.
    Slot(RawPermit),
}

impl<Req, Res> AdmitGuard<Req, Res> {
    /// Poll the acquire asked for: `Ok` with a slot now held, or why the pool gave none.
    #[inline]
    fn poll(&mut self, cx: &mut Context<'_>) -> Poll<Result<(), crate::Error>> {
        let Held::Asking(asking) = mem::replace(&mut self.held, Held::Nothing) else {
            panic!("polled with no acquire asked for");
        };
        // SAFETY: `asking` came from an `Acquire` of this pool, in `call` or below, and is
        // put back on here once: `held` was emptied of it above.
        let mut acquire = unsafe { Acquire::from_raw(&self.pool, asking) };
        match acquire.poll(cx) {
            Poll::Pending => {
                self.held = Held::Asking(acquire.into_raw());
                Poll::Pending
            }
            Poll::Ready(Err(error)) => Poll::Ready(Err(error)),
            Poll::Ready(Ok(permit)) => {
                self.held = Held::Slot(permit.into_raw());
                Poll::Ready(Ok(()))
            }
        }
    }

    /// Give back whatever is held: a slot, or the place in the queue.
    #[inline]
    fn release(&mut self) {
        match mem::replace(&mut self.held, Held::Nothing) {
            Held::Nothing => {}
            // SAFETY: as in `poll`: from an `Acquire` of this pool, and put back on once.
            Held::Asking(asking) => drop(unsafe { Acquire::from_raw(&self.pool, asking) }),
            // SAFETY: from a `Permit` of this pool, in `poll`, and put back on once.
            Held::Slot(slot) => drop(unsafe { Permit::from_raw(&self.pool, slot) }),
        }
    }
}

impl<Req, Res> Drop for AdmitGuard<Req, Res> {
    #[inline]
    fn drop(&mut self) {
        self.release();
    }
}

pin_project! {
    /// The response of a service behind [`Admit`]: it waits for its slot, calls the service
    /// under it, and gives the slot back as the response comes. Dropping it gives up: a
    /// request still waiting leaves the queue, and one under way gives its slot back.
    #[must_use = "a response does nothing unless polled; dropping it gives up"]
    pub struct AdmitFuture<S, ServiceRequest, Req, Res>
    where
        S: Service<ServiceRequest>,
    {
        #[pin]
        state: State<S, ServiceRequest>,
        guard: AdmitGuard<Req, Res>,
    }
}

pin_project! {
    #[project = StateProj]
    #[project_replace = StateOwn]
    enum State<S, ServiceRequest>
    where
        S: Service<ServiceRequest>,
    {
        /// Waiting for a slot, with the service that was polled ready.
        Waiting { service: S, request: ServiceRequest },
        /// Under the slot.
        Running {
            #[pin]
            response: S::Future,
        },
        Done,
    }
}

impl<S, ServiceRequest, Req, Res> Future for AdmitFuture<S, ServiceRequest, Req, Res>
where
    S: Service<ServiceRequest>,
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
                StateProj::Waiting { .. } => {
                    let admitted = ready!(this.guard.poll(cx));
                    let StateOwn::Waiting {
                        mut service,
                        request,
                    } = this.state.as_mut().project_replace(State::Done)
                    else {
                        unreachable!("matched as waiting")
                    };
                    if let Err(error) = admitted {
                        return Poll::Ready(Err(error.into()));
                    }
                    let response = service.call(request);
                    this.state.set(State::Running { response });
                }
                StateProj::Running { response } => {
                    let output = ready!(response.poll(cx));
                    // The response's future goes first, and whatever it held, then the slot.
                    this.state.set(State::Done);
                    this.guard.release();
                    return Poll::Ready(output.map_err(Error::Service));
                }
                StateProj::Done => panic!("polled after it resolved"),
            }
        }
    }
}

impl<S, ServiceRequest, Req, Res> fmt::Debug for AdmitFuture<S, ServiceRequest, Req, Res>
where
    S: Service<ServiceRequest>,
{
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let state = match self.state {
            State::Waiting { .. } => "waiting",
            State::Running { .. } => "running",
            State::Done => "done",
        };
        f.debug_struct("AdmitFuture")
            .field("state", &state)
            .finish()
    }
}

/// A layer, a service and a response cross threads when what they are made of does: a pool's
/// handle, and plain data in place of the permit.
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
    type Classify = fn(&u32) -> Profile;
    type Payload = core::cell::Cell<u8>;
    crosses::<AdmitLayer<Classify, Payload, u64>>();
    crosses::<Admit<Echo, Classify, Payload, u64>>();
    crosses::<AdmitFuture<Echo, u32, Payload, u64>>();
};
