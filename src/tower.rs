//! A [tower](https://docs.rs/tower) layer over a pool, with the `tower` feature.
//!
//! [`Admit`] takes a slot for each request before the service it wraps is called, and gives it
//! back as the response comes: what a concurrency limit does with a semaphore, in the pool's
//! order. A closure says what each request asks of the pool, so one limit sends a health check
//! ahead of a report, counts an upload for more than a ping, holds background work back while
//! the [floor](Pool::raise_floor) is raised, and lets a migration fence everything else out.
//!
//! It is [`Pool::lease`] and no more: not another way in. A request waits in the one order
//! every lease, entry and submission waits in, so a pool may stand behind a service and be
//! leased from by hand at once.
//!
//! ```
//! use std::convert::Infallible;
//!
//! use gateline::{
//!     Policy,
//!     Pool,
//!     driver,
//!     profile::{
//!         Profile,
//!         Urgency,
//!     },
//!     tower::AdmitLayer,
//! };
//! use tower::{
//!     ServiceBuilder,
//!     ServiceExt,
//! };
//!
//! # tokio::runtime::Builder::new_current_thread().build().unwrap().block_on(async {
//! // Eight requests at once, and room for 256 to wait their turn. The scheduler runs on a
//! // thread here; with the `tokio` feature, `driver::tokio::spawn` makes it a task.
//! let (pool, scheduler) = Pool::<(), ()>::new(8, 256, Policy::for_slots(8));
//! let scheduler = driver::spawn(pool.clone(), scheduler, |_| {
//!     unreachable!("a layer leases: nothing is dispatched")
//! });
//!
//! // A health check goes ahead of whatever else is waiting.
//! let admit = AdmitLayer::new(pool, |path: &&'static str| match *path {
//!     "/health" => Profile::read().with_urgency(Urgency::Critical),
//!     _ => Profile::read(),
//! });
//! let service = ServiceBuilder::new()
//!     .layer(admit)
//!     .service_fn(|path: &'static str| async move { Ok::<_, Infallible>(path.len()) });
//!
//! assert_eq!(service.oneshot("/health").await, Ok(7));
//!
//! scheduler.stop();
//! scheduler.join().unwrap();
//! # });
//! ```
//!
//! ## What a request asks
//!
//! The closure is handed each request by reference and returns what [`Pool::lease`] is told:
//! a [`Profile`], or a profile and a weight, or a [`Submission`] that names both. A lease
//! shares nothing, so a key is not read.
//!
//! ## Readiness
//!
//! [`Admit`] is ready when the service it wraps is. What a request asks is not known until it
//! is here, so its slot is asked for in [`call`](Service::call) and awaited by the response's
//! future; the service polled ready goes into that future, and a clone takes its place, as
//! tower's own filters do. So the service must be [`Clone`], and one that reserves something
//! as it is polled ready holds it while its request waits for a slot.
//!
//! ## What it costs
//!
//! A lease, and one count on the pool's handle: a response's future owns a clone of the
//! handle, where a [`Lease`] borrows it. With sixteen tasks on four workers sharing one pool
//! that count is the whole difference: 66 ns a request to 85 with a slot for each task, where
//! `tower::limit::ConcurrencyLimit` around the same service reads 209, and 321 to 353 against
//! 584 with four slots for the sixteen. The layer allocates nothing.

#[cfg(all(test, not(loom)))]
mod tests;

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

/// Why a request behind [`Admit`] got no response.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Error<E> {
    /// The pool has no room for another request in flight: [`Full`](crate::Full), as a lease
    /// that has to wait would be told.
    Full,
    /// The pool turned the request away: opportunistic work that found no room, or work the
    /// policy will not take.
    Refused,
    /// The service's own error.
    Service(E),
}

impl<E: fmt::Display> fmt::Display for Error<E> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Error::Full => f.write_str("no room for another request in flight"),
            Error::Refused => f.write_str("turned away by the pool"),
            Error::Service(error) => error.fmt(f),
        }
    }
}

impl<E: std::error::Error + 'static> std::error::Error for Error<E> {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Error::Full | Error::Refused => None,
            Error::Service(error) => Some(error),
        }
    }
}

/// Wraps a service in [`Admit`]: each request takes a slot of `pool` before the service is
/// called. See the [module](self).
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
/// order, and give it back as the response comes. See the [module](self).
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
    type Future = ResponseFuture<S, Request, P, A>;
    type Response = S::Response;

    fn poll_ready(&mut self, cx: &mut Context<'_>) -> Poll<Result<(), Error<S::Error>>> {
        self.inner.poll_ready(cx).map_err(Error::Service)
    }

    fn call(&mut self, request: Request) -> ResponseFuture<S, Request, P, A> {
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
            Ok(asking) => ResponseFuture {
                state: State::Waiting { service, request },
                hold: Hold {
                    pool,
                    held: Held::Asking(asking),
                },
            },
            Err(crate::Full) => ResponseFuture {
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
    pub struct ResponseFuture<S, Request, P, A>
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

impl<S, Request, P, A> Future for ResponseFuture<S, Request, P, A>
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

impl<S, Request, P, A> fmt::Debug for ResponseFuture<S, Request, P, A>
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
        f.debug_struct("ResponseFuture")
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
    crosses::<ResponseFuture<Echo, u32, Payload, u64>>();
};

impl From<Profile> for Submission<()> {
    /// `profile`, weighing one and keyed to nothing: what [`Pool::lease`] is told.
    fn from(profile: Profile) -> Submission<()> {
        Submission::new(profile, ())
    }
}

impl From<(Profile, u16)> for Submission<()> {
    /// `profile`, weighing `weight`: what [`Pool::lease_weighing`] is told.
    fn from((profile, weight): (Profile, u16)) -> Submission<()> {
        Submission::new(profile, ()).weighing(weight)
    }
}
