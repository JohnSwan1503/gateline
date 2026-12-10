use std::{
    future::Future,
    pin::Pin,
    sync::{
        Arc,
        Mutex,
        atomic::{
            AtomicBool,
            AtomicUsize,
            Ordering,
        },
    },
    task::{
        Context,
        Poll,
        Waker,
    },
    time::Instant,
};

use tower_layer::Layer;
use tower_service::Service;

use super::*;
use crate::{
    Policy,
    Pool,
    Scheduler,
    profile::{
        Priority,
        Profile,
    },
};

/// What the service behind the pool sees, shared by its clones.
#[derive(Default)]
pub(super) struct Seen {
    /// Requests under way now, and the most there have been at once.
    pub(super) in_flight: AtomicUsize,
    pub(super) most: AtomicUsize,
    /// Every request, in the order the service was called with it.
    pub(super) called: Mutex<Vec<u32>>,
    /// While set, a response stays pending.
    pub(super) held: AtomicBool,
}

/// A service that responds to a request with twice it, once `held` is lowered, and fails an odd
/// one. Each clone knows whether it was polled ready, as a service that reserves something does,
/// and rejects a call it was not polled ready for.
pub(super) struct Double {
    pub(super) seen: Arc<Seen>,
    pub(super) ready: bool,
}

impl Clone for Double {
    /// A clone is not ready, whatever the original was.
    fn clone(&self) -> Double {
        Double {
            seen: Arc::clone(&self.seen),
            ready: false,
        }
    }
}

pub(super) struct Doubling {
    seen: Arc<Seen>,
    request: u32,
    counted: bool,
}

impl Future for Doubling {
    type Output = Result<u32, &'static str>;

    fn poll(mut self: Pin<&mut Self>, _: &mut Context<'_>) -> Poll<Self::Output> {
        if !self.counted {
            self.counted = true;
            let in_flight = self.seen.in_flight.fetch_add(1, Ordering::SeqCst) + 1;
            self.seen.most.fetch_max(in_flight, Ordering::SeqCst);
        }
        if self.seen.held.load(Ordering::SeqCst) {
            return Poll::Pending;
        }
        Poll::Ready(match self.request % 2 {
            0 => Ok(self.request * 2),
            _ => Err("odd"),
        })
    }
}

impl Drop for Doubling {
    fn drop(&mut self) {
        if self.counted {
            self.seen.in_flight.fetch_sub(1, Ordering::SeqCst);
        }
    }
}

impl Service<u32> for Double {
    type Error = &'static str;
    type Future = Doubling;
    type Response = u32;

    fn poll_ready(&mut self, _: &mut Context<'_>) -> Poll<Result<(), &'static str>> {
        self.ready = true;
        Poll::Ready(Ok(()))
    }

    fn call(&mut self, request: u32) -> Doubling {
        assert!(
            std::mem::take(&mut self.ready),
            "called without being polled ready"
        );
        self.seen.called.lock().unwrap().push(request);
        Doubling {
            seen: Arc::clone(&self.seen),
            request,
            counted: false,
        }
    }
}

type Pooled = Pool<(), ()>;

/// The service behind a pool, every request asking alike.
type Admitting = Admit<Double, fn(&u32) -> Profile, (), ()>;

fn pool(slots: u16, requests: u16) -> (Pooled, Scheduler<(), ()>) {
    Pool::new(slots, requests, Policy::for_slots(slots))
}

fn tick(scheduler: &mut Scheduler<(), ()>) {
    scheduler.tick(Instant::now(), &mut |_| {
        unreachable!("a layer acquires: nothing is dispatched")
    });
}

pub(super) fn cx() -> Context<'static> {
    Context::from_waker(Waker::noop())
}

/// The service behind `pool`, every request interactive, and what it sees.
fn admit(pool: &Pooled) -> (Admitting, Arc<Seen>) {
    let seen = Arc::new(Seen::default());
    let inner = Double {
        seen: Arc::clone(&seen),
        ready: false,
    };
    let classify: fn(&u32) -> Profile = |_| Profile::write();
    (AdmitLayer::new(pool.clone(), classify).layer(inner), seen)
}

/// Poll the service ready and call it.
pub(super) fn call<S: Service<u32>>(service: &mut S, request: u32) -> Pin<Box<S::Future>> {
    assert!(service.poll_ready(&mut cx()).is_ready());
    Box::pin(service.call(request))
}

#[test]
fn a_request_takes_a_slot_and_gives_it_back_with_its_response() {
    let (pool, _scheduler) = pool(2, 8);
    let (mut service, seen) = admit(&pool);
    seen.held.store(true, Ordering::SeqCst);

    let mut response = call(&mut service, 4);
    assert_eq!(pool.status().busy(), 1, "asked for as it is called");
    assert!(response.as_mut().poll(&mut cx()).is_pending());
    assert_eq!(seen.in_flight.load(Ordering::SeqCst), 1);

    seen.held.store(false, Ordering::SeqCst);
    assert_eq!(response.as_mut().poll(&mut cx()), Poll::Ready(Ok(8)));
    assert_eq!(
        pool.status().busy(),
        0,
        "back with the response, before the future drops"
    );
    assert_eq!(seen.in_flight.load(Ordering::SeqCst), 0);
}

#[test]
fn a_service_error_comes_back_as_its_own_and_the_slot_with_it() {
    let (pool, _scheduler) = pool(1, 8);
    let (mut service, _seen) = admit(&pool);
    let mut response = call(&mut service, 3);
    assert_eq!(
        response.as_mut().poll(&mut cx()),
        Poll::Ready(Err(Error::Service("odd")))
    );
    assert_eq!(pool.status().busy(), 0);
}

#[test]
fn requests_wait_for_a_slot_and_the_service_is_not_called_until_then() {
    let (pool, mut scheduler) = pool(1, 8);
    let (mut service, seen) = admit(&pool);
    seen.held.store(true, Ordering::SeqCst);

    let mut first = call(&mut service, 2);
    assert!(first.as_mut().poll(&mut cx()).is_pending());
    let mut second = call(&mut service, 4);
    assert!(second.as_mut().poll(&mut cx()).is_pending());
    tick(&mut scheduler);
    assert!(second.as_mut().poll(&mut cx()).is_pending());
    assert_eq!(
        *seen.called.lock().unwrap(),
        [2],
        "the second has no slot yet"
    );

    seen.held.store(false, Ordering::SeqCst);
    assert_eq!(first.as_mut().poll(&mut cx()), Poll::Ready(Ok(4)));
    tick(&mut scheduler);
    assert_eq!(second.as_mut().poll(&mut cx()), Poll::Ready(Ok(8)));
    assert_eq!(*seen.called.lock().unwrap(), [2, 4]);
    assert_eq!(
        seen.most.load(Ordering::SeqCst),
        1,
        "one slot, one at a time"
    );
    tick(&mut scheduler);
    assert_eq!(pool.status().busy(), 0);
}

#[test]
fn the_more_urgent_request_goes_first() {
    let (pool, mut scheduler) = pool(1, 8);
    let seen = Arc::new(Seen::default());
    let inner = Double {
        seen: Arc::clone(&seen),
        ready: false,
    };
    // A request says its own priority: a hundred and over is critical.
    let mut service = Admit::new(inner, pool.clone(), |request: &u32| {
        if *request >= 100 {
            Profile::write().with_priority(Priority::Critical)
        } else {
            Profile::write()
        }
    });
    seen.held.store(true, Ordering::SeqCst);

    let mut holder = call(&mut service, 2);
    assert!(holder.as_mut().poll(&mut cx()).is_pending());
    let mut ordinary = call(&mut service, 4);
    let mut urgent = call(&mut service, 100);
    assert!(ordinary.as_mut().poll(&mut cx()).is_pending());
    assert!(urgent.as_mut().poll(&mut cx()).is_pending());
    tick(&mut scheduler);

    seen.held.store(false, Ordering::SeqCst);
    assert_eq!(holder.as_mut().poll(&mut cx()), Poll::Ready(Ok(4)));
    tick(&mut scheduler);
    assert!(
        ordinary.as_mut().poll(&mut cx()).is_pending(),
        "asked first, and less urgent"
    );
    assert_eq!(urgent.as_mut().poll(&mut cx()), Poll::Ready(Ok(200)));
    tick(&mut scheduler);
    assert_eq!(ordinary.as_mut().poll(&mut cx()), Poll::Ready(Ok(8)));
    assert_eq!(*seen.called.lock().unwrap(), [2, 100, 4]);
}

#[test]
fn a_weight_counts_against_the_weight_limit() {
    let policy = Policy {
        weight_limits: [10; 4],
        ..Policy::for_slots(4)
    };
    let (pool, mut scheduler) = Pool::<(), ()>::new(4, 8, policy);
    let seen = Arc::new(Seen::default());
    let inner = Double {
        seen: Arc::clone(&seen),
        ready: false,
    };
    // A request weighs itself.
    let mut service = Admit::new(inner, pool.clone(), |request: &u32| {
        (Profile::write(), *request as u16)
    });
    seen.held.store(true, Ordering::SeqCst);

    let mut heavy = call(&mut service, 12);
    assert!(heavy.as_mut().poll(&mut cx()).is_pending());
    assert_eq!(pool.status().weight(), 12);
    let mut light = call(&mut service, 2);
    assert!(light.as_mut().poll(&mut cx()).is_pending());
    tick(&mut scheduler);
    assert!(
        light.as_mut().poll(&mut cx()).is_pending(),
        "three slots free, and the weight in flight over the weight limit"
    );

    seen.held.store(false, Ordering::SeqCst);
    assert_eq!(heavy.as_mut().poll(&mut cx()), Poll::Ready(Ok(24)));
    tick(&mut scheduler);
    assert_eq!(light.as_mut().poll(&mut cx()), Poll::Ready(Ok(4)));
    tick(&mut scheduler);
    assert_eq!(pool.status().weight(), 0);
}

#[test]
fn a_response_dropped_while_it_waits_leaves_the_queue() {
    let (pool, mut scheduler) = pool(1, 2);
    let (mut service, seen) = admit(&pool);
    seen.held.store(true, Ordering::SeqCst);

    let mut holder = call(&mut service, 2);
    assert!(holder.as_mut().poll(&mut cx()).is_pending());
    let mut waiting = call(&mut service, 4);
    assert!(waiting.as_mut().poll(&mut cx()).is_pending());
    tick(&mut scheduler);
    drop(waiting);
    tick(&mut scheduler);

    seen.held.store(false, Ordering::SeqCst);
    assert_eq!(holder.as_mut().poll(&mut cx()), Poll::Ready(Ok(4)));
    tick(&mut scheduler);
    assert_eq!(pool.status().busy(), 0, "nobody was granted the slot");
    assert_eq!(
        *seen.called.lock().unwrap(),
        [2],
        "and nothing was called for it"
    );

    // Its place in the table is free again once the scheduler has retired what it rejected:
    // two more can wait at once.
    tick(&mut scheduler);
    seen.held.store(true, Ordering::SeqCst);
    let mut holder = call(&mut service, 6);
    assert!(holder.as_mut().poll(&mut cx()).is_pending());
    let mut one = call(&mut service, 8);
    let mut two = call(&mut service, 10);
    assert!(one.as_mut().poll(&mut cx()).is_pending());
    assert!(two.as_mut().poll(&mut cx()).is_pending());
}

#[test]
fn a_response_dropped_under_way_gives_its_slot_back() {
    let (pool, mut scheduler) = pool(1, 8);
    let (mut service, seen) = admit(&pool);
    seen.held.store(true, Ordering::SeqCst);

    // One the fast path took, and one the scheduler granted.
    let mut fast = call(&mut service, 2);
    assert!(fast.as_mut().poll(&mut cx()).is_pending());
    let mut granted = call(&mut service, 4);
    assert!(granted.as_mut().poll(&mut cx()).is_pending());
    tick(&mut scheduler);
    drop(fast);
    assert_eq!(seen.in_flight.load(Ordering::SeqCst), 0);
    tick(&mut scheduler);
    assert!(granted.as_mut().poll(&mut cx()).is_pending());
    assert_eq!(
        seen.in_flight.load(Ordering::SeqCst),
        1,
        "the second is under the slot"
    );
    drop(granted);
    tick(&mut scheduler);
    assert_eq!(pool.status().busy(), 0);
}

#[test]
fn a_response_never_polled_gives_back_what_it_was_given() {
    let (pool, mut scheduler) = pool(1, 8);
    let (mut service, seen) = admit(&pool);

    // The fast path's slot, held by a future nobody polled.
    let unpolled = call(&mut service, 2);
    assert_eq!(pool.status().busy(), 1);
    drop(unpolled);
    assert_eq!(pool.status().busy(), 0);

    // And a grant that came while nobody polled.
    seen.held.store(true, Ordering::SeqCst);
    let mut holder = call(&mut service, 4);
    assert!(holder.as_mut().poll(&mut cx()).is_pending());
    let unpolled = call(&mut service, 6);
    tick(&mut scheduler);
    seen.held.store(false, Ordering::SeqCst);
    assert_eq!(holder.as_mut().poll(&mut cx()), Poll::Ready(Ok(8)));
    tick(&mut scheduler);
    assert_eq!(pool.status().busy(), 1, "granted to the one that waits");
    drop(unpolled);
    tick(&mut scheduler);
    assert_eq!(pool.status().busy(), 0);
    assert_eq!(*seen.called.lock().unwrap(), [4], "never called for either");
}

#[test]
fn a_pool_with_no_room_for_the_request_says_so() {
    // One slot, and room for one request to wait.
    let (pool, _scheduler) = pool(1, 1);
    let (mut service, seen) = admit(&pool);
    seen.held.store(true, Ordering::SeqCst);

    let mut holder = call(&mut service, 2);
    assert!(holder.as_mut().poll(&mut cx()).is_pending());
    let mut waiting = call(&mut service, 4);
    assert!(waiting.as_mut().poll(&mut cx()).is_pending());
    let mut third = call(&mut service, 6);
    assert_eq!(
        third.as_mut().poll(&mut cx()),
        Poll::Ready(Err(Error::Full))
    );
    assert_eq!(*seen.called.lock().unwrap(), [2]);
}

#[test]
fn work_the_pool_rejects_says_so() {
    let (pool, mut scheduler) = pool(1, 8);
    let seen = Arc::new(Seen::default());
    let inner = Double {
        seen: Arc::clone(&seen),
        ready: false,
    };
    // Best-effort work is not queued: with no room it is rejected.
    let mut service = Admit::new(inner, pool.clone(), |request: &u32| {
        if *request >= 100 {
            Profile::write().with_priority(Priority::BestEffort)
        } else {
            Profile::write()
        }
    });
    seen.held.store(true, Ordering::SeqCst);

    let mut holder = call(&mut service, 2);
    assert!(holder.as_mut().poll(&mut cx()).is_pending());
    let mut spare = call(&mut service, 100);
    assert!(spare.as_mut().poll(&mut cx()).is_pending());
    tick(&mut scheduler);
    assert_eq!(
        spare.as_mut().poll(&mut cx()),
        Poll::Ready(Err(Error::Rejected))
    );
    assert_eq!(*seen.called.lock().unwrap(), [2], "never called for it");
}

#[test]
fn the_service_polled_ready_is_the_one_called() {
    let (pool, mut scheduler) = pool(1, 8);
    let (mut service, seen) = admit(&pool);
    seen.held.store(true, Ordering::SeqCst);

    // Two calls, each after a poll: `Double` panics if a clone that was not polled is called.
    let mut first = call(&mut service, 2);
    let mut second = call(&mut service, 4);
    assert!(
        !service.get_ref().ready,
        "what is left behind was not polled"
    );
    assert!(first.as_mut().poll(&mut cx()).is_pending());
    assert!(second.as_mut().poll(&mut cx()).is_pending());
    seen.held.store(false, Ordering::SeqCst);
    assert_eq!(first.as_mut().poll(&mut cx()), Poll::Ready(Ok(4)));
    tick(&mut scheduler);
    assert_eq!(second.as_mut().poll(&mut cx()), Poll::Ready(Ok(8)));
}

#[test]
#[should_panic(expected = "polled after it resolved")]
fn a_response_polled_after_it_resolved_panics() {
    let (pool, _scheduler) = pool(1, 8);
    let (mut service, _seen) = admit(&pool);
    let mut response = call(&mut service, 2);
    assert!(response.as_mut().poll(&mut cx()).is_ready());
    let _ = response.as_mut().poll(&mut cx());
}
