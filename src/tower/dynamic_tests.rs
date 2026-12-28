//! One pool that erases its types behind services of different response types: each shares
//! its own calls, and all of them share the pool's slots and never a call.

use std::{
    cell::Cell,
    future::Future,
    pin::Pin,
    sync::{
        Arc,
        atomic::Ordering,
    },
    task::{
        Context,
        Poll,
    },
    time::{
        Duration,
        Instant,
    },
};

use tower_layer::Layer;
use tower_service::Service;

use super::{
    Admit,
    AdmitLayer,
    Error,
    Share,
    ShareLayer,
    tests::{
        Double,
        Seen,
        call,
        cx,
    },
};
use crate::{
    DynamicPool,
    Entered,
    Erased,
    Scheduler,
    Submission,
    enter::keyed_for,
    profile::Profile,
};

/// A request follows a group for its key however long ago it started, so no test leans on how
/// fast it runs.
fn pool(slots: u16) -> (DynamicPool, Scheduler<Erased, Erased>) {
    DynamicPool::builder(slots)
        .max_requests(16)
        .coalesce_window(Duration::from_secs(3_600))
        .unstarted()
}

fn tick(scheduler: &mut Scheduler<Erased, Erased>) {
    scheduler.tick(Instant::now(), &mut |_| {
        unreachable!("a layer enters: nothing is dispatched")
    });
}

/// What a request asks: a read, keyed by its tens, so forty to forty-nine are one piece of
/// work, whichever service is asked for it.
fn classify(request: &u32) -> Submission<()> {
    Submission::from(Profile::read()).with_key(u64::from(request / 10) + 1)
}

type Classify = fn(&u32) -> Submission<()>;

/// A service that responds to a request with its name, once `held` is lowered: what
/// [`Double`] is asked, answered with another type.
#[derive(Clone)]
struct Name {
    seen: Arc<Seen>,
}

struct Naming {
    seen: Arc<Seen>,
    request: u32,
}

impl Future for Naming {
    type Output = Result<String, &'static str>;

    fn poll(self: Pin<&mut Self>, _: &mut Context<'_>) -> Poll<Self::Output> {
        if self.seen.held.load(Ordering::SeqCst) {
            return Poll::Pending;
        }
        Poll::Ready(Ok(self.request.to_string()))
    }
}

impl Service<u32> for Name {
    type Error = &'static str;
    type Future = Naming;
    type Response = String;

    fn poll_ready(&mut self, _: &mut Context<'_>) -> Poll<Result<(), &'static str>> {
        Poll::Ready(Ok(()))
    }

    fn call(&mut self, request: u32) -> Naming {
        self.seen.called.lock().unwrap().push(request);
        Naming {
            seen: Arc::clone(&self.seen),
            request,
        }
    }
}

/// [`Double`] behind `pool`, sharing its calls, and what it sees.
fn doubling(pool: &DynamicPool) -> (Share<Double, Classify, DynamicPool>, Arc<Seen>) {
    let seen = Arc::new(Seen::default());
    let inner = Double {
        seen: Arc::clone(&seen),
        ready: false,
    };
    (
        ShareLayer::new(pool.clone(), classify as Classify).layer(inner),
        seen,
    )
}

/// [`Name`] behind `pool`, sharing its calls, and what it sees.
fn naming(pool: &DynamicPool) -> (Share<Name, Classify, DynamicPool>, Arc<Seen>) {
    let seen = Arc::new(Seen::default());
    let inner = Name {
        seen: Arc::clone(&seen),
    };
    (
        ShareLayer::new(pool.clone(), classify as Classify).layer(inner),
        seen,
    )
}

#[test]
fn services_of_different_response_types_share_one_pool_and_never_a_call() {
    let (pool, mut scheduler) = pool(2);
    let (mut numbers, doubled) = doubling(&pool);
    let (mut names, named) = naming(&pool);
    doubled.held.store(true, Ordering::SeqCst);
    named.held.store(true, Ordering::SeqCst);

    // One key, the fifth, asked of both services, twice each.
    let mut number = call(&mut numbers, 42);
    let mut name = call(&mut names, 42);
    let mut another_number = call(&mut numbers, 44);
    let mut another_name = call(&mut names, 46);
    tick(&mut scheduler);
    assert!(number.as_mut().poll(&mut cx()).is_pending());
    assert!(name.as_mut().poll(&mut cx()).is_pending());
    assert!(another_number.as_mut().poll(&mut cx()).is_pending());
    assert!(another_name.as_mut().poll(&mut cx()).is_pending());
    assert_eq!(
        *doubled.called.lock().unwrap(),
        [42],
        "one call for the two"
    );
    assert_eq!(
        *named.called.lock().unwrap(),
        [42],
        "and one of its own here"
    );
    assert_eq!(pool.status().busy(), 2, "a slot of the one pool for each");
    #[cfg(feature = "metrics")]
    assert_eq!(pool.metrics().coalesced, 2);

    doubled.held.store(false, Ordering::SeqCst);
    named.held.store(false, Ordering::SeqCst);
    assert_eq!(number.as_mut().poll(&mut cx()), Poll::Ready(Ok(84)));
    assert_eq!(
        name.as_mut().poll(&mut cx()),
        Poll::Ready(Ok("42".to_owned()))
    );
    tick(&mut scheduler);
    assert_eq!(another_number.as_mut().poll(&mut cx()), Poll::Ready(Ok(84)));
    assert_eq!(
        another_name.as_mut().poll(&mut cx()),
        Poll::Ready(Ok("42".to_owned())),
        "its own leader's, of its own type"
    );
    assert_eq!(*doubled.called.lock().unwrap(), [42]);
    assert_eq!(*named.called.lock().unwrap(), [42]);
    tick(&mut scheduler);
    assert_eq!(pool.status().busy(), 0);
    #[cfg(feature = "metrics")]
    assert_eq!(pool.metrics().requests_in_use, 0);
}

/// The response's type is mixed into a key the way [`DynamicPool::share`] mixes it, so a
/// request of a service and a call by hand that name one key and one type are one piece of
/// work.
#[test]
fn a_request_of_a_service_and_a_call_by_hand_share_a_run() {
    let (pool, mut scheduler) = pool(2);
    let (mut numbers, doubled) = doubling(&pool);
    doubled.held.store(true, Ordering::SeqCst);

    let mut asked = call(&mut numbers, 42);
    let ran = Cell::new(false);
    let fifth = Submission::from(Profile::read()).with_key(5);
    let mut by_hand = Box::pin(pool.share(fifth, |_| async {
        ran.set(true);
        7u32
    }));
    // The same key and another type is other work, and runs.
    let mut other = Box::pin(pool.share(fifth, |_| async { "seven" }));
    tick(&mut scheduler);
    assert!(asked.as_mut().poll(&mut cx()).is_pending());
    assert!(by_hand.as_mut().poll(&mut cx()).is_pending());
    assert_eq!(other.as_mut().poll(&mut cx()), Poll::Ready(Ok("seven")));

    doubled.held.store(false, Ordering::SeqCst);
    assert_eq!(asked.as_mut().poll(&mut cx()), Poll::Ready(Ok(84)));
    tick(&mut scheduler);
    assert_eq!(by_hand.as_mut().poll(&mut cx()), Poll::Ready(Ok(84)));
    assert!(!ran.get(), "read, not run");
    assert_eq!(*doubled.called.lock().unwrap(), [42]);
    tick(&mut scheduler);
    assert_eq!(pool.status().busy(), 0);
}

#[test]
fn when_the_leaders_call_fails_the_rest_ask_again() {
    let (pool, mut scheduler) = pool(2);
    let (mut numbers, doubled) = doubling(&pool);

    // `Double` fails an odd request.
    let mut first = call(&mut numbers, 41);
    let mut second = call(&mut numbers, 42);
    let mut third = call(&mut numbers, 44);
    tick(&mut scheduler);
    assert_eq!(
        first.as_mut().poll(&mut cx()),
        Poll::Ready(Err(Error::Service("odd"))),
        "the error is the leader's own"
    );
    tick(&mut scheduler);
    // Nothing to read, so they enter again, for their key and their type as before: one of
    // them leads, and the other reads what it is given.
    assert!(second.as_mut().poll(&mut cx()).is_pending());
    assert!(third.as_mut().poll(&mut cx()).is_pending());
    tick(&mut scheduler);
    assert_eq!(second.as_mut().poll(&mut cx()), Poll::Ready(Ok(84)));
    tick(&mut scheduler);
    assert_eq!(third.as_mut().poll(&mut cx()), Poll::Ready(Ok(84)));
    assert_eq!(*doubled.called.lock().unwrap(), [41, 42]);
    tick(&mut scheduler);
    assert_eq!(pool.status().busy(), 0);
}

/// Two kinds of work at one key, as only a collision of the hash that mixes the type in
/// would bring about: made here by leading the key's group by hand, on the pool inside, with
/// a response of another type. The request reads nothing it can use, and asks again.
#[test]
fn a_response_of_another_type_at_its_key_is_no_response() {
    let (pool, mut scheduler) = pool(2);
    let (mut numbers, doubled) = doubling(&pool);
    let inside = pool.inner();
    let mixed = keyed_for::<u32, ()>(classify(&42)).carrying(Erased::new(()));
    let mut leads = inside.enter(mixed);
    tick(&mut scheduler);
    let Poll::Ready(Entered::Leader(leader)) = leads.poll(&mut cx()) else {
        panic!("leads its key")
    };

    let mut asked = call(&mut numbers, 42);
    tick(&mut scheduler);
    assert!(asked.as_mut().poll(&mut cx()).is_pending());
    assert!(doubled.called.lock().unwrap().is_empty(), "it follows");
    assert!(leader.respond(Erased::new("not a number")).is_ok());
    leader.finish();
    tick(&mut scheduler);
    // Not rejected, and handed nothing of the wrong type: it leads, and calls its service.
    assert!(asked.as_mut().poll(&mut cx()).is_pending());
    tick(&mut scheduler);
    assert_eq!(asked.as_mut().poll(&mut cx()), Poll::Ready(Ok(84)));
    assert_eq!(*doubled.called.lock().unwrap(), [42]);
    tick(&mut scheduler);
    assert_eq!(pool.status().busy(), 0);
}

#[test]
fn when_the_leader_goes_away_the_next_request_leads() {
    let (pool, mut scheduler) = pool(2);
    let (mut names, named) = naming(&pool);
    named.held.store(true, Ordering::SeqCst);

    let mut first = call(&mut names, 42);
    let mut second = call(&mut names, 44);
    tick(&mut scheduler);
    assert!(first.as_mut().poll(&mut cx()).is_pending());
    assert!(second.as_mut().poll(&mut cx()).is_pending());

    drop(first);
    tick(&mut scheduler);
    assert!(second.as_mut().poll(&mut cx()).is_pending());
    assert_eq!(*named.called.lock().unwrap(), [42, 44], "the second calls");
    assert_eq!(pool.status().busy(), 1, "on the slot the group held");

    named.held.store(false, Ordering::SeqCst);
    assert_eq!(
        second.as_mut().poll(&mut cx()),
        Poll::Ready(Ok("44".to_owned()))
    );
    tick(&mut scheduler);
    assert_eq!(pool.status().busy(), 0);
    #[cfg(feature = "metrics")]
    assert_eq!(pool.metrics().requests_in_use, 0);
}

/// A limit and a shared call out of the same slots: the pool is one pool, whichever layer
/// asks it.
#[test]
fn a_request_admitted_and_a_call_shared_take_slots_of_the_one_pool() {
    let (pool, mut scheduler) = pool(1);
    let limited = Arc::new(Seen::default());
    let inner = Double {
        seen: Arc::clone(&limited),
        ready: false,
    };
    let write: fn(&u32) -> Profile = |_| Profile::write();
    let mut admitted: Admit<Double, fn(&u32) -> Profile, Erased, Erased> =
        AdmitLayer::new(pool.clone(), write).layer(inner);
    let (mut numbers, doubled) = doubling(&pool);
    limited.held.store(true, Ordering::SeqCst);

    let mut first = call(&mut admitted, 4);
    assert_eq!(pool.status().busy(), 1, "the one slot");
    let mut second = call(&mut numbers, 42);
    tick(&mut scheduler);
    assert!(first.as_mut().poll(&mut cx()).is_pending());
    assert!(second.as_mut().poll(&mut cx()).is_pending());
    assert!(
        doubled.called.lock().unwrap().is_empty(),
        "no slot, no call"
    );

    limited.held.store(false, Ordering::SeqCst);
    assert_eq!(first.as_mut().poll(&mut cx()), Poll::Ready(Ok(8)));
    tick(&mut scheduler);
    assert_eq!(second.as_mut().poll(&mut cx()), Poll::Ready(Ok(84)));
    tick(&mut scheduler);
    assert_eq!(pool.status().busy(), 0);
}

#[test]
fn a_pool_with_no_room_or_one_that_sheds_says_so() {
    let (pool, mut scheduler) = DynamicPool::builder(1).max_requests(1).unstarted();
    let (mut numbers, doubled) = doubling(&pool);
    doubled.held.store(true, Ordering::SeqCst);
    let mut first = call(&mut numbers, 42);
    let mut second = call(&mut numbers, 52);
    tick(&mut scheduler);
    assert!(first.as_mut().poll(&mut cx()).is_pending());
    assert_eq!(
        second.as_mut().poll(&mut cx()),
        Poll::Ready(Err(Error::Full))
    );

    pool.shed_below(crate::profile::Priority::Critical);
    let mut third = call(&mut numbers, 62);
    assert_eq!(
        third.as_mut().poll(&mut cx()),
        Poll::Ready(Err(Error::Rejected))
    );
    #[cfg(feature = "metrics")]
    assert_eq!((pool.metrics().full, pool.metrics().rejected), (1, 1));
}
