use std::{
    sync::{
        Arc,
        atomic::Ordering,
    },
    task::Poll,
    time::{
        Duration,
        Instant,
    },
};

use tower_layer::Layer;

use super::{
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
    Policy,
    Pool,
    Scheduler,
    Submission,
    profile::{
        Priority,
        Profile,
    },
};

type Pooled = Pool<(), u32>;

/// A request follows a group for its key however long ago it started, so no test leans on how
/// fast it runs.
fn policy(slots: u16) -> Policy {
    Policy {
        coalesce_window: [Duration::from_secs(3_600); 4],
        ..Policy::for_slots(slots)
    }
}

fn pool(slots: u16, requests: u16) -> (Pooled, Scheduler<(), u32>) {
    Pool::new(slots, requests, policy(slots))
}

fn tick(scheduler: &mut Scheduler<(), u32>) {
    scheduler.tick(Instant::now(), &mut |_| {
        unreachable!("a layer enters: nothing is dispatched")
    });
}

/// What a request asks: a read, keyed by its tens, so forty to forty-nine are one piece of
/// work. A thousand and over carries no key, and nine hundred and over is best-effort.
fn classify(request: &u32) -> Submission<()> {
    let profile = match *request {
        900..1_000 => Profile::read().with_priority(Priority::BestEffort),
        _ => Profile::read(),
    };
    match *request {
        1_000.. => Submission::from(profile),
        _ => Submission::from(profile).with_key(u64::from(request / 10) + 1),
    }
}

type Sharing = Share<Double, fn(&u32) -> Submission<()>, Pooled>;

/// The service behind `pool`, and what it sees.
fn share(pool: &Pooled) -> (Sharing, Arc<Seen>) {
    let seen = Arc::new(Seen::default());
    let inner = Double {
        seen: Arc::clone(&seen),
        ready: false,
    };
    let classify: fn(&u32) -> Submission<()> = classify;
    (ShareLayer::new(pool.clone(), classify).layer(inner), seen)
}

#[test]
fn requests_with_one_key_share_one_call() {
    let (pool, mut scheduler) = pool(2, 8);
    let (mut service, seen) = share(&pool);
    seen.held.store(true, Ordering::SeqCst);

    let mut first = call(&mut service, 42);
    let mut second = call(&mut service, 44);
    let mut third = call(&mut service, 46);
    tick(&mut scheduler);
    assert!(first.as_mut().poll(&mut cx()).is_pending());
    assert!(second.as_mut().poll(&mut cx()).is_pending());
    assert!(third.as_mut().poll(&mut cx()).is_pending());
    assert_eq!(*seen.called.lock().unwrap(), [42], "the first leads");
    assert_eq!(pool.status().busy(), 1, "and one slot does for the three");

    seen.held.store(false, Ordering::SeqCst);
    assert_eq!(first.as_mut().poll(&mut cx()), Poll::Ready(Ok(84)));
    tick(&mut scheduler);
    assert_eq!(second.as_mut().poll(&mut cx()), Poll::Ready(Ok(84)));
    assert_eq!(third.as_mut().poll(&mut cx()), Poll::Ready(Ok(84)));
    assert_eq!(*seen.called.lock().unwrap(), [42], "called once");
    assert_eq!(pool.status().busy(), 0);
}

#[test]
fn a_request_that_comes_while_the_leader_is_under_way_reads_its_response() {
    let (pool, mut scheduler) = pool(2, 8);
    let (mut service, seen) = share(&pool);
    seen.held.store(true, Ordering::SeqCst);

    let mut first = call(&mut service, 42);
    tick(&mut scheduler);
    assert!(first.as_mut().poll(&mut cx()).is_pending());
    assert_eq!(*seen.called.lock().unwrap(), [42]);

    let mut late = call(&mut service, 44);
    tick(&mut scheduler);
    assert!(late.as_mut().poll(&mut cx()).is_pending());
    assert_eq!(pool.status().busy(), 1, "joined the group in flight");

    seen.held.store(false, Ordering::SeqCst);
    assert_eq!(first.as_mut().poll(&mut cx()), Poll::Ready(Ok(84)));
    tick(&mut scheduler);
    assert_eq!(late.as_mut().poll(&mut cx()), Poll::Ready(Ok(84)));
    assert_eq!(*seen.called.lock().unwrap(), [42]);
}

#[test]
fn requests_with_different_keys_or_none_each_call() {
    let (pool, mut scheduler) = pool(4, 8);
    let (mut service, seen) = share(&pool);

    let mut forties = call(&mut service, 42);
    let mut fifties = call(&mut service, 52);
    // No key: the same request twice is two pieces of work.
    let mut one = call(&mut service, 1_000);
    let mut other = call(&mut service, 1_000);
    tick(&mut scheduler);
    assert_eq!(forties.as_mut().poll(&mut cx()), Poll::Ready(Ok(84)));
    assert_eq!(fifties.as_mut().poll(&mut cx()), Poll::Ready(Ok(104)));
    assert_eq!(one.as_mut().poll(&mut cx()), Poll::Ready(Ok(2_000)));
    assert_eq!(other.as_mut().poll(&mut cx()), Poll::Ready(Ok(2_000)));
    let mut called = seen.called.lock().unwrap().clone();
    called.sort_unstable();
    assert_eq!(called, [42, 52, 1_000, 1_000]);
    tick(&mut scheduler);
    assert_eq!(pool.status().busy(), 0);
}

#[test]
fn when_the_leaders_call_fails_the_rest_ask_again() {
    let (pool, mut scheduler) = pool(2, 8);
    let (mut service, seen) = share(&pool);

    // `Double` fails an odd request.
    let mut first = call(&mut service, 41);
    let mut second = call(&mut service, 42);
    tick(&mut scheduler);
    assert_eq!(
        first.as_mut().poll(&mut cx()),
        Poll::Ready(Err(Error::Service("odd"))),
        "the error is the leader's own"
    );
    tick(&mut scheduler);
    // Nothing to read, so it enters again, and leads at the next tick.
    assert!(second.as_mut().poll(&mut cx()).is_pending());
    tick(&mut scheduler);
    assert_eq!(second.as_mut().poll(&mut cx()), Poll::Ready(Ok(84)));
    assert_eq!(*seen.called.lock().unwrap(), [41, 42]);
    tick(&mut scheduler);
    assert_eq!(pool.status().busy(), 0);
}

#[test]
fn when_the_leader_goes_away_the_next_request_leads() {
    let (pool, mut scheduler) = pool(2, 8);
    let (mut service, seen) = share(&pool);
    seen.held.store(true, Ordering::SeqCst);

    let mut first = call(&mut service, 42);
    let mut second = call(&mut service, 44);
    tick(&mut scheduler);
    assert!(first.as_mut().poll(&mut cx()).is_pending());
    assert!(second.as_mut().poll(&mut cx()).is_pending());
    assert_eq!(*seen.called.lock().unwrap(), [42]);

    // A read's group is led again when its leader goes, by the policy's default.
    drop(first);
    tick(&mut scheduler);
    assert!(second.as_mut().poll(&mut cx()).is_pending());
    assert_eq!(*seen.called.lock().unwrap(), [42, 44], "the second calls");
    assert_eq!(pool.status().busy(), 1, "on the slot the group held");

    seen.held.store(false, Ordering::SeqCst);
    assert_eq!(second.as_mut().poll(&mut cx()), Poll::Ready(Ok(88)));
    tick(&mut scheduler);
    assert_eq!(pool.status().busy(), 0);
}

#[test]
fn a_response_dropped_while_it_waits_leaves_the_queue() {
    let (pool, mut scheduler) = pool(1, 2);
    let (mut service, seen) = share(&pool);
    seen.held.store(true, Ordering::SeqCst);

    let mut holder = call(&mut service, 42);
    tick(&mut scheduler);
    assert!(holder.as_mut().poll(&mut cx()).is_pending());
    // Another key, so it waits for the slot and follows nothing.
    let mut waiting = call(&mut service, 52);
    tick(&mut scheduler);
    assert!(waiting.as_mut().poll(&mut cx()).is_pending());
    drop(waiting);
    tick(&mut scheduler);

    seen.held.store(false, Ordering::SeqCst);
    assert_eq!(holder.as_mut().poll(&mut cx()), Poll::Ready(Ok(84)));
    tick(&mut scheduler);
    tick(&mut scheduler);
    assert_eq!(pool.status().busy(), 0, "nobody was granted the slot");
    assert_eq!(
        *seen.called.lock().unwrap(),
        [42],
        "and nothing was called for it"
    );

    // Both places in the table are free again.
    let mut one = call(&mut service, 62);
    let mut two = call(&mut service, 72);
    tick(&mut scheduler);
    assert_eq!(one.as_mut().poll(&mut cx()), Poll::Ready(Ok(124)));
    tick(&mut scheduler);
    assert_eq!(two.as_mut().poll(&mut cx()), Poll::Ready(Ok(144)));
}

#[test]
fn a_response_never_polled_gives_up_what_it_was_given() {
    let (pool, mut scheduler) = pool(1, 8);
    let (mut service, seen) = share(&pool);

    // Made the leader of its group, and dropped unpolled: the group is lost, and nobody else
    // has joined to lead it.
    let unpolled = call(&mut service, 42);
    tick(&mut scheduler);
    assert_eq!(pool.status().busy(), 1);
    drop(unpolled);
    tick(&mut scheduler);
    tick(&mut scheduler);
    assert_eq!(pool.status().busy(), 0);
    assert!(
        seen.called.lock().unwrap().is_empty(),
        "never called for it"
    );
}

#[test]
fn a_pool_with_no_room_for_the_request_says_so() {
    // An entry has a place in the table even while it leads.
    let (pool, mut scheduler) = pool(2, 1);
    let (mut service, seen) = share(&pool);
    seen.held.store(true, Ordering::SeqCst);

    let mut holder = call(&mut service, 42);
    tick(&mut scheduler);
    assert!(holder.as_mut().poll(&mut cx()).is_pending());
    let mut second = call(&mut service, 52);
    assert_eq!(
        second.as_mut().poll(&mut cx()),
        Poll::Ready(Err(Error::Full))
    );
    assert_eq!(*seen.called.lock().unwrap(), [42]);
}

#[test]
fn work_the_pool_rejects_says_so() {
    let (pool, mut scheduler) = pool(1, 8);
    let (mut service, seen) = share(&pool);
    seen.held.store(true, Ordering::SeqCst);

    let mut holder = call(&mut service, 42);
    tick(&mut scheduler);
    assert!(holder.as_mut().poll(&mut cx()).is_pending());
    // Best-effort work is not queued: with no room it is rejected.
    let mut spare = call(&mut service, 950);
    tick(&mut scheduler);
    assert_eq!(
        spare.as_mut().poll(&mut cx()),
        Poll::Ready(Err(Error::Rejected))
    );
    assert_eq!(*seen.called.lock().unwrap(), [42], "never called for it");
}

#[test]
fn the_service_polled_ready_is_the_one_called() {
    let (pool, mut scheduler) = pool(2, 8);
    let (mut service, _seen) = share(&pool);

    // Each call after a poll: `Double` panics if a clone that was not polled is called.
    let mut first = call(&mut service, 42);
    let mut second = call(&mut service, 52);
    assert!(
        !service.get_ref().ready,
        "what is left behind was not polled"
    );
    tick(&mut scheduler);
    assert_eq!(first.as_mut().poll(&mut cx()), Poll::Ready(Ok(84)));
    assert_eq!(second.as_mut().poll(&mut cx()), Poll::Ready(Ok(104)));
}

#[test]
#[should_panic(expected = "polled after it resolved")]
fn a_response_polled_after_it_resolved_panics() {
    let (pool, mut scheduler) = pool(1, 8);
    let (mut service, _seen) = share(&pool);
    let mut response = call(&mut service, 42);
    tick(&mut scheduler);
    assert!(response.as_mut().poll(&mut cx()).is_ready());
    let _ = response.as_mut().poll(&mut cx());
}
