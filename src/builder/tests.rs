use std::{
    future::Future,
    pin::pin,
    sync::{
        Arc,
        mpsc,
    },
    task::{
        Context,
        Poll,
        Wake,
        Waker,
    },
    thread,
};

use super::*;
use crate::{
    Outcome,
    Submission,
    policy::LeaderLost,
    profile::Profile,
};

fn block_on<F: Future>(future: F) -> F::Output {
    struct Unpark(thread::Thread);
    impl Wake for Unpark {
        fn wake(self: Arc<Self>) {
            self.0.unpark();
        }
    }
    let waker = Waker::from(Arc::new(Unpark(thread::current())));
    let mut cx = Context::from_waker(&waker);
    let mut future = pin!(future);
    loop {
        if let Poll::Ready(output) = future.as_mut().poll(&mut cx) {
            return output;
        }
        thread::park();
    }
}

/// `build` is `unstarted` under its first name, for as long as it is kept.
#[test]
#[allow(deprecated)]
fn build_still_gives_the_pool_and_its_scheduler() {
    let (pool, mut scheduler) = Pool::<(), ()>::builder(3).max_requests(70).build();
    assert_eq!(pool.status().slots(), 3);
    let held = pool
        .try_acquire(Profile::interactive())
        .expect("a free slot");
    scheduler.tick(std::time::Instant::now(), &mut |_| {
        unreachable!("nothing is submitted")
    });
    drop(held);

    let (dynamic, _scheduler) = DynamicPool::builder(3).build();
    assert!(dynamic.try_acquire(Profile::interactive()).is_ok());
}

/// The scheduler discarded where the pool is made: the pool is closed, and says why.
#[test]
fn a_pool_whose_scheduler_was_dropped_says_so() {
    let (pool, _) = Pool::slots(2).unstarted();
    let Err(refused) = pool.try_acquire(Profile::interactive()) else {
        panic!("a closed pool gives no slot");
    };
    assert!(matches!(refused, crate::TryAcquireError::Closed));
    assert_eq!(
        refused.to_string(),
        "the pool is closed: its scheduler was stopped or dropped"
    );
    let Err(refused) = block_on(pool.acquire(Profile::interactive())) else {
        panic!("a closed pool gives no slot");
    };
    assert_eq!(
        refused.to_string(),
        "the pool is closed: its scheduler was stopped or dropped"
    );
}

#[test]
fn the_defaults_are_the_policy_for_its_slots_and_max_requests_by_the_slot() {
    let (pool, scheduler) = Pool::<(), ()>::builder(8).unstarted();
    let policy = scheduler.policy();
    let default = Policy::for_slots(8);
    assert_eq!(policy.slot_limits, default.slot_limits);
    assert_eq!(policy.weight_limits, default.weight_limits);
    assert_eq!(policy.starvation_timeout, default.starvation_timeout);
    assert_eq!(policy.coalesce_window, default.coalesce_window);
    assert_eq!(policy.batch_linger, default.batch_linger);
    assert_eq!(policy.request_limits, [None; 4]);
    assert!(!policy.reject_below_floor);
    assert_eq!(pool.status().slots(), 8);
    // Room for 256, all of it for critical work, and less of it the less urgent the work:
    // what is kept back is room a flood of lesser work cannot take.
    // Each with its scheduler, for as long as it is asked: a pool without one is closed.
    let build = || Pool::<(), ()>::builder(8).unstarted();
    assert_eq!(room(&pool, Priority::Critical), 256);
    assert_eq!(room(&build().0, Priority::Interactive), 240);
    assert_eq!(room(&build().0, Priority::Background), 192);
    assert_eq!(room(&build().0, Priority::BestEffort), 128);
    // Never too little to be useful, and never past what an index can name.
    let least = || Pool::<(), ()>::builder(1).unstarted();
    assert_eq!(room(&least().0, Priority::Critical), 64);
    assert_eq!(room(&least().0, Priority::Interactive), 60);
    // Not under Miri, where filling a pool takes time by the square of its size: forty
    // seconds for 2,048 requests, and so half a day for these 65,535.
    if !cfg!(miri) {
        assert_eq!(
            room(
                &Pool::<(), ()>::builder(4_000).unstarted().0,
                Priority::Critical
            ),
            u16::MAX
        );
    }
    // A pool with room for fewer than eight keeps none of it back.
    for priority in Priority::ALL {
        assert_eq!(
            room(
                &Pool::<(), ()>::builder(8).max_requests(3).unstarted().0,
                priority
            ),
            3
        );
    }
}

#[test]
fn a_priority_s_share_of_the_room_is_as_set() {
    let build = || {
        Pool::<(), ()>::builder(8)
            .max_requests(100)
            .request_limit(Priority::Interactive, 10)
            .request_limit(Priority::Background, 1_000)
            .request_limit(Priority::BestEffort, 0)
            .unstarted()
    };
    let (pool, scheduler) = build();
    assert_eq!(
        scheduler.policy().request_limits,
        [Some(0), Some(1_000), Some(10), None]
    );
    assert_eq!(
        scheduler.policy().resolved_request_limits(100),
        [0, 100, 10, 100],
        "as set, and no more than the room"
    );
    assert_eq!(room(&pool, Priority::Interactive), 10);
    assert_eq!(room(&build().0, Priority::Background), 100);
    assert_eq!(room(&build().0, Priority::BestEffort), 0);
    assert_eq!(room(&build().0, Priority::Critical), 100);
    // A pool that erases its types takes the setting too.
    let (dynamic, scheduler) = DynamicPool::builder(8)
        .request_limit(Priority::Interactive, 10)
        .unstarted();
    assert_eq!(scheduler.policy().request_limits[2], Some(10));
    let held: Vec<_> = (0..11)
        .map(|_| dynamic.acquire_weighted(Profile::write(), 1))
        .collect();
    drop(held);
}

/// How many requests at `priority` a pool nothing has been submitted to takes before it
/// says it is full.
fn room(pool: &Pool<(), ()>, priority: Priority) -> u16 {
    let mut held = Vec::new();
    loop {
        let asked = Submission::new(Profile::write().with_priority(priority), ());
        let ticket = pool.submit(asked);
        // A ticket for no request: the pool had no room for one.
        if ticket.index() == 0 {
            break;
        }
        held.push(ticket);
    }
    u16::try_from(held.len()).expect("a pool's requests are counted in sixteen bits")
}

#[test]
fn a_pool_made_by_its_slots_carries_nothing_and_needs_no_type_named() {
    let (pool, scheduler) = Pool::slots(3).unstarted();
    let _: &Pool<(), ()> = &pool;
    assert_eq!(pool.status().slots(), 3);
    assert_eq!(
        scheduler.policy().slot_limits,
        Policy::for_slots(3).slot_limits
    );
    let mut cx = Context::from_waker(Waker::noop());
    // A priority says what is asked, where a whole profile is not needed.
    let asked: Submission<()> = Priority::Critical.into();
    assert_eq!(asked.profile, Profile::critical());
    assert!(pool.acquire(asked.profile).poll(&mut cx).is_ready());
}

#[test]
fn each_setting_lands_in_its_field() {
    let (_pool, scheduler) = Pool::<(), ()>::builder(8)
        .slot_limit(Priority::Background, 2)
        .slot_limit(Priority::Interactive, 6)
        .weight_limit(Priority::BestEffort, 10)
        .starvation_timeout(Duration::from_millis(7))
        .coalesce_window(Duration::from_millis(3))
        .batch_linger(Duration::from_millis(5))
        .policy(|policy| {
            policy.bypass_slots = 2;
            policy.on_leader_lost = |_| LeaderLost::Abort;
        })
        .unstarted();
    let policy = scheduler.policy();
    assert_eq!(policy.slot_limits, [4, 2, 6, 8]);
    assert_eq!(policy.weight_limits, [10, u32::MAX, u32::MAX, u32::MAX]);
    assert_eq!(policy.starvation_timeout, Duration::from_millis(7));
    assert_eq!(policy.coalesce_window, [Duration::from_millis(3); 4]);
    assert_eq!(policy.batch_linger, Duration::from_millis(5));
    assert_eq!(policy.bypass_slots, 2);
    assert_eq!((policy.on_leader_lost)(Profile::read()), LeaderLost::Abort);
}

#[test]
fn a_spawned_pool_gives_a_permit_and_gives_a_submission_no_response() {
    let (pool, scheduler) = Pool::<u8, u8>::builder(1).spawn();
    let permit = block_on(pool.acquire(Profile::write())).expect("not rejected");
    assert_eq!(permit.slot(), 1);
    // Behind the permit, so through the scheduler: nothing performs it, and it is ended.
    let ticket = pool.submit(Submission::new(Profile::write(), 7));
    drop(permit);
    assert_eq!(block_on(ticket), Outcome::NoResponse);
    // The slot came back.
    assert!(block_on(pool.acquire(Profile::write())).is_ok());
    scheduler.stop();
    scheduler.join().unwrap();
}

#[test]
fn a_dispatch_is_handed_the_pool_it_is_called_for() {
    let (send, dispatches) = mpsc::channel();
    let (pool, scheduler) = Pool::<u8, u8>::builder(2).spawn_with(move |pool, dispatch| {
        let _ = send.send((pool.clone(), dispatch));
    });
    let runner = thread::spawn(move || {
        for (pool, dispatch) in dispatches {
            for member in pool.members(&dispatch) {
                if let Some(asked) = pool.payload(member) {
                    let _ = pool.respond(member, asked + 1);
                }
            }
            pool.complete(&dispatch);
        }
    });
    let ticket = pool.submit(Submission::new(Profile::write(), 7));
    let Outcome::Done(response) = block_on(ticket) else {
        panic!("responded to")
    };
    assert_eq!(*response, 8);
    drop(response);
    scheduler.stop();
    scheduler.join().unwrap();
    runner.join().unwrap();
}

#[cfg(feature = "tokio")]
#[test]
fn a_pool_spawned_on_tokio_gives_a_permit_and_runs_what_is_submitted() {
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_time()
        .build()
        .unwrap();
    runtime.block_on(async {
        let (pool, scheduler) = Pool::<(), ()>::builder(1).spawn_tokio();
        let permit = pool.acquire(Profile::write()).await.expect("not rejected");
        let ticket = pool.submit(Submission::new(Profile::write(), ()));
        drop(permit);
        assert_eq!(ticket.await, Outcome::NoResponse);
        scheduler.stop();
        scheduler.join().await.unwrap();

        let (pool, scheduler) = Pool::<u8, u8>::builder(2).spawn_tokio_with(|pool, dispatch| {
            let pool = pool.clone();
            tokio::spawn(async move {
                for member in pool.members(&dispatch) {
                    if let Some(asked) = pool.payload(member) {
                        let _ = pool.respond(member, asked + 1);
                    }
                }
                pool.complete(&dispatch);
            });
        });
        let ticket = pool.submit(Submission::new(Profile::write(), 7));
        let Outcome::Done(response) = ticket.await else {
            panic!("responded to")
        };
        assert_eq!(*response, 8);
        drop(response);
        scheduler.stop();
        scheduler.join().await.unwrap();
    });
}
