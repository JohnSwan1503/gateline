//! What a pool counts of itself: each number of [`PoolMetrics`] against a pool brought to the
//! state it counts. Beside these, every tick of every test in the crate checks the count of
//! groups that wait against a look at the groups themselves (`Scheduler::check_waiting`).

use std::{
    task::Waker,
    thread,
    time::Duration,
};

use super::*;
use crate::{
    Entered,
    profile::{
        Access,
        Hold,
        Priority,
        Profile,
        Sharing,
    },
    scheduler::still,
};

type Pooled = Pool<u64, u64>;
type Ticked = Scheduler<u64, u64>;

fn pool(slots: u16) -> (Pooled, Ticked) {
    Pool::new(slots, 32, Policy::for_slots(slots))
}

/// A pool a driver has handed its clock, whose scheduler sleeps: one whose callers lead
/// their own keys' flights, and wait as the sole waiter, with no tick. The clock stands
/// still, so that who joins a flight does not turn on how long the test took to ask.
fn driven(slots: u16) -> (Pooled, Ticked) {
    let (pool, scheduler) = pool(slots);
    pool.hand_clock(still);
    assert!(scheduler.try_park());
    (pool, scheduler)
}

/// A tick, by a clock that stands still, collecting what it dispatches.
fn tick(scheduler: &mut Ticked) -> Vec<Dispatch> {
    let mut dispatches = Vec::new();
    scheduler.tick(still(), &mut |dispatch| dispatches.push(dispatch));
    dispatches
}

/// Tick, and complete whatever is dispatched with no response, until nothing more is.
fn run(pool: &Pooled, scheduler: &mut Ticked) {
    loop {
        let dispatched = tick(scheduler);
        if dispatched.is_empty() {
            return;
        }
        for dispatch in &dispatched {
            pool.complete(dispatch);
        }
    }
}

fn cx() -> Context<'static> {
    Context::from_waker(Waker::noop())
}

fn at(priority: Priority) -> Submission<u64> {
    Submission::new(Profile::write().with_priority(priority), 0)
}

fn permit(pool: &Pooled) -> crate::Permit<'_, u64, u64> {
    match pool.acquire(Profile::write()).poll(&mut cx()) {
        Poll::Ready(Ok(permit)) => permit,
        other => panic!("{other:?}"),
    }
}

#[test]
fn a_pool_nothing_has_happened_to_counts_nothing() {
    let (pool, mut scheduler) = pool(4);
    let quiet = PoolMetrics {
        status: PoolStatus::new(4),
        max_requests: 32,
        requests_in_use: 0,
        waiting: [0; 4],
        coalesced: 0,
        batched: 0,
        rejected: 0,
        full: 0,
        starvation_promotions: 0,
        exclusive_drains: 0,
        drain_timeouts: 0,
    };
    assert_eq!(pool.metrics(), quiet);
    // Nor do the paths that meet no scheduler: a permit taken with room, and given back.
    let held = permit(&pool);
    assert_eq!(
        pool.metrics(),
        PoolMetrics {
            status: pool.status(),
            ..quiet
        },
        "a permit taken with room uses no request"
    );
    assert_eq!(pool.metrics().status.busy(), 1);
    drop(held);
    tick(&mut scheduler);
    assert_eq!(pool.metrics(), quiet);
    assert_eq!(
        pool.metrics(),
        pool.clone().metrics(),
        "one pool, whoever asks"
    );
}

#[test]
fn requests_in_use_are_those_that_wait_run_or_are_yet_to_be_read() {
    let (pool, mut scheduler) = pool(1);
    let mut running = pool.submit(at(Priority::Interactive));
    let waiting = pool.submit(at(Priority::Interactive));
    assert_eq!(
        pool.metrics().requests_in_use,
        2,
        "claimed as they are submitted"
    );
    let dispatched = tick(&mut scheduler);
    assert_eq!(dispatched.len(), 1);
    assert_eq!(pool.metrics().requests_in_use, 2, "one runs, one waits");
    assert_eq!(pool.respond(dispatched[0].leader, 5), Ok(()));
    pool.complete(&dispatched[0]);
    let second = tick(&mut scheduler);
    assert_eq!(pool.metrics().requests_in_use, 2, "one done and unread");
    let Poll::Ready(Outcome::Done(response)) = running.poll(&mut cx()) else {
        panic!("responded to")
    };
    assert_eq!(
        pool.metrics().requests_in_use,
        2,
        "read, and its reader held"
    );
    drop(response);
    drop(running);
    assert_eq!(pool.metrics().requests_in_use, 1);
    pool.complete(&second[0]);
    drop(waiting);
    tick(&mut scheduler);
    assert_eq!(pool.metrics().requests_in_use, 0);
}

#[test]
fn groups_that_wait_are_counted_by_the_priority_they_wait_at() {
    let (pool, mut scheduler) = pool(1);
    let held = permit(&pool);
    let interactive = [(); 3].map(|()| pool.submit(at(Priority::Interactive)));
    let background = pool.submit(at(Priority::Background));
    let critical = pool.submit(at(Priority::Critical));
    // Callers that share a key wait as one group.
    let read = Submission::new(Profile::read(), 0).with_key(9);
    let shared = [(); 4].map(|()| pool.submit(read));
    assert_eq!(
        pool.metrics().waiting,
        [0; 4],
        "counted by the tick that attaches them"
    );
    assert!(tick(&mut scheduler).is_empty());
    let metrics = pool.metrics();
    assert_eq!(metrics.waiting, [0, 1, 4, 1]);
    assert_eq!(metrics.waiting_for(Priority::Interactive), 4);
    assert_eq!(metrics.total_waiting(), 6);
    assert_eq!(metrics.requests_in_use, 9);

    // A group that moves up is counted where it waits now.
    background.promote(Priority::Critical);
    tick(&mut scheduler);
    assert_eq!(pool.metrics().waiting, [0, 0, 4, 2]);

    // And one that starts waits no longer.
    drop(held);
    let dispatched = tick(&mut scheduler);
    assert_eq!(dispatched.len(), 1);
    assert_eq!(pool.metrics().waiting, [0, 0, 4, 1]);
    pool.complete(&dispatched[0]);
    run(&pool, &mut scheduler);
    assert_eq!(pool.metrics().waiting, [0; 4]);
    drop((interactive, background, critical, shared));
    tick(&mut scheduler);
    assert_eq!(pool.metrics().requests_in_use, 0);
}

/// An acquire that waits alone waits in the pool's place for one, in no group, and no tick
/// sees it: it is counted all the same.
#[test]
fn the_sole_waiter_is_counted_with_the_groups_that_wait() {
    let (pool, mut scheduler) = driven(1);
    let held = permit(&pool);
    let mut waiter = pool.acquire(Profile::critical());
    assert!(waiter.poll(&mut cx()).is_pending());
    assert_ne!(pool.shared().sole_waiter.waiter(), 0, "in the place");
    assert_eq!(pool.metrics().waiting, [0, 0, 0, 1]);
    assert_eq!(pool.metrics().requests_in_use, 1);
    // Handed the slot as it is given back, with no tick.
    drop(held);
    assert_eq!(pool.metrics().waiting, [0; 4]);
    assert!(waiter.poll(&mut cx()).is_ready());
    drop(waiter);
    scheduler.tick(still(), &mut |_| unreachable!());
}

#[test]
fn requests_that_read_a_leader_s_response_are_coalesced_and_counted_once() {
    // By the scheduler: two more for a key that waits, and a follower by name.
    let (pool, mut scheduler) = pool(1);
    let read = Submission::new(Profile::read(), 0).with_key(9);
    let keyed = [(); 3].map(|()| pool.submit(read));
    let dispatched = tick(&mut scheduler);
    assert_eq!(dispatched.len(), 1);
    assert_eq!(pool.metrics().coalesced, 2, "all but the one that leads");
    let named = pool.follow(&keyed[0]);
    tick(&mut scheduler);
    assert_eq!(pool.metrics().coalesced, 3);
    assert_eq!(pool.metrics().batched, 0);
    pool.complete(&dispatched[0]);
    drop((keyed, named));
    tick(&mut scheduler);

    // By callers that lead their own keys' flights: whoever joined a flight is counted as it
    // ends, by whoever ends it, and by nobody else.
    let (pool, mut scheduler) = driven(2);
    let mut leader = pool.enter(read);
    let Poll::Ready(Entered::Leader(leading)) = leader.poll(&mut cx()) else {
        panic!("leads at once")
    };
    let mut joined = [(); 2].map(|()| pool.enter(read));
    for follower in &mut joined {
        assert!(follower.poll(&mut cx()).is_pending());
    }
    // One the scheduler joins to the flight on its caller's behalf: submitted work, which
    // goes through a tick.
    let mut submitted = pool.submit(read);
    scheduler.tick(still(), &mut |_| unreachable!("it follows the flight"));
    assert_eq!(pool.metrics().coalesced, 0, "not until the flight ends");
    leading.respond(4).expect("the first response");
    leading.finish();
    assert_eq!(
        pool.metrics().coalesced,
        3,
        "the two that joined, and the one joined for"
    );
    for follower in &mut joined {
        assert!(matches!(
            follower.poll(&mut cx()),
            Poll::Ready(Entered::Done(response)) if *response == 4
        ));
    }
    assert!(matches!(
        submitted.poll(&mut cx()),
        Poll::Ready(Outcome::Done(response)) if *response == 4
    ));
    // A flight nobody joined counts nothing.
    let mut alone = pool.enter(read);
    let Poll::Ready(Entered::Leader(leading)) = alone.poll(&mut cx()) else {
        panic!("leads at once")
    };
    leading.finish();
    assert_eq!(pool.metrics().coalesced, 3);
}

#[test]
fn requests_that_join_a_batch_are_batched() {
    let (pool, mut scheduler) = pool(1);
    let held = permit(&pool);
    let lookup = |id| Submission::new(Profile::read_batched(), id).with_key(5);
    let members = [1, 2, 3, 4].map(|id| pool.submit(lookup(id)));
    tick(&mut scheduler);
    let metrics = pool.metrics();
    assert_eq!(metrics.batched, 3, "all but the one that began it");
    assert_eq!(metrics.coalesced, 0);
    assert_eq!(metrics.waiting, [0, 0, 1, 0], "one group");
    drop(held);
    run(&pool, &mut scheduler);
    drop(members);
    tick(&mut scheduler);
}

#[test]
fn requests_told_they_were_rejected_are_counted_and_those_given_up_are_not() {
    let (pool, mut scheduler) = pool(1);
    let held = permit(&pool);
    // Best-effort work that finds no room.
    let mut best_effort = pool.submit(at(Priority::BestEffort));
    // Work the policy does not take.
    let feed = Profile::new(
        Access::Read,
        Hold::OpenEnded,
        Sharing::Unshared,
        Priority::Interactive,
    );
    let mut open_ended = pool.submit(Submission::new(feed, 0));
    // And a request whose caller gives it up before the scheduler comes to it, which is
    // finished the same way and told nothing.
    drop(pool.submit(at(Priority::Interactive)));
    assert_eq!(pool.metrics().rejected, 0);
    tick(&mut scheduler);
    assert_eq!(pool.metrics().rejected, 2);
    assert!(matches!(
        best_effort.poll(&mut cx()),
        Poll::Ready(Outcome::Rejected)
    ));
    assert!(matches!(
        open_ended.poll(&mut cx()),
        Poll::Ready(Outcome::Rejected)
    ));

    // Work that waits when the pool begins to shed, each member of its group; one of them
    // given up first.
    let read = Submission::new(Profile::read(), 0).with_key(9);
    let waiting = [(); 3].map(|()| pool.submit(read));
    let gone = pool.submit(read);
    tick(&mut scheduler);
    drop(gone);
    pool.shed_below(Priority::Critical);
    tick(&mut scheduler);
    assert_eq!(pool.metrics().rejected, 5);
    // And work turned away as it arrives, whichever way it comes.
    let mut submitted = pool.submit(at(Priority::Interactive));
    let mut entered = pool.enter(read);
    let mut acquired = pool.acquire(Profile::write());
    assert_eq!(pool.metrics().rejected, 8, "counted as it is turned away");
    assert!(submitted.poll(&mut cx()).is_ready());
    assert!(entered.poll(&mut cx()).is_ready());
    assert!(acquired.poll(&mut cx()).is_ready());
    let _follower = pool.follow(&submitted);
    assert_eq!(pool.metrics().rejected, 9, "and a follower of it with it");
    assert_eq!(pool.metrics().full, 0);
    drop((waiting, held));
}

#[test]
fn requests_told_the_pool_was_full_are_counted() {
    // Room for one request, and a slot.
    let (pool, _scheduler) = Pool::<u64, u64>::new(1, 1, Policy::for_slots(1));
    let held = permit(&pool);
    let waiting = pool.submit(at(Priority::Interactive));
    assert_eq!(pool.metrics().requests_in_use, 1);
    let mut submitted = pool.submit(at(Priority::Interactive));
    let mut entered = pool.enter(at(Priority::Interactive));
    let mut acquired = pool.acquire(Profile::write());
    assert_eq!(pool.metrics().full, 3);
    assert!(matches!(
        submitted.poll(&mut cx()),
        Poll::Ready(Outcome::Full)
    ));
    assert!(matches!(
        entered.poll(&mut cx()),
        Poll::Ready(Entered::Full)
    ));
    assert!(matches!(
        acquired.poll(&mut cx()),
        Poll::Ready(Err(Error::Full))
    ));
    // A follower of a request that waits needs room of its own; one of a request the pool had
    // no room for has no response to come.
    let _followers = (pool.follow(&waiting), pool.follow(&submitted));
    assert_eq!(pool.metrics().full, 5);
    assert_eq!(pool.metrics().rejected, 0);
    drop(held);

    // Room there is, and none of it this priority's to use: full all the same.
    let (pool, _scheduler) = Pool::<u64, u64>::builder(1)
        .max_requests(16)
        .request_limit(Priority::Background, 2)
        .build();
    let held: Vec<_> = (0..3)
        .map(|_| pool.submit(at(Priority::Background)))
        .collect();
    assert_eq!(held[2].index(), 0);
    let metrics = pool.metrics();
    assert_eq!(
        (metrics.full, metrics.requests_in_use, metrics.max_requests),
        (1, 2, 16)
    );
}

#[test]
fn background_work_sent_ahead_of_interactive_work_is_a_starvation_promotion() {
    let (pool, mut scheduler) = pool(1);
    let held = permit(&pool);
    let background = pool.submit(at(Priority::Background));
    tick(&mut scheduler);
    // Not overdue yet: an interactive request that comes now goes first.
    let first = pool.submit(at(Priority::Interactive));
    drop(held);
    let dispatched = tick(&mut scheduler);
    assert_eq!(dispatched[0].leader, first.index());
    assert_eq!(pool.metrics().starvation_promotions, 0);
    // Once the background work has waited out the timeout, it goes ahead of the interactive
    // request that waits beside it.
    let second = pool.submit(at(Priority::Interactive));
    tick(&mut scheduler);
    pool.complete(&dispatched[0]);
    let later = still() + scheduler.policy().starvation_timeout * 2;
    let mut sent = Vec::new();
    scheduler.tick(later, &mut |dispatch| sent.push(dispatch));
    assert_eq!(sent.len(), 1);
    assert_eq!(sent[0].leader, background.index());
    assert_eq!(pool.metrics().starvation_promotions, 1);
    assert_eq!(pool.metrics().waiting, [0, 0, 1, 0], "the one it passed");
    // Overdue background work with no interactive work to pass is not one.
    pool.complete(&sent[0]);
    let lone = pool.submit(at(Priority::Background));
    let mut sent = Vec::new();
    scheduler.tick(later, &mut |dispatch| sent.push(dispatch));
    assert_eq!(sent[0].leader, second.index());
    assert_eq!(
        pool.metrics().waiting,
        [0, 1, 0, 0],
        "behind the one it would have passed"
    );
    pool.complete(&sent[0]);
    let much_later = later + scheduler.policy().starvation_timeout * 4;
    let mut sent = Vec::new();
    scheduler.tick(much_later, &mut |dispatch| sent.push(dispatch));
    assert_eq!(sent[0].leader, lone.index());
    assert_eq!(pool.metrics().starvation_promotions, 1);
    pool.complete(&sent[0]);
    drop((background, first, second, lone));
}

#[test]
fn drains_are_counted_as_they_begin_and_as_they_time_out() {
    let exclusive = Profile::new(
        Access::Exclusive,
        Hold::Brief,
        Sharing::Unshared,
        Priority::Interactive,
    );
    // A drain that completes.
    let (pool, mut scheduler) = pool(2);
    let held = permit(&pool);
    let mut job = pool.acquire(exclusive);
    assert!(job.poll(&mut cx()).is_pending());
    assert_eq!(pool.metrics().exclusive_drains, 0);
    tick(&mut scheduler);
    assert_eq!(pool.metrics().exclusive_drains, 1);
    drop(held);
    tick(&mut scheduler);
    drop(job.poll(&mut cx()));
    drop(job);
    tick(&mut scheduler);
    let metrics = pool.metrics();
    assert_eq!((metrics.exclusive_drains, metrics.drain_timeouts), (1, 0));

    // One that runs out its timeout, with a permit still out.
    let policy = Policy {
        drain_timeout: Duration::from_secs(1),
        ..Policy::for_slots(2)
    };
    let (pool, mut scheduler) = Pool::<u64, u64>::new(2, 32, policy);
    let held = permit(&pool);
    let mut job = pool.acquire(exclusive);
    assert!(job.poll(&mut cx()).is_pending());
    tick(&mut scheduler);
    tick(&mut scheduler);
    let metrics = pool.metrics();
    assert_eq!((metrics.exclusive_drains, metrics.drain_timeouts), (1, 0));
    scheduler.tick(still() + Duration::from_secs(2), &mut |_| unreachable!());
    let metrics = pool.metrics();
    assert_eq!((metrics.exclusive_drains, metrics.drain_timeouts), (1, 1));
    assert!(job.poll(&mut cx()).is_ready(), "beside the straggler");
    drop(held);
}

#[test]
fn a_pool_that_erases_its_types_counts_as_the_pool_it_is() {
    let (pool, mut scheduler) = crate::DynamicPool::builder(1).max_requests(8).build();
    let inner: Pool<crate::Erased, crate::Erased> = pool.clone().into();
    pool.shed_below(Priority::Critical);
    let mut shed = pool.acquire(Profile::write());
    assert!(shed.poll(&mut cx()).is_ready());
    scheduler.tick(still(), &mut |_| unreachable!());
    let metrics = pool.metrics();
    assert_eq!(metrics, inner.metrics());
    assert_eq!((metrics.rejected, metrics.max_requests), (1, 8));
    assert_eq!(metrics.status.floor(), Priority::Critical);
}

/// The counters are kept out of the state every party shares, in an allocation of their own.
/// Inside it they were laid out ahead of the words a caller reads on its way in, and put those
/// words past a page from the status: a caller that led its own flight paid for it. This pins
/// what that undid: the shared state is within a page, whatever it comes to count.
#[test]
fn the_counters_keep_what_callers_read_within_a_page() {
    use core::mem::{
        offset_of,
        size_of,
    };
    type Whole = Shared<u64, u64>;
    assert!(size_of::<Whole>() <= 2048, "{} bytes", size_of::<Whole>());
    assert!(offset_of!(Whole, shed_floor) < 2048);
    assert!(offset_of!(Whole, flights) < 2048);
    assert!(offset_of!(Whole, requests) < 2048);
    assert!(
        size_of::<crate::metrics::Metrics>() >= 25 * 64,
        "lines of their own"
    );
}

/// The numbers are read while the pool runs, from any thread, and the totals only grow.
/// Three callers with four requests each at most, in a pool with room for sixteen of the
/// least urgent: none is ever told the pool was full.
#[test]
fn metrics_are_read_while_the_pool_runs() {
    let (pool, scheduler) = pool(2);
    let runner = pool.clone();
    let handle = crate::driver::spawn(pool.clone(), scheduler, move |dispatch| {
        runner.complete(&dispatch);
    });
    let rounds = if cfg!(miri) { 30 } else { 3_000 };
    thread::scope(|scope| {
        for caller in 0..3u64 {
            let pool = &pool;
            scope.spawn(move || {
                for _ in 0..rounds {
                    let read = Submission::new(Profile::read(), 0).with_key(1 + caller % 2);
                    let mut asked = [(); 3].map(|()| pool.submit(read));
                    let mut best_effort = pool.submit(at(Priority::BestEffort));
                    for ticket in asked.iter_mut().chain([&mut best_effort]) {
                        while ticket.poll(&mut cx()).is_pending() {
                            thread::yield_now();
                        }
                    }
                }
            });
        }
        scope.spawn(|| {
            let mut last = pool.metrics();
            for _ in 0..rounds {
                let now = pool.metrics();
                assert!(now.coalesced >= last.coalesced && now.rejected >= last.rejected);
                // A look at the requests is of no one moment: one given back and claimed
                // again as the look passes may be seen twice, and never more than there are.
                assert!(now.requests_in_use <= now.max_requests, "{now:?}");
                last = now;
                thread::yield_now();
            }
        });
    });
    let deadline = Instant::now() + Duration::from_secs(if cfg!(miri) { 600 } else { 30 });
    while pool.metrics().requests_in_use != 0 || pool.status().busy() != 0 {
        assert!(
            Instant::now() < deadline,
            "never settled: {:?}",
            pool.metrics()
        );
        thread::sleep(Duration::from_millis(1));
    }
    handle.stop();
    handle.join().unwrap();
    let metrics = pool.metrics();
    assert_eq!(metrics.waiting, [0; 4]);
    assert_eq!(metrics.full, 0);
    assert!(metrics.coalesced <= 3 * 3 * rounds, "{metrics:?}");
    assert!(
        metrics.rejected <= 3 * rounds,
        "only work with no claim to wait: {metrics:?}"
    );
}
