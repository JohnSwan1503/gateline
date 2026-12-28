//! A pool for work of many kinds: what a [`DynamicPool`] shares, what it keeps apart, and what
//! it hands back.

use std::{
    cell::Cell,
    mem,
    pin::pin,
    sync::{
        Arc,
        atomic::{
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

use crate::{
    DynamicBatch,
    DynamicPool,
    Entered,
    Error,
    Pool,
    Scheduler,
    Submission,
    WorkError,
    enter::keyed_for,
    erased::Erased,
    profile::{
        Priority,
        Profile,
    },
    status::PoolStatus,
};

fn dynamic(slots: u16) -> (DynamicPool, Scheduler<Erased, Erased>) {
    DynamicPool::builder(slots).max_requests(16).unstarted()
}

fn tick(scheduler: &mut Scheduler<Erased, Erased>) {
    scheduler.tick(Instant::now, &mut |_| {
        unreachable!("callers run their own work")
    });
}

/// A noop context, for futures polled by hand between ticks.
fn cx() -> Context<'static> {
    Context::from_waker(Waker::noop())
}

fn read(key: u64) -> Submission<()> {
    Submission::new(Profile::read(), ()).with_key(key)
}

/// A response that is nobody's to copy.
#[derive(Debug, PartialEq)]
struct Row(u64);

fn lookup(id: u64) -> Submission<u64> {
    Submission::new(Profile::read_batched(), id).with_key(5)
}

/// Every request is back, and every slot.
fn at_rest(pool: &DynamicPool, slots: u16) {
    assert_eq!(pool.status(), PoolStatus::new(slots));
    assert!(
        (1..=16).all(|index| !pool.inner().shared().requests.is_claimed(index)),
        "every request given back"
    );
}

#[test]
fn work_of_one_type_asked_for_together_runs_once() {
    let (pool, mut scheduler) = dynamic(1);
    let runs = &Cell::new(0);
    let work = |slot| async move {
        assert_eq!(slot, 1, "told the slot it holds");
        runs.set(runs.get() + 1);
        String::from("the page")
    };
    // Both are in line before either is polled.
    let mut first = pin!(pool.share(read(7), work));
    let mut second = pin!(pool.share(read(7), work));
    tick(&mut scheduler);
    assert_eq!(
        first.as_mut().poll(&mut cx()),
        Poll::Ready(Ok(String::from("the page")))
    );
    tick(&mut scheduler);
    assert_eq!(
        second.as_mut().poll(&mut cx()),
        Poll::Ready(Ok(String::from("the page")))
    );
    assert_eq!(runs.get(), 1, "run by the first, read by the second");
    tick(&mut scheduler);
    at_rest(&pool, 1);
}

#[test]
fn work_of_two_types_shares_nothing_whatever_its_key() {
    let (pool, mut scheduler) = dynamic(2);
    let runs = &Cell::new(0);
    // A user and an order, both number 42.
    let mut user = pin!(pool.share(read(42), |_| async move {
        runs.set(runs.get() + 1);
        String::from("Ada")
    }));
    let mut order = pin!(pool.share(read(42), |_| async move {
        runs.set(runs.get() + 1);
        17u64
    }));
    tick(&mut scheduler);
    assert_eq!(
        user.as_mut().poll(&mut cx()),
        Poll::Ready(Ok(String::from("Ada")))
    );
    assert_eq!(order.as_mut().poll(&mut cx()), Poll::Ready(Ok(17)));
    assert_eq!(runs.get(), 2, "each ran its own");
    // The key each waited under is the caller's and the type's together, and never no key.
    let (as_user, as_order) = (
        keyed_for::<String, _>(read(42)).key,
        keyed_for::<u64, _>(read(42)).key,
    );
    assert_ne!(as_user, as_order);
    assert!(as_user != 0 && as_order != 0 && as_user != 42);
    assert_eq!(
        keyed_for::<u64, _>(read(42)).key,
        as_order,
        "the same each time"
    );
    assert_eq!(keyed_for::<u64, _>(read(0)).key, 0, "no key stays no key");
    tick(&mut scheduler);
    at_rest(&pool, 2);
}

#[test]
fn work_with_no_key_shares_nothing_and_a_profile_or_a_priority_asks_for_it() {
    let (pool, mut scheduler) = dynamic(2);
    let runs = &Cell::new(0u64);
    let work = |_| async move {
        runs.set(runs.get() + 1);
        runs.get()
    };
    let mut first = pin!(pool.share(Profile::read(), work));
    let mut second = pin!(pool.share(Priority::Interactive, work));
    tick(&mut scheduler);
    assert_eq!(first.as_mut().poll(&mut cx()), Poll::Ready(Ok(1)));
    assert_eq!(second.as_mut().poll(&mut cx()), Poll::Ready(Ok(2)));
    tick(&mut scheduler);
    at_rest(&pool, 2);
}

/// Two kinds of work whose keys agree in all sixty-four bits after the mixing: once in 2^64,
/// and made here by hand, through the pool underneath. The caller that finds another kind of
/// response where its own should be does not read it: it asks again.
#[test]
fn a_response_of_another_type_under_the_same_key_is_asked_for_again() {
    let (pool, mut scheduler) = dynamic(1);
    let inner: Pool<Erased, Erased> = pool.clone().into();
    let collided = keyed_for::<u64, _>(read(7)).carrying(Erased::new(()));
    let mut stranger = inner.enter(collided);
    let mut ours = pin!(pool.share(read(7), |_| async { 9u64 }));
    tick(&mut scheduler);
    let Poll::Ready(Entered::Leader(leader)) = stranger.poll(&mut cx()) else {
        panic!("the first to enter leads")
    };
    assert!(ours.as_mut().poll(&mut cx()).is_pending(), "waiting on it");
    assert!(leader.respond(Erased::new("not a number")).is_ok());
    leader.finish();
    tick(&mut scheduler);
    // No `u64` there: asked for again, and then run by this caller.
    assert!(ours.as_mut().poll(&mut cx()).is_pending());
    tick(&mut scheduler);
    assert_eq!(ours.as_mut().poll(&mut cx()), Poll::Ready(Ok(9)));
    tick(&mut scheduler);
    drop(stranger);
    at_rest(&pool, 1);
}

#[test]
fn shared_work_that_fails_is_told_only_to_the_caller_that_ran_it() {
    let (pool, mut scheduler) = dynamic(1);
    let mut first = pin!(pool.try_share(read(7), |_| async {
        Err::<u64, _>("the connection dropped")
    }));
    let mut second = pin!(pool.try_share(read(7), |_| async { Ok::<u64, &str>(42) }));
    tick(&mut scheduler);
    assert_eq!(
        first.as_mut().poll(&mut cx()),
        Poll::Ready(Err(WorkError::Work("the connection dropped")))
    );
    tick(&mut scheduler);
    assert!(second.as_mut().poll(&mut cx()).is_pending(), "asked again");
    tick(&mut scheduler);
    assert_eq!(second.as_mut().poll(&mut cx()), Poll::Ready(Ok(42)));
    tick(&mut scheduler);
    at_rest(&pool, 1);
}

#[test]
fn shared_work_says_why_the_pool_gave_no_response() {
    // One slot, and at most one request.
    let (pool, mut scheduler) = DynamicPool::builder(1).max_requests(1).unstarted();
    let work = |_| async { 1u64 };
    let mut first = pin!(pool.share(read(7), work));
    let mut full = pin!(pool.share(read(7), work));
    assert_eq!(full.as_mut().poll(&mut cx()), Poll::Ready(Err(Error::Full)));
    tick(&mut scheduler);
    assert_eq!(first.as_mut().poll(&mut cx()), Poll::Ready(Ok(1)));
    tick(&mut scheduler);

    // Best-effort work does not wait for a busy pool.
    let (pool, mut scheduler) = dynamic(1);
    let Poll::Ready(Ok(held)) = pool.acquire(Profile::write()).poll(&mut cx()) else {
        panic!("the pool is empty")
    };
    let prefetch =
        Submission::new(Profile::read().with_priority(Priority::BestEffort), ()).with_key(7);
    let mut rejected = pin!(pool.share(prefetch, work));
    tick(&mut scheduler);
    assert_eq!(
        rejected.as_mut().poll(&mut cx()),
        Poll::Ready(Err(Error::Rejected))
    );
    let mut failing = pin!(pool.try_share(prefetch, |_| async { Ok::<u64, ()>(1) }));
    tick(&mut scheduler);
    assert_eq!(
        failing.as_mut().poll(&mut cx()),
        Poll::Ready(Err(WorkError::Rejected))
    );
    drop(held);
}

#[test]
fn a_dynamic_batch_runs_once_and_hands_each_caller_its_own_row_by_value() {
    let (pool, mut scheduler) = dynamic(1);
    let runs = &Cell::new(0);
    let work = async move |slot: u16, batch: &DynamicBatch<'_, u64, Row>| {
        assert_eq!((slot, batch.slot()), (1, 1), "told the slot it holds");
        runs.set(runs.get() + 1);
        assert_eq!(batch.payloads().copied().collect::<Vec<_>>(), [10, 20, 30]);
        assert_eq!(batch.members().count(), 3);
        assert_eq!(format!("{batch:?}"), "DynamicBatch { slot: 1, members: 3 }");
        batch.respond_each(|id| Row(id + 1));
    };
    // All three are in line before any is polled.
    let mut a = pin!(pool.batch(lookup(10), work));
    let mut b = pin!(pool.batch(lookup(20), work));
    let mut c = pin!(pool.batch(lookup(30), work));
    tick(&mut scheduler);
    assert_eq!(a.as_mut().poll(&mut cx()), Poll::Ready(Ok(Row(11))));
    tick(&mut scheduler);
    assert_eq!(b.as_mut().poll(&mut cx()), Poll::Ready(Ok(Row(21))));
    assert_eq!(c.as_mut().poll(&mut cx()), Poll::Ready(Ok(Row(31))));
    assert_eq!(runs.get(), 1, "one run for the three");
    tick(&mut scheduler);
    at_rest(&pool, 1);
}

#[test]
fn batches_of_other_types_under_the_same_key_stay_apart() {
    let (pool, mut scheduler) = dynamic(2);
    let sizes = &Cell::new((0, 0));
    // Rows by id and names by id: the same question, the same key, another kind of response.
    let mut row = pin!(pool.batch(
        lookup(10),
        async move |_, batch: &DynamicBatch<'_, u64, Row>| {
            sizes.set((batch.members().count(), sizes.get().1));
            batch.respond_each(|id| Row(*id));
        }
    ));
    let mut name = pin!(pool.batch(
        lookup(10),
        async move |_, batch: &DynamicBatch<'_, u64, String>| {
            sizes.set((sizes.get().0, batch.members().count()));
            batch.respond_each(|id| format!("user {id}"));
        }
    ));
    tick(&mut scheduler);
    assert_eq!(row.as_mut().poll(&mut cx()), Poll::Ready(Ok(Row(10))));
    assert_eq!(
        name.as_mut().poll(&mut cx()),
        Poll::Ready(Ok(String::from("user 10")))
    );
    assert_eq!(sizes.get(), (1, 1), "a batch each, of one");
    tick(&mut scheduler);
    at_rest(&pool, 2);
}

#[test]
fn a_dynamic_member_lends_its_question_and_takes_one_response() {
    let (pool, mut scheduler) = dynamic(1);
    let one_by_one = async |_, batch: &DynamicBatch<'_, u64, Row>| {
        let members: Vec<_> = batch.members().collect();
        assert!(format!("{:?}", members[0]).starts_with("DynamicMember { index: "));
        for member in &members {
            let id = *member.payload().expect("lent");
            assert_eq!(member.respond(Row(id)), Ok(()));
        }
        // One response each: a second comes back as it went.
        assert_eq!(members[1].respond(Row(99)), Err(Row(99)));
    };
    let mut a = pin!(pool.batch(lookup(10), one_by_one));
    let mut b = pin!(pool.batch(lookup(20), one_by_one));
    tick(&mut scheduler);
    assert_eq!(a.as_mut().poll(&mut cx()), Poll::Ready(Ok(Row(10))));
    tick(&mut scheduler);
    assert_eq!(b.as_mut().poll(&mut cx()), Poll::Ready(Ok(Row(20))));
    tick(&mut scheduler);
    at_rest(&pool, 1);
}

#[test]
fn a_dynamic_batch_whose_work_fails_tells_its_runner_and_the_rest_ask_again() {
    let (pool, mut scheduler) = dynamic(1);
    let failing = async |_, _: &DynamicBatch<'_, u64, Row>| Err("the query was cut off");
    let whole = async |_, batch: &DynamicBatch<'_, u64, Row>| {
        batch.respond_each(|id| Row(*id));
        Ok::<(), &str>(())
    };
    let mut a = pin!(pool.try_batch(lookup(10), failing));
    let mut b = pin!(pool.try_batch(lookup(20), whole));
    tick(&mut scheduler);
    assert_eq!(
        a.as_mut().poll(&mut cx()),
        Poll::Ready(Err(WorkError::Work("the query was cut off")))
    );
    tick(&mut scheduler);
    // Nothing was put for the second: it asks again, and runs the next batch itself.
    assert!(b.as_mut().poll(&mut cx()).is_pending());
    tick(&mut scheduler);
    assert_eq!(b.as_mut().poll(&mut cx()), Poll::Ready(Ok(Row(20))));
    tick(&mut scheduler);
    at_rest(&pool, 1);
}

#[test]
fn a_dynamic_batch_whose_runner_goes_away_is_run_by_the_next_member() {
    let (pool, mut scheduler) = dynamic(1);
    let never = async |_, _: &DynamicBatch<'_, u64, Row>| std::future::pending::<()>().await;
    let whole = async |_, batch: &DynamicBatch<'_, u64, Row>| {
        // The one that went is a member still, and its question is still lent.
        assert_eq!(batch.payloads().copied().collect::<Vec<_>>(), [10, 20]);
        batch.respond_each(|id| Row(*id));
    };
    let mut a = Box::pin(pool.batch(lookup(10), never));
    let mut b = pin!(pool.batch(lookup(20), whole));
    tick(&mut scheduler);
    assert!(a.as_mut().poll(&mut cx()).is_pending(), "running");
    assert!(b.as_mut().poll(&mut cx()).is_pending(), "waiting on it");
    drop(a);
    tick(&mut scheduler);
    // A read: led again, on the slot the batch holds.
    assert_eq!(b.as_mut().poll(&mut cx()), Poll::Ready(Ok(Row(20))));
    tick(&mut scheduler);
    at_rest(&pool, 1);
}

#[test]
fn a_dynamic_pool_gives_permits_and_reads_its_status_as_the_pool_it_is() {
    let (pool, mut scheduler) = dynamic(4);
    let inner: Pool<Erased, Erased> = pool.clone().into();
    let Poll::Ready(Ok(permit)) = pool.acquire(Profile::write()).poll(&mut cx()) else {
        panic!("room")
    };
    assert!((1..=4).contains(&permit.slot()));
    let Poll::Ready(Ok(heavy)) = pool.acquire_weighted(Profile::write(), 3).poll(&mut cx()) else {
        panic!("room")
    };
    // One pool, however it is held.
    assert_eq!(pool.status(), inner.status());
    assert_eq!(pool.status().busy(), 2);
    assert_eq!(pool.status().weight(), 4);
    assert_eq!(
        format!("{pool:?}"),
        format!("DynamicPool {{ status: {:?} }}", pool.status())
    );
    drop((permit, heavy));

    pool.raise_floor(Priority::Critical);
    assert_eq!(inner.status().floor(), Priority::Critical);
    let mut held_back = pool.acquire(Profile::write());
    assert!(held_back.poll(&mut cx()).is_pending(), "below the floor");
    tick(&mut scheduler);
    pool.clone().lower_floor(Priority::BestEffort);
    tick(&mut scheduler);
    assert!(held_back.poll(&mut cx()).is_ready());
}

/// An owned permit of a dynamic pool holds the pool underneath, and keeps it alive as it would
/// any other.
#[test]
fn a_dynamic_pool_gives_owned_permits_of_the_pool_underneath() {
    let (pool, scheduler) = dynamic(4);
    let inner: Pool<Erased, Erased> = pool.clone().into();
    let Poll::Ready(Ok(permit)) = pool.acquire_owned(Profile::write()).poll(&mut cx()) else {
        panic!("room")
    };
    let mut asking = pool.acquire_owned_weighted(Profile::write(), 3);
    let Poll::Ready(Ok(heavy)) = asking.poll(&mut cx()) else {
        panic!("room")
    };
    assert!(core::ptr::eq(permit.pool().shared(), inner.shared()));
    assert_eq!(pool.status().busy(), 2);
    assert_eq!(pool.status().weight(), 4);
    drop(heavy);
    assert_eq!(pool.status().busy(), 1);
    drop((pool, inner, scheduler, asking));
    assert_eq!(permit.pool().status().busy(), 1, "kept by its permit");
    drop(permit);
}

/// A value of `N` words and a counter, which counts its drops.
struct Counted<const N: usize>(Arc<AtomicUsize>, [usize; N]);

impl<const N: usize> Drop for Counted<N> {
    fn drop(&mut self) {
        self.0.fetch_add(1, Ordering::Relaxed);
    }
}

/// A ticket can be forgotten with its payload still in its cell, and its response beside it.
/// Both are erased values here, one inline and one boxed of each, and the pool drops them as
/// it goes, as it drops any cell's.
#[test]
fn the_erased_cells_of_requests_that_are_forgotten_go_with_the_pool() {
    let drops = Arc::new(AtomicUsize::new(0));
    {
        let (pool, mut scheduler) = dynamic(1);
        let inner = pool.inner();
        let write = |payload| Submission::new(Profile::write(), payload);
        let inline = inner.submit(write(Erased::new(Counted::<1>(drops.clone(), [0]))));
        let boxed = inner.submit(write(Erased::new(Counted::<4>(drops.clone(), [0; 4]))));
        assert!(Erased::is_inline::<Counted<1>>() && !Erased::is_inline::<Counted<4>>());
        let mut ran = 0;
        for _ in 0..3 {
            scheduler.tick(Instant::now, &mut |dispatch| {
                // The runner leaves the payload where it is, and puts a response of the
                // other size.
                let response = match ran {
                    0 => Erased::new(Counted::<4>(drops.clone(), [0; 4])),
                    _ => Erased::new(Counted::<1>(drops.clone(), [0])),
                };
                assert!(inner.respond(dispatch.leader, response).is_ok());
                inner.complete(&dispatch);
                ran += 1;
            });
        }
        assert_eq!(ran, 2);
        mem::forget((inline, boxed));
        assert_eq!(
            drops.load(Ordering::Relaxed),
            0,
            "all four lie in their cells"
        );
    }
    assert_eq!(drops.load(Ordering::Relaxed), 4, "and went with the pool");
}

/// The futures are `Send` when what they carry is, so a task on any runtime can own one.
#[cfg(feature = "tokio")]
#[test]
fn work_of_many_types_runs_in_tasks_of_a_multi_thread_runtime() {
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_time()
        .build()
        .unwrap();
    runtime.block_on(async {
        let (pool, scheduler) = DynamicPool::builder(2)
            .batch_linger(std::time::Duration::from_millis(1))
            .spawn_tokio();
        let mut tasks = Vec::new();
        for id in 0..32u64 {
            let (rows, names, counts) = (pool.clone(), pool.clone(), pool.clone());
            tasks.push(tokio::spawn(async move {
                let row = rows
                    .try_batch(lookup(id), async |_, batch: &DynamicBatch<'_, u64, Row>| {
                        tokio::task::yield_now().await;
                        batch.respond_each(|id| Row(*id));
                        Ok::<(), ()>(())
                    })
                    .await;
                assert_eq!(row, Ok(Row(id)));
                let name = names
                    .share(read(id % 4), move |_| async move {
                        tokio::task::yield_now().await;
                        format!("user {}", id % 4)
                    })
                    .await;
                assert_eq!(name, Ok(format!("user {}", id % 4)));
                // The same keys as the names, and never a name.
                let count = counts
                    .share(read(id % 4), move |_| async move { id % 4 })
                    .await;
                assert_eq!(count, Ok(id % 4));
            }));
        }
        for task in tasks {
            task.await.unwrap();
        }
        scheduler.stop();
        scheduler.join().await.unwrap();
    });
}
