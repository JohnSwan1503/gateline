Short programs for the things a pool is reached for.

Each one is whole: copy it and change the work. They run as tests of this crate, on tokio
and with the `tokio` and `tower` features.

Every recipe starts the scheduler with [`spawn_tokio`](crate::Builder::spawn_tokio), which
hands back the pool and a handle that stops the scheduler. A pool gives out slots for as long
as its scheduler runs, so the handle can be dropped: the scheduler then runs until the
runtime shuts down.

| To | Recipe |
|---|---|
| bound how much runs at once | [A limit](#a-limit) |
| keep health checks and users ahead of background work | [Priorities in a tower stack](#priorities-in-a-tower-stack) |
| run one query for many identical requests | [Single-flight](#single-flight) |
| turn many lookups into one query | [Batching](#batching) |
| run a migration without failing health checks | [An exclusive job](#an-exclusive-job) |
| count heavy work for more than light work | [Weights](#weights) |

# A limit

Eight slots, as a semaphore has eight permits. A caller that finds no slot free waits, and
the most urgent of those waiting goes first.

```
use gateline::{Pool, profile::Profile};

# async fn do_work() {}
# async fn recipe() -> Result<(), gateline::Error> {
let (pool, _scheduler) = Pool::slots(8).spawn_tokio();

// Waits for a slot. The slot goes back when the permit is dropped.
let permit = pool.acquire(Profile::interactive()).await?;
do_work().await;
drop(permit);

// Or takes one only if it is free right now, and never waits.
if let Ok(_permit) = pool.try_acquire(Profile::background()) {
    do_work().await;
}
# Ok(())
# }
# tokio::runtime::Runtime::new().unwrap().block_on(recipe()).unwrap();
```

[`acquire_owned`](crate::Pool::acquire_owned) is the same with a permit that borrows nothing,
to move into a spawned task.

# Priorities in a tower stack

[`AdmitLayer`](crate::tower::AdmitLayer) goes where `ConcurrencyLimitLayer` was, in a tower
or axum stack. The closure says how urgent each request is. Under overload,
[`shed_below`](crate::Pool::shed_below) turns the less urgent work away at once, where it
would otherwise queue.

```
use gateline::{Pool, profile::{Priority, Profile}, tower::{AdmitLayer, Error}};
use tower::{ServiceBuilder, ServiceExt};

# tokio::runtime::Runtime::new().unwrap().block_on(async {
let (pool, _scheduler) = Pool::slots(8).spawn_tokio();
let admit = AdmitLayer::new(pool.clone(), |path: &&'static str| match *path {
    "/health" => Profile::critical(),
    "/report" => Profile::background(),
    _ => Profile::interactive(),
});
let handler = |path: &'static str| async move { Ok::<_, std::convert::Infallible>(path.len()) };
let service = ServiceBuilder::new().layer(admit).service_fn(handler);

// Overloaded: background work is refused at once, and health checks still get through.
pool.shed_below(Priority::Interactive);
assert!(matches!(service.clone().oneshot("/report").await, Err(Error::Rejected)));
assert!(matches!(service.clone().oneshot("/health").await, Ok(7)));

// Recovered: everything is let in again.
pool.lower_floor(Priority::BestEffort);
assert!(matches!(service.oneshot("/report").await, Ok(7)));
# });
```

# Single-flight

Callers that ask for the same key while a run is in flight share that run: one query, under
one of the pool's slots, and each caller gets its result.
[`ShareLayer`](crate::tower::ShareLayer) does the same for a tower service.

```
use gateline::{DynamicPool, Submission, profile::Profile};

# use std::sync::atomic::{AtomicUsize, Ordering};
# static QUERIES: AtomicUsize = AtomicUsize::new(0);
# async fn count_in_database() -> u64 { QUERIES.fetch_add(1, Ordering::Relaxed); 1_204 }
# tokio::runtime::Builder::new_current_thread().enable_time().build().unwrap().block_on(async {
let (pool, _scheduler) = DynamicPool::builder(8).spawn_tokio();

let count_orders = || {
    let asked = Submission::from(Profile::read()).with_hashed_key("count of orders");
    pool.share(asked, |_slot| count_in_database())
};
let (first, second) = (count_orders(), count_orders());
assert_eq!((first.await, second.await), (Ok(1_204), Ok(1_204)));
# assert_eq!(QUERIES.load(Ordering::Relaxed), 1, "one query for both callers");
# });
```

# Batching

Each caller asks for one thing. Lookups that wait together are handed to one call, which
answers each of them: a DataLoader, inside the same limit as everything else.

```
use gateline::{DynamicPool, Submission, profile::Profile};

# use std::sync::atomic::{AtomicUsize, Ordering};
# static QUERIES: AtomicUsize = AtomicUsize::new(0);
# tokio::runtime::Builder::new_current_thread().enable_time().build().unwrap().block_on(async {
let (pool, _scheduler) = DynamicPool::builder(8).spawn_tokio();

let author = |id: u64| {
    let asked = Submission::new(Profile::read_batched(), id).with_hashed_key("authors");
    pool.batch(asked, async |_slot, batch| {
        // `batch.payloads()` has every id asked for: one `WHERE id IN (...)`.
#       QUERIES.fetch_add(1, Ordering::Relaxed);
        batch.respond_each(|id| format!("author {id}"));
    })
};
let (seven, eight) = (author(7), author(8));
assert_eq!(seven.await.as_deref(), Ok("author 7"));
assert_eq!(eight.await.as_deref(), Ok("author 8"));
# assert_eq!(QUERIES.load(Ordering::Relaxed), 1, "one query for both lookups");
# });
```

[`batch_linger`](crate::Builder::batch_linger) makes a batch wait a little for more to join
it.

# An exclusive job

An exclusive job waits for the work in flight to finish, holds everything else back, and
then has the pool to itself: a migration, a rebuild, a snapshot. Critical work still gets a
slot kept for it, so health checks pass while it runs.

```
use gateline::{Pool, profile::Profile};

# async fn migrate() {}
# async fn recipe() -> Result<(), gateline::Error> {
let (pool, _scheduler) = Pool::slots(8).spawn_tokio();

let alone = pool.acquire(Profile::exclusive()).await?;
let health = pool.acquire(Profile::critical()).await?;
drop(health);
migrate().await;

// Everything that waited goes on from here.
drop(alone);
# Ok(())
# }
# tokio::runtime::Runtime::new().unwrap().block_on(recipe()).unwrap();
```

# Weights

A slot bounds how many run at once, and a weight says how much each one costs. A weight
limit holds a priority back while the work in flight is heavy, whatever slots are free.

```
use gateline::{Pool, profile::{Priority, Profile}};

# async fn recipe() -> Result<(), gateline::Error> {
// Background work is let in only while the work in flight weighs less than 8 in all.
let (pool, _scheduler) = Pool::slots(8)
    .weight_limit(Priority::Background, 8)
    .spawn_tokio();

// A heavy report weighs 8, and takes one slot.
let report = pool.acquire_weighted(Profile::background(), 8).await?;

// Seven slots are free, but background work is at its limit: more of it would wait.
assert!(pool.try_acquire_weighted(Profile::background(), 1).is_err());

// User traffic has no weight limit here, and goes ahead.
let page = pool.try_acquire(Profile::interactive()).expect("a free slot");
# drop((report, page));
# Ok(())
# }
# tokio::runtime::Runtime::new().unwrap().block_on(recipe()).unwrap();
```
